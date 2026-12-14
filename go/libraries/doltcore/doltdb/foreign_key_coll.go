// Copyright 2020 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package doltdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"sync"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"

	"github.com/dolthub/go-mysql-server/sql"
)

// ForeignKeyCollection represents the collection of foreign keys for a root value. A collection is never changed once
// it has been built: each method that changes it returns a changed copy instead, leaving the collection it was called
// on as it was. A collection may therefore be shared freely, including between sessions, which read it concurrently.
// The foreign keys that a collection returns share their column slices with it, so those must not be modified in
// place, though they may be replaced.
type ForeignKeyCollection struct {
	// foreignKeys holds every foreign key, keyed by the case-folded name of the table that declares it and then by the
	// case-folded name of the foreign key.
	foreignKeys map[TableName]map[string]ForeignKey
	// byName maps each case-folded foreign key name to one case-folded declaring table name for O(1) name lookups.
	byName map[string]TableName
	// byNameMulti holds all case-folded declaring table names for any case-folded foreign key name declared on more
	// than one table (possible when schemas are used, as in Doltgres). Nil when all foreign key names are unique.
	byNameMulti map[string]map[TableName]struct{}
	// count is the total number of foreign keys in this collection.
	count int
	// unresolvedCount is the number of unresolved foreign keys in this collection.
	unresolvedCount int
	// indexes is built on first use, since most collections are only read by name or by declaring table, which
	// |foreignKeys| and |byName| answer directly. It is never built for a copy that is still being changed.
	indexes *foreignKeyIndexes
	// indexesOnce guards building |indexes|, since a collection may be read by several sessions at once.
	indexesOnce sync.Once
}

// foreignKeyIndexes indexes the keys of a ForeignKeyCollection for KeysForTable, GetMatchingKey, GetByTags, and
// ColumnHasFkRelationship.
type foreignKeyIndexes struct {
	// referencedBy indexes the foreign keys by the case-folded name of the table they reference.
	referencedBy map[TableName]map[foreignKeyID]struct{}
	// byChildTag indexes the resolved foreign keys by the tag of their first declared column, and unresolved holds the
	// unresolved foreign keys. GetMatchingKey matches keys by column rather than by table name, since a table may be
	// renamed between the collections it compares.
	byChildTag map[uint64]map[foreignKeyID]struct{}
	// byColumnTag maps each declared or referenced column tag of resolved foreign keys to the matching foreign key
	// with the lexicographically smallest Name.
	byColumnTag map[uint64]foreignKeyID
	unresolved  map[foreignKeyID]struct{}
}

func (fkc *ForeignKeyCollection) addToIndexes(idx *foreignKeyIndexes, id foreignKeyID, key ForeignKey) {
	addToIndex(idx.referencedBy, key.ReferencedTableName.FoldCase(), id)
	if key.IsResolved() {
		addToIndex(idx.byChildTag, key.TableColumns[0], id)

		addColumnTag := func(tag uint64) {
			if existingID, ok := idx.byColumnTag[tag]; ok {
				existingFk, _ := fkc.get(existingID)
				if key.Name >= existingFk.Name {
					return
				}
			}

			idx.byColumnTag[tag] = id
		}

		for _, tag := range key.TableColumns {
			addColumnTag(tag)
		}

		for _, tag := range key.ReferencedTableColumns {
			addColumnTag(tag)
		}
	} else {
		idx.unresolved[id] = struct{}{}
	}
}

// foreignKeyID identifies a foreign key by the case-folded names of the table that declares it and of the key itself.
type foreignKeyID struct {
	table TableName
	name  string
}

func idOf(fk ForeignKey) foreignKeyID {
	return foreignKeyID{table: fk.TableName.FoldCase(), name: foldString(fk.Name)}
}

type ForeignKeyReferentialAction byte

const (
	ForeignKeyReferentialAction_DefaultAction ForeignKeyReferentialAction = iota
	ForeignKeyReferentialAction_Cascade
	ForeignKeyReferentialAction_NoAction
	ForeignKeyReferentialAction_Restrict
	ForeignKeyReferentialAction_SetNull
	ForeignKeyReferentialAction_SetDefault
)

// ForeignKeyMatchType represents NULL handling semantics for composite FK columns (Doltgres-only feature).
type ForeignKeyMatchType byte

const (
	ForeignKeyMatchType_Simple ForeignKeyMatchType = iota
	ForeignKeyMatchType_Full
	ForeignKeyMatchType_Partial // this is not supported in Postgres
)

// ForeignKey is the complete, internal representation of a Foreign Key.
type ForeignKey struct {
	Name                   string                      `noms:"name" json:"name"`
	TableName              TableName                   `noms:"tbl_name" json:"tbl_name"`
	TableIndex             string                      `noms:"tbl_index" json:"tbl_index"`
	TableColumns           []uint64                    `noms:"tbl_cols" json:"tbl_cols"`
	ReferencedTableName    TableName                   `noms:"ref_tbl_name" json:"ref_tbl_name"`
	ReferencedTableIndex   string                      `noms:"ref_tbl_index" json:"ref_tbl_index"`
	ReferencedTableColumns []uint64                    `noms:"ref_tbl_cols" json:"ref_tbl_cols"`
	OnUpdate               ForeignKeyReferentialAction `noms:"on_update" json:"on_update"`
	OnDelete               ForeignKeyReferentialAction `noms:"on_delete" json:"on_delete"`
	UnresolvedFKDetails    UnresolvedFKDetails         `noms:"unres_fk,omitempty" json:"unres_fk,omitempty"`
	IsNotValid             bool                        `noms:"is_not_valid,omitempty" json:"is_not_valid,omitempty"`
	MatchType              ForeignKeyMatchType         `noms:"match_type,omitempty" json:"match_type,omitempty"`
}

// UnresolvedFKDetails contains any details necessary for an unresolved foreign key to resolve to a valid foreign key.
type UnresolvedFKDetails struct {
	TableColumns           []string `noms:"x_tbl_cols" json:"x_tbl_cols"`
	ReferencedTableColumns []string `noms:"x_ref_tbl_cols" json:"x_ref_tbl_cols"`
}

// EqualDefs returns whether two foreign keys have the same definition over the same column sets.
// It does not compare table names.
func (fk ForeignKey) EqualDefs(other ForeignKey) bool {
	if len(fk.TableColumns) != len(other.TableColumns) || len(fk.ReferencedTableColumns) != len(other.ReferencedTableColumns) {
		return false
	}
	for i := range fk.TableColumns {
		if fk.TableColumns[i] != other.TableColumns[i] {
			return false
		}
	}
	for i := range fk.ReferencedTableColumns {
		if fk.ReferencedTableColumns[i] != other.ReferencedTableColumns[i] {
			return false
		}
	}
	return fk.Name == other.Name &&
		fk.OnUpdate == other.OnUpdate &&
		fk.OnDelete == other.OnDelete
}

// Equals compares this ForeignKey to |other| and returns true if they are equal. Foreign keys can either be in
// a "resolved" state, where the referenced columns in the parent and child tables are identified by column tags,
// or in an "unresolved" state where the reference columns in the parent and child are still identified by strings.
// If one foreign key is resolved and one is unresolved, the logic for comparing them requires resolving the string
// column names to column tags, which is why |fkSchemasByName| and |otherSchemasByName| are passed in. Each of these
// is a map of table schemas for |fk| and |other|, where the child table and every parent table referenced in the
// foreign key is present in the map.
func (fk ForeignKey) Equals(other ForeignKey, fkSchemasByName, otherSchemasByName map[TableName]schema.Schema) bool {
	// If both FKs are resolved or unresolved, we can just deeply compare them
	if fk.IsResolved() == other.IsResolved() {
		return fk.DeepEquals(other)
	}

	// Otherwise, one FK is resolved and one is not, so we need to work a little harder
	// to calculate equality since their referenced columns are represented differently.
	// First check the attributes that don't change when an FK is resolved or unresolved.
	if fk.Name != other.Name &&
		fk.TableName != other.TableName &&
		fk.ReferencedTableName != other.ReferencedTableName &&
		fk.TableIndex != other.TableIndex &&
		fk.ReferencedTableIndex != other.ReferencedTableIndex &&
		fk.OnUpdate == other.OnUpdate &&
		fk.OnDelete == other.OnDelete {
		return false
	}

	// Sort out which FK is resolved and which is not
	var resolvedFK, unresolvedFK ForeignKey
	var resolvedSchemasByName map[TableName]schema.Schema
	if fk.IsResolved() {
		resolvedFK, unresolvedFK, resolvedSchemasByName = fk, other, fkSchemasByName
	} else {
		resolvedFK, unresolvedFK, resolvedSchemasByName = other, fk, otherSchemasByName
	}

	// Check the columns on the child table
	if len(resolvedFK.TableColumns) != len(unresolvedFK.UnresolvedFKDetails.TableColumns) {
		return false
	}
	for i, tag := range resolvedFK.TableColumns {
		unresolvedColName := unresolvedFK.UnresolvedFKDetails.TableColumns[i]
		resolvedSch, ok := resolvedSchemasByName[resolvedFK.TableName]
		if !ok {
			return false
		}
		resolvedCol, ok := resolvedSch.GetAllCols().GetByTag(tag)
		if !ok {
			return false
		}
		if resolvedCol.Name != unresolvedColName {
			return false
		}
	}

	// Check the columns on the parent table
	if len(resolvedFK.ReferencedTableColumns) != len(unresolvedFK.UnresolvedFKDetails.ReferencedTableColumns) {
		return false
	}
	for i, tag := range resolvedFK.ReferencedTableColumns {
		unresolvedColName := unresolvedFK.UnresolvedFKDetails.ReferencedTableColumns[i]
		resolvedSch, ok := resolvedSchemasByName[unresolvedFK.ReferencedTableName]
		if !ok {
			return false
		}
		resolvedCol, ok := resolvedSch.GetAllCols().GetByTag(tag)
		if !ok {
			return false
		}
		if resolvedCol.Name != unresolvedColName {
			return false
		}
	}

	return true
}

// DeepEquals compares all attributes of a foreign key to another, including name and
// table names. Note that if one foreign key is resolved and the other is NOT resolved,
// then this function will not calculate equality correctly. When comparing a resolved
// FK with an unresolved FK, the ForeignKey.Equals() function should be used instead.
func (fk ForeignKey) DeepEquals(other ForeignKey) bool {
	if !fk.EqualDefs(other) {
		return false
	}
	return fk.Name == other.Name &&
		fk.TableName == other.TableName &&
		fk.ReferencedTableName == other.ReferencedTableName &&
		fk.TableIndex == other.TableIndex &&
		fk.ReferencedTableIndex == other.ReferencedTableIndex
}

var fkBufPool = sync.Pool{
	New: func() interface{} {
		return make([]byte, 0, 1024)
	},
}

// HashOf returns the Noms hash of a ForeignKey.
func (fk ForeignKey) HashOf() (hash.Hash, error) {
	bb := fkBufPool.Get().([]byte)
	defer func() {
		bb = bb[:0]
		fkBufPool.Put(bb)
	}()

	var err error
	bb = append(bb, fk.Name...)
	bb = append(bb, fk.TableName.String()...)
	bb = append(bb, fk.TableIndex...)
	for _, col := range fk.TableColumns {
		bb, err = binary.Append(bb, binary.LittleEndian, col)
		if err != nil {
			return hash.Hash{}, err
		}
	}
	bb = append(bb, fk.ReferencedTableName.String()...)
	bb = append(bb, fk.ReferencedTableIndex...)
	for _, col := range fk.ReferencedTableColumns {
		bb, err = binary.Append(bb, binary.LittleEndian, col)
		if err != nil {
			return hash.Hash{}, err
		}
	}
	bb = append(bb, byte(fk.OnUpdate))
	bb = append(bb, byte(fk.OnDelete))
	for _, col := range fk.UnresolvedFKDetails.TableColumns {
		bb = append(bb, col...)
	}
	for _, col := range fk.UnresolvedFKDetails.ReferencedTableColumns {
		bb = append(bb, col...)
	}
	return hash.Of(bb), nil
}

// CombinedHash returns a combined hash value for all foreign keys in the slice provided.
// An empty slice has a zero hash.
func CombinedHash(fks []ForeignKey) (hash.Hash, error) {
	if len(fks) == 0 {
		return hash.Hash{}, nil
	}

	var bb bytes.Buffer
	for _, fk := range fks {
		h, err := fk.HashOf()
		if err != nil {
			return hash.Hash{}, err
		}
		bb.Write(h[:])
	}

	return hash.Of(bb.Bytes()), nil
}

// IsSelfReferential returns whether the table declaring the foreign key is also referenced by the foreign key.
func (fk ForeignKey) IsSelfReferential() bool {
	return fk.TableName.EqualFold(fk.ReferencedTableName)
}

// IsResolved returns whether the foreign key has been resolved.
func (fk ForeignKey) IsResolved() bool {
	return len(fk.TableColumns) > 0 && len(fk.ReferencedTableColumns) > 0
}

// ValidateReferencedTableSchema verifies that the given schema matches the expectation of the referenced table.
func (fk ForeignKey) ValidateReferencedTableSchema(sch schema.Schema) error {
	// An unresolved foreign key will be validated later, so we don't return an error here.
	if !fk.IsResolved() {
		return nil
	}
	allSchCols := sch.GetAllCols()
	for _, colTag := range fk.ReferencedTableColumns {
		_, ok := allSchCols.GetByTag(colTag)
		if !ok {
			return fmt.Errorf("foreign key `%s` has entered an invalid state, referenced table `%s` has unexpected schema",
				fk.Name, fk.ReferencedTableName)
		}
	}

	if (fk.ReferencedTableIndex != "" && !sch.Indexes().Contains(fk.ReferencedTableIndex)) || (fk.ReferencedTableIndex == "" && sch.GetPKCols().Size() < len(fk.ReferencedTableColumns)) {
		return fmt.Errorf("foreign key `%s` has entered an invalid state, referenced table `%s` is missing the index `%s`",
			fk.Name, fk.ReferencedTableName, fk.ReferencedTableIndex)
	}
	return nil
}

// ValidateTableSchema verifies that the given schema matches the expectation of the declaring table.
func (fk ForeignKey) ValidateTableSchema(sch schema.Schema) error {
	// An unresolved foreign key will be validated later, so we don't return an error here.
	if !fk.IsResolved() {
		return nil
	}
	allSchCols := sch.GetAllCols()
	for _, colTag := range fk.TableColumns {
		_, ok := allSchCols.GetByTag(colTag)
		if !ok {
			return fmt.Errorf("foreign key `%s` has entered an invalid state, table `%s` has unexpected schema", fk.Name, fk.TableName)
		}
	}
	if (fk.TableIndex != "" && !sch.Indexes().Contains(fk.TableIndex)) || (fk.TableIndex == "" && sch.GetPKCols().Size() < len(fk.TableColumns)) {
		return fmt.Errorf("foreign key `%s` has entered an invalid state, table `%s` is missing the index `%s`",
			fk.Name, fk.TableName, fk.TableIndex)
	}
	return nil
}

var emptyForeignKeyCollection = newForeignKeyCollection()

// NewForeignKeyCollection returns a collection of the given foreign keys.
func NewForeignKeyCollection(keys ...ForeignKey) (*ForeignKeyCollection, error) {
	return newForeignKeyCollectionWithCap(len(keys)).AddKeys(keys...)
}

func newForeignKeyCollection() *ForeignKeyCollection {
	return &ForeignKeyCollection{
		foreignKeys: make(map[TableName]map[string]ForeignKey),
		byName:      make(map[string]TableName),
	}
}

func newForeignKeyCollectionWithCap(n int) *ForeignKeyCollection {
	if n == 0 {
		return newForeignKeyCollection()
	}

	return &ForeignKeyCollection{
		foreignKeys: make(map[TableName]map[string]ForeignKey),
		byName:      make(map[string]TableName, n),
	}
}

// getIndexes returns the indexes of this collection, building them if this is their first use.
func (fkc *ForeignKeyCollection) getIndexes() *foreignKeyIndexes {
	fkc.indexesOnce.Do(func() {
		idx := &foreignKeyIndexes{
			referencedBy: make(map[TableName]map[foreignKeyID]struct{}),
			byChildTag:   make(map[uint64]map[foreignKeyID]struct{}),
			byColumnTag:  make(map[uint64]foreignKeyID),
			unresolved:   make(map[foreignKeyID]struct{}),
		}
		for table, byName := range fkc.foreignKeys {
			for name, key := range byName {
				fkc.addToIndexes(idx, foreignKeyID{table: table, name: name}, key)
			}
		}

		fkc.indexes = idx
	})
	return fkc.indexes
}

// clone returns a copy of this collection, which may be changed in place until it is returned to a caller. The copy
// shares its foreign keys' slices with this collection, so those must not be modified in place. Its indexes are left
// to be built on first use.
func (fkc *ForeignKeyCollection) clone() *ForeignKeyCollection {
	byName := maps.Clone(fkc.byName)
	if byName == nil {
		byName = make(map[string]TableName)
	}

	cloned := &ForeignKeyCollection{
		foreignKeys:     make(map[TableName]map[string]ForeignKey, len(fkc.foreignKeys)),
		byName:          byName,
		count:           fkc.count,
		unresolvedCount: fkc.unresolvedCount,
	}
	for table, keysByName := range fkc.foreignKeys {
		cloned.foreignKeys[table] = maps.Clone(keysByName)
	}

	if fkc.byNameMulti != nil {
		cloned.byNameMulti = make(map[string]map[TableName]struct{}, len(fkc.byNameMulti))
		for name, tables := range fkc.byNameMulti {
			cloned.byNameMulti[name] = maps.Clone(tables)
		}
	}

	return cloned
}

// ForeignKeyCollectionBuilder makes a series of changes to a ForeignKeyCollection, copying it only once, rather than
// once per change as the collection's own methods do.
type ForeignKeyCollectionBuilder struct {
	fkc *ForeignKeyCollection
}

// Builder returns a builder that starts from this collection, which it leaves as it is.
func (fkc *ForeignKeyCollection) Builder() *ForeignKeyCollectionBuilder {
	return &ForeignKeyCollectionBuilder{fkc: fkc.clone()}
}

// AddKeys adds the given foreign keys, as ForeignKeyCollection.AddKeys does.
func (b *ForeignKeyCollectionBuilder) AddKeys(fks ...ForeignKey) error {
	return b.fkc.addKeys(fks...)
}

// RemoveKeys removes the given foreign keys, as ForeignKeyCollection.RemoveKeys does.
func (b *ForeignKeyCollectionBuilder) RemoveKeys(fks ...ForeignKey) {
	b.fkc.removeKeys(fks...)
}

// RemoveKeyByName removes the foreign key with the given name, as ForeignKeyCollection.RemoveKeyByName does, and
// returns whether there was such a key.
func (b *ForeignKeyCollectionBuilder) RemoveKeyByName(foreignKeyName string, tableName TableName) bool {
	fk, ok := b.fkc.GetByNameCaseInsensitive(foreignKeyName, tableName)
	if ok {
		b.fkc.remove(idOf(fk))
	}
	return ok
}

// GetByNameCaseInsensitive returns the foreign key with the given name in the collection being built, as
// ForeignKeyCollection.GetByNameCaseInsensitive does.
func (b *ForeignKeyCollectionBuilder) GetByNameCaseInsensitive(foreignKeyName string, tableName TableName) (ForeignKey, bool) {
	return b.fkc.GetByNameCaseInsensitive(foreignKeyName, tableName)
}

// Build returns the built collection. The builder must not be used afterward.
func (b *ForeignKeyCollectionBuilder) Build() *ForeignKeyCollection {
	built := b.fkc
	b.fkc = nil
	return built
}

// AddKeys returns a copy of this collection with the given foreign keys added. Checks that the given names are unique
// in the collection, and that both column counts are equal. All other validation should occur before being added to
// the collection.
func (fkc *ForeignKeyCollection) AddKeys(fks ...ForeignKey) (*ForeignKeyCollection, error) {
	if len(fks) == 0 {
		return fkc, nil
	}

	added := fkc.clone()
	if err := added.addKeys(fks...); err != nil {
		return nil, err
	}
	return added, nil
}

// addKeys adds the given foreign keys to this collection in place, as AddKeys does to a copy.
func (fkc *ForeignKeyCollection) addKeys(fks ...ForeignKey) error {
	for _, key := range fks {
		if _, ok := fkc.GetByNameCaseInsensitive(key.Name, key.TableName); ok {
			return sql.ErrForeignKeyDuplicateName.New(key.Name)
		}
		if err := fkc.addKey(key); err != nil {
			return err
		}
	}
	return nil
}

// addKey adds the given foreign key to the collection without checking that its name is unique among all the keys
// that GetByNameCaseInsensitive would match. A key of the same name declared on the same table is still an error,
// since one of the two would otherwise be lost.
func (fkc *ForeignKeyCollection) addKey(key ForeignKey) error {
	if len(key.TableColumns) != len(key.ReferencedTableColumns) {
		return fmt.Errorf("foreign keys must have the same number of columns declared and referenced")
	}
	id := idOf(key)
	if _, ok := fkc.get(id); ok {
		return sql.ErrForeignKeyDuplicateName.New(key.Name)
	}

	fkc.put(id, key)
	return nil
}

func (fkc *ForeignKeyCollection) get(id foreignKeyID) (ForeignKey, bool) {
	fk, ok := fkc.foreignKeys[id.table][id.name]
	return fk, ok
}

// put stores |key| under |id|, which must be idOf(key), replacing any key with the same foreignKeyID.
func (fkc *ForeignKeyCollection) put(id foreignKeyID, key ForeignKey) {
	fkc.remove(id)

	byName, ok := fkc.foreignKeys[id.table]
	if !ok {
		byName = make(map[string]ForeignKey)
		fkc.foreignKeys[id.table] = byName
	}

	byName[id.name] = key
	fkc.count++
	if !key.IsResolved() {
		fkc.unresolvedCount++
	}

	if existingTable, exists := fkc.byName[id.name]; !exists {
		fkc.byName[id.name] = id.table
	} else if existingTable != id.table {
		if fkc.byNameMulti == nil {
			fkc.byNameMulti = make(map[string]map[TableName]struct{})
		}

		tables, ok := fkc.byNameMulti[id.name]
		if !ok {
			tables = map[TableName]struct{}{existingTable: {}}
			fkc.byNameMulti[id.name] = tables
		}

		tables[id.table] = struct{}{}
	}
}

// remove deletes the foreign key with the given foreignKeyID, if there is one.
func (fkc *ForeignKeyCollection) remove(id foreignKeyID) {
	byName := fkc.foreignKeys[id.table]
	existing, ok := byName[id.name]
	if !ok {
		return
	}

	delete(byName, id.name)
	if len(byName) == 0 {
		delete(fkc.foreignKeys, id.table)
	}

	fkc.count--
	if !existing.IsResolved() {
		fkc.unresolvedCount--
	}

	if tables, multi := fkc.byNameMulti[id.name]; multi {
		delete(tables, id.table)
		if len(tables) == 0 {
			delete(fkc.byNameMulti, id.name)
			delete(fkc.byName, id.name)
		} else {
			if fkc.byName[id.name] == id.table {
				for remaining := range tables {
					fkc.byName[id.name] = remaining
					break
				}
			}

			if len(tables) == 1 {
				delete(fkc.byNameMulti, id.name)
			}
		}
	} else if fkc.byName[id.name] == id.table {
		delete(fkc.byName, id.name)
	}
}

func addToIndex[K comparable](index map[K]map[foreignKeyID]struct{}, k K, id foreignKeyID) {
	ids, ok := index[k]
	if !ok {
		ids = make(map[foreignKeyID]struct{})
		index[k] = ids
	}
	ids[id] = struct{}{}
}

// keysFor returns the foreign keys with the given foreignKeyIDs, in no particular order.
func (fkc *ForeignKeyCollection) keysFor(ids map[foreignKeyID]struct{}) []ForeignKey {
	var fks []ForeignKey
	for id := range ids {
		fk, _ := fkc.get(id)
		fks = append(fks, fk)
	}
	return fks
}

// unsortedKeys returns all of the foreign keys in this collection, in no particular order.
func (fkc *ForeignKeyCollection) unsortedKeys() []ForeignKey {
	fks := make([]ForeignKey, 0, fkc.Count())
	for _, byName := range fkc.foreignKeys {
		for _, fk := range byName {
			fks = append(fks, fk)
		}
	}
	return fks
}

func sortByName(fks []ForeignKey) {
	sort.Slice(fks, func(i, j int) bool {
		return fks[i].Name < fks[j].Name
	})
}

// AllKeys returns a slice, sorted by name ascending, containing all of the foreign keys in this collection.
func (fkc *ForeignKeyCollection) AllKeys() []ForeignKey {
	fks := fkc.unsortedKeys()
	sortByName(fks)
	return fks
}

// Contains returns whether the given foreign key name already exists for this collection.
func (fkc *ForeignKeyCollection) Contains(foreignKeyName string, tableName TableName) bool {
	_, ok := fkc.GetByNameCaseInsensitive(foreignKeyName, tableName)
	return ok
}

// HashOf returns the hash of the serialized form of this foreign key collection
func (fkc *ForeignKeyCollection) HashOf(ctx context.Context, vrw types.ValueReadWriter) (hash.Hash, error) {
	serialized, err := SerializeForeignKeys(ctx, vrw, fkc)
	if err != nil {
		return hash.Hash{}, err
	}

	return serialized.Hash(vrw.Format())
}

// Count returns the number of foreign keys in this collection.
func (fkc *ForeignKeyCollection) Count() int {
	return fkc.count
}

// HasUnresolved reports whether this collection contains any unresolved foreign keys.
func (fkc *ForeignKeyCollection) HasUnresolved() bool {
	return fkc.unresolvedCount > 0
}

// UnresolvedKeys returns all unresolved foreign keys in this collection, in no particular order.
func (fkc *ForeignKeyCollection) UnresolvedKeys() []ForeignKey {
	if fkc.unresolvedCount == 0 {
		return nil
	}

	return fkc.keysFor(fkc.getIndexes().unresolved)
}

// GetByNameCaseInsensitive returns a ForeignKey with a matching case-insensitive name, and whether a match exists. If
// |tableName| has a schema, the foreign key must be declared on a matching table, otherwise it may be declared on any
// table.
func (fkc *ForeignKeyCollection) GetByNameCaseInsensitive(foreignKeyName string, tableName TableName) (ForeignKey, bool) {
	if foreignKeyName == "" {
		return ForeignKey{}, false
	}

	name := foldString(foreignKeyName)
	if tableName.Schema != "" {
		// schema name is empty for Dolt but not in Doltgres. (schema name must be populated for Doltgres)
		fk, ok := fkc.foreignKeys[tableName.FoldCase()][name]
		return fk, ok
	}

	// Dolt foreign key names are unique across all tables, so look up by folded name directly.
	table, ok := fkc.byName[name]
	if !ok {
		return ForeignKey{}, false
	}

	fk, ok := fkc.foreignKeys[table][name]
	return fk, ok
}

type FkIndexUpdate struct {
	FkName  string
	Table   TableName
	FromIdx string
	ToIdx   string
}

// UpdateIndexes returns a copy of this collection with the indexes used by the foreign keys updated as outlined by the
// update structs given. All foreign keys updated in this manner must belong to the same table, whose schema is
// provided.
func (fkc *ForeignKeyCollection) UpdateIndexes(ctx context.Context, tableSchema schema.Schema, updates []FkIndexUpdate) (*ForeignKeyCollection, error) {
	if len(updates) == 0 {
		return fkc, nil
	}

	updated := fkc.clone()
	for _, u := range updates {
		fk, ok := updated.GetByNameCaseInsensitive(u.FkName, u.Table)
		if !ok {
			return nil, errors.New("foreign key not found")
		}

		updated.removeKeys(fk)
		fk.ReferencedTableIndex = u.ToIdx

		err := updated.addKeys(fk)
		if err != nil {
			return nil, err
		}

		err = fk.ValidateReferencedTableSchema(tableSchema)
		if err != nil {
			return nil, err
		}
	}

	return updated, nil
}

// GetByTags gets the ForeignKey defined over the parent and child columns corresponding to their tags.
func (fkc *ForeignKeyCollection) GetByTags(childTags, parentTags []uint64) (ForeignKey, bool) {
	if len(childTags) == 0 || len(parentTags) == 0 || fkc.count == 0 {
		return ForeignKey{}, false
	}

	ids := fkc.getIndexes().byChildTag[childTags[0]]
	for id := range ids {
		fk, _ := fkc.get(id)
		if slices.Equal(fk.ReferencedTableColumns, parentTags) && slices.Equal(fk.TableColumns, childTags) {
			return fk, true
		}
	}

	return ForeignKey{}, false
}

// GetMatchingKey gets the ForeignKey defined over the parent and child columns. If the given foreign key is resolved,
// then both resolved and unresolved keys are checked for a match. If the given foreign key is unresolved, then it
// will match with unresolved keys, and may also match with resolved keys if |matchUnresolvedKeyToResolvedKey| is
// set to true.
//
// When |matchUnresolvedKeyToResolvedKey| is false, it is assumed that the ForeignKeyCollection is an
// ancestor collection compared to the collection that the given key comes from. Therefore, the key found in the
// ancestor will usually be the unresolved version of the given key, hence the comparison is valid. However, if the
// given key is unresolved, it is treated as a new key, which cannot be matched to a resolved key that previously
// existed.
//
// When the ForeignKeyCollection is NOT an ancestor collection, |matchUnresolvedKeyToResolvedKey| can be set to true
// to enable |fk| to match against both resolved and unresolved keys in the ForeignKeyCollection. This is necessary
// when one session commits a table with resolved foreign keys, but another open session still has an unresolved
// version of the foreign key. When the open session commits, it needs to merge it's root with the root that has
// the resolved foreign key, so it's unresolved foreign key needs to be able to match a resolved key in this case.
//
// The given schema map, |allSchemas|, is keyed by table name, and is used in the event that the given key is resolved
// and any keys in the collection are unresolved. A "dirty resolution" is performed, which matches the column names to
// tags, and then a standard tag comparison is performed. If a table or column is not in the map, then the foreign key
// is ignored.
func (fkc *ForeignKeyCollection) GetMatchingKey(fk ForeignKey, allSchemas map[TableName]schema.Schema, matchUnresolvedKeyToResolvedKey bool) (ForeignKey, bool) {
	if !fk.IsResolved() {
		// The given foreign key is unresolved, so we only look for matches on unresolved keys
		// Only keys declared on the same table can match.
	OuterLoopUnresolved:
		for _, existingFk := range fkc.foreignKeys[fk.TableName.FoldCase()] {
			// For unresolved keys, the table name is important (column tags are globally unique, column names are not)
			if (!matchUnresolvedKeyToResolvedKey && existingFk.IsResolved()) ||
				fk.TableName != existingFk.TableName ||
				fk.ReferencedTableName != existingFk.ReferencedTableName ||
				len(fk.UnresolvedFKDetails.TableColumns) != len(existingFk.UnresolvedFKDetails.TableColumns) ||
				len(fk.UnresolvedFKDetails.ReferencedTableColumns) != len(existingFk.UnresolvedFKDetails.ReferencedTableColumns) {
				continue
			}
			for i, fkCol := range fk.UnresolvedFKDetails.TableColumns {
				if fkCol != existingFk.UnresolvedFKDetails.TableColumns[i] {
					continue OuterLoopUnresolved
				}
			}
			for i, fkCol := range fk.UnresolvedFKDetails.ReferencedTableColumns {
				if fkCol != existingFk.UnresolvedFKDetails.ReferencedTableColumns[i] {
					continue OuterLoopUnresolved
				}
			}
			return existingFk, true
		}
		return ForeignKey{}, false
	}
	// The given foreign key is resolved, so we may match both resolved and unresolved keys. A resolved key can only
	// match if it has the same first column tag.
	idx := fkc.getIndexes()
	candidates := append(fkc.keysFor(idx.byChildTag[fk.TableColumns[0]]), fkc.keysFor(idx.unresolved)...)
OuterLoopResolved:
	for _, existingFk := range candidates {
		if existingFk.IsResolved() {
			// When both are resolved, we do a standard tag comparison
			if len(fk.TableColumns) != len(existingFk.TableColumns) ||
				len(fk.ReferencedTableColumns) != len(existingFk.ReferencedTableColumns) {
				continue
			}
			for i, tag := range fk.TableColumns {
				if tag != existingFk.TableColumns[i] {
					continue OuterLoopResolved
				}
			}
			for i, tag := range fk.ReferencedTableColumns {
				if tag != existingFk.ReferencedTableColumns[i] {
					continue OuterLoopResolved
				}
			}
			return existingFk, true
		} else {
			// Since the existing key is unresolved, we reference the schema map to get tags we can use
			if len(fk.TableColumns) != len(existingFk.UnresolvedFKDetails.TableColumns) ||
				len(fk.ReferencedTableColumns) != len(existingFk.UnresolvedFKDetails.ReferencedTableColumns) {
				continue
			}

			tblSch, ok := allSchemas[existingFk.TableName]
			if !ok {
				continue
			}

			refTblSch, ok := allSchemas[existingFk.ReferencedTableName]
			if !ok {
				continue
			}
			for i, tag := range fk.TableColumns {
				col, ok := tblSch.GetAllCols().GetByNameCaseInsensitive(existingFk.UnresolvedFKDetails.TableColumns[i])
				if !ok || tag != col.Tag {
					continue OuterLoopResolved
				}
			}
			for i, tag := range fk.ReferencedTableColumns {
				col, ok := refTblSch.GetAllCols().GetByNameCaseInsensitive(existingFk.UnresolvedFKDetails.ReferencedTableColumns[i])
				if !ok || tag != col.Tag {
					continue OuterLoopResolved
				}
			}
			return existingFk, true
		}
	}
	return ForeignKey{}, false
}

func (fkc *ForeignKeyCollection) Iter(cb func(fk ForeignKey) (stop bool, err error)) error {
	for _, fk := range fkc.unsortedKeys() {
		stop, err := cb(fk)
		if err != nil {
			return err
		}
		if stop {
			return err
		}
	}
	return nil
}

// KeysForTable returns all foreign keys that reference the given table in some capacity. The returned array
// declaredFk contains all foreign keys in which this table declared the foreign key. The array referencedByFk contains
// all foreign keys in which this table is the referenced table. If the table contains a self-referential foreign key,
// it will be present in both declaresFk and referencedByFk. Each array is sorted by name ascending.
func (fkc *ForeignKeyCollection) KeysForTable(tableName TableName) (declaredFk, referencedByFk []ForeignKey) {
	table := tableName.FoldCase()
	for _, fk := range fkc.foreignKeys[table] {
		declaredFk = append(declaredFk, fk)
	}
	referencedByFk = fkc.keysFor(fkc.getIndexes().referencedBy[table])
	sortByName(declaredFk)
	sortByName(referencedByFk)
	return declaredFk, referencedByFk
}

// RemoveKeys returns a copy of this collection without any foreign keys with a matching column set.
func (fkc *ForeignKeyCollection) RemoveKeys(fks ...ForeignKey) *ForeignKeyCollection {
	if len(fks) == 0 || fkc.count == 0 {
		return fkc
	}

	removed := fkc.clone()
	removed.removeKeys(fks...)
	return removed
}

// removeKeys removes the given foreign keys from this collection in place, as RemoveKeys does from a copy.
func (fkc *ForeignKeyCollection) removeKeys(fks ...ForeignKey) {
	for _, outgoing := range fks {
		name := foldString(outgoing.Name)
		if tables, multi := fkc.byNameMulti[name]; multi {
			var toRemove []foreignKeyID
			for table := range tables {
				if existing, ok := fkc.foreignKeys[table][name]; ok && outgoing.EqualDefs(existing) {
					toRemove = append(toRemove, foreignKeyID{table: table, name: name})
				}
			}

			for _, id := range toRemove {
				fkc.remove(id)
			}

			continue
		}

		table, ok := fkc.byName[name]
		if !ok {
			continue
		}

		if existing, ok := fkc.foreignKeys[table][name]; ok && outgoing.EqualDefs(existing) {
			fkc.remove(foreignKeyID{table: table, name: name})
		}
	}
}

// RemoveKeyByName returns a copy of this collection without the foreign key with the given name, and whether there was
// such a key. If there wasn't, it returns this collection. It does not remove the associated indexes from their
// respective tables.
func (fkc *ForeignKeyCollection) RemoveKeyByName(foreignKeyName string, tableName TableName) (*ForeignKeyCollection, bool) {
	fk, ok := fkc.GetByNameCaseInsensitive(foreignKeyName, tableName)
	if !ok {
		return fkc, false
	}

	removed := fkc.clone()
	removed.remove(idOf(fk))
	return removed, true
}

// RemoveTables returns a copy of this collection without the foreign keys associated with the given tables, if
// permitted. If none of the given tables declare or are referenced by any foreign keys, this collection is returned
// unchanged. The operation assumes that ALL tables to be removed are in a single call, as splitting tables into
// different calls may result in unintended errors.
func (fkc *ForeignKeyCollection) RemoveTables(ctx context.Context, tables ...TableName) (*ForeignKeyCollection, error) {
	if len(tables) == 0 || fkc.count == 0 {
		return fkc, nil
	}

	outgoing := NewTableNameSet(tables)
	idx := fkc.getIndexes()
	var toRemove []foreignKeyID
	var seenTables map[TableName]struct{}
	if len(tables) > 1 {
		seenTables = make(map[TableName]struct{}, len(tables))
	}

	for _, table := range tables {
		folded := table.FoldCase()
		if seenTables != nil {
			if _, ok := seenTables[folded]; ok {
				continue
			}
			seenTables[folded] = struct{}{}
		}

		for id := range idx.referencedBy[folded] {
			fk, _ := fkc.get(id)
			if outgoing.Contains(fk.ReferencedTableName) && !outgoing.Contains(fk.TableName) {
				return nil, fmt.Errorf("unable to remove `%s` since it is referenced from table `%s`", fk.ReferencedTableName, fk.TableName)
			}
		}

		for name, fk := range fkc.foreignKeys[folded] {
			if outgoing.Contains(fk.TableName) {
				toRemove = append(toRemove, foreignKeyID{table: folded, name: name})
			}
		}
	}

	if len(toRemove) == 0 {
		return fkc, nil
	}

	removed := fkc.clone()
	for _, id := range toRemove {
		removed.remove(id)
	}

	return removed, nil
}

// RemoveAndUnresolveTables returns a copy of this collection without the foreign keys associated with the given tables.
// If a parent is dropped without its child, then the foreign key goes to an unresolved state. If none of the given
// tables require removing or unresolving any foreign keys, this collection is returned unchanged. The operation assumes
// that ALL tables to be removed are in a single call, as splitting tables into different calls may result in
// unintended errors.
func (fkc *ForeignKeyCollection) RemoveAndUnresolveTables(ctx context.Context, root RootValue, tables ...TableName) (*ForeignKeyCollection, error) {
	if len(tables) == 0 || fkc.count == 0 {
		return fkc, nil
	}

	outgoing := NewTableNameSet(tables)
	idx := fkc.getIndexes()
	var toRemove []foreignKeyID
	var toUnresolve []foreignKeyID
	var seenTables map[TableName]struct{}
	if len(tables) > 1 {
		seenTables = make(map[TableName]struct{}, len(tables))
	}

	for _, table := range tables {
		folded := table.FoldCase()
		if seenTables != nil {
			if _, ok := seenTables[folded]; ok {
				continue
			}
			seenTables[folded] = struct{}{}
		}

		for id := range idx.referencedBy[folded] {
			fk, _ := fkc.get(id)
			if outgoing.Contains(fk.ReferencedTableName) && !outgoing.Contains(fk.TableName) && fk.IsResolved() {
				toUnresolve = append(toUnresolve, id)
			}
		}

		for name, fk := range fkc.foreignKeys[folded] {
			if outgoing.Contains(fk.TableName) {
				toRemove = append(toRemove, foreignKeyID{table: folded, name: name})
			}
		}
	}

	if len(toRemove) == 0 && len(toUnresolve) == 0 {
		return fkc, nil
	}

	removed := fkc.clone()
	for _, id := range toUnresolve {
		fk, _ := removed.get(id)
		fk, err := unresolveForeignKey(ctx, root, fk)
		if err != nil {
			return nil, err
		}

		removed.put(id, fk)
	}

	for _, id := range toRemove {
		removed.remove(id)
	}

	return removed, nil
}

func unresolveForeignKey(ctx context.Context, root RootValue, fk ForeignKey) (ForeignKey, error) {
	fk.UnresolvedFKDetails.TableColumns = make([]string, len(fk.TableColumns))
	fk.UnresolvedFKDetails.ReferencedTableColumns = make([]string, len(fk.ReferencedTableColumns))

	tbl, ok, err := root.GetTable(ctx, fk.TableName)
	if err != nil {
		return ForeignKey{}, err
	}

	if !ok {
		return ForeignKey{}, fmt.Errorf("table `%s` declares the resolved foreign key `%s` but the table cannot be found",
			fk.TableName, fk.Name)
	}

	sch, err := tbl.GetSchema(ctx)
	if err != nil {
		return ForeignKey{}, err
	}

	for i, tag := range fk.TableColumns {
		col, ok := sch.GetAllCols().GetByTag(tag)
		if !ok {
			return ForeignKey{}, fmt.Errorf("table `%s` uses tag `%d` in foreign key `%s` but no matching column was found",
				fk.TableName, tag, fk.Name)
		}

		fk.UnresolvedFKDetails.TableColumns[i] = col.Name
	}

	refTbl, ok, err := root.GetTable(ctx, fk.ReferencedTableName)
	if err != nil {
		return ForeignKey{}, err
	}

	if !ok {
		return ForeignKey{}, fmt.Errorf("table `%s` is referenced by the resolved foreign key `%s` but cannot be found",
			fk.ReferencedTableName, fk.Name)
	}

	refSch, err := refTbl.GetSchema(ctx)
	if err != nil {
		return ForeignKey{}, err
	}

	for i, tag := range fk.ReferencedTableColumns {
		col, ok := refSch.GetAllCols().GetByTag(tag)
		if !ok {
			return ForeignKey{}, fmt.Errorf("table `%s` uses tag `%d` in foreign key `%s` but no matching column was found",
				fk.ReferencedTableName, tag, fk.Name)
		}

		fk.UnresolvedFKDetails.ReferencedTableColumns[i] = col.Name
	}

	fk.TableColumns = nil
	fk.ReferencedTableColumns = nil
	fk.TableIndex = ""
	fk.ReferencedTableIndex = ""

	return fk, nil
}

// Tables returns the set of all tables that either declare a foreign key or are referenced by a foreign key.
func (fkc *ForeignKeyCollection) Tables() map[TableName]struct{} {
	tables := make(map[TableName]struct{})
	for _, fk := range fkc.unsortedKeys() {
		tables[fk.TableName] = struct{}{}
		tables[fk.ReferencedTableName] = struct{}{}
	}
	return tables
}

// String returns the SQL reference option in uppercase.
func (refOp ForeignKeyReferentialAction) String() string {
	switch refOp {
	case ForeignKeyReferentialAction_DefaultAction:
		return "NONE SPECIFIED"
	case ForeignKeyReferentialAction_Cascade:
		return "CASCADE"
	case ForeignKeyReferentialAction_NoAction:
		return "NO ACTION"
	case ForeignKeyReferentialAction_Restrict:
		return "RESTRICT"
	case ForeignKeyReferentialAction_SetNull:
		return "SET NULL"
	case ForeignKeyReferentialAction_SetDefault:
		return "SET DEFAULT"
	default:
		return "INVALID"
	}
}

// ReducedString returns the SQL reference option in uppercase. All reference options are functionally equivalent to
// either RESTRICT, CASCADE, or SET NULL, therefore only one those three options are returned.
func (refOp ForeignKeyReferentialAction) ReducedString() string {
	switch refOp {
	case ForeignKeyReferentialAction_DefaultAction, ForeignKeyReferentialAction_NoAction, ForeignKeyReferentialAction_Restrict:
		return "RESTRICT"
	case ForeignKeyReferentialAction_Cascade:
		return "CASCADE"
	case ForeignKeyReferentialAction_SetNull:
		return "SET NULL"
	case ForeignKeyReferentialAction_SetDefault:
		return "SET DEFAULT"
	default:
		return "INVALID"
	}
}

// ColumnHasFkRelationship returns a foreign key that uses this tag.
func (fkc *ForeignKeyCollection) ColumnHasFkRelationship(tag uint64) (ForeignKey, bool) {
	if fkc.count == 0 {
		return ForeignKey{}, false
	}

	id, ok := fkc.getIndexes().byColumnTag[tag]
	if !ok {
		return ForeignKey{}, false
	}

	return fkc.get(id)
}

// ReplaceColumnTags returns a copy of this collection with foreign key column
// tags on |tableName| replaced according to |mapping| (old tag to new tag),
// and reports whether any key changed.
//
// Foreign keys store column tags for both the child table and the referenced
// parent table, so both sides must be updated (including self-referential keys)
// to prevent commit-time schema validation failures.
//
// Unresolved foreign keys are skipped because they lack resolved column tags.
func (fkc *ForeignKeyCollection) ReplaceColumnTags(tableName TableName, mapping map[uint64]uint64) (*ForeignKeyCollection, bool) {
	if len(mapping) == 0 {
		return fkc, false
	}

	target := tableName.FoldCase()
	declared, referenced := fkc.KeysForTable(tableName)
	seen := make(map[foreignKeyID]struct{}, len(declared)+len(referenced))
	var cloned *ForeignKeyCollection

	for _, fk := range slices.Concat(declared, referenced) {
		if !fk.IsResolved() {
			continue
		}
		id := idOf(fk)
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}

		updated := fk
		var changed bool
		if fk.TableName.FoldCase() == target {
			replaced := schema.ReplaceTags(fk.TableColumns, mapping)
			if !slices.Equal(replaced, fk.TableColumns) {
				updated.TableColumns = replaced
				changed = true
			}
		}
		if fk.ReferencedTableName.FoldCase() == target {
			replaced := schema.ReplaceTags(fk.ReferencedTableColumns, mapping)
			if !slices.Equal(replaced, fk.ReferencedTableColumns) {
				updated.ReferencedTableColumns = replaced
				changed = true
			}
		}
		if !changed {
			continue
		}
		if cloned == nil {
			cloned = fkc.clone()
		}
		cloned.put(id, updated)
	}

	if cloned == nil {
		return fkc, false
	}
	return cloned, true
}
