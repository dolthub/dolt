// Copyright 2019 Dolthub, Inc.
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

package diff

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/utils/set"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly/tree"
)

type TableDiffType int

const (
	AddedTable TableDiffType = iota
	ModifiedTable
	RenamedTable
	RemovedTable
)

// Filter type constants for diff filtering.
// These correspond to the string values used in the --filter flag and
// are stored in TableDeltaSummary.DiffType field.
const (
	DiffTypeAdded    = "added"
	DiffTypeModified = "modified"
	DiffTypeRenamed  = "renamed"
	DiffTypeDropped  = "dropped"
	DiffTypeAll      = "all"
)

const DBPrefix = "__DATABASE__"

type TableInfo struct {
	Name       string
	Sch        schema.Schema
	CreateStmt string
}

// TableDelta represents the change of a single table between two roots.
// FromFKs and ToFKs contain Foreign Keys that constrain columns in this table,
// they do not contain Foreign Keys that reference this table.
type TableDelta struct {
	FromName         doltdb.TableName
	ToName           doltdb.TableName
	FromTable        *doltdb.Table
	ToTable          *doltdb.Table
	FromRootObject   doltdb.RootObject
	ToRootObject     doltdb.RootObject
	FromSch          schema.Schema
	ToSch            schema.Schema
	FromFks          []doltdb.ForeignKey
	ToFks            []doltdb.ForeignKey
	ToFksParentSch   map[doltdb.TableName]schema.Schema
	FromFksParentSch map[doltdb.TableName]schema.Schema
}

type TableDeltaSummary struct {
	DiffType      string
	DataChange    bool
	SchemaChange  bool
	TableName     doltdb.TableName
	FromTableName doltdb.TableName
	ToTableName   doltdb.TableName
	AlterStmts    []string
	// Unmatched reports rows that could not be paired across a primary key
	// change.
	Unmatched UnmatchedFlags
	// PrimaryKeyErr holds an [ErrPrimaryKeySetChanged] error when rows could
	// not be aligned across a primary key change; DataChange is then true.
	PrimaryKeyErr error
}

// IsAdd returns true if the table was added between the fromRoot and toRoot.
func (tds TableDeltaSummary) IsAdd() bool {
	return tds.FromTableName.Name == "" && tds.ToTableName.Name != ""
}

// IsDrop returns true if the table was dropped between the fromRoot and toRoot.
func (tds TableDeltaSummary) IsDrop() bool {
	return tds.FromTableName.Name != "" && tds.ToTableName.Name == ""
}

// IsRename return true if the table was renamed between the fromRoot and toRoot.
func (tds TableDeltaSummary) IsRename() bool {
	if tds.IsAdd() || tds.IsDrop() {
		return false
	}
	return tds.FromTableName != tds.ToTableName
}

// ChangeTypeToDiffType converts a row-level ChangeType to a table-level DiffType string.
// This allows row-level filtering to use the same DiffType infrastructure as table-level filtering.
func ChangeTypeToDiffType(ct ChangeType) string {
	switch ct {
	case Added:
		return DiffTypeAdded
	case Removed:
		return DiffTypeDropped
	case ModifiedOld, ModifiedNew:
		// Both ModifiedOld and ModifiedNew represent the same logical change: modified
		return DiffTypeModified
	default:
		return ""
	}
}

// GetStagedUnstagedTableDeltas represents staged and unstaged changes as TableDelta slices.
func GetStagedUnstagedTableDeltas(ctx context.Context, roots doltdb.Roots) (staged, unstaged []TableDelta, err error) {
	staged, err = GetTableDeltas(ctx, roots.Head, roots.Staged)
	if err != nil {
		return nil, nil, err
	}

	unstaged, err = GetTableDeltas(ctx, roots.Staged, roots.Working)
	if err != nil {
		return nil, nil, err
	}

	return staged, unstaged, nil
}

// GetTableDeltas returns a slice of TableDelta objects for each table that changed between fromRoot and toRoot.
// It matches tables across roots by finding Schemas with Column tags in common.
func GetTableDeltas(ctx context.Context, fromRoot, toRoot doltdb.RootValue) (deltas []TableDelta, err error) {
	fromHash, err := fromRoot.HashOf()
	if err != nil {
		return nil, err
	}

	toHash, err := toRoot.HashOf()
	if err != nil {
		return nil, err
	}

	if fromHash == toHash {
		return nil, nil
	}

	fromFkcHash, err := fromRoot.GetForeignKeyCollectionHash(ctx)
	if err != nil {
		return nil, err
	}

	toFkcHash, err := toRoot.GetForeignKeyCollectionHash(ctx)
	if err != nil {
		return nil, err
	}

	var fromFkc, toFkc *doltdb.ForeignKeyCollection
	if !fromFkcHash.IsEmpty() {
		fromFkc, err = fromRoot.GetForeignKeyCollection(ctx)
		if err != nil {
			return nil, err
		}
	}

	if toFkcHash == fromFkcHash {
		toFkc = fromFkc
	} else if !toFkcHash.IsEmpty() {
		toFkc, err = toRoot.GetForeignKeyCollection(ctx)
		if err != nil {
			return nil, err
		}
	}

	fromDeltas := make([]TableDelta, 0)
	toDeltas := make([]TableDelta, 0)
	seenFrom := make(map[doltdb.TableName]struct{})
	seenTo := make(map[doltdb.TableName]struct{})
	changedTables := make([]doltdb.TableName, 0)

	appendFromTable := func(name doltdb.TableName, tbl *doltdb.Table) error {
		if _, ok := seenFrom[name]; ok {
			return nil
		}

		sch, err := tbl.GetSchema(ctx)
		if err != nil {
			return err
		}

		var fks []doltdb.ForeignKey
		if fromFkc != nil {
			fks, _ = fromFkc.KeysForTable(name)
		}

		parentSchs, err := getFkParentSchs(ctx, fromRoot, fks...)
		if err != nil {
			return err
		}

		seenFrom[name] = struct{}{}
		fromDeltas = append(fromDeltas, TableDelta{
			FromName:         name,
			FromTable:        tbl,
			FromSch:          sch,
			FromFks:          fks,
			FromFksParentSch: parentSchs,
		})
		return nil
	}

	appendToTable := func(name doltdb.TableName, tbl *doltdb.Table) error {
		if _, ok := seenTo[name]; ok {
			return nil
		}

		sch, err := tbl.GetSchema(ctx)
		if err != nil {
			return err
		}

		var fks []doltdb.ForeignKey
		if toFkc != nil {
			fks, _ = toFkc.KeysForTable(name)
		}

		parentSchs, err := getFkParentSchs(ctx, toRoot, fks...)
		if err != nil {
			return err
		}

		seenTo[name] = struct{}{}
		toDeltas = append(toDeltas, TableDelta{
			ToName:         name,
			ToTable:        tbl,
			ToSch:          sch,
			ToFks:          fks,
			ToFksParentSch: parentSchs,
		})
		return nil
	}

	for d, err := range DiffTableAddresses(ctx, fromRoot, toRoot) {
		if err != nil {
			return nil, err
		}

		changedTables = append(changedTables, d.Name)

		if d.Type != tree.AddedDiff {
			tbl, ok, err := doltdb.GetTable(ctx, fromRoot, d.From)
			if err != nil {
				return nil, err
			}

			if !ok {
				return nil, fmt.Errorf("table %s at address %s not found in source root", d.Name, d.From)
			}

			if err := appendFromTable(d.Name, tbl); err != nil {
				return nil, err
			}
		}

		if d.Type != tree.RemovedDiff {
			tbl, ok, err := doltdb.GetTable(ctx, toRoot, d.To)
			if err != nil {
				return nil, err
			}

			if !ok {
				return nil, fmt.Errorf("table %s at address %s not found in target root", d.Name, d.To)
			}

			if err := appendToTable(d.Name, tbl); err != nil {
				return nil, err
			}
		}
	}

	// Include tables whose address did not change, but whose foreign keys or referenced
	// parent schemas may have changed (so TableDelta.HasFKChanges can return true).
	if fromFkc != nil || toFkc != nil {
		fkCandidates := make(map[doltdb.TableName]struct{})

		if fromFkcHash != toFkcHash {
			checked := make(map[doltdb.TableName]struct{})
			collectFKDiffTables := func(fkc *doltdb.ForeignKeyCollection) {
				if fkc == nil {
					return
				}

				for _, fk := range fkc.AllKeys() {
					folded := fk.TableName.FoldCase()
					if _, ok := checked[folded]; ok {
						continue
					}

					checked[folded] = struct{}{}
					var fromDeclared, toDeclared []doltdb.ForeignKey
					if fromFkc != nil {
						fromDeclared, _ = fromFkc.KeysForTable(fk.TableName)
					}

					if toFkc != nil {
						toDeclared, _ = toFkc.KeysForTable(fk.TableName)
					}

					if !foreignKeySlicesDeepEqual(fromDeclared, toDeclared) {
						fkCandidates[fk.TableName] = struct{}{}
					}
				}
			}

			collectFKDiffTables(fromFkc)
			collectFKDiffTables(toFkc)
		}

		for _, changed := range changedTables {
			if fromFkc != nil {
				_, refBy := fromFkc.KeysForTable(changed)
				for _, fk := range refBy {
					fkCandidates[fk.TableName] = struct{}{}
				}
			}

			if toFkc != nil && toFkc != fromFkc {
				_, refBy := toFkc.KeysForTable(changed)
				for _, fk := range refBy {
					fkCandidates[fk.TableName] = struct{}{}
				}
			}
		}

		for cand := range fkCandidates {
			fromTbl, resolvedFrom, ok, err := doltdb.GetTableInsensitive(ctx, fromRoot, cand)
			if err != nil {
				return nil, err
			}

			if ok {
				name := doltdb.TableName{Name: resolvedFrom, Schema: cand.Schema}
				if err := appendFromTable(name, fromTbl); err != nil {
					return nil, err
				}
			}

			toTbl, resolvedTo, ok, err := doltdb.GetTableInsensitive(ctx, toRoot, cand)
			if err != nil {
				return nil, err
			}

			if ok {
				name := doltdb.TableName{Name: resolvedTo, Schema: cand.Schema}
				if err := appendToTable(name, toTbl); err != nil {
					return nil, err
				}
			}
		}
	}

	err = fromRoot.IterRootObjects(ctx, func(name doltdb.TableName, tbl doltdb.RootObject) (stop bool, err error) {
		fromDeltas = append(fromDeltas, TableDelta{
			FromName:       name,
			FromRootObject: tbl,
			FromSch:        schema.EmptySchema,
		})
		return
	})
	if err != nil {
		return nil, err
	}

	err = toRoot.IterRootObjects(ctx, func(name doltdb.TableName, tbl doltdb.RootObject) (stop bool, err error) {
		toDeltas = append(toDeltas, TableDelta{
			ToName:       name,
			ToRootObject: tbl,
			ToSch:        schema.EmptySchema,
		})
		return
	})
	if err != nil {
		return nil, err
	}

	deltas = matchTableDeltas(fromDeltas, toDeltas)
	deltas, err = filterUnmodifiedTableDeltas(deltas)
	if err != nil {
		return nil, err
	}

	fromColl, err := fromRoot.GetCollation(ctx)
	if err != nil {
		return nil, err
	}
	toColl, err := toRoot.GetCollation(ctx)
	if err != nil {
		return nil, err
	}
	if fromColl != toColl {
		sqlCtx, ok := ctx.(*sql.Context)
		if ok {
			dbName := DBPrefix + sqlCtx.GetCurrentDatabase()
			deltas = append(deltas, TableDelta{
				FromName: doltdb.TableName{Name: dbName},
				ToName:   doltdb.TableName{Name: dbName},
			})
		}
	}

	// Make sure we always return the same order of deltas
	sort.Slice(deltas, func(i, j int) bool {
		if deltas[i].FromName == deltas[j].FromName {
			return deltas[i].ToName.Less(deltas[j].ToName)
		}
		return deltas[i].FromName.Less(deltas[j].FromName)
	})

	return deltas, nil
}

func foreignKeySlicesDeepEqual(a, b []doltdb.ForeignKey) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range a {
		if !a[i].DeepEquals(b[i]) {
			return false
		}
	}

	return true
}

func getFkParentSchs(ctx context.Context, root doltdb.RootValue, fks ...doltdb.ForeignKey) (map[doltdb.TableName]schema.Schema, error) {
	schs := make(map[doltdb.TableName]schema.Schema)
	for _, toFk := range fks {
		toRefTable, _, ok, err := doltdb.GetTableInsensitive(ctx, root, toFk.ReferencedTableName)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue // as the schemas are for display-only, we can skip on any missing parents (they were deleted, etc.)
		}
		toRefSch, err := toRefTable.GetSchema(ctx)
		if err != nil {
			return nil, err
		}
		schs[toFk.ReferencedTableName] = toRefSch
	}
	return schs, nil
}

func filterUnmodifiedTableDeltas(deltas []TableDelta) ([]TableDelta, error) {
	var filtered []TableDelta
	for _, d := range deltas {
		if d.IsAdd() || d.IsDrop() {
			// Table was added or dropped
			filtered = append(filtered, d)
			continue
		}

		hasChanges, err := d.HasChanges()
		if err != nil {
			return nil, err
		}

		if hasChanges {
			// Take only modified tables
			filtered = append(filtered, d)
		}
	}

	return filtered, nil
}

func matchTableDeltas(fromDeltas, toDeltas []TableDelta) (deltas []TableDelta) {
	var matchedNames []doltdb.TableName
	from := make(map[doltdb.TableName]TableDelta, len(fromDeltas))
	for _, f := range fromDeltas {
		from[f.FromName] = f
	}

	to := make(map[doltdb.TableName]TableDelta, len(toDeltas))
	for _, t := range toDeltas {
		to[t.ToName] = t
		if _, ok := from[t.ToName]; ok {
			matchedNames = append(matchedNames, t.ToName)
		}
	}

	match := func(t, f TableDelta) TableDelta {
		return TableDelta{
			FromName:         f.FromName,
			ToName:           t.ToName,
			FromTable:        f.FromTable,
			ToTable:          t.ToTable,
			FromRootObject:   f.FromRootObject,
			ToRootObject:     t.ToRootObject,
			FromSch:          f.FromSch,
			ToSch:            t.ToSch,
			FromFks:          f.FromFks,
			ToFks:            t.ToFks,
			FromFksParentSch: f.FromFksParentSch,
			ToFksParentSch:   t.ToFksParentSch,
		}
	}

	deltas = make([]TableDelta, 0)

	for _, name := range matchedNames {
		t := to[name]
		f := from[name]
		matched := match(t, f)
		deltas = append(deltas, matched)
		delete(from, f.FromName)
		delete(to, t.ToName)
	}

	for _, f := range from {
		for _, t := range to {
			// check for overlapping schemas to try and match tables when names don't match
			if schemasOverlap(f.FromSch, t.ToSch) {
				matched := match(t, f)
				deltas = append(deltas, matched)
				delete(from, f.FromName)
				delete(to, t.ToName)
			}
		}
	}

	// append unmatched TableDeltas
	for _, f := range from {
		deltas = append(deltas, f)
	}
	for _, t := range to {
		deltas = append(deltas, t)
	}

	return deltas
}

func schemasOverlap(from, to schema.Schema) bool {
	fromCols := from.GetAllCols()
	toCols := to.GetAllCols()
	fromColSet := set.NewUint64Set(fromCols.Tags)
	toColSet := set.NewUint64Set(toCols.Tags)

	// TAGS: We use tags here, but only over a single table
	overlappingTags := fromColSet.Intersection(toColSet)
	numOverlaps := overlappingTags.Size()
	for _, tag := range overlappingTags.AsSlice() {
		fromCol, _ := fromCols.GetByTag(tag)
		toCol, _ := toCols.GetByTag(tag)
		if fromCol.Name != toCol.Name {
			numOverlaps--
		}
	}
	return numOverlaps > 0
}

// IsAdd returns true if the table was added between the fromRoot and toRoot.
func (td TableDelta) IsAdd() bool {
	return (td.FromTable == nil && td.ToTable != nil) || (td.FromRootObject == nil && td.ToRootObject != nil)
}

// IsDrop returns true if the table was dropped between the fromRoot and toRoot.
func (td TableDelta) IsDrop() bool {
	return (td.FromTable != nil && td.ToTable == nil) || (td.FromRootObject != nil && td.ToRootObject == nil)
}

// IsRename return true if the table was renamed between the fromRoot and toRoot.
func (td TableDelta) IsRename() bool {
	if td.IsAdd() || td.IsDrop() {
		return false
	}
	return td.FromName != td.ToName
}

// HasHashChanged returns true if the hash of the table content has changed between
// the fromRoot and toRoot.
func (td TableDelta) HasHashChanged() (bool, error) {
	if td.IsAdd() || td.IsDrop() {
		return true, nil
	}

	var toHash hash.Hash
	var fromHash hash.Hash
	var err error

	if td.FromTable != nil || td.ToTable != nil {
		toHash, err = td.ToTable.HashOf()
		if err != nil {
			return false, err
		}
		fromHash, err = td.FromTable.HashOf()
		if err != nil {
			return false, err
		}
	} else {
		ctx := context.Background()
		toHash, err = td.ToRootObject.HashOf(ctx)
		if err != nil {
			return false, err
		}
		fromHash, err = td.FromRootObject.HashOf(ctx)
		if err != nil {
			return false, err
		}
	}
	return !toHash.Equal(fromHash), nil
}

// HasSchemaChanged returns true if the table schema has changed between the
// fromRoot and toRoot.
func (td TableDelta) HasSchemaChanged(ctx context.Context) (bool, error) {
	if td.FromRootObject != nil || td.ToRootObject != nil {
		return false, nil
	}
	// Database collation change is a schema change
	if td.FromTable == nil && td.ToTable == nil {
		return true, nil
	}

	if td.IsAdd() || td.IsDrop() {
		return true, nil
	}

	if td.HasFKChanges() {
		return true, nil
	}

	aiChanged, err := td.hasAutoIncrementChanged(ctx)
	if err != nil {
		return false, err
	}
	if aiChanged {
		return true, nil
	}

	fromSchemaHash, err := td.FromTable.GetSchemaHash(ctx)
	if err != nil {
		return false, err
	}

	toSchemaHash, err := td.ToTable.GetSchemaHash(ctx)
	if err != nil {
		return false, err
	}

	return !fromSchemaHash.Equal(toSchemaHash), nil
}

func (td TableDelta) hasAutoIncrementChanged(ctx context.Context) (bool, error) {
	fromAutoInc, err := td.FromTable.GetAutoIncrementValue(ctx)
	if err != nil {
		return false, err
	}
	toAutoInc, err := td.ToTable.GetAutoIncrementValue(ctx)
	if err != nil {
		return false, err
	}
	return fromAutoInc != toAutoInc, nil
}

func (td TableDelta) HasChangesIgnoringColumnTags(ctx context.Context) (bool, error) {
	if td.FromTable == nil && td.ToTable == nil && td.FromRootObject == nil && td.ToRootObject == nil {
		return true, nil
	}
	if td.IsAdd() || td.IsDrop() {
		return true, nil
	}
	if td.IsRename() {
		return true, nil
	}
	if td.HasFKChanges() {
		return true, nil
	}

	// There are specific checks that we make for regular tables
	if td.FromTable != nil || td.ToTable != nil {
		// Any change to the table data counts as a change
		fromRowDataHash, err := td.FromTable.GetRowDataHash(ctx)
		if err != nil {
			return false, err
		}
		toRowDataHash, err := td.ToTable.GetRowDataHash(ctx)
		if err != nil {
			return false, err
		}
		if !fromRowDataHash.Equal(toRowDataHash) {
			return true, nil
		}

		aiChanged, err := td.hasAutoIncrementChanged(ctx)
		if err != nil {
			return false, err
		}
		if aiChanged {
			return true, nil
		}

		// If neither data nor schema hashes have changed, the table is the same
		fromSchemaHash, err := td.FromTable.GetSchemaHash(ctx)
		if err != nil {
			return false, err
		}
		toSchemaHash, err := td.ToTable.GetSchemaHash(ctx)
		if err != nil {
			return false, err
		}
		if fromSchemaHash.Equal(toSchemaHash) {
			return false, nil
		}
	} else {
		// If we're not dealing with regular tables, then we must be dealing with root objects.
		// In that case, it's a straight-forward check to see if the hashes changed.
		if ok, err := td.HasHashChanged(); err != nil || ok {
			return ok, err
		}
	}

	// The schema hash has changed but the data has remained the same. We must inspect the schema to determine
	// whether the change is observable or if only column tags have changed.
	fromSchema, toSchema, err := td.GetSchemas(ctx)
	if err != nil {
		return false, err
	}

	// SchemasAreEqual correctly accounts for tags
	return !schema.SchemasAreEqual(fromSchema, toSchema), nil
}

// HasDataChanged reports whether row data differs between the two sides of
// |td|, pairing rows via [RekeyPrimaryIndexes] when primary keys differ.
func (td TableDelta) HasDataChanged(ctx context.Context) (bool, error) {
	changed, _, _, err := td.dataChange(ctx)
	return changed, err
}

func (td TableDelta) dataChange(ctx context.Context) (changed bool, unmatched UnmatchedFlags, pkErr error, err error) {
	// Database collation change is not a data change
	if td.FromTable == nil && td.ToTable == nil && td.FromRootObject == nil && td.ToRootObject == nil {
		return false, UnmatchedNone, nil, nil
	}

	if td.FromRootObject != nil || td.ToRootObject != nil {
		changed, err = td.HasHashChanged()
		return changed, UnmatchedNone, nil, err
	}

	if td.IsAdd() {
		isEmpty, err := isTableDataEmpty(ctx, td.ToTable)
		if err != nil {
			return false, UnmatchedNone, nil, err
		}
		return !isEmpty, UnmatchedNone, nil, nil
	}
	if td.IsDrop() {
		isEmpty, err := isTableDataEmpty(ctx, td.FromTable)
		if err != nil {
			return false, UnmatchedNone, nil, err
		}
		return !isEmpty, UnmatchedNone, nil, nil
	}

	if schema.ComparePrimaryKeys(td.FromSch, td.ToSch) != schema.PrimaryKeysDiffer {
		fromRowDataHash, err := td.FromTable.GetRowDataHash(ctx)
		if err != nil {
			return false, UnmatchedNone, nil, err
		}
		toRowDataHash, err := td.ToTable.GetRowDataHash(ctx)
		if err != nil {
			return false, UnmatchedNone, nil, err
		}
		return !fromRowDataHash.Equal(toRowDataHash), UnmatchedNone, nil, nil
	}

	fromRows, toRows, err := td.GetRowData(ctx)
	if err != nil {
		return false, UnmatchedNone, nil, err
	}
	rekeyed, err := RekeyPrimaryIndexes(ctx, fromRows, toRows, td.FromSch, td.ToSch)
	if errors.Is(err, ErrPrimaryKeySetChanged) {
		return true, UnmatchedNone, err, nil
	}
	if err != nil {
		return false, UnmatchedNone, nil, err
	}
	changed, err = rekeyed.hasDataChanged()
	return changed, rekeyed.Unmatched, nil, err
}

func (td TableDelta) HasPrimaryKeySetChanged() bool {
	return schema.ComparePrimaryKeys(td.FromSch, td.ToSch) != schema.PrimaryKeysSameTags
}

func (td TableDelta) HasChanges() (bool, error) {
	hashChanged, err := td.HasHashChanged()
	if err != nil {
		return false, err
	}

	return td.HasFKChanges() || td.IsRename() || td.HasPrimaryKeySetChanged() || hashChanged, nil
}

// CurName returns the most recent name of the table.
func (td TableDelta) CurName() string {
	if td.ToName.Name != "" {
		return td.ToName.String()
	}
	return td.FromName.String()
}

func (td TableDelta) HasFKChanges() bool {
	if len(td.FromFks) != len(td.ToFks) {
		return true
	}

	if td.FromFks == nil && td.ToFks == nil {
		return false
	}
	if td.FromFksParentSch == nil && td.ToFksParentSch == nil {
		return false
	}

	sort.Slice(td.FromFks, func(i, j int) bool {
		return td.FromFks[i].Name < td.FromFks[j].Name
	})
	sort.Slice(td.ToFks, func(i, j int) bool {
		return td.ToFks[i].Name < td.ToFks[j].Name
	})

	fromSchemaMap := td.FromFksParentSch
	fromSchemaMap[td.FromName] = td.FromSch
	toSchemaMap := td.ToFksParentSch
	toSchemaMap[td.ToName] = td.ToSch

	for i := range td.FromFks {
		if !td.FromFks[i].Equals(td.ToFks[i], fromSchemaMap, toSchemaMap) {
			return true
		}
	}

	return false
}

// GetSchemas returns the table's schema at the fromRoot and toRoot, or schema.Empty if the table did not exist.
func (td TableDelta) GetSchemas(ctx context.Context) (from, to schema.Schema, err error) {
	if td.FromSch == nil {
		td.FromSch = schema.EmptySchema
	}
	if td.ToSch == nil {
		td.ToSch = schema.EmptySchema
	}
	return td.FromSch, td.ToSch, nil
}

func (td TableDelta) IsKeyless(ctx context.Context) (bool, error) {
	f, t, err := td.GetSchemas(ctx)
	if err != nil {
		return false, err
	}

	// nil table is neither keyless nor keyed
	from, to := schema.IsKeyless(f), schema.IsKeyless(t)
	if td.FromTable == nil {
		return to, nil
	} else if td.ToTable == nil {
		return from, nil
	} else {
		if from && to {
			return true, nil
		} else if !from && !to {
			return false, nil
		} else {
			return false, fmt.Errorf("mismatched keyless and keyed schemas for table %s", td.CurName())
		}
	}
}

// isTableDataEmpty return true if the table does not contain any data
func isTableDataEmpty(ctx context.Context, table *doltdb.Table) (bool, error) {
	rowData, err := table.GetRowData(ctx)
	if err != nil {
		return false, err
	}

	return rowData.Empty()
}

// GetSummary returns a summary of the table delta.
func (td TableDelta) GetSummary(ctx context.Context) (*TableDeltaSummary, error) {
	dataChange, unmatched, pkErr, err := td.dataChange(ctx)
	if err != nil {
		return nil, err
	}

	// Dropping a table is always a schema change, and also a data change if the table contained data
	if td.IsDrop() {
		return &TableDeltaSummary{
			TableName:     td.FromName,
			FromTableName: td.FromName,
			DataChange:    dataChange,
			SchemaChange:  true,
			DiffType:      DiffTypeDropped,
		}, nil
	}

	// Creating a table is always a schema change, and also a data change if data was inserted
	if td.IsAdd() {
		return &TableDeltaSummary{
			TableName:    td.ToName,
			ToTableName:  td.ToName,
			DataChange:   dataChange,
			SchemaChange: true,
			DiffType:     DiffTypeAdded,
		}, nil
	}

	// Renaming a table is always a schema change, and also a data change if the table data differs
	if td.IsRename() {
		return &TableDeltaSummary{
			TableName:     td.ToName,
			FromTableName: td.FromName,
			ToTableName:   td.ToName,
			DataChange:    dataChange,
			SchemaChange:  true,
			DiffType:      DiffTypeRenamed,
			Unmatched:     unmatched,
			PrimaryKeyErr: pkErr,
		}, nil
	}

	schemaChange, err := td.HasSchemaChanged(ctx)
	if err != nil {
		return nil, err
	}

	return &TableDeltaSummary{
		TableName:     td.FromName,
		FromTableName: td.FromName,
		ToTableName:   td.ToName,
		DataChange:    dataChange,
		SchemaChange:  schemaChange,
		DiffType:      DiffTypeModified,
		Unmatched:     unmatched,
		PrimaryKeyErr: pkErr,
	}, nil
}

// GetRowData returns the table's row data at the fromRoot and toRoot, or an empty map if the table did not exist.
func (td TableDelta) GetRowData(ctx context.Context) (from, to durable.Index, err error) {
	if td.FromRootObject != nil || td.ToRootObject != nil {
		// TODO: determine if this should error
		return nil, nil, nil
	}

	if td.FromTable == nil && td.ToTable == nil {
		return nil, nil, fmt.Errorf("both from and to tables are missing from table delta")
	}

	if td.FromTable != nil {
		from, err = td.FromTable.GetRowData(ctx)
		if err != nil {
			return nil, nil, err
		}
	}

	if td.ToTable != nil {
		to, err = td.ToTable.GetRowData(ctx)
		if err != nil {
			return nil, nil, err
		}
	}

	return from, to, nil
}

// GetUniqueSchemaNamesFromTableNames returns a list of unique schema names from a list of table names
func GetUniqueSchemaNamesFromTableDeltas(deltas []TableDelta) []string {
	schemaMap := make(map[string]struct{})
	var schemas []string

	for _, td := range deltas {
		if _, exists := schemaMap[td.ToName.Schema]; !exists {
			schemaMap[td.ToName.Schema] = struct{}{}
			schemas = append(schemas, td.ToName.Schema)
		}
	}

	return schemas
}

// WorkingSetContainsOnlyIgnoredTables returns true if all changes in working set are ignored tables.
// Otherwise, if there are any non-ignored changes, returns false.
// Note that only unstaged tables are subject to dolt_ignore (this is consistent with what git does.)
func WorkingSetContainsOnlyIgnoredTables(ctx context.Context, roots doltdb.Roots) (bool, error) {
	staged, unstaged, err := GetStagedUnstagedTableDeltas(ctx, roots)
	if err != nil {
		return false, err
	}

	if len(staged) > 0 {
		return false, nil
	}

	schemas := GetUniqueSchemaNamesFromTableDeltas(unstaged)
	ignorePatternMap, err := doltdb.GetIgnoredTablePatterns(ctx, roots, schemas)
	if err != nil {
		return false, err
	}

	for _, tableDelta := range unstaged {
		if !(tableDelta.IsAdd()) {
			return false, nil
		}

		ignorePatterns := ignorePatternMap[tableDelta.ToName.Schema]
		isIgnored, err := ignorePatterns.IsTableNameIgnored(tableDelta.ToName)
		if err != nil {
			return false, err
		}
		if isIgnored != doltdb.Ignore {
			return false, nil
		}
	}

	return true, nil
}
