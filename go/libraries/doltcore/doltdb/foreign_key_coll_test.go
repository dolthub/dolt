// Copyright 2026 Dolthub, Inc.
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
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

func BenchmarkForeignKeyHashOf(b *testing.B) {
	fk := ForeignKey{
		Name: "name",
		TableName: TableName{
			Name:   "tbl_name",
			Schema: "tbl_schema",
		},
		TableIndex:   "tbl_index",
		TableColumns: []uint64{1, 2, 3},
		ReferencedTableName: TableName{
			Name:   "reftbl_name",
			Schema: "reftbl_schema",
		},
		ReferencedTableIndex:   "reftbl_index",
		ReferencedTableColumns: []uint64{1, 2, 3},
		OnUpdate:               ForeignKeyReferentialAction_Cascade,
		OnDelete:               ForeignKeyReferentialAction_Cascade,
		UnresolvedFKDetails: UnresolvedFKDetails{
			TableColumns:           []string{"asdf"},
			ReferencedTableColumns: []string{"asdf"},
		},
	}
	for i := 0; i < b.N; i++ {
		_, _ = fk.HashOf()
	}
}

func TestForeignKeyEqualDefs(t *testing.T) {
	tests := []struct {
		name   string
		modify func(*ForeignKey)
		want   bool
	}{
		{"identical", func(other *ForeignKey) {}, true},
		{"ON UPDATE differs", func(other *ForeignKey) { other.OnUpdate = ForeignKeyReferentialAction_Cascade }, false},
		{"ON DELETE differs", func(other *ForeignKey) { other.OnDelete = ForeignKeyReferentialAction_SetNull }, false},
		{"table columns differ", func(other *ForeignKey) { other.TableColumns[0] = 2 }, false},
		{"referenced table columns differ", func(other *ForeignKey) { other.ReferencedTableColumns = []uint64{1, 2} }, false},
		// Tags don't identify constraints and multiple matching definitions
		// can exist in a single table, so treat as different.
		{"name differs", func(other *ForeignKey) { other.Name = "other_name" }, false},
		// The column tag-based match handles these already so they're ignored.
		{"table names differ", func(other *ForeignKey) { other.TableName.Name = "other_name" }, true},
		{"table schema differs", func(other *ForeignKey) { other.TableName.Schema = "other_schema" }, true},
		{"table index differs", func(other *ForeignKey) { other.TableIndex = "other_index" }, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fk := newForeignKey()
			other := newForeignKey()
			test.modify(&other)
			assert.Equal(t, test.want, fk.EqualDefs(other))
			assert.Equal(t, test.want, other.EqualDefs(fk))
		})
	}
}

// TestKeysForTable verifies that KeysForTable matches tables case-insensitively, exactly as TableName.EqualFold does,
// and stays correct as keys are removed and the collection is copied.
func TestKeysForTable(t *testing.T) {
	tables := []TableName{
		{Name: "child"},
		{Name: "CHILD"},
		{Name: "Child", Schema: "public"},
		{Name: "child", Schema: "PUBLIC"},
		{Name: "other"},
		// The two lower case forms of sigma fold together, although strings.ToLower keeps them apart.
		{Name: "σ"},
		{Name: "ς"},
		// The dotted capital I lowers to "i" but does not fold to it.
		{Name: "İ"},
		{Name: "i"},
	}
	fkc, err := NewForeignKeyCollection()
	assert.NoError(t, err)
	var added []ForeignKey
	for i, tableName := range tables {
		// Two keys per table, added in descending name order, so the ordering of the result is exercised too.
		for _, prefix := range []string{"b", "a"} {
			fk := newForeignKey()
			fk.Name = fmt.Sprintf("%s_fk_%d", prefix, i)
			fk.TableName = tableName
			fk.TableColumns = []uint64{uint64(100*i) + uint64(prefix[0])}
			fk.ReferencedTableName = tables[(i+1)%len(tables)]
			fkc, err = fkc.AddKeys(fk)
			assert.NoError(t, err)
			added = append(added, fk)
		}
	}

	lookups := append([]TableName{
		{Name: "cHiLd"},
		{Name: "child", Schema: "Public"},
		{Name: "OTHER"},
		{Name: "Σ"},
		{Name: "I"},
		{Name: "missing"},
	}, tables...)
	requireMatchesScan := func(fkc *ForeignKeyCollection) {
		for _, tableName := range lookups {
			var expectedDeclared, expectedReferenced []ForeignKey
			for _, fk := range fkc.AllKeys() {
				if fk.TableName.EqualFold(tableName) {
					expectedDeclared = append(expectedDeclared, fk)
				}
				if fk.ReferencedTableName.EqualFold(tableName) {
					expectedReferenced = append(expectedReferenced, fk)
				}
			}
			declared, referenced := fkc.KeysForTable(tableName)
			assert.Equal(t, expectedDeclared, declared, "table %q in schema %q", tableName.Name, tableName.Schema)
			assert.Equal(t, expectedReferenced, referenced, "table %q in schema %q", tableName.Name, tableName.Schema)
		}
	}
	requireMatchesScan(fkc)

	// The indexes of |fkc| were built by the lookups above, and must not be shared with the copies that changes return.
	removed := fkc.RemoveKeys(added[0], added[5])
	removed, ok := removed.RemoveKeyByName(added[8].Name, added[8].TableName)
	assert.True(t, ok)
	requireMatchesScan(removed)
	requireMatchesScan(fkc)
	assert.Equal(t, len(added), fkc.Count())
	assert.Equal(t, len(added)-3, removed.Count())

	readded := added[3]
	readded.ReferencedTableName = tables[0]
	changed, ok := fkc.RemoveKeyByName(added[3].Name, added[3].TableName)
	assert.True(t, ok)
	changed, err = changed.AddKeys(readded)
	assert.NoError(t, err)
	requireMatchesScan(changed)
	requireMatchesScan(fkc)
}

// TestForeignKeyCollectionNameIndex verifies that name lookups stay correct as keys are added, removed, copied and
// loaded from storage.
func TestForeignKeyCollectionNameIndex(t *testing.T) {
	newKey := func(name string, table TableName, tag uint64) ForeignKey {
		fk := newForeignKey()
		fk.Name = name
		fk.TableName = table
		fk.TableColumns = []uint64{tag}
		return fk
	}
	child := TableName{Name: "child", Schema: "public"}
	other := TableName{Name: "other", Schema: "public"}
	onChild := newKey("fk_a", child, 1)
	onOther := newKey("FK_A", other, 2)
	sigma := newKey("fk_σ", child, 3)

	fkc, err := NewForeignKeyCollection(onChild, onOther, sigma)
	assert.NoError(t, err)

	lookup := func(fkc *ForeignKeyCollection, name string, table TableName) (ForeignKey, bool) {
		return fkc.GetByNameCaseInsensitive(name, table)
	}
	fk, ok := lookup(fkc, "Fk_A", TableName{Name: "CHILD", Schema: "PUBLIC"})
	assert.True(t, ok)
	assert.Equal(t, onChild, fk)
	fk, ok = lookup(fkc, "fk_a", other)
	assert.True(t, ok)
	assert.Equal(t, onOther, fk)
	// The two lower case forms of sigma fold together.
	fk, ok = lookup(fkc, "FK_ς", child)
	assert.True(t, ok)
	assert.Equal(t, sigma, fk)
	// With a schema, the key must be declared on the given table. Without one, a key on any table matches.
	_, ok = lookup(fkc, "fk_a", TableName{Name: "unrelated", Schema: "public"})
	assert.False(t, ok)
	_, ok = lookup(fkc, "fk_a", TableName{Name: "unrelated"})
	assert.True(t, ok)

	_, err = fkc.AddKeys(newKey("FK_Σ", child, 4))
	assert.True(t, sql.ErrForeignKeyDuplicateName.Is(err), "unexpected error: %v", err)

	removed, ok := fkc.RemoveKeyByName("fk_A", child)
	assert.True(t, ok)
	_, ok = lookup(removed, "fk_a", child)
	assert.False(t, ok)
	_, ok = lookup(removed, "fk_a", other)
	assert.True(t, ok)
	_, ok = lookup(fkc, "fk_a", child)
	assert.True(t, ok, "removing a key from a copy must not remove it from the original")

	removed, err = removed.RemoveTables(context.Background(), other)
	assert.NoError(t, err)
	_, ok = lookup(removed, "fk_a", other)
	assert.False(t, ok)
	_, err = removed.AddKeys(newKey("fk_a", other, 5))
	assert.NoError(t, err)

	// Without a schema, as in Dolt, a foreign key name is unique across all tables.
	noSchema := newKey("fk_b", TableName{Name: "child"}, 6)
	fkc, err = fkc.AddKeys(noSchema)
	assert.NoError(t, err)
	fk, ok = lookup(fkc, "FK_B", TableName{Name: "unrelated"})
	assert.True(t, ok)
	assert.Equal(t, noSchema, fk)
	_, err = fkc.AddKeys(newKey("FK_B", TableName{Name: "other"}, 7))
	assert.True(t, sql.ErrForeignKeyDuplicateName.Is(err), "unexpected error: %v", err)

	loaded, err := deserializeFlatbufferForeignKeys(serializeFlatbufferForeignKeys(fkc))
	assert.NoError(t, err)
	for _, expected := range []ForeignKey{onChild, onOther, sigma, noSchema} {
		fk, ok = lookup(loaded, expected.Name, expected.TableName)
		assert.True(t, ok)
		assert.Equal(t, expected, fk)
	}
}

// TestGetMatchingKey verifies that GetMatchingKey matches resolved keys by column tags, also across a table rename, and
// unresolved keys by table and column names.
func TestGetMatchingKey(t *testing.T) {
	resolved := newForeignKey()
	unresolved := ForeignKey{
		Name:                "fk_unresolved",
		TableName:           TableName{Name: "child"},
		ReferencedTableName: TableName{Name: "parent"},
		UnresolvedFKDetails: UnresolvedFKDetails{
			TableColumns:           []string{"c3"},
			ReferencedTableColumns: []string{"p4"},
		},
	}
	fkc, err := NewForeignKeyCollection(resolved, unresolved)
	assert.NoError(t, err)

	renamed := resolved
	renamed.TableName = TableName{Name: "renamed_child"}
	fk, ok := fkc.GetMatchingKey(renamed, nil, false)
	assert.True(t, ok)
	assert.Equal(t, resolved, fk)

	otherTags := resolved
	otherTags.TableColumns = []uint64{5}
	_, ok = fkc.GetMatchingKey(otherTags, nil, false)
	assert.False(t, ok)

	sameUnresolved := unresolved
	sameUnresolved.Name = "other_name"
	fk, ok = fkc.GetMatchingKey(sameUnresolved, nil, false)
	assert.True(t, ok)
	assert.Equal(t, unresolved, fk)

	otherTable := unresolved
	otherTable.TableName = TableName{Name: "other"}
	_, ok = fkc.GetMatchingKey(otherTable, nil, false)
	assert.False(t, ok)

	// A resolved key matches an unresolved one when the schemas map its column names to the same tags.
	schemas := map[TableName]schema.Schema{
		{Name: "child"}:  schema.MustSchemaFromCols(schema.NewColCollection(schema.NewColumn("c3", 3, types.IntKind, true))),
		{Name: "parent"}: schema.MustSchemaFromCols(schema.NewColCollection(schema.NewColumn("p4", 4, types.IntKind, true))),
	}
	resolvedVersion := unresolved
	resolvedVersion.TableColumns = []uint64{3}
	resolvedVersion.ReferencedTableColumns = []uint64{4}
	fk, ok = fkc.GetMatchingKey(resolvedVersion, schemas, false)
	assert.True(t, ok)
	assert.Equal(t, unresolved, fk)
}

// BenchmarkDeserializeForeignKeys loads a collection of 400 foreign keys, which every new root value does on its
// first use of the collection.
func BenchmarkDeserializeForeignKeys(b *testing.B) {
	msg := serializeFlatbufferForeignKeys(benchmarkForeignKeyCollection(b))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := deserializeFlatbufferForeignKeys(msg); err != nil {
			b.Fatal(err)
		}
	}
}

// benchmarkForeignKeyCollection returns a collection of 400 foreign keys declared on 200 tables.
func benchmarkForeignKeyCollection(b *testing.B) *ForeignKeyCollection {
	fkc, err := NewForeignKeyCollection()
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 400; i++ {
		fk := newForeignKey()
		fk.Name = fmt.Sprintf("fk_%04d", i)
		fk.TableName = TableName{Name: fmt.Sprintf("t%04d", i%200), Schema: "public"}
		fk.TableColumns = []uint64{uint64(i)}
		if fkc, err = fkc.AddKeys(fk); err != nil {
			b.Fatal(err)
		}
	}
	return fkc
}

// newForeignKey returns a pre-defined foreign key with no action for testing.
func newForeignKey() ForeignKey {
	return ForeignKey{
		Name:                   "fk1",
		TableName:              TableName{Name: "child"},
		TableIndex:             "child_idx",
		TableColumns:           []uint64{1},
		ReferencedTableName:    TableName{Name: "parent"},
		ReferencedTableIndex:   "parent_idx",
		ReferencedTableColumns: []uint64{2},
		OnUpdate:               ForeignKeyReferentialAction_NoAction,
		OnDelete:               ForeignKeyReferentialAction_NoAction,
	}
}

func TestForeignKeyCollectionReplaceColumnTags(t *testing.T) {
	// https://github.com/dolthub/dolt/pull/11152
	selfRef := ForeignKey{
		Name:                   "fk_self",
		TableName:              TableName{Name: "node"},
		TableIndex:             "parent_idx",
		TableColumns:           []uint64{10},
		ReferencedTableName:    TableName{Name: "node"},
		ReferencedTableIndex:   "pk_idx",
		ReferencedTableColumns: []uint64{20},
	}
	unresolved := ForeignKey{
		Name:                "fk_unresolved",
		TableName:           TableName{Name: "node"},
		ReferencedTableName: TableName{Name: "other"},
		UnresolvedFKDetails: UnresolvedFKDetails{
			TableColumns:           []string{"other_id"},
			ReferencedTableColumns: []string{"id"},
		},
	}
	fkc, err := NewForeignKeyCollection(selfRef, unresolved)
	assert.NoError(t, err)

	// No-op returns the original pointer and changed=false.
	same, changed := fkc.ReplaceColumnTags(TableName{Name: "node"}, map[uint64]uint64{999: 1000})
	assert.False(t, changed)
	assert.Same(t, fkc, same)

	// Swap tags on a self-referential key. The original collection and the
	// unresolved key must stay untouched.
	updated, changed := fkc.ReplaceColumnTags(TableName{Name: "NODE"}, map[uint64]uint64{10: 20, 20: 10})
	assert.True(t, changed)
	assert.NotSame(t, fkc, updated)

	origSelf, ok := fkc.GetByNameCaseInsensitive("fk_self", TableName{Name: "node"})
	assert.True(t, ok)
	assert.Equal(t, []uint64{10}, origSelf.TableColumns)
	assert.Equal(t, []uint64{20}, origSelf.ReferencedTableColumns)

	newSelf, ok := updated.GetByNameCaseInsensitive("fk_self", TableName{Name: "node"})
	assert.True(t, ok)
	assert.Equal(t, []uint64{20}, newSelf.TableColumns)
	assert.Equal(t, []uint64{10}, newSelf.ReferencedTableColumns)

	newUnresolved, ok := updated.GetByNameCaseInsensitive("fk_unresolved", TableName{Name: "node"})
	assert.True(t, ok)
	assert.Equal(t, unresolved, newUnresolved)
}

func TestForeignKeyCollectionIndexedLookupsAndMutations(t *testing.T) {
	fk1 := ForeignKey{
		Name:                   "fk_z",
		TableName:              TableName{Name: "child1"},
		TableIndex:             "idx_c1",
		TableColumns:           []uint64{10, 11},
		ReferencedTableName:    TableName{Name: "parent"},
		ReferencedTableIndex:   "idx_p",
		ReferencedTableColumns: []uint64{20, 21},
		OnUpdate:               ForeignKeyReferentialAction_NoAction,
		OnDelete:               ForeignKeyReferentialAction_NoAction,
	}
	fk2 := ForeignKey{
		Name:                   "fk_a",
		TableName:              TableName{Name: "child2"},
		TableIndex:             "idx_c2",
		TableColumns:           []uint64{30, 11},
		ReferencedTableName:    TableName{Name: "parent"},
		ReferencedTableIndex:   "idx_p",
		ReferencedTableColumns: []uint64{20, 22},
		OnUpdate:               ForeignKeyReferentialAction_Cascade,
		OnDelete:               ForeignKeyReferentialAction_Restrict,
	}
	unresolved := ForeignKey{
		Name:                "fk_unres",
		TableName:           TableName{Name: "child3"},
		ReferencedTableName: TableName{Name: "missing_parent"},
		UnresolvedFKDetails: UnresolvedFKDetails{
			TableColumns:           []string{"c"},
			ReferencedTableColumns: []string{"p"},
		},
	}

	fkc, err := NewForeignKeyCollection(fk1, fk2, unresolved)
	require.NoError(t, err)

	assert.Equal(t, 3, fkc.Count())
	assert.True(t, fkc.HasUnresolved())
	assert.Equal(t, []ForeignKey{unresolved}, fkc.UnresolvedKeys())

	// GetByTags finds exact matches and rejects mismatches / empty inputs.
	got, ok := fkc.GetByTags([]uint64{10, 11}, []uint64{20, 21})
	assert.True(t, ok)
	assert.Equal(t, fk1, got)

	_, ok = fkc.GetByTags([]uint64{10, 11}, []uint64{20, 22})
	assert.False(t, ok)

	_, ok = fkc.GetByTags(nil, []uint64{20, 21})
	assert.False(t, ok)

	// ColumnHasFkRelationship indexes non-leading child and parent tags and breaks ties by Name ascending.
	got, ok = fkc.ColumnHasFkRelationship(10)
	assert.True(t, ok)
	assert.Equal(t, fk1, got)

	got, ok = fkc.ColumnHasFkRelationship(11)
	assert.True(t, ok)
	assert.Equal(t, fk2, got)

	got, ok = fkc.ColumnHasFkRelationship(20)
	assert.True(t, ok)
	assert.Equal(t, fk2, got)

	got, ok = fkc.ColumnHasFkRelationship(21)
	assert.True(t, ok)
	assert.Equal(t, fk1, got)

	got, ok = fkc.ColumnHasFkRelationship(22)
	assert.True(t, ok)
	assert.Equal(t, fk2, got)

	_, ok = fkc.ColumnHasFkRelationship(999)
	assert.False(t, ok)

	// RemoveTables returns the exact same pointer when no dropped tables participate in FKs.
	same, err := fkc.RemoveTables(context.Background(), TableName{Name: "unrelated"})
	require.NoError(t, err)
	assert.Same(t, fkc, same)

	// RemoveTables rejects dropping a referenced parent without its child.
	_, err = fkc.RemoveTables(context.Background(), TableName{Name: "parent"})
	require.Error(t, err)

	// RemoveKeys returns the same pointer on empty slice, and updates Count / HasUnresolved accurately.
	assert.Same(t, fkc, fkc.RemoveKeys())

	afterRemove := fkc.RemoveKeys(unresolved)
	assert.Equal(t, 2, afterRemove.Count())
	assert.False(t, afterRemove.HasUnresolved())
	assert.Empty(t, afterRemove.UnresolvedKeys())

	// Multi-table same-name keys (Doltgres schema case): removing one keeps the other findable via empty schema.
	s1 := ForeignKey{
		Name:                   "dup_fk",
		TableName:              TableName{Name: "t1", Schema: "s"},
		TableColumns:           []uint64{101},
		ReferencedTableName:    TableName{Name: "p", Schema: "s"},
		ReferencedTableColumns: []uint64{201},
	}
	s2 := ForeignKey{
		Name:                   "DUP_FK",
		TableName:              TableName{Name: "t2", Schema: "s"},
		TableColumns:           []uint64{102},
		ReferencedTableName:    TableName{Name: "p", Schema: "s"},
		ReferencedTableColumns: []uint64{201},
	}
	s3 := ForeignKey{
		Name:                   "dup_fk",
		TableName:              TableName{Name: "t3", Schema: "s"},
		TableColumns:           []uint64{101},
		ReferencedTableName:    TableName{Name: "p", Schema: "s"},
		ReferencedTableColumns: []uint64{201},
	}

	multi, err := NewForeignKeyCollection(s1, s2, s3)
	require.NoError(t, err)
	assert.Equal(t, 3, multi.Count())

	// RemoveKeys uses EqualDefs, which matches s1 and s3 (same name/cols/actions) but not s2 (different case Name / col).
	multiAfter := multi.RemoveKeys(s1)
	assert.Equal(t, 1, multiAfter.Count())
	got, ok = multiAfter.GetByNameCaseInsensitive("dup_fk", TableName{Name: "any"})
	assert.True(t, ok)
	assert.Equal(t, s2, got)

	multiEmpty, removed := multiAfter.RemoveKeyByName("dup_fk", s2.TableName)
	assert.True(t, removed)
	assert.Equal(t, 0, multiEmpty.Count())
	_, ok = multiEmpty.GetByNameCaseInsensitive("dup_fk", TableName{Name: "any"})
	assert.False(t, ok)
}

func TestForeignKeyCollectionConcurrentReads(t *testing.T) {
	fkc, err := NewForeignKeyCollection()
	require.NoError(t, err)

	for i := 0; i < 64; i++ {
		fk := ForeignKey{
			Name:                   fmt.Sprintf("fk_%03d", i),
			TableName:              TableName{Name: fmt.Sprintf("child_%02d", i%16)},
			TableIndex:             fmt.Sprintf("idx_c_%03d", i),
			TableColumns:           []uint64{uint64(1000 + i)},
			ReferencedTableName:    TableName{Name: fmt.Sprintf("parent_%02d", i%8)},
			ReferencedTableIndex:   fmt.Sprintf("idx_p_%03d", i),
			ReferencedTableColumns: []uint64{uint64(2000 + (i % 8))},
		}
		fkc, err = fkc.AddKeys(fk)
		require.NoError(t, err)
	}

	// Deserialize fresh so indexes start nil and are lazily built under concurrency.
	loaded, err := deserializeFlatbufferForeignKeys(serializeFlatbufferForeignKeys(fkc))
	require.NoError(t, err)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				assert.Equal(t, 64, loaded.Count())
				assert.False(t, loaded.HasUnresolved())

				declared, referenced := loaded.KeysForTable(TableName{Name: fmt.Sprintf("child_%02d", i%16)})
				assert.NotEmpty(t, declared)
				_ = referenced

				_, ok := loaded.GetByNameCaseInsensitive(fmt.Sprintf("FK_%03d", i), TableName{Name: "ignored"})
				assert.True(t, ok)

				_, ok = loaded.GetByTags([]uint64{uint64(1000 + i)}, []uint64{uint64(2000 + (i % 8))})
				assert.True(t, ok)

				_, ok = loaded.ColumnHasFkRelationship(uint64(1000 + i))
				assert.True(t, ok)

				_, ok = loaded.ColumnHasFkRelationship(uint64(2000 + (i % 8)))
				assert.True(t, ok)
			}
		}(g)
	}

	wg.Wait()
}

type countingVRW struct {
	types.ValueReadWriter
	reads  atomic.Int64
	writes atomic.Int64
}

func (c *countingVRW) MustReadValue(ctx context.Context, h hash.Hash) (types.Value, error) {
	c.reads.Add(1)
	return c.ValueReadWriter.MustReadValue(ctx, h)
}

func (c *countingVRW) WriteValue(ctx context.Context, v types.Value) (types.Ref, error) {
	c.writes.Add(1)
	return c.ValueReadWriter.WriteValue(ctx, v)
}

type countingTableResolver struct {
	TableResolver
	calls atomic.Int64
}

func (c *countingTableResolver) ResolveTable(ctx *sql.Context, root RootValue, tblName TableName) (*Table, bool, error) {
	c.calls.Add(1)
	return c.TableResolver.ResolveTable(ctx, root, tblName)
}

func TestRootValueForeignKeyCachingAndValidation(t *testing.T) {
	ctx := context.Background()
	ddb, err := LoadDoltDB(ctx, types.Format_DOLT, InMemDoltDB, filesys.LocalFS)
	require.NoError(t, err)
	defer ddb.Close()

	baseVRW := ddb.ValueReadWriter()
	ns := ddb.NodeStore()

	parentSch, err := schema.SchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 10, types.IntKind, true, schema.NotNullConstraint{}),
	))
	require.NoError(t, err)

	childSch, err := schema.SchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 20, types.IntKind, true, schema.NotNullConstraint{}),
		schema.NewColumn("pid", 21, types.IntKind, false),
	))
	require.NoError(t, err)
	_, err = childSch.Indexes().AddIndexByColTags("pid_idx", []uint64{21}, nil, schema.IndexProperties{})
	require.NoError(t, err)

	unrelatedSch, err := schema.SchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 30, types.IntKind, true, schema.NotNullConstraint{}),
	))
	require.NoError(t, err)

	parentTbl, err := NewEmptyTable(ctx, baseVRW, ns, parentSch)
	require.NoError(t, err)
	childTbl, err := NewEmptyTable(ctx, baseVRW, ns, childSch)
	require.NoError(t, err)
	unrelatedTbl, err := NewEmptyTable(ctx, baseVRW, ns, unrelatedSch)
	require.NoError(t, err)

	root, err := EmptyRootValue(ctx, baseVRW, ns)
	require.NoError(t, err)
	root, err = root.PutTable(ctx, TableName{Name: "parent"}, parentTbl)
	require.NoError(t, err)
	root, err = root.PutTable(ctx, TableName{Name: "child"}, childTbl)
	require.NoError(t, err)
	root, err = root.PutTable(ctx, TableName{Name: "unrelated"}, unrelatedTbl)
	require.NoError(t, err)

	fk := ForeignKey{
		Name:                   "fk_child_parent_cache_test",
		TableName:              TableName{Name: "child"},
		TableIndex:             "pid_idx",
		TableColumns:           []uint64{21},
		ReferencedTableName:    TableName{Name: "parent"},
		ReferencedTableIndex:   "",
		ReferencedTableColumns: []uint64{10},
	}
	fkc, err := NewForeignKeyCollection(fk)
	require.NoError(t, err)

	root, err = root.PutForeignKeyCollection(ctx, fkc)
	require.NoError(t, err)

	fkAddr, err := root.GetForeignKeyCollectionHash(ctx)
	require.NoError(t, err)
	require.False(t, fkAddr.IsEmpty())

	// 1. PutTable preserves cached fkc across withStorage without re-reading the FK chunk.
	cvrw := &countingVRW{ValueReadWriter: baseVRW}
	rootWithCounting, err := NewRootValue(ctx, cvrw, ns, root.NomsValue())
	require.NoError(t, err)

	// First load hits fkCollectionCache (populated by PutForeignKeyCollection) -> 0 reads.
	loaded1, err := rootWithCounting.GetForeignKeyCollection(ctx)
	require.NoError(t, err)
	assert.Same(t, fkc, loaded1)
	assert.Equal(t, int64(0), cvrw.reads.Load())

	// Evict from global cache, reload fresh root -> 1 read, then PutTable -> 0 additional reads.
	fkCollectionCache.Remove(fkAddr)
	freshRoot, err := NewRootValue(ctx, cvrw, ns, root.NomsValue())
	require.NoError(t, err)

	loaded2, err := freshRoot.GetForeignKeyCollection(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), cvrw.reads.Load())
	assert.Equal(t, 1, loaded2.Count())

	afterPut, err := freshRoot.PutTable(ctx, TableName{Name: "unrelated"}, unrelatedTbl)
	require.NoError(t, err)

	loadedAfterPut, err := afterPut.GetForeignKeyCollection(ctx)
	require.NoError(t, err)
	assert.Same(t, loaded2, loadedAfterPut)
	assert.Equal(t, int64(1), cvrw.reads.Load())

	// Concurrent PutTable and GetForeignKeyCollection on a shared root must be race-free.
	fkCollectionCache.Remove(fkAddr)
	sharedRoot, err := NewRootValue(ctx, baseVRW, ns, root.NomsValue())
	require.NoError(t, err)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, gErr := sharedRoot.GetForeignKeyCollection(ctx)
			assert.NoError(t, gErr)
		}()
		go func() {
			defer wg.Done()
			_, pErr := sharedRoot.PutTable(ctx, TableName{Name: "unrelated"}, unrelatedTbl)
			assert.NoError(t, pErr)
		}()
	}
	wg.Wait()

	// 2. RemoveTables on an FK-less table must not re-serialize the FK chunk.
	writesBefore := cvrw.writes.Load()
	afterDropUnrelated, err := afterPut.RemoveTables(ctx, false, false, TableName{Name: "unrelated"})
	require.NoError(t, err)

	addrAfterDrop, err := afterDropUnrelated.GetForeignKeyCollectionHash(ctx)
	require.NoError(t, err)
	assert.Equal(t, fkAddr, addrAfterDrop)

	fkcAfterDrop, err := afterDropUnrelated.GetForeignKeyCollection(ctx)
	require.NoError(t, err)
	assert.Same(t, loaded2, fkcAfterDrop)
	assert.Equal(t, writesBefore, cvrw.writes.Load())

	// RemoveTables on child removes the FK and updates the FK hash to empty.
	afterDropChild, err := afterDropUnrelated.RemoveTables(ctx, false, false, TableName{Name: "child"})
	require.NoError(t, err)
	addrAfterChild, err := afterDropChild.GetForeignKeyCollectionHash(ctx)
	require.NoError(t, err)
	assert.True(t, addrAfterChild.IsEmpty())

	// RemoveTables with allowDroppingFKReferenced=true on parent unresolves the FK.
	afterDropParent, err := afterDropUnrelated.RemoveTables(ctx, false, true, TableName{Name: "parent"})
	require.NoError(t, err)
	fkcAfterParent, err := afterDropParent.GetForeignKeyCollection(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, fkcAfterParent.Count())
	assert.True(t, fkcAfterParent.HasUnresolved())

	// 3. ValidateForeignKeysOnSchemas skips PutForeignKeyCollection when unchanged,
	//    and removes orphan FKs when the declaring table is missing.
	sqlCtx := sql.NewEmptyContext()
	validatedRoot, err := ValidateForeignKeysOnSchemas(sqlCtx, SimpleTableResolver{}, afterPut)
	require.NoError(t, err)
	assert.Same(t, afterPut, validatedRoot)

	orphanRoot, err := afterPut.RemoveTables(ctx, true, false, TableName{Name: "child"})
	require.NoError(t, err)
	cleanedRoot, err := ValidateForeignKeysOnSchemas(sqlCtx, SimpleTableResolver{}, orphanRoot)
	require.NoError(t, err)
	assert.NotSame(t, orphanRoot, cleanedRoot)
	cleanedFkc, err := cleanedRoot.GetForeignKeyCollection(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, cleanedFkc.Count())

	// 4. ValidateForeignKeysOnSchemasForTables skips resolving tables when no FK-participating table changed.
	resolver := &countingTableResolver{TableResolver: SimpleTableResolver{}}
	validatedFast, err := ValidateForeignKeysOnSchemasForTables(sqlCtx, resolver, afterPut, []TableName{{Name: "unrelated"}})
	require.NoError(t, err)
	assert.Same(t, afterPut, validatedFast)
	assert.Equal(t, int64(0), resolver.calls.Load())

	// ValidateForeignKeysOnSchemasForTables validates when an FK-participating table changed.
	validatedParent, err := ValidateForeignKeysOnSchemasForTables(sqlCtx, resolver, afterPut, []TableName{{Name: "parent"}})
	require.NoError(t, err)
	assert.Same(t, afterPut, validatedParent)
	assert.Equal(t, int64(2), resolver.calls.Load())

	// ValidateForeignKeysOnSchemasForTables still catches unresolved FKs even with no changed tables.
	resolver.calls.Store(0)
	_, err = ValidateForeignKeysOnSchemasForTables(sqlCtx, resolver, afterDropParent, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires the referenced table")
}
