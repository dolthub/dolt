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
	"errors"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func TestForeignKeyLegacyTableNames(t *testing.T) {
	ctx := context.Background()
	fk := ForeignKey{
		Name:                   "child_parent_fk",
		TableIndex:             "parent_id",
		TableColumns:           []uint64{1},
		ReferencedTableIndex:   "id",
		ReferencedTableColumns: []uint64{2},
	}
	// Legacy foreign keys stored table names as Noms strings. Reading those
	// strings must populate the receiver before writing the new flatbuffer format.
	require.NoError(t, fk.TableName.UnmarshalNoms(ctx, types.Format_DOLT, types.String("child")))
	require.NoError(t, fk.ReferencedTableName.UnmarshalNoms(ctx, types.Format_DOLT, types.String("parent")))
	require.Equal(t, TableName{Name: "child"}, fk.TableName)
	require.Equal(t, TableName{Name: "parent"}, fk.ReferencedTableName)

	legacy, err := fk.TableName.MarshalNoms(nil)
	require.NoError(t, err)
	require.Equal(t, types.String("child"), legacy)

	collection, err := NewForeignKeyCollection(fk)
	require.NoError(t, err)
	decoded, err := deserializeFlatbufferForeignKeys(serializeFlatbufferForeignKeys(collection))
	require.NoError(t, err)
	require.Equal(t, []ForeignKey{fk}, decoded.AllKeys())
}

func TestTableNameUnmarshalNomsRejectsNonString(t *testing.T) {
	name := TableName{Name: "original"}
	err := name.UnmarshalNoms(context.Background(), types.Format_DOLT, types.Uint(1))
	require.ErrorContains(t, err, "expected only a string")
	require.Equal(t, TableName{Name: "original"}, name)
}

// TestFoldString verifies that foldString maps two strings to the same value exactly when strings.EqualFold treats them
// as equal: every rune that a rune folds to has the same representative, and that representative is one of them.
func TestFoldString(t *testing.T) {
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		folded := foldString(string(r))
		require.True(t, strings.EqualFold(string(r), folded), "rune %U folds to %q", r, folded)
		for c := unicode.SimpleFold(r); c != r; c = unicode.SimpleFold(c) {
			require.Equal(t, folded, foldString(string(c)), "runes %U and %U", r, c)
		}
	}

	require.Equal(t, "child_1", foldString("child_1"))
	require.Equal(t, "child_1", foldString("CHILD_1"))
	require.Equal(t, foldString("σ"), foldString("ς"))
	require.NotEqual(t, foldString("İ"), foldString("i"))
}

func TestFbTableMapIter(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()
	addr, err := ns.Write(ctx, tree.NewEmptyTestNode())
	require.NoError(t, err)

	empty, err := prolly.NewEmptyAddressMap(ns)
	require.NoError(t, err)

	editor := empty.Editor()
	entries := []TableName{
		{Name: "bare1"},
		{Name: "bare2"},
		{Schema: "r", Name: "t0"},
		{Schema: "r1", Name: "events"},
		{Schema: "r1", Name: "state"},
		{Schema: "r10", Name: "events"},
		{Schema: "r10", Name: "state"},
		{Schema: "r100", Name: "events"},
	}
	for _, tn := range entries {
		require.NoError(t, editor.Add(ctx, encodeTableNameForSerialization(tn), addr))
	}

	am, err := editor.Flush(ctx)
	require.NoError(t, err)

	collect := func(schemaName string) []string {
		tm := fbTableMap{AddressMap: am, schemaName: schemaName}
		var names []string
		err := tm.Iter(ctx, func(name string, h hash.Hash) (bool, error) {
			require.Equal(t, addr, h)
			names = append(names, name)
			return false, nil
		})
		require.NoError(t, err)
		return names
	}

	assert.Equal(t, []string{"bare1", "bare2"}, collect(""))
	assert.Equal(t, []string{"t0"}, collect("r"))
	assert.Equal(t, []string{"events", "state"}, collect("r1"))
	assert.Equal(t, []string{"events", "state"}, collect("r10"))
	assert.Equal(t, []string{"events"}, collect("r100"))
	assert.Empty(t, collect("r2"))

	// Early stop terminates iteration immediately.
	tm := fbTableMap{AddressMap: am, schemaName: "r1"}
	var stopped []string
	err = tm.Iter(ctx, func(name string, _ hash.Hash) (bool, error) {
		stopped = append(stopped, name)
		return true, nil
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"events"}, stopped)

	// Errors propagate from callback.
	sentinel := errors.New("stop err")
	err = tm.Iter(ctx, func(_ string, _ hash.Hash) (bool, error) {
		return false, sentinel
	})
	assert.ErrorIs(t, err, sentinel)

	// Prefix-overlapping schema names must not match in decodeTableNameForAddressMap.
	_, ok := decodeTableNameForAddressMap([]byte("\x00r10\x00events"), "r1")
	assert.False(t, ok)

	_, ok = decodeTableNameForAddressMap(nil, "")
	assert.False(t, ok)

	name, ok := decodeTableNameForAddressMap([]byte("\x00r1\x00events"), "r1")
	assert.True(t, ok)
	assert.Equal(t, "events", name)
}

func newTestRootValue(t *testing.T) (RootValue, types.ValueReadWriter, tree.NodeStore) {
	t.Helper()
	ctx := context.Background()
	cs := &chunks.TestStorage{}
	ts := cs.NewViewWithDefaultFormat()
	vrw := types.NewValueStore(ts)
	ns := tree.NewNodeStore(ts)
	root, err := EmptyRootValue(ctx, vrw, ns)
	require.NoError(t, err)
	return root, vrw, ns
}

func TestDiffTableAddresses(t *testing.T) {
	ctx := context.Background()
	root0, vrw, ns := newTestRootValue(t)

	sch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("pk", 0, types.IntKind, true),
		schema.NewColumn("v", 1, types.IntKind, false),
	))
	rowData, err := durable.NewEmptyPrimaryIndex(ctx, vrw, ns, sch)
	require.NoError(t, err)

	tblA, err := NewTable(ctx, vrw, ns, sch, rowData, nil, nil)
	require.NoError(t, err)

	tblB, err := tblA.SetAutoIncrementValue(ctx, AutoIncrementState(42))
	require.NoError(t, err)

	root1, err := root0.PutTable(ctx, TableName{Name: "t1"}, tblA)
	require.NoError(t, err)

	root1, err = root1.PutTable(ctx, TableName{Name: "t2"}, tblA)
	require.NoError(t, err)

	root1, err = root1.PutTable(ctx, TableName{Schema: "s1", Name: "t3"}, tblA)
	require.NoError(t, err)

	root2, err := root1.RemoveTables(ctx, true, false, TableName{Name: "t1"})
	require.NoError(t, err)

	root2, err = root2.PutTable(ctx, TableName{Name: "t2"}, tblB)
	require.NoError(t, err)

	root2, err = root2.PutTable(ctx, TableName{Schema: "s2", Name: "t4"}, tblA)
	require.NoError(t, err)

	collect := func(from, to RootValue) []TableAddrDiff {
		var diffs []TableAddrDiff
		err := DiffTableAddresses(ctx, from, to, func(d TableAddrDiff) (bool, error) {
			diffs = append(diffs, d)
			return false, nil
		})
		require.NoError(t, err)
		return diffs
	}

	assert.Empty(t, collect(nil, nil))
	assert.Empty(t, collect(root1, root1))
	assert.Len(t, collect(nil, root1), 3)
	assert.Len(t, collect(root1, nil), 3)

	diffs := collect(root1, root2)
	require.Len(t, diffs, 3)

	byName := make(map[TableName]tree.DiffType, len(diffs))
	for _, d := range diffs {
		byName[d.Name] = d.Type
	}

	assert.Equal(t, map[TableName]tree.DiffType{
		{Name: "t1"}:               tree.RemovedDiff,
		{Name: "t2"}:               tree.ModifiedDiff,
		{Schema: "s2", Name: "t4"}: tree.AddedDiff,
	}, byName)
}

func TestTablesWithIntroducedConflictsAndViolations(t *testing.T) {
	ctx := context.Background()
	root0, vrw, ns := newTestRootValue(t)

	sch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("pk", 0, types.IntKind, true),
		schema.NewColumn("v", 1, types.IntKind, false),
	))
	rowData, err := durable.NewEmptyPrimaryIndex(ctx, vrw, ns, sch)
	require.NoError(t, err)

	baseTbl, err := NewTable(ctx, vrw, ns, sch, rowData, nil, nil)
	require.NoError(t, err)

	emptyArt, err := baseTbl.GetArtifacts(ctx)
	require.NoError(t, err)

	baseArtMap := durable.ProllyMapFromArtifactIndex(emptyArt)
	kd := sch.GetKeyDescriptor(ns)
	kb := val.NewTupleBuilder(kd, ns)
	buildKey := func(pk int64) val.Tuple {
		kb.PutInt64(0, pk)
		k, err := kb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		return k
	}

	addr := hash.Of([]byte("theirs"))

	// Table with 1 pre-existing conflict at pk=1.
	edt := baseArtMap.Editor()
	require.NoError(t, edt.Add(ctx, buildKey(1), addr, prolly.ArtifactTypeConflict, []byte("{}"), nil))
	artOneConflict, err := edt.Flush(ctx)
	require.NoError(t, err)

	tblOneConflict, err := baseTbl.SetArtifacts(ctx, durable.ArtifactIndexFromProllyMap(artOneConflict))
	require.NoError(t, err)

	// Same table with modified data/metadata (auto-inc) but identical conflict artifact.
	tblOneConflictModifiedData, err := tblOneConflict.SetAutoIncrementValue(ctx, AutoIncrementState(10))
	require.NoError(t, err)

	// Table with an additional CV at pk=2 on top of the pre-existing conflict.
	edt = artOneConflict.Editor()
	require.NoError(t, edt.Add(ctx, buildKey(2), addr, prolly.ArtifactTypeForeignKeyViol, []byte("{}"), nil))
	artConflictAndCV, err := edt.Flush(ctx)
	require.NoError(t, err)

	tblConflictAndCV, err := baseTbl.SetArtifacts(ctx, durable.ArtifactIndexFromProllyMap(artConflictAndCV))
	require.NoError(t, err)

	root1, err := root0.PutTable(ctx, TableName{Name: "t_existing"}, tblOneConflict)
	require.NoError(t, err)

	root1, err = root1.PutTable(ctx, TableName{Name: "t_clean"}, baseTbl)
	require.NoError(t, err)

	// Same root introduces nothing.
	confs, cvs, err := TablesWithIntroducedConflictsAndViolations(ctx, root1, root1)
	require.NoError(t, err)
	assert.Empty(t, confs)
	assert.Empty(t, cvs)

	// Modifying t_clean (no artifacts) and modifying t_existing without changing its artifacts introduces nothing.
	cleanModified, err := baseTbl.SetAutoIncrementValue(ctx, AutoIncrementState(5))
	require.NoError(t, err)

	root2, err := root1.PutTable(ctx, TableName{Name: "t_clean"}, cleanModified)
	require.NoError(t, err)

	root2, err = root2.PutTable(ctx, TableName{Name: "t_existing"}, tblOneConflictModifiedData)
	require.NoError(t, err)

	confs, cvs, err = TablesWithIntroducedConflictsAndViolations(ctx, root1, root2)
	require.NoError(t, err)
	assert.Empty(t, confs)
	assert.Empty(t, cvs)

	// Introducing a CV on t_existing reports only CV, not the pre-existing conflict.
	root3, err := root1.PutTable(ctx, TableName{Name: "t_existing"}, tblConflictAndCV)
	require.NoError(t, err)

	confs, cvs, err = TablesWithIntroducedConflictsAndViolations(ctx, root1, root3)
	require.NoError(t, err)
	assert.Empty(t, confs)
	assert.Equal(t, []TableName{{Name: "t_existing"}}, cvs)

	// Removing the CV (root3 -> root1) introduces nothing.
	confs, cvs, err = TablesWithIntroducedConflictsAndViolations(ctx, root3, root1)
	require.NoError(t, err)
	assert.Empty(t, confs)
	assert.Empty(t, cvs)

	// Adding a brand new table with conflicts reports it.
	root4, err := root1.PutTable(ctx, TableName{Name: "t_new"}, tblOneConflict)
	require.NoError(t, err)

	confs, cvs, err = TablesWithIntroducedConflictsAndViolations(ctx, root1, root4)
	require.NoError(t, err)
	assert.Equal(t, []TableName{{Name: "t_new"}}, confs)
	assert.Empty(t, cvs)
}
