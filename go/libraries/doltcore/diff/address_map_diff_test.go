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

package diff

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func TestDiffAddressMaps(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()
	addr1, err := ns.Write(ctx, tree.NewEmptyTestNode())
	require.NoError(t, err)

	addr2 := hash.Of([]byte("different-target-hash"))

	empty, err := prolly.NewEmptyAddressMap(ns)
	require.NoError(t, err)

	collect := func(from, to prolly.AddressMap) []AddressMapDiff {
		var diffs []AddressMapDiff
		for d, err := range DiffAddressMaps(ctx, from, to) {
			require.NoError(t, err)
			diffs = append(diffs, d)
		}

		return diffs
	}

	// Identical empty maps produce no diffs.
	assert.Empty(t, collect(empty, empty))

	// Build a multi-level map with 1,500 schemas (3,000 tables).
	ed := empty.Editor()
	for i := 0; i < 1500; i++ {
		s := fmt.Sprintf("r%d", i)
		require.NoError(t, ed.Add(ctx, "\x00"+s+"\x00events", addr1))
		require.NoError(t, ed.Add(ctx, "\x00"+s+"\x00state", addr1))
	}

	am1, err := ed.Flush(ctx)
	require.NoError(t, err)
	require.Greater(t, am1.Height(), 1)

	// Identical non-empty maps short-circuit cleanly.
	assert.Empty(t, collect(am1, am1))

	// Modify one, delete one, and add one in am2.
	ed2 := am1.Editor()
	require.NoError(t, ed2.Update(ctx, "\x00r500\x00events", addr2))
	require.NoError(t, ed2.Delete(ctx, "\x00r10\x00state"))
	require.NoError(t, ed2.Add(ctx, "\x00r1500\x00events", addr2))
	am2, err := ed2.Flush(ctx)
	require.NoError(t, err)

	assert.Equal(t, []AddressMapDiff{
		{Key: "\x00r10\x00state", From: addr1, Type: tree.RemovedDiff},
		{Key: "\x00r1500\x00events", To: addr2, Type: tree.AddedDiff},
		{Key: "\x00r500\x00events", From: addr1, To: addr2, Type: tree.ModifiedDiff},
	}, collect(am1, am2))

	// Early break terminates iteration immediately.
	var stopped []AddressMapDiff
	for d, err := range DiffAddressMaps(ctx, am1, am2) {
		require.NoError(t, err)
		stopped = append(stopped, d)
		break
	}

	assert.Len(t, stopped, 1)
}

func newTestRootValue(t *testing.T) (doltdb.RootValue, types.ValueReadWriter, tree.NodeStore) {
	t.Helper()
	ctx := context.Background()
	cs := &chunks.TestStorage{}
	ts := cs.NewViewWithDefaultFormat()
	vrw := types.NewValueStore(ts)
	ns := tree.NewNodeStore(ts)
	root, err := doltdb.EmptyRootValue(ctx, vrw, ns)
	require.NoError(t, err)
	return root, vrw, ns
}

func TestDiffTableAddresses(t *testing.T) {
	ctx := context.Background()
	root0, vrw, ns := newTestRootValue(t)

	testSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("pk", 0, types.IntKind, true),
		schema.NewColumn("v", 1, types.IntKind, false),
	))
	rowData, err := durable.NewEmptyPrimaryIndex(ctx, vrw, ns, testSch)
	require.NoError(t, err)

	tblA, err := doltdb.NewTable(ctx, vrw, ns, testSch, rowData, nil, nil)
	require.NoError(t, err)

	tblB, err := tblA.SetAutoIncrementValue(ctx, doltdb.AutoIncrementState(42))
	require.NoError(t, err)

	root1, err := root0.PutTable(ctx, doltdb.TableName{Name: "t1"}, tblA)
	require.NoError(t, err)

	root1, err = root1.PutTable(ctx, doltdb.TableName{Name: "t2"}, tblA)
	require.NoError(t, err)

	root1, err = root1.PutTable(ctx, doltdb.TableName{Schema: "s1", Name: "t3"}, tblA)
	require.NoError(t, err)

	root2, err := root1.RemoveTables(ctx, true, false, doltdb.TableName{Name: "t1"})
	require.NoError(t, err)

	root2, err = root2.PutTable(ctx, doltdb.TableName{Name: "t2"}, tblB)
	require.NoError(t, err)

	root2, err = root2.PutTable(ctx, doltdb.TableName{Schema: "s2", Name: "t4"}, tblA)
	require.NoError(t, err)

	collect := func(from, to doltdb.RootValue) []TableAddrDiff {
		var diffs []TableAddrDiff
		for d, err := range DiffTableAddresses(ctx, from, to) {
			require.NoError(t, err)
			diffs = append(diffs, d)
		}

		return diffs
	}

	assert.Empty(t, collect(nil, nil))
	assert.Empty(t, collect(nil, root0))
	assert.Empty(t, collect(root0, nil))
	assert.Empty(t, collect(root1, root1))
	assert.Len(t, collect(nil, root1), 3)
	assert.Len(t, collect(root1, nil), 3)

	diffs := collect(root1, root2)
	require.Len(t, diffs, 3)

	byName := make(map[doltdb.TableName]tree.DiffType, len(diffs))
	for _, d := range diffs {
		byName[d.Name] = d.Type
	}

	assert.Equal(t, map[doltdb.TableName]tree.DiffType{
		{Name: "t1"}:               tree.RemovedDiff,
		{Name: "t2"}:               tree.ModifiedDiff,
		{Schema: "s2", Name: "t4"}: tree.AddedDiff,
	}, byName)

	// Early break stops iteration cleanly across all branches (nil from, nil to, both non-nil).
	for _, pair := range [][2]doltdb.RootValue{{nil, root1}, {root1, nil}, {root1, root2}} {
		count := 0
		for _, err := range DiffTableAddresses(ctx, pair[0], pair[1]) {
			require.NoError(t, err)
			count++
			break
		}

		assert.Equal(t, 1, count)
	}
}

func TestTablesWithIntroducedConflictsAndViolations(t *testing.T) {
	ctx := context.Background()
	root0, vrw, ns := newTestRootValue(t)

	testSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("pk", 0, types.IntKind, true),
		schema.NewColumn("v", 1, types.IntKind, false),
	))
	rowData, err := durable.NewEmptyPrimaryIndex(ctx, vrw, ns, testSch)
	require.NoError(t, err)

	baseTbl, err := doltdb.NewTable(ctx, vrw, ns, testSch, rowData, nil, nil)
	require.NoError(t, err)

	emptyArt, err := baseTbl.GetArtifacts(ctx)
	require.NoError(t, err)

	baseArtMap := durable.ProllyMapFromArtifactIndex(emptyArt)
	kd := testSch.GetKeyDescriptor(ns)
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
	tblOneConflictModifiedData, err := tblOneConflict.SetAutoIncrementValue(ctx, doltdb.AutoIncrementState(10))
	require.NoError(t, err)

	// Table with an additional CV at pk=2 on top of the pre-existing conflict.
	edt = artOneConflict.Editor()
	require.NoError(t, edt.Add(ctx, buildKey(2), addr, prolly.ArtifactTypeForeignKeyViol, []byte("{}"), nil))
	artConflictAndCV, err := edt.Flush(ctx)
	require.NoError(t, err)

	tblConflictAndCV, err := baseTbl.SetArtifacts(ctx, durable.ArtifactIndexFromProllyMap(artConflictAndCV))
	require.NoError(t, err)

	root1, err := root0.PutTable(ctx, doltdb.TableName{Name: "t_existing"}, tblOneConflict)
	require.NoError(t, err)

	root1, err = root1.PutTable(ctx, doltdb.TableName{Name: "t_clean"}, baseTbl)
	require.NoError(t, err)

	// Same root introduces nothing.
	confs, cvs, err := TablesWithIntroducedConflictsAndViolations(ctx, root1, root1)
	require.NoError(t, err)
	assert.Empty(t, confs)
	assert.Empty(t, cvs)

	// Modifying t_clean (no artifacts) and modifying t_existing without changing its artifacts introduces nothing.
	cleanModified, err := baseTbl.SetAutoIncrementValue(ctx, doltdb.AutoIncrementState(5))
	require.NoError(t, err)

	root2, err := root1.PutTable(ctx, doltdb.TableName{Name: "t_clean"}, cleanModified)
	require.NoError(t, err)

	root2, err = root2.PutTable(ctx, doltdb.TableName{Name: "t_existing"}, tblOneConflictModifiedData)
	require.NoError(t, err)

	confs, cvs, err = TablesWithIntroducedConflictsAndViolations(ctx, root1, root2)
	require.NoError(t, err)
	assert.Empty(t, confs)
	assert.Empty(t, cvs)

	// Introducing a CV on t_existing reports only CV, not the pre-existing conflict.
	root3, err := root1.PutTable(ctx, doltdb.TableName{Name: "t_existing"}, tblConflictAndCV)
	require.NoError(t, err)

	confs, cvs, err = TablesWithIntroducedConflictsAndViolations(ctx, root1, root3)
	require.NoError(t, err)
	assert.Empty(t, confs)
	assert.Equal(t, []doltdb.TableName{{Name: "t_existing"}}, cvs)

	// Removing the CV (root3 -> root1) introduces nothing.
	confs, cvs, err = TablesWithIntroducedConflictsAndViolations(ctx, root3, root1)
	require.NoError(t, err)
	assert.Empty(t, confs)
	assert.Empty(t, cvs)

	// Adding a brand new table with conflicts reports it.
	root4, err := root1.PutTable(ctx, doltdb.TableName{Name: "t_new"}, tblOneConflict)
	require.NoError(t, err)

	confs, cvs, err = TablesWithIntroducedConflictsAndViolations(ctx, root1, root4)
	require.NoError(t, err)
	assert.Equal(t, []doltdb.TableName{{Name: "t_new"}}, confs)
	assert.Empty(t, cvs)

	// Nil |from| root reports all conflicts and CVs in |to|.
	confs, cvs, err = TablesWithIntroducedConflictsAndViolations(ctx, nil, root3)
	require.NoError(t, err)
	assert.Equal(t, []doltdb.TableName{{Name: "t_existing"}}, confs)
	assert.Equal(t, []doltdb.TableName{{Name: "t_existing"}}, cvs)

	// Empty table address in target or source address map returns an error rather than silently continuing.
	emptyAddrAM, err := prolly.NewEmptyAddressMap(ns)
	require.NoError(t, err)

	ed := emptyAddrAM.Editor()
	require.NoError(t, ed.Add(ctx, "t_existing", hash.Hash{}))
	corruptAM, err := ed.Flush(ctx)
	require.NoError(t, err)

	corruptRoot := addressMapOverrideRoot{
		RootValue: root1,
		am:        corruptAM,
	}

	_, _, err = TablesWithIntroducedConflictsAndViolations(ctx, root1, corruptRoot)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found in target root")

	_, _, err = TablesWithIntroducedConflictsAndViolations(ctx, corruptRoot, root3)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found in source root")
}

type addressMapOverrideRoot struct {
	doltdb.RootValue
	am prolly.AddressMap
}

func (r addressMapOverrideRoot) TableAddressMap(ctx context.Context) (prolly.AddressMap, error) {
	return r.am, nil
}
