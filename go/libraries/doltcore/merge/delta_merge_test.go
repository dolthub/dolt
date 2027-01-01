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

package merge

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

// trackingChunkStore wraps a chunks.ChunkStore and records every chunk hash read via Get or GetMany.
type trackingChunkStore struct {
	chunks.ChunkStore
	mu   sync.Mutex
	read map[hash.Hash]int
}

func newTrackingChunkStore(base chunks.ChunkStore) *trackingChunkStore {
	return &trackingChunkStore{
		ChunkStore: base,
		read:       make(map[hash.Hash]int),
	}
}

func (t *trackingChunkStore) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.read = make(map[hash.Hash]int)
}

func (t *trackingChunkStore) record(h hash.Hash) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.read[h]++
}

func (t *trackingChunkStore) Get(ctx context.Context, h hash.Hash) (chunks.Chunk, error) {
	t.record(h)
	return t.ChunkStore.Get(ctx, h)
}

func (t *trackingChunkStore) GetMany(ctx context.Context, hashes hash.HashSet, found func(context.Context, *chunks.Chunk)) error {
	t.mu.Lock()
	for h := range hashes {
		t.read[h]++
	}
	t.mu.Unlock()
	return t.ChunkStore.GetMany(ctx, hashes, found)
}

func (t *trackingChunkStore) totalReads() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	total := 0
	for _, c := range t.read {
		total += c
	}

	return total
}

func (t *trackingChunkStore) wasRead(h hash.Hash) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.read[h] > 0
}

type rootishValue struct {
	rv doltdb.RootValue
}

func (r rootishValue) ResolveRootValue(context.Context) (doltdb.RootValue, error) {
	return r.rv, nil
}

func (r rootishValue) HashOf() (hash.Hash, error) {
	return r.rv.HashOf()
}

func buildSimpleTable(t *testing.T, ctx context.Context, vrw types.ValueReadWriter, ns tree.NodeStore, pkTag, valTag uint64, rows [][2]int64) (*doltdb.Table, schema.Schema) {
	t.Helper()
	sch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", pkTag, types.IntKind, true, schema.NotNullConstraint{}),
		schema.NewColumn("v", valTag, types.IntKind, false),
	))

	return buildTableWithSchema(t, ctx, vrw, ns, sch, rows), sch
}

func buildTableWithSchema(t *testing.T, ctx context.Context, vrw types.ValueReadWriter, ns tree.NodeStore, sch schema.Schema, rows [][2]int64) *doltdb.Table {
	t.Helper()
	kd, vd := sch.GetMapDescriptors(ns)
	m, err := prolly.NewMapFromTuples(ctx, ns, kd, vd)
	require.NoError(t, err)

	mut := m.Mutate()
	kb := val.NewTupleBuilder(kd, ns)
	vb := val.NewTupleBuilder(vd, ns)
	for _, r := range rows {
		kb.PutInt64(0, r[0])
		k, err := kb.Build(ctx, ns.Pool())
		require.NoError(t, err)

		vb.PutInt64(0, r[1])
		v, err := vb.Build(ctx, ns.Pool())
		require.NoError(t, err)

		require.NoError(t, mut.Put(ctx, k, v))
	}

	built, err := mut.Map(ctx)
	require.NoError(t, err)

	tbl, err := doltdb.NewTable(ctx, vrw, ns, sch, durable.IndexFromProllyMap(built), nil, nil)
	require.NoError(t, err)

	return tbl
}

func buildIndexedChildTable(t *testing.T, ctx context.Context, vrw types.ValueReadWriter, ns tree.NodeStore, pkTag, refTag uint64, idxName string, rows [][2]int64) (*doltdb.Table, schema.Schema) {
	t.Helper()
	sch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", pkTag, types.IntKind, true, schema.NotNullConstraint{}),
		schema.NewColumn("pid", refTag, types.IntKind, false),
	))
	_, err := sch.Indexes().AddIndexByColTags(idxName, []uint64{refTag}, nil, schema.IndexProperties{
		IsUserDefined: true,
	})
	require.NoError(t, err)

	tbl := buildTableWithSchema(t, ctx, vrw, ns, sch, rows)
	idx := sch.Indexes().AllIndexes()[0]
	kd, vd := idx.Schema().GetMapDescriptors(ns)
	im, err := prolly.NewMapFromTuples(ctx, ns, kd, vd)
	require.NoError(t, err)

	mut := im.Mutate()
	kb := val.NewTupleBuilder(kd, ns)
	vb := val.NewTupleBuilder(vd, ns)
	for _, r := range rows {
		kb.PutInt64(0, r[1])
		kb.PutInt64(1, r[0])
		k, err := kb.Build(ctx, ns.Pool())
		require.NoError(t, err)

		v, err := vb.Build(ctx, ns.Pool())
		require.NoError(t, err)

		require.NoError(t, mut.Put(ctx, k, v))
	}

	builtIdx, err := mut.Map(ctx)
	require.NoError(t, err)

	idxSet, err := durable.NewIndexSet(ctx, vrw, ns)
	require.NoError(t, err)

	idxSet, err = idxSet.PutIndex(ctx, idxName, durable.IndexFromProllyMap(builtIdx))
	require.NoError(t, err)

	tbl, err = tbl.SetIndexSet(ctx, idxSet)
	require.NoError(t, err)

	return tbl, sch
}

func buildFullTextParentAndPseudoTables(t *testing.T, ctx context.Context, vrw types.ValueReadWriter, ns tree.NodeStore, root doltdb.RootValue, parentName string, nextTag *uint64) (doltdb.RootValue, []doltdb.TableName) {
	t.Helper()
	pkTag := *nextTag
	*nextTag++
	bodyTag := *nextTag
	*nextTag++

	sch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", pkTag, types.IntKind, true, schema.NotNullConstraint{}),
		schema.NewColumn("body", bodyTag, types.StringKind, false),
	))

	cfgName := fmt.Sprintf("dolt_%s_fts_config", parentName)
	posName := fmt.Sprintf("dolt_%s_idx_0_fts_position", parentName)
	docName := fmt.Sprintf("dolt_%s_idx_0_fts_doc_count", parentName)
	globName := fmt.Sprintf("dolt_%s_idx_0_fts_global_count", parentName)
	rowName := fmt.Sprintf("dolt_%s_idx_0_fts_row_count", parentName)

	_, err := sch.Indexes().AddIndexByColTags("idx", []uint64{bodyTag}, nil, schema.IndexProperties{
		IsUserDefined: true,
		IsFullText:    true,
		FullTextProperties: schema.FullTextProperties{
			ConfigTable:      cfgName,
			PositionTable:    posName,
			DocCountTable:    docName,
			GlobalCountTable: globName,
			RowCountTable:    rowName,
			KeyType:          1,
			KeyName:          "id",
			KeyPositions:     []uint16{0},
		},
	})
	require.NoError(t, err)

	emptyRows, err := durable.NewEmptyPrimaryIndex(ctx, vrw, ns, sch)
	require.NoError(t, err)

	parentTbl, err := doltdb.NewTable(ctx, vrw, ns, sch, emptyRows, nil, nil)
	require.NoError(t, err)

	root, err = root.PutTable(ctx, doltdb.TableName{Name: parentName}, parentTbl)
	require.NoError(t, err)

	created := []doltdb.TableName{{Name: parentName}}
	for _, ftName := range []string{cfgName, posName, docName, globName, rowName} {
		ftPkTag := *nextTag
		*nextTag++
		ftValTag := *nextTag
		*nextTag++
		ftTbl, _ := buildSimpleTable(t, ctx, vrw, ns, ftPkTag, ftValTag, nil)
		root, err = root.PutTable(ctx, doltdb.TableName{Name: ftName}, ftTbl)
		require.NoError(t, err)
		created = append(created, doltdb.TableName{Name: ftName})
	}

	return root, created
}

func reloadColdRoot(t *testing.T, ctx context.Context, cs chunks.ChunkStore, root doltdb.RootValue) (doltdb.RootValue, *trackingChunkStore) {
	t.Helper()
	roots, tcs := reloadColdRoots(t, ctx, cs, root)
	return roots[0], tcs
}

func reloadColdRoots(t *testing.T, ctx context.Context, cs chunks.ChunkStore, roots ...doltdb.RootValue) ([]doltdb.RootValue, *trackingChunkStore) {
	t.Helper()
	meta, err := datas.NewCommitMeta("test", "test@example.com", "persist")
	require.NoError(t, err)

	hashes := make([]hash.Hash, len(roots))
	for i, r := range roots {
		_, err := doltdb.NewDanglingCommit(ctx, r, nil, meta)
		require.NoError(t, err)

		h, err := r.HashOf()
		require.NoError(t, err)
		hashes[i] = h
	}

	tcs := newTrackingChunkStore(cs)
	vrw := types.NewValueStore(tcs)
	ns := tree.NewNodeStore(tcs)
	out := make([]doltdb.RootValue, len(roots))
	for i, h := range hashes {
		v, err := vrw.MustReadValue(ctx, h)
		require.NoError(t, err)

		loaded, err := doltdb.NewRootValue(ctx, vrw, ns, v)
		require.NoError(t, err)

		out[i] = loaded
	}

	tcs.reset()
	return out, tcs
}

func putRowIntoTable(t *testing.T, ctx context.Context, tbl *doltdb.Table, pk, v int64) *doltdb.Table {
	t.Helper()
	rd, err := tbl.GetRowData(ctx)
	require.NoError(t, err)

	m, err := durable.ProllyMapFromIndex(rd)
	require.NoError(t, err)

	kd, vd := m.Descriptors()
	kb := val.NewTupleBuilder(kd, m.NodeStore())
	vb := val.NewTupleBuilder(vd, m.NodeStore())
	kb.PutInt64(0, pk)
	k, err := kb.Build(ctx, m.Pool())
	require.NoError(t, err)

	vb.PutInt64(0, v)
	valTup, err := vb.Build(ctx, m.Pool())
	require.NoError(t, err)

	mut := m.Mutate()
	require.NoError(t, mut.Put(ctx, k, valTup))

	newMap, err := mut.Map(ctx)
	require.NoError(t, err)

	updated, err := tbl.UpdateRows(ctx, durable.IndexFromProllyMap(newMap))
	require.NoError(t, err)

	return updated
}

func deleteRowFromTable(t *testing.T, ctx context.Context, tbl *doltdb.Table, pk int64) *doltdb.Table {
	t.Helper()
	rd, err := tbl.GetRowData(ctx)
	require.NoError(t, err)

	m, err := durable.ProllyMapFromIndex(rd)
	require.NoError(t, err)

	kd, _ := m.Descriptors()
	kb := val.NewTupleBuilder(kd, m.NodeStore())
	kb.PutInt64(0, pk)
	k, err := kb.Build(ctx, m.Pool())
	require.NoError(t, err)

	mut := m.Mutate()
	require.NoError(t, mut.Delete(ctx, k))

	newMap, err := mut.Map(ctx)
	require.NoError(t, err)

	updated, err := tbl.UpdateRows(ctx, durable.IndexFromProllyMap(newMap))
	require.NoError(t, err)

	return updated
}

func assertNoUntouchedTableRead(t *testing.T, tcs *trackingChunkStore, untouched map[doltdb.TableName]hash.Hash) {
	t.Helper()
	for name, h := range untouched {
		assert.False(t, tcs.wasRead(h), "untouched table %s (hash %s) should not have been read", name, h)
	}
}

func TestDeltaMergeRootsUntouchedTablesNotRead(t *testing.T) {
	ctx := newOwnedMergeContext()
	storage := &chunks.TestStorage{}
	baseCS := storage.NewViewWithDefaultFormat()
	vrw := types.NewValueStore(baseCS)
	ns := tree.NewNodeStore(baseCS)

	ancRoot, err := doltdb.EmptyRootValue(ctx, vrw, ns)
	require.NoError(t, err)

	var nextTag uint64 = 1000
	tableTags := make(map[doltdb.TableName][2]uint64)
	allTableHashes := make(map[doltdb.TableName]hash.Hash)

	// Create 150 regular tables in the default schema.
	for i := 0; i < 150; i++ {
		name := doltdb.TableName{Name: fmt.Sprintf("t_%03d", i)}
		pkTag := nextTag
		valTag := nextTag + 1
		nextTag += 2
		tableTags[name] = [2]uint64{pkTag, valTag}

		tbl, _ := buildSimpleTable(t, ctx, vrw, ns, pkTag, valTag, [][2]int64{{1, int64(i)}})
		ancRoot, err = ancRoot.PutTable(ctx, name, tbl)
		require.NoError(t, err)

		h, err := tbl.HashOf()
		require.NoError(t, err)
		allTableHashes[name] = h
	}

	// Create 50 tables across 10 non-default database schemas.
	for s := 0; s < 10; s++ {
		schemaName := fmt.Sprintf("s_%02d", s)
		ancRoot, err = ancRoot.CreateDatabaseSchema(ctx, schema.DatabaseSchema{Name: schemaName})
		require.NoError(t, err)

		for i := 0; i < 5; i++ {
			name := doltdb.TableName{Schema: schemaName, Name: fmt.Sprintf("st_%d", i)}
			pkTag := nextTag
			valTag := nextTag + 1
			nextTag += 2
			tableTags[name] = [2]uint64{pkTag, valTag}

			tbl, _ := buildSimpleTable(t, ctx, vrw, ns, pkTag, valTag, [][2]int64{{1, int64(s*10 + i)}})
			ancRoot, err = ancRoot.PutTable(ctx, name, tbl)
			require.NoError(t, err)

			h, err := tbl.HashOf()
			require.NoError(t, err)
			allTableHashes[name] = h
		}
	}

	// Create 20 parent/child table pairs with foreign keys.
	var fks []doltdb.ForeignKey
	for i := 0; i < 20; i++ {
		pName := doltdb.TableName{Name: fmt.Sprintf("fk_parent_%02d", i)}
		cName := doltdb.TableName{Name: fmt.Sprintf("fk_child_%02d", i)}
		pPkTag := nextTag
		pValTag := nextTag + 1
		cPkTag := nextTag + 2
		cRefTag := nextTag + 3
		nextTag += 4

		pTbl, _ := buildSimpleTable(t, ctx, vrw, ns, pPkTag, pValTag, [][2]int64{{1, 10}, {2, 20}})
		cTbl, _ := buildIndexedChildTable(t, ctx, vrw, ns, cPkTag, cRefTag, "pid_idx", [][2]int64{{100, 1}})

		ancRoot, err = ancRoot.PutTable(ctx, pName, pTbl)
		require.NoError(t, err)
		ancRoot, err = ancRoot.PutTable(ctx, cName, cTbl)
		require.NoError(t, err)

		ph, err := pTbl.HashOf()
		require.NoError(t, err)
		ch, err := cTbl.HashOf()
		require.NoError(t, err)
		allTableHashes[pName] = ph
		allTableHashes[cName] = ch

		fks = append(fks, doltdb.ForeignKey{
			Name:                   fmt.Sprintf("fk_%02d", i),
			TableName:              cName,
			TableIndex:             "pid_idx",
			TableColumns:           []uint64{cRefTag},
			ReferencedTableName:    pName,
			ReferencedTableColumns: []uint64{pPkTag},
		})
	}

	fkColl, err := doltdb.NewForeignKeyCollection(fks...)
	require.NoError(t, err)

	ancRoot, err = ancRoot.PutForeignKeyCollection(ctx, fkColl)
	require.NoError(t, err)

	// Add an untouched Full-Text table with its pseudo-index tables.
	ancRoot, ftTables := buildFullTextParentAndPseudoTables(t, ctx, vrw, ns, ancRoot, "docs", &nextTag)
	for _, ftName := range ftTables {
		h, ok, err := ancRoot.GetTableHash(ctx, ftName)
		require.NoError(t, err)
		require.True(t, ok)
		allTableHashes[ftName] = h
	}

	untouchedExcept := func(exclude ...doltdb.TableName) map[doltdb.TableName]hash.Hash {
		excl := make(map[doltdb.TableName]struct{}, len(exclude))
		for _, n := range exclude {
			excl[n] = struct{}{}
		}

		out := make(map[doltdb.TableName]hash.Hash, len(allTableHashes))
		for n, h := range allTableHashes {
			if _, ok := excl[n]; !ok {
				out[n] = h
			}
		}

		return out
	}

	t.Run("three-way merge touches only modified tables", func(t *testing.T) {
		t0 := doltdb.TableName{Name: "t_000"}
		t1 := doltdb.TableName{Name: "t_001"}

		tbl0, ok, err := ancRoot.GetTable(ctx, t0)
		require.NoError(t, err)
		require.True(t, ok)
		ourRoot, err := ancRoot.PutTable(ctx, t0, putRowIntoTable(t, ctx, tbl0, 2, 200))
		require.NoError(t, err)

		tbl1, ok, err := ancRoot.GetTable(ctx, t1)
		require.NoError(t, err)
		require.True(t, ok)
		theirRoot, err := ancRoot.PutTable(ctx, t1, putRowIntoTable(t, ctx, tbl1, 3, 300))
		require.NoError(t, err)

		cold, tcs := reloadColdRoots(t, ctx, baseCS, ancRoot, ourRoot, theirRoot)
		result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, cold[1], cold[2], cold[0], rootishValue{rv: cold[2]}, rootishValue{rv: cold[0]}, editor.Options{}, MergeOpts{})
		require.NoError(t, err)
		require.False(t, result.HasMergeArtifacts())

		assertNoUntouchedTableRead(t, tcs, untouchedExcept(t0, t1))
		assert.Equal(t, 1, len(result.Stats))
		assert.Equal(t, TableModified, result.Stats[t1].Operation)

		// Verify both edits are present in the merged root.
		mergedT0, ok, err := result.Root.GetTable(ctx, t0)
		require.NoError(t, err)
		require.True(t, ok)
		rd0, err := mergedT0.GetRowData(ctx)
		require.NoError(t, err)
		cnt0, err := rd0.Count()
		require.NoError(t, err)
		assert.Equal(t, uint64(2), cnt0)

		mergedT1, ok, err := result.Root.GetTable(ctx, t1)
		require.NoError(t, err)
		require.True(t, ok)
		rd1, err := mergedT1.GetRowData(ctx)
		require.NoError(t, err)
		cnt1, err := rd1.Count()
		require.NoError(t, err)
		assert.Equal(t, uint64(2), cnt1)
	})

	t.Run("asymmetric merge and cherry-pick skip our-only modified tables", func(t *testing.T) {
		// ourRoot modifies 50 tables; theirRoot modifies only t_149.
		ourRoot := ancRoot
		var ourModifiedHashes = make(map[doltdb.TableName]hash.Hash)
		for i := 0; i < 50; i++ {
			name := doltdb.TableName{Name: fmt.Sprintf("t_%03d", i)}
			tbl, ok, err := ourRoot.GetTable(ctx, name)
			require.NoError(t, err)
			require.True(t, ok)

			modTbl := putRowIntoTable(t, ctx, tbl, 99, int64(i))
			ourRoot, err = ourRoot.PutTable(ctx, name, modTbl)
			require.NoError(t, err)

			h, err := modTbl.HashOf()
			require.NoError(t, err)
			ourModifiedHashes[name] = h
		}

		t149 := doltdb.TableName{Name: "t_149"}
		tbl149, ok, err := ancRoot.GetTable(ctx, t149)
		require.NoError(t, err)
		require.True(t, ok)
		theirRoot, err := ancRoot.PutTable(ctx, t149, putRowIntoTable(t, ctx, tbl149, 2, 777))
		require.NoError(t, err)

		for _, isCherryPick := range []bool{false, true} {
			cold, tcs := reloadColdRoots(t, ctx, baseCS, ancRoot, ourRoot, theirRoot)
			result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, cold[1], cold[2], cold[0], rootishValue{rv: cold[2]}, rootishValue{rv: cold[0]}, editor.Options{}, MergeOpts{
				IsCherryPick: isCherryPick,
			})
			require.NoError(t, err)
			require.False(t, result.HasMergeArtifacts())

			// Neither completely untouched tables nor the 50 our-only tables (which have no FKs) are read.
			assertNoUntouchedTableRead(t, tcs, untouchedExcept(t149))
			assertNoUntouchedTableRead(t, tcs, ourModifiedHashes)
		}
	})

	t.Run("fk violation on unmodified child table is recorded without reading unrelated tables", func(t *testing.T) {
		p0 := doltdb.TableName{Name: "fk_parent_00"}
		c0 := doltdb.TableName{Name: "fk_child_00"}

		pTbl, ok, err := ancRoot.GetTable(ctx, p0)
		require.NoError(t, err)
		require.True(t, ok)

		// Delete parent row id=1 which fk_child_00 references.
		theirRoot, err := ancRoot.PutTable(ctx, p0, deleteRowFromTable(t, ctx, pTbl, 1))
		require.NoError(t, err)

		cold, tcs := reloadColdRoots(t, ctx, baseCS, ancRoot, ancRoot, theirRoot)
		result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, cold[1], cold[2], cold[0], rootishValue{rv: cold[2]}, rootishValue{rv: cold[0]}, editor.Options{}, MergeOpts{})
		require.NoError(t, err)

		assert.True(t, result.HasMergeArtifacts())
		assert.Equal(t, 1, result.CountOfTablesWithConstraintViolations())
		require.Contains(t, result.Stats, c0)
		assert.Equal(t, 1, result.Stats[c0].ConstraintViolations)

		// All other 19 FK pairs and all other tables must remain completely unread.
		assertNoUntouchedTableRead(t, tcs, untouchedExcept(p0, c0))
	})

	t.Run("one-sided fk change skips untouched fk validation and skips fk rewrite", func(t *testing.T) {
		t0 := doltdb.TableName{Name: "t_000"}
		t1 := doltdb.TableName{Name: "t_001"}
		t2 := doltdb.TableName{Name: "t_002"}

		ourFKColl, err := ancRoot.GetForeignKeyCollection(ctx)
		require.NoError(t, err)

		newFK := doltdb.ForeignKey{
			Name:                   "fk_ours_only",
			TableName:              t0,
			TableColumns:           []uint64{tableTags[t0][0]},
			ReferencedTableName:    t1,
			ReferencedTableColumns: []uint64{tableTags[t1][0]},
		}
		ourFKColl, err = ourFKColl.AddKeys(newFK)
		require.NoError(t, err)

		ourRoot, err := ancRoot.PutForeignKeyCollection(ctx, ourFKColl)
		require.NoError(t, err)

		tbl2, ok, err := ancRoot.GetTable(ctx, t2)
		require.NoError(t, err)
		require.True(t, ok)
		theirRoot, err := ancRoot.PutTable(ctx, t2, putRowIntoTable(t, ctx, tbl2, 2, 222))
		require.NoError(t, err)

		cold, tcs := reloadColdRoots(t, ctx, baseCS, ancRoot, ourRoot, theirRoot)
		result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, cold[1], cold[2], cold[0], rootishValue{rv: cold[2]}, rootishValue{rv: cold[0]}, editor.Options{}, MergeOpts{})
		require.NoError(t, err)

		assertNoUntouchedTableRead(t, tcs, untouchedExcept(t2))

		ourFKHash, err := ourRoot.GetForeignKeyCollectionHash(ctx)
		require.NoError(t, err)
		mergedFKHash, err := result.Root.GetForeignKeyCollectionHash(ctx)
		require.NoError(t, err)
		assert.Equal(t, ourFKHash, mergedFKHash)
	})

	t.Run("three-way fk merge does not load ancestor schemas for resolved fks and marks changed fk tables", func(t *testing.T) {
		t0 := doltdb.TableName{Name: "t_000"}
		t1 := doltdb.TableName{Name: "t_001"}
		t2 := doltdb.TableName{Name: "t_002"}
		t3 := doltdb.TableName{Name: "t_003"}

		baseFKs, err := ancRoot.GetForeignKeyCollection(ctx)
		require.NoError(t, err)

		ourFK := doltdb.ForeignKey{
			Name:                   "fk_our_added",
			TableName:              t0,
			TableColumns:           []uint64{tableTags[t0][0]},
			ReferencedTableName:    t1,
			ReferencedTableColumns: []uint64{tableTags[t1][0]},
		}
		ourFKs, err := baseFKs.AddKeys(ourFK)
		require.NoError(t, err)
		ourRoot, err := ancRoot.PutForeignKeyCollection(ctx, ourFKs)
		require.NoError(t, err)

		theirFK := doltdb.ForeignKey{
			Name:                   "fk_their_added",
			TableName:              t2,
			TableColumns:           []uint64{tableTags[t2][0]},
			ReferencedTableName:    t3,
			ReferencedTableColumns: []uint64{tableTags[t3][0]},
		}
		theirFKs, err := baseFKs.AddKeys(theirFK)
		require.NoError(t, err)
		theirRoot, err := ancRoot.PutForeignKeyCollection(ctx, theirFKs)
		require.NoError(t, err)

		cold, tcs := reloadColdRoots(t, ctx, baseCS, ancRoot, ourRoot, theirRoot)
		result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, cold[1], cold[2], cold[0], rootishValue{rv: cold[2]}, rootishValue{rv: cold[0]}, editor.Options{}, MergeOpts{})
		require.NoError(t, err)

		// Untouched non-FK tables must not be read from ancRoot (no GetAllSchemas scan).
		t100 := doltdb.TableName{Name: "t_100"}
		assert.False(t, tcs.wasRead(allTableHashes[t100]), "unrelated table t_100 should not be read during 3-way FK merge")

		mergedFKs, err := result.Root.GetForeignKeyCollection(ctx)
		require.NoError(t, err)
		assert.True(t, mergedFKs.Contains("fk_our_added", t0))
		assert.True(t, mergedFKs.Contains("fk_their_added", t2))

		// Table t2 had a new FK added from theirRoot, so it must be marked TableModified in Stats.
		require.Contains(t, result.Stats, t2)
		assert.Equal(t, TableModified, result.Stats[t2].Operation)
	})

	t.Run("rename ordering prefers delete-modify conflict over duplicate tag error", func(t *testing.T) {
		zOld := doltdb.TableName{Name: "t_149"}
		aNew := doltdb.TableName{Name: "a_renamed"}

		oldTbl, ok, err := ancRoot.GetTable(ctx, zOld)
		require.NoError(t, err)
		require.True(t, ok)

		// ourRoot modifies t_149; theirRoot renames t_149 -> a_renamed (lexicographically earlier!).
		ourRoot, err := ancRoot.PutTable(ctx, zOld, putRowIntoTable(t, ctx, oldTbl, 2, 999))
		require.NoError(t, err)

		theirRoot, err := ancRoot.RenameTable(ctx, zOld, aNew)
		require.NoError(t, err)

		cold, tcs := reloadColdRoots(t, ctx, baseCS, ancRoot, ourRoot, theirRoot)
		result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, cold[1], cold[2], cold[0], rootishValue{rv: cold[2]}, rootishValue{rv: cold[0]}, editor.Options{}, MergeOpts{
			KeepSchemaConflicts: true,
		})
		require.NoError(t, err)
		require.Len(t, result.SchemaConflicts, 1)
		assert.Equal(t, zOld, result.SchemaConflicts[0].TableName)
		assert.True(t, result.SchemaConflicts[0].ModifyDeleteConflict)

		assertNoUntouchedTableRead(t, tcs, untouchedExcept(zOld))
	})

	t.Run("implicitly creates new database schema when merging added table", func(t *testing.T) {
		newSchema := "brand_new_schema"
		newTblName := doltdb.TableName{Schema: newSchema, Name: "added_tbl"}
		newTbl, _ := buildSimpleTable(t, ctx, vrw, ns, nextTag, nextTag+1, [][2]int64{{1, 42}})
		nextTag += 2

		theirRoot, err := ancRoot.CreateDatabaseSchema(ctx, schema.DatabaseSchema{Name: newSchema})
		require.NoError(t, err)
		theirRoot, err = theirRoot.PutTable(ctx, newTblName, newTbl)
		require.NoError(t, err)

		cold, tcs := reloadColdRoots(t, ctx, baseCS, ancRoot, ancRoot, theirRoot)
		result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, cold[1], cold[2], cold[0], rootishValue{rv: cold[2]}, rootishValue{rv: cold[0]}, editor.Options{}, MergeOpts{})
		require.NoError(t, err)

		assertNoUntouchedTableRead(t, tcs, untouchedExcept())

		schemas, err := result.Root.GetDatabaseSchemas(ctx)
		require.NoError(t, err)
		foundSchema := false
		for _, s := range schemas {
			if s.Name == newSchema {
				foundSchema = true
			}
		}
		assert.True(t, foundSchema)

		hasTbl, err := result.Root.HasTable(ctx, newTblName)
		require.NoError(t, err)
		assert.True(t, hasTbl)
	})

	t.Run("rekey ancestor only inspects tables modified on both sides", func(t *testing.T) {
		t0 := doltdb.TableName{Name: "t_000"}
		tags := tableTags[t0]

		// Change PK on both sides from (id) to (v, id), with distinct row inserts.
		newSch := schema.MustSchemaFromCols(schema.NewColCollection(
			schema.NewColumn("id", tags[0], types.IntKind, true, schema.NotNullConstraint{}),
			schema.NewColumn("v", tags[1], types.IntKind, true, schema.NotNullConstraint{}),
		))
		require.NoError(t, newSch.SetPkOrdinals([]int{1, 0}))

		buildRekeyed := func(rows [][2]int64) *doltdb.Table {
			kd, vd := newSch.GetMapDescriptors(ns)
			m, err := prolly.NewMapFromTuples(ctx, ns, kd, vd)
			require.NoError(t, err)

			mut := m.Mutate()
			kb := val.NewTupleBuilder(kd, ns)
			vb := val.NewTupleBuilder(vd, ns)
			for _, r := range rows {
				kb.PutInt64(0, r[1]) // v
				kb.PutInt64(1, r[0]) // id
				k, err := kb.Build(ctx, ns.Pool())
				require.NoError(t, err)

				v, err := vb.Build(ctx, ns.Pool())
				require.NoError(t, err)

				require.NoError(t, mut.Put(ctx, k, v))
			}

			built, err := mut.Map(ctx)
			require.NoError(t, err)

			tbl, err := doltdb.NewTable(ctx, vrw, ns, newSch, durable.IndexFromProllyMap(built), nil, nil)
			require.NoError(t, err)

			return tbl
		}

		ourRoot, err := ancRoot.PutTable(ctx, t0, buildRekeyed([][2]int64{{1, 0}, {2, 20}}))
		require.NoError(t, err)
		theirRoot, err := ancRoot.PutTable(ctx, t0, buildRekeyed([][2]int64{{1, 0}, {3, 30}}))
		require.NoError(t, err)

		cold, tcs := reloadColdRoots(t, ctx, baseCS, ancRoot, ourRoot, theirRoot)
		result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, cold[1], cold[2], cold[0], rootishValue{rv: cold[2]}, rootishValue{rv: cold[0]}, editor.Options{}, MergeOpts{})
		require.NoError(t, err)
		require.False(t, result.HasMergeArtifacts())

		assertNoUntouchedTableRead(t, tcs, untouchedExcept(t0))

		mergedT0, ok, err := result.Root.GetTable(ctx, t0)
		require.NoError(t, err)
		require.True(t, ok)
		rd, err := mergedT0.GetRowData(ctx)
		require.NoError(t, err)
		cnt, err := rd.Count()
		require.NoError(t, err)
		assert.Equal(t, uint64(3), cnt)
	})

	t.Run("fulltext index drop removes orphaned pseudo-tables", func(t *testing.T) {
		docsName := doltdb.TableName{Name: "docs"}
		docsTbl, ok, err := ancRoot.GetTable(ctx, docsName)
		require.NoError(t, err)
		require.True(t, ok)

		docsSch, err := docsTbl.GetSchema(ctx)
		require.NoError(t, err)

		// On theirRoot, drop the Full-Text index and its pseudo-tables from docs.
		noFTSch := docsSch.Copy()
		_, err = noFTSch.Indexes().RemoveIndex("idx")
		require.NoError(t, err)

		theirDocsTbl, err := docsTbl.UpdateSchema(ctx, noFTSch)
		require.NoError(t, err)

		theirRoot, err := ancRoot.PutTable(ctx, docsName, theirDocsTbl)
		require.NoError(t, err)

		var pseudoNames []doltdb.TableName
		for _, n := range ftTables {
			if doltdb.IsFullTextTable(n.Name) {
				pseudoNames = append(pseudoNames, n)
			}
		}
		require.NotEmpty(t, pseudoNames)

		theirRoot, err = theirRoot.RemoveTables(ctx, true, true, pseudoNames...)
		require.NoError(t, err)

		cold, _ := reloadColdRoots(t, ctx, baseCS, ancRoot, ancRoot, theirRoot)
		result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, cold[1], cold[2], cold[0], rootishValue{rv: cold[2]}, rootishValue{rv: cold[0]}, editor.Options{}, MergeOpts{})
		require.NoError(t, err)

		for _, pn := range pseudoNames {
			exists, err := result.Root.HasTable(ctx, pn)
			require.NoError(t, err)
			assert.False(t, exists, "orphaned fulltext pseudo-table %s should be removed", pn)
		}
	})

	t.Run("RowMergePolicy and ReverifyAllConstraints disable delta skip", func(t *testing.T) {
		t0 := doltdb.TableName{Name: "t_000"}
		tbl0, ok, err := ancRoot.GetTable(ctx, t0)
		require.NoError(t, err)
		require.True(t, ok)

		// Both sides insert the exact same row (convergent edit): RowMergePolicy must still be called.
		modTbl := putRowIntoTable(t, ctx, tbl0, 2, 555)
		ourRoot, err := ancRoot.PutTable(ctx, t0, modTbl)
		require.NoError(t, err)
		theirRoot, err := ancRoot.PutTable(ctx, t0, modTbl)
		require.NoError(t, err)

		policyCalled := 0
		policy := func(_ *sql.Context, _ RowMergeInput) (val.Tuple, tree.RowMergeStatus, error) {
			policyCalled++
			return nil, tree.RowMergeDefer, nil
		}

		result, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, ourRoot, theirRoot, ancRoot, rootishValue{rv: theirRoot}, rootishValue{rv: ancRoot}, editor.Options{}, MergeOpts{
			RowMergePolicy: policy,
		})
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.Equal(t, 1, policyCalled)

		// ReverifyAllConstraints must run across all tables (not short-circuiting).
		emptyRoot, err := doltdb.EmptyRootValue(ctx, vrw, ns)
		require.NoError(t, err)

		reverifyRes, err := MergeRoots(ctx, doltdb.SimpleTableResolver{}, emptyRoot, ancRoot, emptyRoot, rootishValue{rv: ancRoot}, rootishValue{rv: emptyRoot}, editor.Options{}, MergeOpts{
			ReverifyAllConstraints: true,
		})
		require.NoError(t, err)
		assert.Greater(t, len(reverifyRes.Stats), 200)
	})
}

func TestMergeWouldStompChangesDelta(t *testing.T) {
	ctx := context.Background()
	storage := &chunks.TestStorage{}
	baseCS := storage.NewViewWithDefaultFormat()
	vrw := types.NewValueStore(baseCS)
	ns := tree.NewNodeStore(baseCS)

	headRoot, err := doltdb.EmptyRootValue(ctx, vrw, ns)
	require.NoError(t, err)

	var nextTag uint64 = 5000
	tableHashes := make(map[doltdb.TableName]hash.Hash)
	for i := 0; i < 200; i++ {
		name := doltdb.TableName{Name: fmt.Sprintf("t_%03d", i)}
		tbl, _ := buildSimpleTable(t, ctx, vrw, ns, nextTag, nextTag+1, [][2]int64{{1, int64(i)}})
		nextTag += 2

		headRoot, err = headRoot.PutTable(ctx, name, tbl)
		require.NoError(t, err)

		h, err := tbl.HashOf()
		require.NoError(t, err)
		tableHashes[name] = h
	}

	makeCommit := func(r doltdb.RootValue) *doltdb.Commit {
		meta, err := datas.NewCommitMeta("test", "test@example.com", "msg")
		require.NoError(t, err)

		cm, err := doltdb.NewDanglingCommit(ctx, r, nil, meta)
		require.NoError(t, err)

		return cm
	}

	t.Run("clean working set short-circuits in O(1)", func(t *testing.T) {
		mergeCm := makeCommit(headRoot)
		coldHead, tcs := reloadColdRoot(t, ctx, baseCS, headRoot)

		stomped, diffs, err := MergeWouldStompChanges(ctx, doltdb.Roots{
			Head:    coldHead,
			Staged:  coldHead,
			Working: coldHead,
		}, mergeCm)
		require.NoError(t, err)
		assert.Empty(t, stomped)
		assert.Empty(t, diffs)
		assert.Equal(t, 0, tcs.totalReads(), "clean working set should perform zero chunk reads")
	})

	t.Run("dirty working set probes only dirty tables in merge commit", func(t *testing.T) {
		t0 := doltdb.TableName{Name: "t_000"}        // modified in both working and merge -> stomped
		t1 := doltdb.TableName{Name: "t_001"}        // modified only in working -> not stomped
		t2 := doltdb.TableName{Name: "t_002"}        // deleted in working, modified in merge -> stomped
		t3 := doltdb.TableName{Name: "t_003"}        // deleted in working, unchanged in merge -> not stomped
		tAddBoth := doltdb.TableName{Name: "a_both"} // added in both -> stomped
		tAddWork := doltdb.TableName{Name: "a_work"} // added only in working -> not stomped

		tbl0, _, err := headRoot.GetTable(ctx, t0)
		require.NoError(t, err)
		tbl1, _, err := headRoot.GetTable(ctx, t1)
		require.NoError(t, err)
		tbl2, _, err := headRoot.GetTable(ctx, t2)
		require.NoError(t, err)

		addTblA, _ := buildSimpleTable(t, ctx, vrw, ns, nextTag, nextTag+1, [][2]int64{{1, 1}})
		nextTag += 2
		addTblB, _ := buildSimpleTable(t, ctx, vrw, ns, nextTag, nextTag+1, [][2]int64{{1, 2}})
		nextTag += 2

		workingRoot, err := headRoot.PutTable(ctx, t0, putRowIntoTable(t, ctx, tbl0, 2, 10))
		require.NoError(t, err)
		workingRoot, err = workingRoot.PutTable(ctx, t1, putRowIntoTable(t, ctx, tbl1, 2, 20))
		require.NoError(t, err)
		workingRoot, err = workingRoot.RemoveTables(ctx, true, true, t2, t3)
		require.NoError(t, err)
		workingRoot, err = workingRoot.PutTable(ctx, tAddBoth, addTblA)
		require.NoError(t, err)
		workingRoot, err = workingRoot.PutTable(ctx, tAddWork, addTblB)
		require.NoError(t, err)

		mergeRoot, err := headRoot.PutTable(ctx, t0, putRowIntoTable(t, ctx, tbl0, 3, 30))
		require.NoError(t, err)
		mergeRoot, err = mergeRoot.PutTable(ctx, t2, putRowIntoTable(t, ctx, tbl2, 3, 40))
		require.NoError(t, err)
		mergeRoot, err = mergeRoot.PutTable(ctx, tAddBoth, addTblA)
		require.NoError(t, err)

		cold, tcs := reloadColdRoots(t, ctx, baseCS, headRoot, workingRoot, mergeRoot)
		mergeCm := makeCommit(cold[2])
		tcs.reset()

		stomped, diffs, err := MergeWouldStompChanges(ctx, doltdb.Roots{
			Head:    cold[0],
			Staged:  cold[0],
			Working: cold[1],
		}, mergeCm)
		require.NoError(t, err)

		assert.ElementsMatch(t, []doltdb.TableName{t0, t2, tAddBoth}, stomped)
		assert.Len(t, diffs, 6)
		assert.True(t, diffs[t2].IsEmpty())
		assert.True(t, diffs[t3].IsEmpty())

		// Untouched table chunks must never be read.
		untouched := make(map[doltdb.TableName]hash.Hash)
		for name, h := range tableHashes {
			if name != t0 && name != t1 && name != t2 && name != t3 {
				untouched[name] = h
			}
		}

		assertNoUntouchedTableRead(t, tcs, untouched)
	})
}
