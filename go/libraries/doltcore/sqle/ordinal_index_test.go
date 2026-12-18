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

package sqle

import (
	"context"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
)

func TestDoltOrdinalIndex(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11900
	ctx := context.Background()
	dEnv := CreateTestEnv()
	defer dEnv.DoltDB(ctx).Close()

	db, err := NewDatabase(ctx, "dolt", dEnv.DbData(ctx), editor.Options{})
	require.NoError(t, err)
	engine, sqlCtx, err := NewTestEngine(dEnv, ctx, db)
	require.NoError(t, err)

	mustExec := func(t *testing.T, query string) {
		t.Helper()
		_, err := QueryRows(sqlCtx, engine, query)
		require.NoError(t, err)
	}
	mustTable := func(t *testing.T, name string) (sql.Table, map[string]sql.Index) {
		t.Helper()
		tbl, ok, err := db.GetTableInsensitive(sqlCtx, name)
		require.NoError(t, err)
		require.True(t, ok)
		return tbl, mustIndexesByID(t, sqlCtx, tbl.(sql.IndexAddressableTable))
	}

	mustExec(t, `CREATE TABLE items (
		id INT PRIMARY KEY,
		grp INT,
		code VARCHAR(16),
		val VARCHAR(32),
		KEY idx_grp (grp),
		UNIQUE KEY idx_code (code),
		KEY idx_val_prefix (val(4)),
		FULLTEXT KEY idx_ft (val)
	)`)
	mustExec(t, `INSERT INTO items VALUES
		(3, 20, 'c3', 'charlie-long'),
		(1, 10, 'a1', 'alpha-long'),
		(4, NULL, 'd4', 'delta-long'),
		(2, 10, 'b2', 'bravo-long')
	`)

	t.Run("primary and secondary indexes", func(t *testing.T) {
		tbl, indexes := mustTable(t, "items")
		idxTbl := tbl.(sql.IndexAddressableTable)

		expectedByPK := []sql.Row{
			{int32(1), int32(10), "a1", "alpha-long"},
			{int32(2), int32(10), "b2", "bravo-long"},
			{int32(3), int32(20), "c3", "charlie-long"},
			{int32(4), nil, "d4", "delta-long"},
		}
		require.Equal(t, expectedByPK, mustReadOrdinalRows(t, sqlCtx, idxTbl, indexes["PRIMARY"]))

		// Non-covering read fetches non-indexed columns from the primary tree.
		expectedByGrp := []sql.Row{expectedByPK[3], expectedByPK[0], expectedByPK[1], expectedByPK[2]}
		require.Equal(t, expectedByGrp, mustReadOrdinalRows(t, sqlCtx, idxTbl, indexes["idx_grp"]))

		// Covering read returns only the projected columns in index order.
		projRaw, err := tbl.(sql.ProjectedTable).WithProjections(sqlCtx, []string{"id", "grp"})
		require.NoError(t, err)
		projTbl := projRaw.(sql.IndexAddressableTable)
		projIndexes := mustIndexesByID(t, sqlCtx, projTbl)
		require.Equal(t, []sql.Row{
			{int32(4), nil},
			{int32(1), int32(10)},
			{int32(2), int32(10)},
			{int32(3), int32(20)},
		}, mustReadOrdinalRows(t, sqlCtx, projTbl, projIndexes["idx_grp"]))

		require.Equal(t, expectedByPK, mustReadOrdinalRows(t, sqlCtx, idxTbl, indexes["idx_code"]))
		require.Equal(t, expectedByPK, mustReadOrdinalRows(t, sqlCtx, idxTbl, indexes["idx_val_prefix"]))
		_, supported, err := indexes["idx_val_prefix"].(sql.OrdinalIndex).OrdinalRanges(sqlCtx, sql.MySQLRangeCollection{})
		require.NoError(t, err)
		require.False(t, supported)

		_, supported, err = indexes["idx_ft"].(sql.OrdinalIndex).OrdinalCount(sqlCtx)
		require.NoError(t, err)
		require.False(t, supported)
	})

	t.Run("excluded index types", func(t *testing.T) {
		mustExec(t, `CREATE TABLE kl_sec (a INT, b INT, KEY idx_a (a))`)
		mustExec(t, `INSERT INTO kl_sec VALUES (1, 10), (1, 10), (2, 20)`)
		_, klIndexes := mustTable(t, "kl_sec")
		_, supported, err := klIndexes["idx_a"].(sql.OrdinalIndex).OrdinalCount(sqlCtx)
		require.NoError(t, err)
		require.False(t, supported)

		mustExec(t, `CREATE TABLE sp_tbl (id INT PRIMARY KEY, pt POINT NOT NULL, SPATIAL KEY idx_pt (pt))`)
		mustExec(t, `INSERT INTO sp_tbl VALUES (1, POINT(0, 0))`)
		_, spIndexes := mustTable(t, "sp_tbl")
		_, supported, err = spIndexes["idx_pt"].(sql.OrdinalIndex).OrdinalCount(sqlCtx)
		require.NoError(t, err)
		require.False(t, supported)

		mustExec(t, `CREATE TABLE partial_tbl (id INT PRIMARY KEY, v INT, KEY idx_partial (v))`)
		addIndexPredicate(t, sqlCtx, "partial_tbl", "idx_partial", "v > 0")
		mustExec(t, `INSERT INTO partial_tbl VALUES (1, -1), (2, 1)`)
		_, partIndexes := mustTable(t, "partial_tbl")
		_, supported, err = partIndexes["idx_partial"].(sql.OrdinalIndex).OrdinalCount(sqlCtx)
		require.NoError(t, err)
		require.False(t, supported)
		_, supported, err = partIndexes["idx_partial"].(sql.OrdinalIndex).OrdinalRanges(sqlCtx, sql.MySQLRangeCollection{})
		require.NoError(t, err)
		require.False(t, supported)
	})

	t.Run("uncommitted edits disable both primary and secondary indexes", func(t *testing.T) {
		mustExec(t, `BEGIN`)
		defer mustExec(t, `ROLLBACK`)
		mustExec(t, `INSERT INTO items VALUES (5, 30, 'e5', 'echo-long')`)

		_, indexes := mustTable(t, "items")
		for _, name := range []string{"PRIMARY", "idx_grp", "idx_code"} {
			ordIdx := indexes[name].(sql.OrdinalIndex)
			_, supported, err := ordIdx.OrdinalCount(sqlCtx)
			require.NoError(t, err)
			require.False(t, supported, "expected index %s to report unsupported with uncommitted edits", name)
			_, supported, err = ordIdx.OrdinalRanges(sqlCtx, sql.MySQLRangeCollection{})
			require.NoError(t, err)
			require.False(t, supported, "expected OrdinalRanges on %s to report unsupported with uncommitted edits", name)
		}
	})
}

// mustIndexesByID returns the indexes of |tbl| keyed by index ID.
func mustIndexesByID(t *testing.T, ctx *sql.Context, tbl sql.IndexAddressableTable) map[string]sql.Index {
	t.Helper()
	idxs, err := tbl.GetIndexes(ctx)
	require.NoError(t, err)
	out := make(map[string]sql.Index, len(idxs))
	for _, idx := range idxs {
		out[idx.ID()] = idx
	}
	return out
}

// mustReadOrdinalRows reads every row of |tbl| through |idx| by ordinal.
func mustReadOrdinalRows(t *testing.T, ctx *sql.Context, tbl sql.IndexAddressableTable, idx sql.Index) []sql.Row {
	t.Helper()
	ordIdx, ok := idx.(sql.OrdinalIndex)
	require.True(t, ok, "index %s should implement sql.OrdinalIndex", idx.ID())

	cnt, supported, err := ordIdx.OrdinalCount(ctx)
	require.NoError(t, err)
	require.True(t, supported, "index %s should report supported", idx.ID())

	rows := make([]sql.Row, 0, cnt)
	for ord := range cnt {
		lookup, err := ordIdx.OrdinalLookup(ctx, ord)
		require.NoError(t, err)
		indexed := tbl.IndexedAccess(ctx, lookup)
		partIter, err := indexed.LookupPartitions(ctx, lookup)
		require.NoError(t, err)
		part, err := partIter.Next(ctx)
		require.NoError(t, err)
		rowIter, err := indexed.PartitionRows(ctx, part)
		require.NoError(t, err)
		got, err := sql.RowIterToRows(ctx, rowIter)
		require.NoError(t, err)
		require.NoError(t, partIter.Close(ctx))
		require.Len(t, got, 1)
		rows = append(rows, got[0])
	}
	return rows
}
