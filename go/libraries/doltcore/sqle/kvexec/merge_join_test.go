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

package kvexec

import (
	"fmt"
	"slices"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	storetypes "github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

// mergeJoinTestRow is a row of a table (id bigint primary key, v bigint, key (v)). A nil |v| is NULL.
type mergeJoinTestRow struct {
	id int64
	v  any
}

// TestMergeJoinNullOrder tests merge joins between indexes that order NULLs differently. MySQL syntax cannot define such
// indexes, so the test builds them directly.
func TestMergeJoinNullOrder(t *testing.T) {
	left := []mergeJoinTestRow{{1, nil}, {2, nil}, {3, int64(1)}, {4, int64(2)}, {5, int64(2)}, {6, int64(4)}}
	right := []mergeJoinTestRow{{11, nil}, {12, nil}, {13, int64(0)}, {14, int64(2)}, {15, int64(2)}, {16, int64(3)}, {17, int64(4)}}

	matched := []sql.Row{
		{int64(4), int64(2), int64(14), int64(2)},
		{int64(4), int64(2), int64(15), int64(2)},
		{int64(5), int64(2), int64(14), int64(2)},
		{int64(5), int64(2), int64(15), int64(2)},
		{int64(6), int64(4), int64(17), int64(4)},
	}
	unmatchedLeft := []sql.Row{
		{int64(1), nil, nil, nil},
		{int64(2), nil, nil, nil},
		{int64(3), int64(1), nil, nil},
	}

	for _, leftNullsLast := range []bool{false, true} {
		for _, rightNullsLast := range []bool{false, true} {
			for _, isLeftJoin := range []bool{false, true} {
				for _, isReversed := range []bool{false, true} {
					name := fmt.Sprintf("leftNullsLast=%t/rightNullsLast=%t/leftJoin=%t/reversed=%t",
						leftNullsLast, rightNullsLast, isLeftJoin, isReversed)
					t.Run(name, func(t *testing.T) {
						ctx := sql.NewEmptyContext()
						ns := tree.NewTestNodeStore()
						leftState := newMergeJoinTestState(t, ctx, ns, 100, leftNullsLast, isReversed, left)
						rightState := newMergeJoinTestState(t, ctx, ns, 200, rightNullsLast, isReversed, right)
						projections := slices.Concat(leftState.tags, rightState.tags)

						filter := expression.NewEquals(
							expression.NewGetField(1, types.Int64, "v", true),
							expression.NewGetField(3, types.Int64, "v", true),
						)
						comparison, ok := mergeComparer(ctx, filter, leftState, rightState, projections)
						require.True(t, ok)

						joiner := newRowJoiner(ctx, []schema.Schema{leftState.priSch, rightState.priSch},
							[]int{len(leftState.tags)}, projections, []tree.NodeStore{ns, ns})
						iter, err := newMergeKvIter(leftState, rightState, joiner, comparison, []sql.Expression{filter}, isLeftJoin, false)
						require.NoError(t, err)
						iter.isReversed = isReversed

						rows, err := sql.RowIterToRows(ctx, iter)
						require.NoError(t, err)

						expected := matched
						if isLeftJoin {
							expected = slices.Concat(matched, unmatchedLeft)
						}
						require.ElementsMatch(t, expected, rows)
					})
				}
			}
		}
	}
}

// newMergeJoinTestState returns one side of a merge join that reads |rows| from a covering index on v.
func newMergeJoinTestState(t *testing.T, ctx *sql.Context, ns tree.NodeStore, firstTag uint64, nullsLast, reversed bool, rows []mergeJoinTestRow) mergeState {
	idTag, vTag := firstTag, firstTag+1
	sch, err := schema.SchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", idTag, storetypes.IntKind, true, schema.NotNullConstraint{}),
		schema.NewColumn("v", vTag, storetypes.IntKind, false),
	))
	require.NoError(t, err)
	idx, err := sch.Indexes().AddIndexByColTags("v_idx", []uint64{vTag}, nil, schema.IndexProperties{
		ColumnOrders: []sql.IndexColumnOrder{{NullsLast: nullsLast}},
	})
	require.NoError(t, err)
	idxSch := idx.Schema()

	keyDesc, valDesc := idxSch.GetMapDescriptors(ns)
	keyBld := val.NewTupleBuilder(keyDesc, ns)
	var keys []val.Tuple
	for _, row := range rows {
		require.NoError(t, tree.PutField(ctx, ns, keyBld, 0, row.v))
		require.NoError(t, tree.PutField(ctx, ns, keyBld, 1, row.id))
		key, err := keyBld.Build(ctx, ns.Pool())
		require.NoError(t, err)
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b val.Tuple) int {
		cmp, err := keyDesc.Compare(ctx, a, b)
		require.NoError(t, err)
		return cmp
	})
	// Guard against the index silently ignoring its NULL order, which would make the test vacuous.
	require.Equal(t, !nullsLast, keys[0].FieldIsNull(0))
	require.Equal(t, nullsLast, keys[len(keys)-1].FieldIsNull(0))

	var tuples []val.Tuple
	for _, key := range keys {
		tuples = append(tuples, key, val.EmptyTuple)
	}
	m, err := prolly.NewMapFromTuples(ctx, ns, keyDesc, valDesc, tuples...)
	require.NoError(t, err)

	iterAll := m.IterAll
	if reversed {
		iterAll = m.IterAllReverse
	}
	iter, err := iterAll(ctx)
	require.NoError(t, err)

	return mergeState{iter: iter, priSch: idxSch, idxSch: idxSch, idxMap: m, tags: []uint64{idTag, vTag}}
}
