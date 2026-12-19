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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func TestRekeyPrimaryIndexes(t *testing.T) {
	t.Parallel()

	fromSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("a", 1, types.IntKind, true, schema.NotNullConstraint{}),
		schema.NewColumn("b", 2, types.IntKind, false),
	))
	toSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("a", 1, types.IntKind, false),
		schema.NewColumn("b", 2, types.IntKind, true, schema.NotNullConstraint{}),
	))

	t.Run("aborts when context is canceled", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		ns := tree.NewTestNodeStore()

		fromMap := newNullableIntMap(t, ctx, ns, fromSch, [][]int64{{1}, {2}}, [][]*int64{{intPtr(10)}, {intPtr(20)}})
		toMap := newNullableIntMap(t, ctx, ns, toSch, [][]int64{{10}, {20}}, [][]*int64{{intPtr(1)}, {intPtr(2)}})

		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err := RekeyPrimaryIndexes(
			canceled,
			durable.IndexFromProllyMap(fromMap),
			durable.IndexFromProllyMap(toMap),
			fromSch,
			toSch,
		)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("partitions colliding and null target keys into unmatched", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		ns := tree.NewTestNodeStore()

		// Rows (1, 5), (2, 5), (3, NULL), (4, 5), (5, 9): rows 1, 2, 4 collide
		// on b=5, row 3 has NULL b after dupMut is non-empty, row 5 pairs cleanly.
		fromMap := newNullableIntMap(t, ctx, ns, fromSch,
			[][]int64{{1}, {2}, {3}, {4}, {5}},
			[][]*int64{{intPtr(5)}, {intPtr(5)}, {nil}, {intPtr(5)}, {intPtr(9)}},
		)
		toMap := newNullableIntMap(t, ctx, ns, toSch,
			[][]int64{{5}, {9}},
			[][]*int64{{intPtr(1)}, {intPtr(5)}},
		)

		res, err := RekeyPrimaryIndexes(
			ctx,
			durable.IndexFromProllyMap(fromMap),
			durable.IndexFromProllyMap(toMap),
			fromSch,
			toSch,
		)
		require.NoError(t, err)
		require.Equal(t, UnmatchedKeyConflict, res.Unmatched)
		require.NotNil(t, res.FromUnmatched)
		require.Nil(t, res.ToUnmatched)

		rekeyedCount, err := res.From.Count()
		require.NoError(t, err)
		require.Equal(t, uint64(1), rekeyedCount)

		unmatchedCount, err := res.FromUnmatched.Count()
		require.NoError(t, err)
		require.Equal(t, uint64(4), unmatchedCount)
	})
}

func intPtr(v int64) *int64 { return &v }

func newNullableIntMap(t *testing.T, ctx context.Context, ns tree.NodeStore, sch schema.Schema, keys [][]int64, vals [][]*int64) prolly.Map {
	t.Helper()
	kd, vd := sch.GetMapDescriptors(ns)
	kb := val.NewTupleBuilder(kd, ns)
	vb := val.NewTupleBuilder(vd, ns)
	tuples := make([]val.Tuple, 0, len(keys)*2)
	for i := range keys {
		for j, v := range keys[i] {
			kb.PutInt64(j, v)
		}
		kt, err := kb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		for j, v := range vals[i] {
			if v != nil {
				vb.PutInt64(j, *v)
			}
		}
		vt, err := vb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		tuples = append(tuples, kt, vt)
	}
	m, err := prolly.NewMapFromTuples(ctx, ns, kd, vd, tuples...)
	require.NoError(t, err)
	return m
}
