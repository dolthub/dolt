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

	t.Run("context canceled", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		ns := tree.NewTestNodeStore()

		fromSch := schema.MustSchemaFromCols(schema.NewColCollection(
			schema.NewColumn("a", 1, types.IntKind, true, schema.NotNullConstraint{}),
			schema.NewColumn("b", 2, types.IntKind, false),
		))
		toSch := schema.MustSchemaFromCols(schema.NewColCollection(
			schema.NewColumn("a", 1, types.IntKind, false),
			schema.NewColumn("b", 2, types.IntKind, true, schema.NotNullConstraint{}),
		))

		fromMap := newIntMap(t, ctx, ns, fromSch, [][]int64{{1}, {2}}, [][]int64{{10}, {20}})
		toMap := newIntMap(t, ctx, ns, toSch, [][]int64{{10}, {20}}, [][]int64{{1}, {2}})

		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, _, _, _, _, _, _, err := rekeyPrimaryIndexes(
			canceled,
			durable.IndexFromProllyMap(fromMap),
			durable.IndexFromProllyMap(toMap),
			fromSch,
			toSch,
		)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func newIntMap(t *testing.T, ctx context.Context, ns tree.NodeStore, sch schema.Schema, keys, vals [][]int64) prolly.Map {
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
			vb.PutInt64(j, v)
		}
		vt, err := vb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		tuples = append(tuples, kt, vt)
	}
	m, err := prolly.NewMapFromTuples(ctx, ns, kd, vd, tuples...)
	require.NoError(t, err)
	return m
}
