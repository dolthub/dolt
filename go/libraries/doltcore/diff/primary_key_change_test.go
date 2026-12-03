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

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

type readOnlyNodeStore struct {
	tree.NodeStore
	t *testing.T
}

func (r readOnlyNodeStore) Write(_ context.Context, _ *tree.Node) (hash.Hash, error) {
	r.t.Helper()
	r.t.Fatal("unexpected Write to base NodeStore during read-only alignment")
	return hash.Hash{}, nil
}

func (r readOnlyNodeStore) WriteBytes(_ context.Context, _ []byte) (hash.Hash, error) {
	r.t.Helper()
	r.t.Fatal("unexpected WriteBytes to base NodeStore during read-only alignment")
	return hash.Hash{}, nil
}

func TestPlanKeyMatch(t *testing.T) {
	t.Parallel()
	aPK := schema.NewColumn("a", 1, types.IntKind, true, schema.NotNullConstraint{})
	aRetagged := schema.NewColumn("a", 99, types.IntKind, true, schema.NotNullConstraint{})
	bNonPK := schema.NewColumn("b", 2, types.IntKind, false)
	bPK := schema.NewColumn("b", 2, types.IntKind, true, schema.NotNullConstraint{})
	cPK := schema.NewColumn("c", 3, types.IntKind, true, schema.NotNullConstraint{})
	aNonPK := schema.NewColumn("a", 1, types.IntKind, false)

	base := schema.MustSchemaFromCols(schema.NewColCollection(aPK, bNonPK))
	retagged := schema.MustSchemaFromCols(schema.NewColCollection(aRetagged, bNonPK))
	rekey := schema.MustSchemaFromCols(schema.NewColCollection(aNonPK, bPK))
	disjoint := schema.MustSchemaFromCols(schema.NewColCollection(cPK))
	keyless := schema.MustSchemaFromCols(schema.NewColCollection(aNonPK, bNonPK))

	cases := []struct {
		name     string
		from, to schema.Schema
		want     KeyMatchMode
	}{
		{name: "identical keys", from: base, to: base, want: KeyMatchDirect},
		{name: "empty from", from: schema.EmptySchema, to: base, want: KeyMatchDirect},
		{name: "both keyless", from: keyless, to: keyless, want: KeyMatchDirect},
		{name: "retagged key", from: base, to: retagged, want: KeyMatchDirect},
		{name: "rekey to existing column", from: base, to: rekey, want: KeyMatchRekey},
		{name: "disjoint keys", from: base, to: disjoint, want: KeyMatchDisjoint},
		{name: "keyed to keyless", from: base, to: keyless, want: KeyMatchDisjoint},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := PlanKeyMatch(tc.from, tc.to)
			require.NoError(t, err)
			require.Equal(t, tc.want, plan.Mode)
		})
	}
}

func TestAlignPrimaryKeys(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ns := tree.NewTestNodeStore()

	aPK := schema.NewColumn("a", 1, types.IntKind, true, schema.NotNullConstraint{})
	bNonPK := schema.NewColumn("b", 2, types.IntKind, false)
	aNonPK := schema.NewColumn("a", 1, types.IntKind, false)
	bPK := schema.NewColumn("b", 2, types.IntKind, true, schema.NotNullConstraint{})
	cPK := schema.NewColumn("c", 3, types.IntKind, true, schema.NotNullConstraint{})

	fromSch := schema.MustSchemaFromCols(schema.NewColCollection(aPK, bNonPK))
	toSch := schema.MustSchemaFromCols(schema.NewColCollection(aNonPK, bPK))

	t.Run("duplicate and null keys stay unpaired", func(t *testing.T) {
		fromMap := newTestIntMap(t, ctx, ns, fromSch, [][]any{{1}, {2}, {3}, {4}}, [][]any{{10}, {10}, {nil}, {20}})
		toMap := newTestIntMap(t, ctx, ns, toSch, [][]any{{20}}, [][]any{{4}})

		aligned, err := AlignPrimaryKeys(ctx, fromMap, toMap, fromSch, toSch)
		require.NoError(t, err)
		require.Equal(t, UnmatchedKeyConflict, aligned.Unmatched)
		require.Equal(t, 3, aligned.From.UnpairedCount)
		require.Equal(t, 0, aligned.To.UnpairedCount)

		cnt, err := aligned.From.Map.Count()
		require.NoError(t, err)
		require.Equal(t, 1, cnt)
	})

	t.Run("no common key unpairs every row", func(t *testing.T) {
		fromMap := newTestIntMap(t, ctx, ns, fromSch, [][]any{{1}, {2}}, [][]any{{10}, {20}})
		otherSch := schema.MustSchemaFromCols(schema.NewColCollection(cPK))
		toMap := newTestIntMap(t, ctx, ns, otherSch, [][]any{{100}}, [][]any{{}})

		aligned, err := AlignPrimaryKeys(ctx, fromMap, toMap, fromSch, otherSch)
		require.NoError(t, err)
		require.Equal(t, UnmatchedDisjointKeys, aligned.Unmatched)
		require.Equal(t, 2, aligned.From.UnpairedCount)
		require.Equal(t, 1, aligned.To.UnpairedCount)
		cnt, err := aligned.From.Map.Count()
		require.NoError(t, err)
		require.Equal(t, 0, cnt)
	})

	t.Run("keyed and keyless unpair every row", func(t *testing.T) {
		fromMap := newTestIntMap(t, ctx, ns, fromSch, [][]any{{1}}, [][]any{{10}})
		keylessSch := schema.MustSchemaFromCols(schema.NewColCollection(aNonPK, bNonPK))
		toMap := newTestIntMap(t, ctx, ns, keylessSch, nil, nil)

		aligned, err := AlignPrimaryKeys(ctx, fromMap, toMap, fromSch, keylessSch)
		require.NoError(t, err)
		// Only one side has rows, so nothing could have paired (no warning).
		require.Equal(t, UnmatchedNone, aligned.Unmatched)
		require.True(t, aligned.DisjointKeys)
		require.Equal(t, 1, aligned.From.UnpairedCount)
		require.Equal(t, 0, aligned.To.UnpairedCount)
	})

	t.Run("rekeying never writes to the base node store", func(t *testing.T) {
		fromMap := newTestIntMap(t, ctx, ns, fromSch, [][]any{{1}, {2}}, [][]any{{10}, {20}})
		toMap := newTestIntMap(t, ctx, ns, toSch, [][]any{{10}, {20}}, [][]any{{1}, {2}})
		roBase := readOnlyNodeStore{NodeStore: ns, t: t}
		roFrom := prolly.NewMap(fromMap.Node(), roBase, fromMap.KeyDesc(), fromMap.ValDesc())
		roTo := prolly.NewMap(toMap.Node(), roBase, toMap.KeyDesc(), toMap.ValDesc())

		aligned, err := AlignPrimaryKeys(ctx, roFrom, roTo, fromSch, toSch)
		require.NoError(t, err)
		require.Equal(t, UnmatchedNone, aligned.Unmatched)
		cnt, err := aligned.From.Map.Count()
		require.NoError(t, err)
		require.Equal(t, 2, cnt)
	})

	t.Run("canceled context stops rekey", func(t *testing.T) {
		fromMap := newTestIntMap(t, ctx, ns, fromSch, [][]any{{1}, {2}}, [][]any{{10}, {20}})
		toMap := newTestIntMap(t, ctx, ns, toSch, [][]any{{10}}, [][]any{{1}})

		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err := AlignPrimaryKeys(canceled, fromMap, toMap, fromSch, toSch)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestStoredValueOrdinals(t *testing.T) {
	t.Parallel()
	pk := schema.NewColumn("pk", 1, types.IntKind, true, schema.NotNullConstraint{})
	vCol := schema.NewColumn("v", 2, types.IntKind, false)
	vCol.Virtual = true
	bCol := schema.NewColumn("b", 3, types.IntKind, false)
	cCol := schema.NewColumn("c", 4, types.IntKind, false)

	fromSch := schema.MustSchemaFromCols(schema.NewColCollection(pk, vCol, bCol))
	toSch := schema.MustSchemaFromCols(schema.NewColCollection(pk, vCol, cCol, bCol))

	_, raw, err := schema.MapSchemaBasedOnTagAndName(fromSch, toSch)
	require.NoError(t, err)
	got := storedValueOrdinals(fromSch, toSch, raw)
	// from stored non-PK: [b]; to stored non-PK: [c (0), b (1)].
	require.Equal(t, val.OrdinalMapping{1}, got)
}

func newTestIntMap(t *testing.T, ctx context.Context, ns tree.NodeStore, sch schema.Schema, keys, vals [][]any) prolly.Map {
	t.Helper()
	kd, vd := sch.GetMapDescriptors(ns)
	m, err := prolly.NewMapFromTuples(ctx, ns, kd, vd)
	require.NoError(t, err)
	mut := m.Mutate()
	kb, vb := val.NewTupleBuilder(kd, ns), val.NewTupleBuilder(vd, ns)
	for i := range keys {
		for j, v := range keys[i] {
			if v != nil {
				kb.PutInt64(j, int64(v.(int)))
			}
		}
		for j, v := range vals[i] {
			if v != nil {
				vb.PutInt64(j, int64(v.(int)))
			}
		}
		k, err := kb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		v, err := vb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		require.NoError(t, mut.Put(ctx, k, v))
	}
	res, err := mut.Map(ctx)
	require.NoError(t, err)
	return res
}
