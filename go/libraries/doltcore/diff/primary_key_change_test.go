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

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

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

		fromAligned, toAligned, err := AlignPrimaryKeys(ctx, AlignedMap{Map: fromMap, Sch: fromSch}, AlignedMap{Map: toMap, Sch: toSch})
		require.NoError(t, err)
		require.False(t, fromAligned.NoCommonKey)
		require.Equal(t, 3, fromAligned.UnpairedCount)
		require.Equal(t, 0, toAligned.UnpairedCount)

		cnt, err := fromAligned.Map.Count()
		require.NoError(t, err)
		require.Equal(t, 1, cnt)
	})

	t.Run("no common key unpairs every row", func(t *testing.T) {
		fromMap := newTestIntMap(t, ctx, ns, fromSch, [][]any{{1}, {2}}, [][]any{{10}, {20}})
		otherSch := schema.MustSchemaFromCols(schema.NewColCollection(cPK))
		toMap := newTestIntMap(t, ctx, ns, otherSch, [][]any{{100}}, [][]any{{}})

		fromAligned, toAligned, err := AlignPrimaryKeys(ctx, AlignedMap{Map: fromMap, Sch: fromSch}, AlignedMap{Map: toMap, Sch: otherSch})
		require.NoError(t, err)
		require.True(t, fromAligned.NoCommonKey)
		require.True(t, toAligned.NoCommonKey)
		require.Equal(t, 2, fromAligned.UnpairedCount)
		require.Equal(t, 1, toAligned.UnpairedCount)
		cnt, err := fromAligned.Map.Count()
		require.NoError(t, err)
		require.Equal(t, 0, cnt)
	})

	t.Run("keyed and keyless unpair every row", func(t *testing.T) {
		fromMap := newTestIntMap(t, ctx, ns, fromSch, [][]any{{1}}, [][]any{{10}})
		keylessSch := schema.MustSchemaFromCols(schema.NewColCollection(aNonPK, bNonPK))
		kd, vd := keylessSch.GetMapDescriptors(ns)
		toMap, err := prolly.NewMapFromTuples(ctx, ns, kd, vd)
		require.NoError(t, err)

		fromAligned, toAligned, err := AlignPrimaryKeys(ctx, AlignedMap{Map: fromMap, Sch: fromSch}, AlignedMap{Map: toMap, Sch: keylessSch})
		require.NoError(t, err)
		require.True(t, fromAligned.NoCommonKey)
		require.True(t, toAligned.NoCommonKey)
		require.Equal(t, 1, fromAligned.UnpairedCount)
		require.Equal(t, 0, toAligned.UnpairedCount)
	})
}

func TestAlignSchema(t *testing.T) {
	t.Parallel()
	aPK := schema.NewColumn("a", 1, types.IntKind, true, schema.NotNullConstraint{})
	bNonPK := schema.NewColumn("b", 2, types.IntKind, false)
	bPK := schema.NewColumn("b", 2, types.IntKind, true, schema.NotNullConstraint{})
	cPK := schema.NewColumn("c", 3, types.IntKind, true, schema.NotNullConstraint{})
	fromSch := schema.MustSchemaFromCols(schema.NewColCollection(aPK, bNonPK))
	keyless := schema.MustSchemaFromCols(schema.NewColCollection(schema.NewColumn("a", 1, types.IntKind, false), bNonPK))

	unalignedCases := []struct {
		name     string
		from, to schema.Schema
	}{
		{name: "nil from", from: nil, to: fromSch},
		{name: "nil to", from: fromSch, to: nil},
		{name: "keyless from", from: keyless, to: fromSch},
		{name: "keyless to", from: fromSch, to: keyless},
		{name: "empty from", from: schema.EmptySchema, to: fromSch},
		{name: "empty to", from: fromSch, to: schema.EmptySchema},
		{name: "no common key", from: fromSch, to: schema.MustSchemaFromCols(schema.NewColCollection(cPK))},
	}
	for _, tc := range unalignedCases {
		t.Run(tc.name, func(t *testing.T) {
			sch, aligned, err := AlignSchema(tc.from, tc.to)
			require.NoError(t, err)
			require.False(t, aligned)
			require.Nil(t, sch)
		})
	}

	t.Run("shared columns use to key order", func(t *testing.T) {
		toSch := schema.MustSchemaFromCols(schema.NewColCollection(bPK, aPK, cPK))
		sch, aligned, err := AlignSchema(fromSch, toSch)
		require.NoError(t, err)
		require.True(t, aligned)
		require.Equal(t, []string{"b", "a"}, sch.GetPKCols().GetColumnNames())
	})

	errCases := []struct {
		name     string
		from, to schema.Schema
	}{
		{
			name: "incompatible key encoding",
			from: schema.MustSchemaFromCols(schema.NewColCollection(mustColWithType(t, "a", 1, gmstypes.Int32, true))),
			to:   schema.MustSchemaFromCols(schema.NewColCollection(mustColWithType(t, "a", 1, gmstypes.Int64, true))),
		},
		{
			name: "name collision with renamed column",
			from: fromSch,
			to: schema.MustSchemaFromCols(schema.NewColCollection(
				schema.NewColumn("b_old", 2, types.IntKind, false),
				schema.NewColumn("b", 99, types.IntKind, true, schema.NotNullConstraint{}),
			)),
		},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			sch, aligned, err := AlignSchema(tc.from, tc.to)
			require.Error(t, err)
			require.True(t, IsPrimaryKeyAlignmentError(err))
			require.False(t, aligned)
			require.Nil(t, sch)
		})
	}
}

func TestIsSameStoredKey(t *testing.T) {
	t.Parallel()
	vc20 := mustColWithType(t, "code", 1, gmstypes.MustCreateStringWithDefaults(sqltypes.VarChar, 20), true)
	vc30 := mustColWithType(t, "code", 1, gmstypes.MustCreateStringWithDefaults(sqltypes.VarChar, 30), true)
	other := mustColWithType(t, "other", 2, gmstypes.MustCreateStringWithDefaults(sqltypes.VarChar, 20), true)

	s20 := schema.MustSchemaFromCols(schema.NewColCollection(vc20))
	require.True(t, IsSameStoredKey(s20, schema.MustSchemaFromCols(schema.NewColCollection(vc30))))
	require.False(t, IsSameStoredKey(s20, schema.MustSchemaFromCols(schema.NewColCollection(other))))
}

func mustColWithType(t *testing.T, name string, tag uint64, sqlType sql.Type, isPK bool) schema.Column {
	t.Helper()
	ti, err := typeinfo.FromSqlType(sqlType)
	require.NoError(t, err)
	var constraints []schema.ColConstraint
	if isPK {
		constraints = []schema.ColConstraint{schema.NotNullConstraint{}}
	}
	col, err := schema.NewColumnWithTypeInfo(name, tag, ti, isPK, "", false, "", constraints...)
	require.NoError(t, err)
	return col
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
