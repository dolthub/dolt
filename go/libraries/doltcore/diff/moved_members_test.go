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
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func TestMovedMembersSetAndStat(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()

	setFrom := gmstypes.MustCreateSetType([]string{"a", "b"}, sql.Collation_Default)
	setTo := gmstypes.MustCreateSetType([]string{"b", "a"}, sql.Collation_Default)

	colWithType := func(name string, tag uint64, typ sql.Type) schema.Column {
		ti, err := typeinfo.FromSqlType(typ)
		require.NoError(t, err)
		col, err := schema.NewColumnWithTypeInfo(name, tag, ti, false, "", false, "")
		require.NoError(t, err)
		return col
	}

	fromSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("pk", 1, types.IntKind, true, schema.NotNullConstraint{}),
		colWithType("s", 2, setFrom),
		schema.NewColumn("v", 3, types.IntKind, false),
	))
	toSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("pk", 1, types.IntKind, true, schema.NotNullConstraint{}),
		colWithType("s", 2, setTo),
		schema.NewColumn("v", 3, types.IntKind, false),
	))
	toWithExtraSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("pk", 1, types.IntKind, true, schema.NotNullConstraint{}),
		colWithType("s", 2, setTo),
		schema.NewColumn("v", 3, types.IntKind, false),
		schema.NewColumn("extra", 4, types.IntKind, false),
	))

	buildRow := func(sch schema.Schema, pk int64, setBits uint64, v int64) prolly.Map {
		kd, vd := sch.GetMapDescriptors(ns)
		kb, vb := val.NewTupleBuilder(kd, ns), val.NewTupleBuilder(vd, ns)
		m, err := prolly.NewMapFromTuples(ctx, ns, kd, vd)
		require.NoError(t, err)
		mut := m.Mutate()
		kb.PutInt64(0, pk)
		k, err := kb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		vb.PutSet(0, setBits)
		vb.PutInt64(1, v)
		valTup, err := vb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		require.NoError(t, mut.Put(ctx, k, valTup))
		out, err := mut.Map(ctx)
		require.NoError(t, err)
		return out
	}

	statCounts := func(fromMap, toMap prolly.Map, fSch, tSch schema.Schema) (changes, cellChanges uint64) {
		ch := make(chan DiffStatProgress, 16)
		go func() {
			defer close(ch)
			err := Stat(ctx, ch, durable.IndexFromProllyMap(fromMap), durable.IndexFromProllyMap(toMap), fSch, tSch)
			require.NoError(t, err)
		}()
		for p := range ch {
			changes += p.Changes
			cellChanges += p.CellChanges
		}
		return changes, cellChanges
	}

	// 'a' (0b01) on from and 'a' (0b10) on to are unchanged.
	fromMap := buildRow(fromSch, 1, 0b01, 10)
	unchangedTo := buildRow(toSch, 1, 0b10, 10)
	moved := NewMovedMembers(ns, fromSch, toSch)
	require.True(t, moved.HasMoved())
	hasChange, err := moved.HasChange(ctx, fromMap, unchangedTo)
	require.NoError(t, err)
	require.False(t, hasChange)
	c, cc := statCounts(fromMap, unchangedTo, fromSch, toSch)
	require.Equal(t, uint64(0), c)
	require.Equal(t, uint64(0), cc)

	// 'a' (0b01) edited to 'b' (0b01): same raw bits, different member.
	sameBitsEditTo := buildRow(toSch, 1, 0b01, 10)
	hasChange, err = moved.HasChange(ctx, fromMap, sameBitsEditTo)
	require.NoError(t, err)
	require.True(t, hasChange)
	c, cc = statCounts(fromMap, sameBitsEditTo, fromSch, toSch)
	require.Equal(t, uint64(1), c)
	require.Equal(t, uint64(1), cc)

	// Opposite check: v edited (10 -> 11) while s stayed 'a' (0b01 -> 0b10).
	vEditTo := buildRow(toSch, 1, 0b10, 11)
	c, cc = statCounts(fromMap, vEditTo, fromSch, toSch)
	require.Equal(t, uint64(1), c)
	require.Equal(t, uint64(1), cc)

	// Trailing nullable column added after equal-bit SET edit.
	extraTo := buildRow(toWithExtraSch, 1, 0b01, 10)
	movedExtra := NewMovedMembers(ns, fromSch, toWithExtraSch)
	require.True(t, movedExtra.HasMoved())
	hasChange, err = movedExtra.HasChange(ctx, fromMap, extraTo)
	require.NoError(t, err)
	require.True(t, hasChange)

	// Trailing nullable column added with unchanged SET ('a' -> 'a').
	extraUnchangedTo := buildRow(toWithExtraSch, 1, 0b10, 10)
	hasChange, err = movedExtra.HasChange(ctx, fromMap, extraUnchangedTo)
	require.NoError(t, err)
	require.False(t, hasChange)
}
