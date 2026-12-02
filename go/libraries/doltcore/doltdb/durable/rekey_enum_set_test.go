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

package durable

import (
	"context"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func TestRowRekeyerEnumAndSetMembers(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()

	enumFrom := gmstypes.MustCreateEnumType([]string{"a", "b", "c"}, sql.Collation_Default)
	enumTo := gmstypes.MustCreateEnumType([]string{"c", "a"}, sql.Collation_Default)
	setFrom := gmstypes.MustCreateSetType([]string{"x", "y", "z"}, sql.Collation_Default)
	setTo := gmstypes.MustCreateSetType([]string{"z", "x"}, sql.Collation_Default)

	colWithType := func(name string, tag uint64, typ sql.Type, pk bool) schema.Column {
		ti, err := typeinfo.FromSqlType(typ)
		require.NoError(t, err)
		col, err := schema.NewColumnWithTypeInfo(name, tag, ti, pk, "", false, "", schema.NotNullConstraint{})
		require.NoError(t, err)
		return col
	}

	sch := schema.MustSchemaFromCols(schema.NewColCollection(
		colWithType("e", 1, enumFrom, true),
		colWithType("s", 2, setFrom, true),
		schema.NewColumn("v", 3, types.IntKind, false),
	))
	target := schema.MustSchemaFromCols(schema.NewColCollection(
		colWithType("e", 1, enumTo, true),
		colWithType("s", 2, setTo, true),
	))

	newSch, ok, err := schema.Rekey(sch, target)
	require.NoError(t, err)
	require.True(t, ok)

	rk, ok := NewRowRekeyer(ns, sch, newSch)
	require.True(t, ok)

	kd, vd := sch.GetMapDescriptors(ns)
	kb, vb := val.NewTupleBuilder(kd, ns), val.NewTupleBuilder(vd, ns)

	// Unmapped member ('b' = 2) fails cleanly and recycles the builder.
	kb.PutEnum(0, 2)
	kb.PutSet(1, 0b001)
	kUnmapped, err := kb.Build(ctx, ns.Pool())
	require.NoError(t, err)
	vb.PutInt64(0, 20)
	vUnmapped, err := vb.Build(ctx, ns.Pool())
	require.NoError(t, err)
	_, err = rk.KeyTuple(ctx, kUnmapped, vUnmapped)
	require.ErrorIs(t, err, ErrRekeyUnmappedMember)

	// Valid row: e='a'(1) -> 2, s='x,z'(0b101) -> 'z,x'(0b011).
	kb.PutEnum(0, 1)
	kb.PutSet(1, 0b101)
	kValid, err := kb.Build(ctx, ns.Pool())
	require.NoError(t, err)
	vb.PutInt64(0, 10)
	vValid, err := vb.Build(ctx, ns.Pool())
	require.NoError(t, err)

	nk, err := rk.KeyTuple(ctx, kValid, vValid)
	require.NoError(t, err)
	newKD, _ := newSch.GetMapDescriptors(ns)
	e, ok := newKD.GetEnum(0, nk)
	require.True(t, ok)
	require.Equal(t, uint16(2), e)
	s, ok := newKD.GetSet(1, nk)
	require.True(t, ok)
	require.Equal(t, uint64(0b011), s)
}
