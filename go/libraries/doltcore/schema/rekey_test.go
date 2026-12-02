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

package schema

import (
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/store/types"
)

func TestCommonPrimaryKey(t *testing.T) {
	t.Parallel()
	aPK := NewColumn("a", 1, types.IntKind, true, NotNullConstraint{})
	bNonPK := NewColumn("b", 2, types.IntKind, false)
	bPK := NewColumn("b", 2, types.IntKind, true, NotNullConstraint{})
	cPK := NewColumn("c", 3, types.IntKind, true, NotNullConstraint{})
	fromSch := MustSchemaFromCols(NewColCollection(aPK, bNonPK))
	keyless := MustSchemaFromCols(NewColCollection(NewColumn("a", 1, types.IntKind, false), bNonPK))

	unalignedCases := []struct {
		name        string
		src, target Schema
	}{
		{name: "nil src", src: nil, target: fromSch},
		{name: "nil target", src: fromSch, target: nil},
		{name: "keyless src", src: keyless, target: fromSch},
		{name: "keyless target", src: fromSch, target: keyless},
		{name: "empty src", src: EmptySchema, target: fromSch},
		{name: "empty target", src: fromSch, target: EmptySchema},
		{name: "no common key", src: fromSch, target: MustSchemaFromCols(NewColCollection(cPK))},
	}
	for _, tc := range unalignedCases {
		t.Run(tc.name, func(t *testing.T) {
			sch, ok, err := CommonPrimaryKey(tc.src, tc.target)
			require.NoError(t, err)
			require.False(t, ok)
			require.Nil(t, sch)
		})
	}

	t.Run("shared columns use target key order", func(t *testing.T) {
		targetSch := MustSchemaFromCols(NewColCollection(bPK, aPK, cPK))
		sch, ok, err := CommonPrimaryKey(fromSch, targetSch)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []string{"b", "a"}, sch.GetPKCols().GetColumnNames())
	})

	t.Run("new key column falls back to retained source key in both directions", func(t *testing.T) {
		aNonPK := NewColumn("a", 1, types.IntKind, false)
		targetSch := MustSchemaFromCols(NewColCollection(cPK, aNonPK, bNonPK))

		fwd, ok, err := CommonPrimaryKey(fromSch, targetSch)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []string{"a"}, fwd.GetPKCols().GetColumnNames())

		rev, ok, err := CommonPrimaryKey(targetSch, fromSch)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []string{"a"}, rev.GetPKCols().GetColumnNames())
	})

	t.Run("retyped target key column falls back to retained source key", func(t *testing.T) {
		aInt := mustPrimaryKeyColWithType(t, "a", 1, gmstypes.Int32)
		bBigInt := NewColumn("b", 2, types.IntKind, false)
		bBigInt.TypeInfo, _ = typeinfo.FromSqlType(gmstypes.Int64)
		src := MustSchemaFromCols(NewColCollection(aInt, bBigInt))

		aNonPK := NewColumn("a", 1, types.IntKind, false)
		aNonPK.TypeInfo, _ = typeinfo.FromSqlType(gmstypes.Int32)
		bIntPK := mustPrimaryKeyColWithType(t, "b", 2, gmstypes.Int32)
		target := MustSchemaFromCols(NewColCollection(aNonPK, bIntPK))

		fwd, ok, err := CommonPrimaryKey(src, target)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []string{"a"}, fwd.GetPKCols().GetColumnNames())

		rev, ok, err := CommonPrimaryKey(target, src)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []string{"a"}, rev.GetPKCols().GetColumnNames())
	})

	t.Run("full source key preferred over smaller partial target key", func(t *testing.T) {
		src := MustSchemaFromCols(NewColCollection(aPK, bPK))
		target := MustSchemaFromCols(NewColCollection(aPK, cPK, bNonPK))

		sch, ok, err := CommonPrimaryKey(src, target)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []string{"a", "b"}, sch.GetPKCols().GetColumnNames())
	})

	t.Run("retyped error ignores binary-coercible widening and names actual incompatible column", func(t *testing.T) {
		vc20 := mustPrimaryKeyColWithType(t, "code", 1, gmstypes.MustCreateStringWithDefaults(sqltypes.VarChar, 20))
		vc30 := mustPrimaryKeyColWithType(t, "code", 1, gmstypes.MustCreateStringWithDefaults(sqltypes.VarChar, 30))
		xInt := mustPrimaryKeyColWithType(t, "x", 2, gmstypes.Int32)
		xBig := mustPrimaryKeyColWithType(t, "x", 2, gmstypes.Int64)

		_, ok, err := CommonPrimaryKey(
			MustSchemaFromCols(NewColCollection(vc20, xInt)),
			MustSchemaFromCols(NewColCollection(vc30, xBig)),
		)
		require.Error(t, err)
		require.False(t, ok)
		require.Contains(t, err.Error(), "column x is int on the from side and bigint on the to side")
	})

	t.Run("fallback retyped error keeps from and to side labels accurate", func(t *testing.T) {
		aIntPK := mustPrimaryKeyColWithType(t, "a", 1, gmstypes.Int32)
		src := MustSchemaFromCols(NewColCollection(aIntPK))

		aBigInt := NewColumn("a", 1, types.IntKind, false)
		aBigInt.TypeInfo, _ = typeinfo.FromSqlType(gmstypes.Int64)
		target := MustSchemaFromCols(NewColCollection(cPK, aBigInt))

		_, ok, err := CommonPrimaryKey(src, target)
		require.Error(t, err)
		require.False(t, ok)
		require.Contains(t, err.Error(), "column a is int on the from side and bigint on the to side")
	})

	ftFrom := MustSchemaFromCols(NewColCollection(aPK, bNonPK, NewColumn("txt", 4, types.StringKind, false)))
	_, err := ftFrom.Indexes().AddIndexByColNames("ft_idx", []string{"txt"}, nil, IndexProperties{IsFullText: true})
	require.NoError(t, err)
	ftTo := MustSchemaFromCols(NewColCollection(aPK, bPK, NewColumn("txt", 4, types.StringKind, false)))
	_, err = ftTo.Indexes().AddIndexByColNames("ft_idx", []string{"txt"}, nil, IndexProperties{IsFullText: true})
	require.NoError(t, err)

	errCases := []struct {
		name        string
		src, target Schema
	}{
		{
			name:   "incompatible key encoding",
			src:    MustSchemaFromCols(NewColCollection(mustPrimaryKeyColWithType(t, "a", 1, gmstypes.Int32))),
			target: MustSchemaFromCols(NewColCollection(mustPrimaryKeyColWithType(t, "a", 1, gmstypes.Int64))),
		},
		{
			name: "name collision with renamed column",
			src:  fromSch,
			target: MustSchemaFromCols(NewColCollection(
				NewColumn("b_old", 2, types.IntKind, false),
				NewColumn("b", 99, types.IntKind, true, NotNullConstraint{}),
			)),
		},
		{
			name:   "fulltext index with primary key change",
			src:    ftFrom,
			target: ftTo,
		},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			sch, ok, err := CommonPrimaryKey(tc.src, tc.target)
			require.Error(t, err)
			require.True(t, IsPrimaryKeyAlignmentError(err))
			require.False(t, ok)
			require.Nil(t, sch)
		})
	}
}

func TestEqualPrimaryKeyEncoding(t *testing.T) {
	t.Parallel()
	vc20 := mustPrimaryKeyColWithType(t, "code", 1, gmstypes.MustCreateStringWithDefaults(sqltypes.VarChar, 20))
	vc30 := mustPrimaryKeyColWithType(t, "code", 1, gmstypes.MustCreateStringWithDefaults(sqltypes.VarChar, 30))
	other := mustPrimaryKeyColWithType(t, "other", 2, gmstypes.MustCreateStringWithDefaults(sqltypes.VarChar, 20))

	s20 := MustSchemaFromCols(NewColCollection(vc20))
	require.True(t, EqualPrimaryKeyEncoding(s20, MustSchemaFromCols(NewColCollection(vc30))))
	require.False(t, EqualPrimaryKeyEncoding(s20, MustSchemaFromCols(NewColCollection(other))))
}

func TestNewRekeyPlanNameResolutionOption(t *testing.T) {
	t.Parallel()
	src := MustSchemaFromCols(NewColCollection(
		NewColumn("a", 1, types.IntKind, true, NotNullConstraint{}),
		NewColumn("b", 2, types.IntKind, false),
	))
	retaggedTarget := MustSchemaFromCols(NewColCollection(
		NewColumn("a", 11, types.IntKind, false),
		NewColumn("b", 22, types.IntKind, true, NotNullConstraint{}),
	))

	// Default is tag-only so merge does not rekey tag-mismatched ancestors.
	_, ok, err := NewRekeyPlan(src, retaggedTarget)
	require.NoError(t, err)
	require.False(t, ok)

	// WithNameResolution allows diff to pair dropped-and-recreated tables.
	plan, ok, err := NewRekeyPlan(src, retaggedTarget, WithNameResolution())
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []string{"b"}, plan.Target().GetPKCols().GetColumnNames())
}

func mustPrimaryKeyColWithType(t *testing.T, name string, tag uint64, sqlType sql.Type) Column {
	t.Helper()
	ti, err := typeinfo.FromSqlType(sqlType)
	require.NoError(t, err)
	col, err := NewColumnWithTypeInfo(name, tag, ti, true, "", false, "", NotNullConstraint{})
	require.NoError(t, err)
	return col
}
