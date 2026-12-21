// Copyright 2020 Dolthub, Inc.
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

package sqlfmt_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/dolthub/vitess/go/vt/proto/query"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	_ "github.com/dolthub/dolt/go/libraries/doltcore/sqle"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlfmt"
	"github.com/dolthub/dolt/go/libraries/utils/set"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

const expectedDropSql = "DROP TABLE `table_name`;"
const expectedDropIfExistsSql = "DROP TABLE IF EXISTS `table_name`;"
const expectedAddColSql = "ALTER TABLE `table_name` ADD `c0` BIGINT NOT NULL;"
const expectedDropColSql = "ALTER TABLE `table_name` DROP `first_name`;"
const expectedRenameColSql = "ALTER TABLE `table_name` RENAME COLUMN `id` TO `pk`;"
const expectedRenameTableSql = "RENAME TABLE `table_name` TO `new_table_name`;"

func TestTableDropStmt(t *testing.T) {
	stmt := sqlfmt.DropTableStmt(sql.DefaultMySQLSchemaFormatter, "table_name")

	assert.Equal(t, expectedDropSql, stmt)
}

func TestTableDropIfExistsStmt(t *testing.T) {
	stmt := sqlfmt.DropTableIfExistsStmt(sql.DefaultMySQLSchemaFormatter, "table_name")

	assert.Equal(t, expectedDropIfExistsSql, stmt)
}

func TestAlterTableAddColStmt(t *testing.T) {
	newColDef := "`c0` BIGINT NOT NULL"
	stmt := sqlfmt.AlterTableAddColStmt(sql.DefaultMySQLSchemaFormatter, "table_name", newColDef)

	assert.Equal(t, expectedAddColSql, stmt)
}

func TestAlterTableDropColStmt(t *testing.T) {
	stmt := sqlfmt.AlterTableDropColStmt(sql.DefaultMySQLSchemaFormatter, "table_name", "first_name")

	assert.Equal(t, expectedDropColSql, stmt)
}

func TestAlterTableRenameColStmt(t *testing.T) {
	stmt := sqlfmt.AlterTableRenameColStmt(sql.DefaultMySQLSchemaFormatter, "table_name", "id", "pk")

	assert.Equal(t, expectedRenameColSql, stmt)
}

func TestRenameTableStmt(t *testing.T) {
	stmt := sqlfmt.RenameTableStmt(sql.DefaultMySQLSchemaFormatter, "table_name", "new_table_name")

	assert.Equal(t, expectedRenameTableSql, stmt)
}

func TestInsertStatementPrefixSkipsGeneratedCols(t *testing.T) {
	// See https://github.com/dolthub/dolt/issues/11439
	sch := newGeneratedColSchema()

	prefix, err := sqlfmt.InsertStatementPrefix(sql.NewEmptyContext(), "table_name", sch)

	require.NoError(t, err)
	assert.Equal(t, "INSERT INTO `table_name` (`id`,`a`) VALUES ", prefix)
}

func TestSqlRowAsUpdateStmtSkipsGeneratedCols(t *testing.T) {
	// See https://github.com/dolthub/dolt/issues/11445
	sch := newGeneratedColSchema()
	colsToUpdate := set.NewStrSet([]string{"a", "c"})

	stmt, err := sqlfmt.SqlRowAsUpdateStmt(sql.NewEmptyContext(), sql.Row{int64(1), "x", "x!"}, "table_name", sch, colsToUpdate)

	require.NoError(t, err)
	assert.Equal(t, "UPDATE `table_name` SET `a`='x' WHERE `id`=1;", stmt)

	colsToUpdate = set.NewStrSet([]string{"c"})
	stmt, err = sqlfmt.SqlRowAsUpdateStmt(sql.NewEmptyContext(), sql.Row{int64(1), "x", "x!"}, "table_name", sch, colsToUpdate)

	require.NoError(t, err)
	assert.Empty(t, stmt)
}

func TestSqlRowAsTupleString(t *testing.T) {
	// See https://github.com/dolthub/dolt/issues/11439
	sch := newGeneratedColSchema()

	tests := []struct {
		name     string
		row      sql.Row
		expected string
		errStr   string
	}{
		{
			name: "generated column value is omitted",
			row:  sql.Row{int64(1), "x", "x"},
			// writing the separator before the skip would trail a comma
			expected: "(1,'x')",
		},
		{
			name:   "row wider than the schema is an error",
			row:    sql.Row{int64(1), "x", "x", "extra"},
			errStr: "expected 3 values for table schema, got 4",
		},
		{
			name:   "row narrower than the schema is an error",
			row:    sql.Row{int64(1)},
			errStr: "expected 3 values for table schema, got 1",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tuple, err := sqlfmt.SqlRowAsTupleString(sql.NewEmptyContext(), test.row, sch)

			if test.errStr != "" {
				require.EqualError(t, err, test.errStr)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, test.expected, tuple)
		})
	}
}

func TestSqlRowAsTupleStringEscapesGeometry(t *testing.T) {
	// See https://github.com/dolthub/dolt/issues/12257
	pointTi, err := typeinfo.FromSqlType(gmstypes.PointType{})
	require.NoError(t, err)
	sch := dtestutils.CreateSchema(
		schema.Column{Name: "id", Tag: 0, Kind: types.IntKind, IsPartOfPK: true, TypeInfo: typeinfo.Int64Type},
		schema.Column{Name: "p", Tag: 1, Kind: types.GeometryKind, TypeInfo: pointTi},
	)

	tests := []struct {
		name     string
		bits     uint64
		expected string
	}{
		{
			name:     "single quote byte in a coordinate",
			bits:     0x4000002700000000,
			expected: `(1,'\0\0\0\0` + "\x01\x01" + `\0\0\0\0\0\0\0\'\0\0@\0\0\0\0\0\0\0\0')`,
		},
		{
			name:     "backslash byte in a coordinate",
			bits:     0x4000005C00000000,
			expected: `(1,'\0\0\0\0` + "\x01\x01" + `\0\0\0\0\0\0\0\\\0\0@\0\0\0\0\0\0\0\0')`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			row := sql.Row{int64(1), gmstypes.Point{X: math.Float64frombits(test.bits)}}
			tuple, err := sqlfmt.SqlRowAsTupleString(sql.NewEmptyContext(), row, sch)
			require.NoError(t, err)
			assert.Equal(t, test.expected, tuple)
		})
	}
}

func TestWriteFormattedUserFunction(t *testing.T) {
	t.Run("compound body with default sql mode", func(t *testing.T) {
		ctx := sql.NewEmptyContext()
		var buf bytes.Buffer
		stmt := "CREATE FUNCTION f(x INT) RETURNS INT DETERMINISTIC BEGIN DECLARE y INT DEFAULT 1; RETURN x + y; END"
		err := sqlfmt.WriteFormattedUserFunction(ctx, &buf, stmt, "")
		require.NoError(t, err)

		expected := "delimiter END_FUNCTION\n" + stmt + ";\nEND_FUNCTION\ndelimiter ;\n"
		assert.Equal(t, expected, buf.String())
	})

	t.Run("delimiter collision avoids body token", func(t *testing.T) {
		var buf bytes.Buffer
		stmt := "CREATE FUNCTION f() RETURNS VARCHAR(32) DETERMINISTIC RETURN 'END_FUNCTION'"
		err := sqlfmt.WriteRoutineWithDelimiter(&buf, "END_FUNCTION", stmt)
		require.NoError(t, err)

		expected := "delimiter END_FUNCTION_1\n" + stmt + ";\nEND_FUNCTION_1\ndelimiter ;\n"
		assert.Equal(t, expected, buf.String())
	})

	t.Run("non-default sql mode wraps with save and restore", func(t *testing.T) {
		ctx := sql.NewEmptyContext()
		var buf bytes.Buffer
		stmt := `CREATE FUNCTION "f"() RETURNS INT DETERMINISTIC RETURN 1`
		err := sqlfmt.WriteFormattedUserFunction(ctx, &buf, stmt, "ANSI_QUOTES")
		require.NoError(t, err)

		expected := "SET @previousSqlMode=@@SQL_MODE;\n" +
			"SET @@SQL_MODE='ANSI_QUOTES';\n" +
			"delimiter END_FUNCTION\n" + stmt + ";\nEND_FUNCTION\ndelimiter ;\n" +
			"SET @@SQL_MODE=@previousSqlMode;\n"
		assert.Equal(t, expected, buf.String())
	})
}

// newGeneratedColSchema returns the schema of a table whose last
// column is generated.
func newGeneratedColSchema() schema.Schema {
	return dtestutils.CreateSchema(
		schema.Column{Name: "id", Tag: 0, Kind: types.IntKind, IsPartOfPK: true, TypeInfo: typeinfo.Int64Type},
		schema.Column{Name: "a", Tag: 1, Kind: types.StringKind, TypeInfo: typeinfo.StringDefaultType},
		schema.Column{Name: "c", Tag: 2, Kind: types.StringKind, TypeInfo: typeinfo.StringDefaultType, Generated: "(coalesce(`a`,'z'))", Virtual: true},
	)
}

func TestSqlRowAsTupleStringOutOfBandNonStringText(t *testing.T) {
	// https://github.com/dolthub/doltgresql/issues/4227
	for _, queryType := range []query.Type{sqltypes.Text, sqltypes.VarChar, sqltypes.Char} {
		t.Run(queryType.String(), func(t *testing.T) {
			arrType := dgArrayType{queryType: queryType}
			sch := dtestutils.CreateSchema(
				schema.Column{Name: "id", Tag: 0, Kind: types.IntKind, IsPartOfPK: true, TypeInfo: typeinfo.Int64Type},
				schema.Column{Name: "vals", Tag: 1, Kind: types.ExtendedKind, TypeInfo: typeinfo.CreateExtendedTypeFromSqlType(arrType)},
			)
			row := sql.Row{int64(1), newOutOfBandArray(t, arrType, "1,2,3")}

			tuple, err := sqlfmt.SqlRowAsTupleString(sql.NewEmptyContext(), row, sch)
			require.NoError(t, err)
			assert.Equal(t, "(1,'{1,2,3}')", tuple)

			stmt, err := sqlfmt.SqlRowAsUpdateStmt(sql.NewEmptyContext(), row, "t", sch, set.NewStrSet([]string{"vals"}))
			require.NoError(t, err)
			assert.Equal(t, "UPDATE `t` SET `vals`='{1,2,3}' WHERE `id`=1;", stmt)
		})
	}
}

// dgArrayType mimics a Doltgres array type, which reports itself as TEXT and holds []interface{} values.
type dgArrayType struct {
	sql.ExtendedType
	queryType query.Type
}

var _ val.TupleTypeHandler = dgArrayType{}

func (t dgArrayType) Type() query.Type {
	if t.queryType != 0 {
		return t.queryType
	}
	return sqltypes.Text
}

func (dgArrayType) String() string {
	return "array"
}

func (dgArrayType) SerializationCompatible(other val.TupleTypeHandler) bool {
	return false
}

func (dgArrayType) ConvertSerialized(_ context.Context, _ val.TupleTypeHandler, _ []byte) ([]byte, error) {
	return nil, fmt.Errorf("unsupported")
}

func (dgArrayType) MaxSerializedWidth() sql.ExtendedTypeSerializedWidth {
	return sql.ExtendedTypeSerializedWidth_Unbounded
}

func (dgArrayType) DeserializeValue(_ context.Context, b []byte) (any, error) {
	var elements []interface{}
	for _, s := range strings.Split(string(b), ",") {
		elements = append(elements, s)
	}
	return elements, nil
}

func (dgArrayType) format(ctx context.Context, v any) (string, error) {
	v, err := sql.UnwrapAny(ctx, v)
	if err != nil {
		return "", err
	}
	elements, ok := v.([]interface{})
	if !ok {
		return "", fmt.Errorf("unexpected array value %T", v)
	}
	strs := make([]string, len(elements))
	for i, e := range elements {
		strs[i] = e.(string)
	}
	return "{" + strings.Join(strs, ",") + "}", nil
}

func (t dgArrayType) SQL(ctx *sql.Context, _ []byte, v any) (sqltypes.Value, error) {
	s, err := t.format(ctx, v)
	if err != nil {
		return sqltypes.Value{}, err
	}
	return sqltypes.MakeTrusted(sqltypes.Text, []byte(s)), nil
}

func (t dgArrayType) Compare(ctx context.Context, a, b any) (int, error) {
	aStr, err := t.format(ctx, a)
	if err != nil {
		return 0, err
	}
	bStr, err := t.format(ctx, b)
	if err != nil {
		return 0, err
	}
	return strings.Compare(aStr, bStr), nil
}

type arrayValueStore struct {
	val.ValueStore
	values map[hash.Hash][]byte
}

func (s *arrayValueStore) ReadBytes(_ context.Context, addr hash.Hash) ([]byte, error) {
	return s.values[addr], nil
}

// newOutOfBandArray returns |elements| as the value an out-of-band dgArrayType column is read as.
func newOutOfBandArray(t *testing.T, typ dgArrayType, elements string) any {
	ctx := context.Background()
	data := []byte(elements)
	addr := hash.Of(data)
	store := &arrayValueStore{values: map[hash.Hash][]byte{addr: data}}
	adaptive := val.NewOutOfBandAdaptiveValueWithAddr(uint64(len(data)), addr)
	v, err := val.NewAdaptiveTypeHandler(store, typ).DeserializeValue(ctx, adaptive)
	require.NoError(t, err)
	require.IsType(t, &val.ExtendedValueWrapper{}, v)
	return v
}
