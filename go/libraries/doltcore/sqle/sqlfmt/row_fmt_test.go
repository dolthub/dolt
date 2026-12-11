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
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	_ "github.com/dolthub/dolt/go/libraries/doltcore/sqle"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlfmt"
	"github.com/dolthub/dolt/go/libraries/utils/set"
	"github.com/dolthub/dolt/go/store/types"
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

func TestSqlRowAsInsertStmtBit(t *testing.T) {
	// See https://github.com/dolthub/dolt/issues/10132
	bit3, err := typeinfo.FromSqlType(gmstypes.MustCreateBitType(3))
	require.NoError(t, err)
	bit9, err := typeinfo.FromSqlType(gmstypes.MustCreateBitType(9))
	require.NoError(t, err)
	bit64, err := typeinfo.FromSqlType(gmstypes.MustCreateBitType(64))
	require.NoError(t, err)
	idCol, err := schema.NewColumnWithTypeInfo("id", 0, typeinfo.Int32Type, true, "", false, "")
	require.NoError(t, err)
	b3Col, err := schema.NewColumnWithTypeInfo("b3", 1, bit3, false, "", false, "")
	require.NoError(t, err)
	b9Col, err := schema.NewColumnWithTypeInfo("b9", 2, bit9, false, "", false, "")
	require.NoError(t, err)
	b64Col, err := schema.NewColumnWithTypeInfo("b64", 3, bit64, false, "", false, "")
	require.NoError(t, err)
	sch, err := schema.SchemaFromCols(schema.NewColCollection(idCol, b3Col, b9Col, b64Col))
	require.NoError(t, err)

	tests := []struct {
		name     string
		row      sql.Row
		expected string
	}{
		{
			name:     "zero and null",
			row:      sql.Row{int32(0), uint64(0), uint64(0), nil},
			expected: "INSERT INTO `t` (`id`,`b3`,`b9`,`b64`) VALUES (0,0x00,0x0000,NULL);",
		},
		{
			name:     "single and multi-byte values",
			row:      sql.Row{int32(1), uint64(2), uint64(511), uint64(18446744073709551615)},
			expected: "INSERT INTO `t` (`id`,`b3`,`b9`,`b64`) VALUES (1,0x02,0x01ff,0xffffffffffffffff);",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := sqlfmt.SqlRowAsInsertStmt(sql.NewEmptyContext(), tt.row, "t", sch)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, stmt)
		})
	}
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
