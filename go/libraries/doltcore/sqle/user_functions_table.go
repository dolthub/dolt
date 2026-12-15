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

package sqle

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dtables"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlutil"
	"github.com/dolthub/dolt/go/store/types"
)

// UserFunctionsTable wraps the backing `dolt_user_functions` table as a read-only SQL table.
type UserFunctionsTable struct {
	backingTable *WritableDoltTable
}

var _ sql.Table = (*UserFunctionsTable)(nil)
var _ dtables.VersionableTable = (*UserFunctionsTable)(nil)
var _ sql.IndexAddressableTable = (*UserFunctionsTable)(nil)
var _ sql.UpdatableTable = (*UserFunctionsTable)(nil)
var _ WritableDoltTableWrapper = (*UserFunctionsTable)(nil)

func NewUserFunctionsTable(backing *WritableDoltTable) sql.Table {
	return &UserFunctionsTable{backingTable: backing}
}

func NewEmptyUserFunctionsTable() sql.Table {
	return &UserFunctionsTable{}
}

func (ut *UserFunctionsTable) Name() string {
	return doltdb.UserFunctionsTableName
}

func (ut *UserFunctionsTable) String() string {
	return doltdb.UserFunctionsTableName
}

func (ut *UserFunctionsTable) Schema(ctx *sql.Context) sql.Schema {
	return UserFunctionsTableSqlSchema(ctx).Schema
}

func (ut *UserFunctionsTable) Collation() sql.CollationID {
	return sql.Collation_Default
}

func (ut *UserFunctionsTable) Partitions(ctx *sql.Context) (sql.PartitionIter, error) {
	if ut.backingTable == nil {
		return index.SinglePartitionIterFromNomsMap(nil), nil
	}
	return ut.backingTable.Partitions(ctx)
}

func (ut *UserFunctionsTable) PartitionRows(ctx *sql.Context, partition sql.Partition) (sql.RowIter, error) {
	if ut.backingTable == nil {
		return sql.RowsToRowIter(), nil
	}
	return ut.backingTable.PartitionRows(ctx, partition)
}

func (ut *UserFunctionsTable) LockedToRoot(ctx *sql.Context, root doltdb.RootValue) (sql.IndexAddressableTable, error) {
	if ut.backingTable == nil {
		return ut, nil
	}
	return ut.backingTable.LockedToRoot(ctx, root)
}

func (ut *UserFunctionsTable) IndexedAccess(ctx *sql.Context, lookup sql.IndexLookup) sql.IndexedTable {
	panic("Unreachable")
}

func (ut *UserFunctionsTable) GetIndexes(ctx *sql.Context) ([]sql.Index, error) {
	return nil, nil
}

func (ut *UserFunctionsTable) PreciseMatch() bool {
	return true
}

func (ut *UserFunctionsTable) UnWrap() *WritableDoltTable {
	return ut.backingTable
}

func (ut *UserFunctionsTable) Updater(ctx *sql.Context) sql.RowUpdater {
	return sqlutil.NewStaticErrorEditor(fmt.Errorf("the %s table cannot be modified directly", doltdb.UserFunctionsTableName))
}

// UserFunctionsTableSqlSchema returns the fixed SQL schema for `dolt_user_functions`.
func UserFunctionsTableSqlSchema(ctx *sql.Context) sql.PrimaryKeySchema {
	sqlSchema, err := sqlutil.FromDoltSchema(ctx, "", doltdb.UserFunctionsTableName, UserFunctionsTableSchema())
	if err != nil {
		panic(err)
	}
	return sqlSchema
}

// UserFunctionsTableSchema returns the fixed Dolt schema for `dolt_user_functions`.
func UserFunctionsTableSchema() schema.Schema {
	stmtCol, err := schema.NewColumnWithTypeInfo(
		doltdb.UserFunctionsTableCreateStmtCol,
		schema.DoltUserFunctionsCreateStmtTag,
		typeinfo.LongTextType,
		false,
		"",
		false,
		"",
	)
	if err != nil {
		panic(err)
	}

	colColl := schema.NewColCollection(
		schema.NewColumn(doltdb.UserFunctionsTableNameCol, schema.DoltUserFunctionsNameTag, types.StringKind, true, schema.NotNullConstraint{}),
		stmtCol,
		schema.NewColumn(doltdb.UserFunctionsTableCreatedAtCol, schema.DoltUserFunctionsCreatedAtTag, types.TimestampKind, false),
		schema.NewColumn(doltdb.UserFunctionsTableModifiedAtCol, schema.DoltUserFunctionsModifiedAtTag, types.TimestampKind, false),
		schema.NewColumn(doltdb.UserFunctionsTableSqlModeCol, schema.DoltUserFunctionsSqlModeTag, types.StringKind, false),
	)
	return schema.MustSchemaFromCols(colColl)
}

// DoltUserFunctionsGetOrCreateTable returns `dolt_user_functions` from db, creating it if needed.
func DoltUserFunctionsGetOrCreateTable(ctx *sql.Context, db Database) (*WritableDoltTable, error) {
	tbl, found, err := db.GetTableInsensitive(ctx, doltdb.UserFunctionsTableName)
	if err != nil {
		return nil, err
	}
	if !found {
		panic("runtime error. dolt_user_functions table not found")
	}

	wrapper, ok := tbl.(*UserFunctionsTable)
	if !ok {
		return nil, fmt.Errorf("expected a UserFunctionsTable, but got %T", tbl)
	}
	if wrapper.backingTable != nil {
		return wrapper.backingTable, nil
	}

	root, err := db.GetRoot(ctx)
	if err != nil {
		return nil, err
	}

	err = db.createDoltTable(ctx, doltdb.UserFunctionsTableName, doltdb.DefaultSchemaName, root, UserFunctionsTableSchema())
	if err != nil {
		return nil, err
	}

	tbl, found, err = db.GetTableInsensitive(ctx, doltdb.UserFunctionsTableName)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, sql.ErrTableNotFound.New(doltdb.UserFunctionsTableName)
	}

	wrapper, ok = tbl.(*UserFunctionsTable)
	if !ok {
		return nil, fmt.Errorf("expected a UserFunctionsTable, but got %T", tbl)
	}
	return wrapper.backingTable, nil
}

// DoltUserFunctionsGetTable returns `dolt_user_functions` from db, or nil if it hasn't been materialized.
func DoltUserFunctionsGetTable(ctx *sql.Context, db Database) (*WritableDoltTable, error) {
	tbl, _, err := db.GetTableInsensitive(ctx, doltdb.UserFunctionsTableName)
	if err != nil {
		return nil, err
	}

	wrapper, ok := tbl.(*UserFunctionsTable)
	if !ok {
		return nil, fmt.Errorf("expected a UserFunctionsTable, but got %T", tbl)
	}
	return wrapper.backingTable, nil
}

func functionDetailsFromStorageRow(ctx *sql.Context, sqlRow sql.Row) (sql.StoredFunctionDetails, error) {
	var d sql.StoredFunctionDetails
	var ok bool

	if d.Name, ok = sqlRow[0].(string); !ok {
		return sql.StoredFunctionDetails{}, fmt.Errorf("missing `%s` value for user function row: (%v)", doltdb.UserFunctionsTableNameCol, sqlRow)
	}

	stmtVal, err := sql.UnwrapAny(ctx, sqlRow[1])
	if err != nil {
		return sql.StoredFunctionDetails{}, err
	}
	if d.CreateStatement, ok = stmtVal.(string); !ok {
		return sql.StoredFunctionDetails{}, fmt.Errorf("missing `%s` value for user function row: (%v)", doltdb.UserFunctionsTableCreateStmtCol, sqlRow)
	}

	if d.CreatedAt, ok = sqlRow[2].(time.Time); !ok {
		return sql.StoredFunctionDetails{}, fmt.Errorf("missing `%s` value for user function row: (%v)", doltdb.UserFunctionsTableCreatedAtCol, sqlRow)
	}

	if d.ModifiedAt, ok = sqlRow[3].(time.Time); !ok {
		return sql.StoredFunctionDetails{}, fmt.Errorf("missing `%s` value for user function row: (%v)", doltdb.UserFunctionsTableModifiedAtCol, sqlRow)
	}

	if s, ok := sqlRow[4].(string); ok {
		d.SqlMode = s
	} else {
		defaultSqlMode, err := loadDefaultSqlMode(ctx)
		if err != nil {
			return sql.StoredFunctionDetails{}, err
		}
		d.SqlMode = defaultSqlMode
	}

	return d, nil
}

// DoltUserFunctionsGet returns the stored function matching functionName (case-insensitive) via a primary key lookup.
func DoltUserFunctionsGet(ctx *sql.Context, db Database, functionName string) (sfd sql.StoredFunctionDetails, found bool, retErr error) {
	tbl, err := DoltUserFunctionsGetTable(ctx, db)
	if err != nil {
		return sql.StoredFunctionDetails{}, false, err
	} else if tbl == nil {
		return sql.StoredFunctionDetails{}, false, nil
	}

	indexes, err := tbl.GetIndexes(ctx)
	if err != nil {
		return sql.StoredFunctionDetails{}, false, err
	}

	var pkIdx sql.Index
	for _, idx := range indexes {
		if strings.EqualFold(idx.ID(), PRIMARY) {
			pkIdx = idx
			break
		}
	}

	if pkIdx == nil {
		return sql.StoredFunctionDetails{}, false, fmt.Errorf("missing PRIMARY index for %s", doltdb.UserFunctionsTableName)
	}

	if len(pkIdx.Expressions()) == 0 {
		return sql.StoredFunctionDetails{}, false, fmt.Errorf("missing PRIMARY index expression for %s", doltdb.UserFunctionsTableName)
	}

	lookup, err := sql.NewMySQLIndexBuilder(ctx, pkIdx).Equals(ctx, pkIdx.Expressions()[0], gmstypes.Text, strings.ToLower(functionName)).Build(ctx)
	if err != nil {
		return sql.StoredFunctionDetails{}, false, err
	}

	iter, err := index.RowIterForIndexLookup(ctx, tbl.DoltTable, lookup, tbl.sqlSch, nil, sql.ColSet{})
	if err != nil {
		return sql.StoredFunctionDetails{}, false, err
	}
	defer func() {
		if cerr := iter.Close(ctx); cerr != nil && retErr == nil {
			retErr = cerr
		}
	}()

	sqlRow, err := iter.Next(ctx)
	if err == io.EOF {
		return sql.StoredFunctionDetails{}, false, nil
	}
	if err != nil {
		return sql.StoredFunctionDetails{}, false, err
	}

	sfd, err = functionDetailsFromStorageRow(ctx, sqlRow)
	if err != nil {
		return sql.StoredFunctionDetails{}, false, err
	}

	return sfd, true, nil
}

// DoltUserFunctionsGetAll scans `dolt_user_functions` and returns all stored functions.
func DoltUserFunctionsGetAll(ctx *sql.Context, db Database) (details []sql.StoredFunctionDetails, retErr error) {
	tbl, err := DoltUserFunctionsGetTable(ctx, db)
	if err != nil {
		return nil, err
	} else if tbl == nil {
		return nil, nil
	}

	iter, err := SqlTableToRowIter(ctx, tbl.DoltTable, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := iter.Close(ctx); cerr != nil && retErr == nil {
			retErr = cerr
		}
	}()

	for {
		sqlRow, err := iter.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}

		d, err := functionDetailsFromStorageRow(ctx, sqlRow)
		if err != nil {
			return nil, err
		}

		details = append(details, d)
	}

	return details, nil
}

// DoltUserFunctionsAdd adds a stored function to `dolt_user_functions`, creating the table if needed.
func DoltUserFunctionsAdd(ctx *sql.Context, db Database, sfd sql.StoredFunctionDetails) (retErr error) {
	tbl, err := DoltUserFunctionsGetOrCreateTable(ctx, db)
	if err != nil {
		return err
	}

	inserter := tbl.Inserter(ctx)
	defer func() {
		err := inserter.Close(ctx)
		if retErr == nil {
			retErr = err
		}
	}()

	err = inserter.Insert(ctx, sql.Row{
		strings.ToLower(sfd.Name),
		sfd.CreateStatement,
		sfd.CreatedAt.UTC(),
		sfd.ModifiedAt.UTC(),
		sfd.SqlMode,
	})
	if sql.ErrPrimaryKeyViolation.Is(err) {
		return sql.ErrStoredFunctionAlreadyExists.New(sfd.Name)
	}

	return err
}

// DoltUserFunctionsDrop removes a stored function from `dolt_user_functions`.
func DoltUserFunctionsDrop(ctx *sql.Context, db Database, name string) (retErr error) {
	lowerName := strings.ToLower(name)
	tbl, err := DoltUserFunctionsGetTable(ctx, db)
	if err != nil {
		return err
	} else if tbl == nil {
		return sql.ErrStoredFunctionDoesNotExist.New(fmt.Sprintf("%s.%s", db.Name(), name))
	}

	_, found, err := DoltUserFunctionsGet(ctx, db, lowerName)
	if err != nil {
		return err
	}
	if !found {
		return sql.ErrStoredFunctionDoesNotExist.New(fmt.Sprintf("%s.%s", db.Name(), name))
	}

	deleter := tbl.Deleter(ctx)
	defer func() {
		err := deleter.Close(ctx)
		if retErr == nil {
			retErr = err
		}
	}()

	return deleter.Delete(ctx, sql.Row{lowerName})
}
