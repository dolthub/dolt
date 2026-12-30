// Copyright 2023 Dolthub, Inc.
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

package dtablefunctions

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/rowexec"
	sqltypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/mysql"

	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dtables"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/overrides"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlfmt"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlutil"
	"github.com/dolthub/dolt/go/store/types"
)

var _ sql.TableFunction = (*PatchTableFunction)(nil)
var _ sql.ExecSourceRel = (*PatchTableFunction)(nil)
var _ sql.IndexAddressable = (*PatchTableFunction)(nil)
var _ sql.IndexedTable = (*PatchTableFunction)(nil)
var _ sql.TableNode = (*PatchTableFunction)(nil)
var _ sql.AuthorizationCheckerNode = (*PatchTableFunction)(nil)

const (
	diffTypeSchema = "schema"
	diffTypeData   = "data"
)

var schemaChangePartitionKey = []byte(diffTypeSchema)
var dataChangePartitionKey = []byte(diffTypeData)
var schemaAndDataChangePartitionKey = []byte("all")

const (
	orderColumnName           = "statement_order"
	fromColumnName            = "from_commit_hash"
	toColumnName              = "to_commit_hash"
	tableNameColumnName       = "table_name"
	diffTypeColumnName        = "diff_type"
	statementColumnName       = "statement"
	patchTableDefaultRowCount = 100
)

type PatchTableFunction struct {
	fromCommitExpr sql.Expression
	toCommitExpr   sql.Expression
	dotCommitExpr  sql.Expression
	tableNameExpr  sql.Expression
	database       sql.Database
}

func (p *PatchTableFunction) DataLength(ctx *sql.Context) (uint64, error) {
	numBytesPerRow := schema.SchemaAvgLength(p.Schema(ctx))
	numRows, _, err := p.RowCount(ctx)
	if err != nil {
		return 0, err
	}
	return numBytesPerRow * numRows, nil
}

func (p *PatchTableFunction) RowCount(_ *sql.Context) (uint64, bool, error) {
	return patchTableDefaultRowCount, false, nil
}

func (p *PatchTableFunction) CollationCoercibility(ctx *sql.Context) (collation sql.CollationID, coercibility byte) {
	return sql.Collation_binary, 7
}

type Partition struct {
	key []byte
}

func (p *Partition) Key() []byte { return p.key }

// UnderlyingTable implements the plan.TableNode interface
func (p *PatchTableFunction) UnderlyingTable() sql.Table {
	return p
}

// Collation implements the sql.Table interface.
func (p *PatchTableFunction) Collation() sql.CollationID {
	return sql.Collation_Default
}

// Partitions is a sql.Table interface function that returns a partition of the data. This data has a single partition.
func (p *PatchTableFunction) Partitions(ctx *sql.Context) (sql.PartitionIter, error) {
	return dtables.NewSliceOfPartitionsItr([]sql.Partition{
		&Partition{key: schemaAndDataChangePartitionKey},
	}), nil
}

// PartitionRows is a sql.Table interface function that takes a partition and returns all rows in that partition.
// This table has a partition for just schema changes, one for just data changes, and one for both.
// TODO: schema names
func (p *PatchTableFunction) PartitionRows(ctx *sql.Context, partition sql.Partition) (sql.RowIter, error) {
	fromCommitVal, toCommitVal, dotCommitVal, tableName, err := p.evaluateArguments(ctx)
	if err != nil {
		return nil, err
	}

	sqledb, ok := p.database.(dsess.SqlDatabase)
	if !ok {
		return nil, fmt.Errorf("unable to get dolt database")
	}

	fromRefDetails, toRefDetails, err := loadDetailsForRefs(ctx, fromCommitVal, toCommitVal, dotCommitVal, sqledb)
	if err != nil {
		return nil, err
	}

	tableDeltas, err := diff.GetTableDeltas(ctx, fromRefDetails.root, toRefDetails.root)
	if err != nil {
		return nil, err
	}

	sort.Slice(tableDeltas, func(i, j int) bool {
		return tableDeltas[i].ToName.Less(tableDeltas[j].ToName)
	})

	// If tableNameExpr defined, return a single table patch result
	if p.tableNameExpr != nil {
		resolvedName, err := resolveDeltaTableName(ctx, fromRefDetails.root, toRefDetails.root, tableName)
		if err != nil {
			return nil, err
		}
		delta := findMatchingDelta(tableDeltas, resolvedName)
		if delta.FromTable == nil && delta.ToTable == nil {
			_, _, fromTblExists, err := doltdb.GetTableInsensitive(ctx, fromRefDetails.root, resolvedName)
			if err != nil {
				return nil, err
			}
			_, _, toTblExists, err := doltdb.GetTableInsensitive(ctx, toRefDetails.root, resolvedName)
			if err != nil {
				return nil, err
			}
			if !fromTblExists && !toTblExists {
				return nil, sql.ErrTableNotFound.New(tableName)
			}
		}

		tableDeltas = []diff.TableDelta{delta}
	}

	includeSchemaDiff := bytes.Equal(partition.Key(), schemaAndDataChangePartitionKey) || bytes.Equal(partition.Key(), schemaChangePartitionKey)
	includeDataDiff := bytes.Equal(partition.Key(), schemaAndDataChangePartitionKey) || bytes.Equal(partition.Key(), dataChangePartitionKey)

	patches, err := getPatchNodes(ctx, sqledb.DbData(), tableDeltas, fromRefDetails, toRefDetails, includeSchemaDiff, includeDataDiff)
	if err != nil {
		return nil, err
	}

	return newPatchTableFunctionRowIter(patches, fromRefDetails.hashStr, toRefDetails.hashStr), nil
}

// LookupPartitions is a sql.IndexedTable interface function that takes an index lookup and returns the set of corresponding partitions.
func (p *PatchTableFunction) LookupPartitions(ctx *sql.Context, lookup sql.IndexLookup) (sql.PartitionIter, error) {
	if lookup.Index.ID() == diffTypeColumnName {
		diffTypes, ok := index.LookupToPointSelectStr(lookup)
		if !ok {
			return nil, fmt.Errorf("failed to parse commit lookup ranges: %s", sql.DebugString(ctx, lookup.Ranges))
		}

		includeSchemaDiff := slices.Contains(diffTypes, diffTypeSchema)
		includeDataDiff := slices.Contains(diffTypes, diffTypeData)

		if includeSchemaDiff && includeDataDiff {
			return dtables.NewSliceOfPartitionsItr([]sql.Partition{
				&Partition{key: schemaAndDataChangePartitionKey},
			}), nil
		}

		if includeSchemaDiff {
			return dtables.NewSliceOfPartitionsItr([]sql.Partition{
				&Partition{key: schemaChangePartitionKey},
			}), nil
		}

		if includeDataDiff {
			return dtables.NewSliceOfPartitionsItr([]sql.Partition{
				&Partition{key: dataChangePartitionKey},
			}), nil
		}

		return dtables.NewSliceOfPartitionsItr([]sql.Partition{}), nil
	}

	return dtables.NewSliceOfPartitionsItr([]sql.Partition{
		&Partition{key: schemaAndDataChangePartitionKey},
	}), nil
}

func (p *PatchTableFunction) IndexedAccess(ctx *sql.Context, lookup sql.IndexLookup) sql.IndexedTable {
	return p
}

func (p *PatchTableFunction) GetIndexes(ctx *sql.Context) ([]sql.Index, error) {
	return []sql.Index{
		index.MockIndex(diffTypeColumnName, p.database.Name(), p.Name(), diffTypeColumnName, types.StringKind, false),
	}, nil
}

func (p *PatchTableFunction) PreciseMatch() bool {
	return true
}

var patchTableSchema = sql.Schema{
	&sql.Column{Name: orderColumnName, Type: sqltypes.Uint64, PrimaryKey: true, Nullable: false},
	&sql.Column{Name: fromColumnName, Type: sqltypes.LongText, Nullable: false},
	&sql.Column{Name: toColumnName, Type: sqltypes.LongText, Nullable: false},
	&sql.Column{Name: tableNameColumnName, Type: sqltypes.LongText, Nullable: false},
	&sql.Column{Name: diffTypeColumnName, Type: sqltypes.LongText, Nullable: false},
	&sql.Column{Name: statementColumnName, Type: sqltypes.LongText, Nullable: false},
}

// NewInstance creates a new instance of TableFunction interface
func (p *PatchTableFunction) NewInstance(ctx *sql.Context, db sql.Database, exprs []sql.Expression) (sql.Node, error) {
	newInstance := &PatchTableFunction{
		database: db,
	}

	node, err := newInstance.WithExpressions(ctx, exprs...)
	if err != nil {
		return nil, err
	}

	return node, nil
}

// Resolved implements the sql.Resolvable interface
func (p *PatchTableFunction) Resolved() bool {
	if p.tableNameExpr != nil {
		return p.commitsResolved() && p.tableNameExpr.Resolved()
	}
	return p.commitsResolved()
}

func (p *PatchTableFunction) IsReadOnly() bool {
	return true
}

func (p *PatchTableFunction) commitsResolved() bool {
	if p.dotCommitExpr != nil {
		return p.dotCommitExpr.Resolved()
	}
	return p.fromCommitExpr.Resolved() && p.toCommitExpr.Resolved()
}

// String implements the Stringer interface
func (p *PatchTableFunction) String() string {
	if p.dotCommitExpr != nil {
		if p.tableNameExpr != nil {
			return fmt.Sprintf("DOLT_PATCH(%s, %s)", p.dotCommitExpr.String(), p.tableNameExpr.String())
		}
		return fmt.Sprintf("DOLT_PATCH(%s)", p.dotCommitExpr.String())
	}
	if p.tableNameExpr != nil {
		return fmt.Sprintf("DOLT_PATCH(%s, %s, %s)", p.fromCommitExpr.String(), p.toCommitExpr.String(), p.tableNameExpr.String())
	}
	if p.fromCommitExpr != nil && p.toCommitExpr != nil {
		return fmt.Sprintf("DOLT_PATCH(%s, %s)", p.fromCommitExpr.String(), p.toCommitExpr.String())
	}
	return fmt.Sprintf("DOLT_PATCH(<INVALID>)")
}

// Schema implements the sql.Node interface.
func (p *PatchTableFunction) Schema(ctx *sql.Context) sql.Schema {
	return patchTableSchema
}

// Children implements the sql.Node interface.
func (p *PatchTableFunction) Children() []sql.Node {
	return nil
}

// WithChildren implements the sql.Node interface.
func (p *PatchTableFunction) WithChildren(ctx *sql.Context, children ...sql.Node) (sql.Node, error) {
	if len(children) != 0 {
		return nil, fmt.Errorf("unexpected children")
	}
	return p, nil
}

// CheckAuth implements the interface sql.AuthorizationCheckerNode.
func (p *PatchTableFunction) CheckAuth(ctx *sql.Context, opChecker sql.PrivilegedOperationChecker) bool {
	baseDB := plan.CheckPrivilegeNameForDatabase(p.database)
	if p.tableNameExpr != nil {
		if !sqltypes.IsText(p.tableNameExpr.Type(ctx)) {
			return ExpressionIsDeferred(ctx, p.tableNameExpr)
		}

		tableNameVal, err := p.tableNameExpr.Eval(ctx, nil)
		if err != nil {
			return false
		}
		tableName, ok := tableNameVal.(string)
		if !ok {
			return false
		}

		subject := sql.PrivilegeCheckSubject{Database: baseDB, Table: tableName}
		return opChecker.UserHasPrivileges(ctx, sql.NewPrivilegedOperation(subject, sql.PrivilegeType_Select))
	}

	tblNames, err := p.database.GetTableNames(ctx)
	if err != nil {
		return false
	}

	operations := make([]sql.PrivilegedOperation, 0, len(tblNames))
	for _, tblName := range tblNames {
		subject := sql.PrivilegeCheckSubject{Database: baseDB, Table: tblName}
		operations = append(operations, sql.NewPrivilegedOperation(subject, sql.PrivilegeType_Select))
	}

	return opChecker.UserHasPrivileges(ctx, operations...)
}

// Expressions implements the sql.Expressioner interface.
func (p *PatchTableFunction) Expressions() []sql.Expression {
	exprs := []sql.Expression{}
	if p.dotCommitExpr != nil {
		exprs = append(exprs, p.dotCommitExpr)
	} else {
		exprs = append(exprs, p.fromCommitExpr, p.toCommitExpr)
	}
	if p.tableNameExpr != nil {
		exprs = append(exprs, p.tableNameExpr)
	}
	return exprs
}

// WithExpressions implements the sql.Expressioner interface.
func (p *PatchTableFunction) WithExpressions(ctx *sql.Context, expr ...sql.Expression) (sql.Node, error) {
	if len(expr) < 1 {
		return nil, sql.ErrInvalidArgumentNumber.New(p.Name(), "1 to 3", len(expr))
	}

	for _, expr := range expr {
		if !expr.Resolved() {
			return nil, ErrInvalidNonLiteralArgument.New(p.Name(), expr.String())
		}
		// prepared statements resolve functions beforehand, so above check fails
		if _, ok := expr.(sql.FunctionExpression); ok {
			return nil, ErrInvalidNonLiteralArgument.New(p.Name(), expr.String())
		}
		if containsUnsupportedExpression(ctx, expr) {
			return nil, ErrInvalidNonLiteralArgument.New(p.Name(), expr.String())
		}
	}

	newPtf := *p
	if strings.Contains(expr[0].String(), "..") {
		if len(expr) < 1 || len(expr) > 2 {
			return nil, sql.ErrInvalidArgumentNumber.New(newPtf.Name(), "1 or 2", len(expr))
		}
		newPtf.dotCommitExpr = expr[0]
		if len(expr) == 2 {
			newPtf.tableNameExpr = expr[1]
		}
	} else {
		if len(expr) < 2 || len(expr) > 3 {
			return nil, sql.ErrInvalidArgumentNumber.New(newPtf.Name(), "2 or 3", len(expr))
		}
		newPtf.fromCommitExpr = expr[0]
		newPtf.toCommitExpr = expr[1]
		if len(expr) == 3 {
			newPtf.tableNameExpr = expr[2]
		}
	}

	// validate the expressions
	if newPtf.dotCommitExpr != nil {
		if !sqltypes.IsText(newPtf.dotCommitExpr.Type(ctx)) && !expression.IsBindVar(newPtf.dotCommitExpr) {
			return nil, sql.ErrInvalidArgumentDetails.New(newPtf.Name(), newPtf.dotCommitExpr.String())
		}
	} else {
		if !sqltypes.IsText(newPtf.fromCommitExpr.Type(ctx)) && !expression.IsBindVar(newPtf.fromCommitExpr) {
			return nil, sql.ErrInvalidArgumentDetails.New(newPtf.Name(), newPtf.fromCommitExpr.String())
		}
		if !sqltypes.IsText(newPtf.toCommitExpr.Type(ctx)) && !expression.IsBindVar(newPtf.toCommitExpr) {
			return nil, sql.ErrInvalidArgumentDetails.New(newPtf.Name(), newPtf.toCommitExpr.String())
		}
	}

	if newPtf.tableNameExpr != nil {
		if !sqltypes.IsText(newPtf.tableNameExpr.Type(ctx)) && !expression.IsBindVar(newPtf.tableNameExpr) {
			return nil, sql.ErrInvalidArgumentDetails.New(newPtf.Name(), newPtf.tableNameExpr.String())
		}
	}

	return &newPtf, nil
}

// Database implements the sql.Databaser interface
func (p *PatchTableFunction) Database() sql.Database {
	return p.database
}

// WithDatabase implements the sql.Databaser interface
func (p *PatchTableFunction) WithDatabase(database sql.Database) (sql.Node, error) {
	np := *p
	np.database = database
	return &np, nil
}

// Name implements the sql.TableFunction interface
func (p *PatchTableFunction) Name() string {
	return "dolt_patch"
}

// RowIter implements the sql.ExecSourceRel interface
func (p *PatchTableFunction) RowIter(ctx *sql.Context, row sql.Row) (sql.RowIter, error) {
	partitions, err := p.Partitions(ctx)
	if err != nil {
		return nil, err
	}

	return sql.NewTableRowIter(ctx, p, partitions), nil
}

// evaluateArguments returns fromCommitVal, toCommitVal, dotCommitVal, and tableName.
// It evaluates the argument expressions to turn them into values this PatchTableFunction
// can use. Note that this method only evals the expressions, and doesn't validate the values.
func (p *PatchTableFunction) evaluateArguments(ctx *sql.Context) (interface{}, interface{}, interface{}, string, error) {
	var tableName string
	if p.tableNameExpr != nil {
		tableNameVal, err := p.tableNameExpr.Eval(ctx, nil)
		if err != nil {
			return nil, nil, nil, "", err
		}
		tn, ok := tableNameVal.(string)
		if !ok {
			return nil, nil, nil, "", ErrInvalidTableName.New(p.tableNameExpr.String())
		}
		tableName = tn
	}

	if p.dotCommitExpr != nil {
		dotCommitVal, err := p.dotCommitExpr.Eval(ctx, nil)
		if err != nil {
			return nil, nil, nil, "", err
		}

		return nil, nil, dotCommitVal, tableName, nil
	}

	fromCommitVal, err := p.fromCommitExpr.Eval(ctx, nil)
	if err != nil {
		return nil, nil, nil, "", err
	}

	toCommitVal, err := p.toCommitExpr.Eval(ctx, nil)
	if err != nil {
		return nil, nil, nil, "", err
	}

	return fromCommitVal, toCommitVal, nil, tableName, nil
}

type patchNode struct {
	tblName          doltdb.TableName
	schemaPatchStmts []string
	dataPatchStmts   []string
}

// getPatchNodes returns the patch statements for |tableDeltas|, in the order they must be replayed. Foreign keys added to
// existing tables come after the changes for every table, so that replaying the data changes doesn't trigger their
// referential actions.
func getPatchNodes(ctx *sql.Context, dbData env.DbData[*sql.Context], tableDeltas []diff.TableDelta, fromRefDetails, toRefDetails *refDetails, includeSchemaDiff, includeDataDiff bool) (patches []*patchNode, err error) {
	var addFkPatches []*patchNode
	for _, td := range tableDeltas {
		if td.FromTable == nil && td.ToTable == nil {
			// no diff
			if !strings.HasPrefix(td.FromName.Name, diff.DBPrefix) || !strings.HasPrefix(td.ToName.Name, diff.DBPrefix) {
				continue
			}

			// db collation diff
			dbName := strings.TrimPrefix(td.ToName.Name, diff.DBPrefix)
			fromColl, cerr := fromRefDetails.root.GetCollation(ctx)
			if cerr != nil {
				return nil, cerr
			}
			toColl, cerr := toRefDetails.root.GetCollation(ctx)
			if cerr != nil {
				return nil, cerr
			}
			formatter := overrides.SchemaFormatterFromContext(ctx)
			alterDBCollStmt := sqlfmt.AlterDatabaseCollateStmt(formatter, dbName, fromColl, toColl)
			patches = append(patches, &patchNode{
				tblName:          td.FromName,
				schemaPatchStmts: []string{alterDBCollStmt},
				dataPatchStmts:   []string{},
			})
		}

		tblName := td.ToName
		if td.IsDrop() {
			tblName = td.FromName
		}

		if tblName.Name == doltdb.UserFunctionsTableName {
			if includeSchemaDiff || includeDataDiff {
				fnStmts, err := getUserFunctionsSqlPatch(ctx, dbData, td, fromRefDetails, toRefDetails)
				if err != nil {
					return nil, err
				}
				patches = append(patches, &patchNode{tblName: tblName, schemaPatchStmts: fnStmts})
			}
			continue
		}

		// Get SCHEMA DIFF
		var schemaStmts, addFkStmts []string
		if includeSchemaDiff {
			schemaStmts, addFkStmts, err = sqlfmt.GenerateSqlPatchSchemaStatements(ctx, toRefDetails.root, td)
			if err != nil {
				return nil, err
			}
		}

		// Get DATA DIFF
		var dataStmts []string
		if includeDataDiff && canGetDataDiff(ctx, td) {
			dataStmts, err = getUserTableDataSqlPatch(ctx, dbData, td, fromRefDetails, toRefDetails)
			if err != nil {
				return nil, err
			}
		}

		patches = append(patches, &patchNode{tblName: tblName, schemaPatchStmts: schemaStmts, dataPatchStmts: dataStmts})
		if len(addFkStmts) > 0 {
			addFkPatches = append(addFkPatches, &patchNode{tblName: tblName, schemaPatchStmts: addFkStmts})
		}
	}

	return append(patches, addFkPatches...), nil
}

func getUserFunctionsSqlPatch(ctx *sql.Context, dbData env.DbData[*sql.Context], td diff.TableDelta, fromRefDetails, toRefDetails *refDetails) ([]string, error) {
	diffSch, projections, ri, err := getDiffQuery(ctx, dbData, td, fromRefDetails, toRefDetails)
	if err != nil {
		return nil, err
	}
	defer ri.Close(ctx)

	fromNameIdx := diffSch.IndexOfColName("from_" + doltdb.UserFunctionsTableNameCol)
	toNameIdx := diffSch.IndexOfColName("to_" + doltdb.UserFunctionsTableNameCol)
	fromStmtIdx := diffSch.IndexOfColName("from_" + doltdb.UserFunctionsTableCreateStmtCol)
	toStmtIdx := diffSch.IndexOfColName("to_" + doltdb.UserFunctionsTableCreateStmtCol)
	toSqlModeIdx := diffSch.IndexOfColName("to_" + doltdb.UserFunctionsTableSqlModeCol)

	var currentSqlMode string
	if ctx != nil && ctx.Session != nil {
		if variable, err := ctx.Session.GetSessionVariable(ctx, "SQL_MODE"); err == nil {
			currentSqlMode, _ = variable.(string)
		}
	}

	formatter := overrides.SchemaFormatterFromContext(ctx)
	unwrapCol := func(row sql.Row, idx int) (string, error) {
		if idx < 0 || idx >= len(row) || row[idx] == nil {
			return "", nil
		}
		s, ok, err := sql.Unwrap[string](ctx, row[idx])
		if err != nil {
			return "", err
		}
		if !ok {
			return "", fmt.Errorf("expected string in dolt_user_functions diff, got %T", row[idx])
		}
		return s, nil
	}

	var stmts []string
	for {
		r, err := ri.Next(ctx)
		if err == io.EOF {
			return stmts, nil
		}
		if err != nil {
			return nil, err
		}

		r, err = rowexec.ProjectRow(ctx, projections, r)
		if err != nil {
			return nil, err
		}

		fromName, err := unwrapCol(r, fromNameIdx)
		if err != nil {
			return nil, err
		}
		toName, err := unwrapCol(r, toNameIdx)
		if err != nil {
			return nil, err
		}
		fromStmt, err := unwrapCol(r, fromStmtIdx)
		if err != nil {
			return nil, err
		}
		toStmt, err := unwrapCol(r, toStmtIdx)
		if err != nil {
			return nil, err
		}
		toSqlMode, err := unwrapCol(r, toSqlModeIdx)
		if err != nil {
			return nil, err
		}

		fnName := toName
		if fnName == "" {
			fnName = fromName
		}

		if fromStmt != "" {
			stmts = append(stmts, fmt.Sprintf("DROP FUNCTION %s;", formatter.QuoteIdentifier(fnName)))
		}
		if toStmt != "" {
			modeChanged := toSqlMode != "" && toSqlMode != currentSqlMode
			if modeChanged {
				stmts = append(stmts, "SET @previousSqlMode=@@SQL_MODE;")
				stmts = append(stmts, fmt.Sprintf("SET @@SQL_MODE='%s';", toSqlMode))
			}
			stmts = append(stmts, sqlfmt.NormalizeCreateFuncStmt(toStmt))
			if modeChanged {
				stmts = append(stmts, "SET @@SQL_MODE=@previousSqlMode;")
			}
		}
	}
}

func canGetDataDiff(ctx *sql.Context, td diff.TableDelta) bool {
	if td.IsDrop() {
		return false // don't output DELETE FROM statements after DROP TABLE
	}

	// not diffable
	if schema.ComparePrimaryKeys(td.FromSch, td.ToSch) == schema.PrimaryKeysDiffer {
		ctx.Session.Warn(&sql.Warning{
			Level:   "Warning",
			Code:    mysql.ERNotSupportedYet,
			Message: fmt.Sprintf("Primary key sets differ between revisions for table '%s', skipping data diff", td.ToName),
		})
		return false
	}

	return true
}

func getUserTableDataSqlPatch(ctx *sql.Context, dbData env.DbData[*sql.Context], td diff.TableDelta, fromRefDetails, toRefDetails *refDetails) ([]string, error) {
	// ToTable is used as target table as it cannot be nil at this point
	diffSch, projections, ri, err := getDiffQuery(ctx, dbData, td, fromRefDetails, toRefDetails)
	if err != nil {
		return nil, err
	}

	targetPkSch, err := sqlutil.FromDoltSchema(ctx, "", td.ToName.Name, td.ToSch)
	if err != nil {
		return nil, err
	}

	return getDataSqlPatchResults(ctx, diffSch, targetPkSch.Schema, projections, ri, td.ToName.Name, td.ToSch)
}

func getDataSqlPatchResults(ctx *sql.Context, diffQuerySch, targetSch sql.Schema, projections []sql.Expression, iter sql.RowIter, tn string, tsch schema.Schema) ([]string, error) {
	ds, err := diff.NewDiffSplitter(diffQuerySch, targetSch)
	if err != nil {
		return nil, err
	}

	var res []string
	for {
		r, err := iter.Next(ctx)
		if err == io.EOF {
			return res, nil
		} else if err != nil {
			return nil, err
		}

		r, err = rowexec.ProjectRow(ctx, projections, r)
		if err != nil {
			return nil, err
		}

		oldRow, newRow, err := ds.SplitDiffResultRow(ctx, r)
		if err != nil {
			return nil, err
		}

		var stmt string
		if oldRow.Row != nil {
			stmt, err = sqlfmt.GenerateDataDiffStatement(ctx, tn, tsch, oldRow.Row, oldRow.RowDiff, oldRow.ColDiffs)
			if err != nil {
				return nil, err
			}
		}

		if newRow.Row != nil {
			stmt, err = sqlfmt.GenerateDataDiffStatement(ctx, tn, tsch, newRow.Row, newRow.RowDiff, newRow.ColDiffs)
			if err != nil {
				return nil, err
			}
		}

		if stmt != "" {
			res = append(res, stmt)
		}
	}
}

// getDiffQuery returns diff schema for specified columns and array of sql.Expression as projection to be used
// on diff table function row iter. This function attempts to imitate running a query
// fmt.Sprintf("select %s, %s from dolt_diff('%s', '%s', '%s')", columnsWithDiff, "diff_type", fromRef, toRef, tableName)
// on sql engine, which returns the schema and rowIter of the final data diff result.
func getDiffQuery(ctx *sql.Context, dbData env.DbData[*sql.Context], td diff.TableDelta, fromRefDetails, toRefDetails *refDetails) (sql.Schema, []sql.Expression, sql.RowIter, error) {
	diffTableSchema, err := dtables.GetDiffTableSchemaAndJoiner(td.FromSch, td.ToSch)
	if err != nil {
		return nil, nil, nil, err
	}
	diffPKSch, err := sqlutil.FromDoltSchema(ctx, "", "", diffTableSchema)
	if err != nil {
		return nil, nil, nil, err
	}

	columnsWithDiff := getColumnNamesWithDiff(td.FromSch, td.ToSch)
	diffQuerySqlSch, projections := getDiffQuerySqlSchemaAndProjections(diffPKSch.Schema, columnsWithDiff)

	dp := dtables.NewDiffPartition(td.ToTable, td.FromTable, toRefDetails.hashStr, fromRefDetails.hashStr, toRefDetails.commitTime, fromRefDetails.commitTime, td.ToSch, td.FromSch, nil)
	ri := dtables.NewDiffPartitionRowIter(dp, dbData.Ddb)

	return diffQuerySqlSch, projections, ri, nil
}

func getColumnNamesWithDiff(fromSch, toSch schema.Schema) []string {
	var cols []string

	if fromSch != nil {
		_ = fromSch.GetAllCols().Iter(func(tag uint64, col schema.Column) (stop bool, err error) {
			cols = append(cols, fmt.Sprintf("from_%s", col.Name))
			return false, nil
		})
	}
	if toSch != nil {
		_ = toSch.GetAllCols().Iter(func(tag uint64, col schema.Column) (stop bool, err error) {
			cols = append(cols, fmt.Sprintf("to_%s", col.Name))
			return false, nil
		})
	}
	return cols
}

// getDiffQuerySqlSchemaAndProjections returns the schema of columns with data diff and "diff_type". This is used for diff splitter.
// When extracting the diff schema, the ordering must follow the ordering of given columns
func getDiffQuerySqlSchemaAndProjections(diffTableSch sql.Schema, columns []string) (sql.Schema, []sql.Expression) {
	type column struct {
		sqlCol *sql.Column
		idx    int
	}

	columns = append(columns, diffTypeColumnName)
	colMap := make(map[string]*column)
	for _, c := range columns {
		colMap[c] = nil
	}

	var cols = make([]*sql.Column, len(columns))
	var getFieldCols = make([]sql.Expression, len(columns))

	for i, c := range diffTableSch {
		if _, ok := colMap[c.Name]; ok {
			colMap[c.Name] = &column{c, i}
		}
	}

	for i, c := range columns {
		col := colMap[c].sqlCol
		cols[i] = col
		getFieldCols[i] = expression.NewGetField(colMap[c].idx, col.Type, col.Name, col.Nullable)
	}

	return cols, getFieldCols
}

// ------------------------------------
// patchTableFunctionRowIter
// ------------------------------------

var _ sql.RowIter = (*patchTableFunctionRowIter)(nil)

type patchTableFunctionRowIter struct {
	currentPatch   *patchNode
	currentRowIter *sql.RowIter
	fromRef        string
	toRef          string
	patches        []*patchNode
	patchIdx       int
	statementIdx   int
}

// newPatchTableFunctionRowIter iterates over each patch nodes given returning
// each statement in each patch node as a single row including from_commit_hash,
// to_commit_hash and table_name prepended to diff_type and statement for each patch statement.
func newPatchTableFunctionRowIter(patchNodes []*patchNode, fromRef, toRef string) sql.RowIter {
	return &patchTableFunctionRowIter{
		patches:      patchNodes,
		patchIdx:     0,
		statementIdx: 0,
		fromRef:      fromRef,
		toRef:        toRef,
	}
}

func (itr *patchTableFunctionRowIter) Next(ctx *sql.Context) (sql.Row, error) {
	for {
		if itr.patchIdx >= len(itr.patches) {
			return nil, io.EOF
		}
		if itr.currentPatch == nil {
			itr.currentPatch = itr.patches[itr.patchIdx]
		}
		if itr.currentRowIter == nil {
			ri := newPatchStatementsRowIter(itr.currentPatch.schemaPatchStmts, itr.currentPatch.dataPatchStmts)
			itr.currentRowIter = &ri
		}

		row, err := (*itr.currentRowIter).Next(ctx)
		if err == io.EOF {
			itr.currentPatch = nil
			itr.currentRowIter = nil
			itr.patchIdx++
			continue
		} else if err != nil {
			return nil, err
		} else {
			itr.statementIdx++
			r := sql.Row{
				itr.statementIdx,                  // statement_order
				itr.fromRef,                       // from_commit_hash
				itr.toRef,                         // to_commit_hash
				itr.currentPatch.tblName.String(), // table_name
			}
			r = append(r, row...)
			return r, nil
		}
	}
}

func (itr *patchTableFunctionRowIter) Close(_ *sql.Context) error {
	return nil
}

// ------------------------------------
// patchStatementsRowIter
// ------------------------------------

var _ sql.RowIter = (*patchStatementsRowIter)(nil)

type patchStatementsRowIter struct {
	stmts  []string
	ddlLen int
	idx    int
}

// newPatchStatementsRowIter iterates over each patch statements returning row of diff_type of either 'schema' or 'data' with the statement.
func newPatchStatementsRowIter(ddlStmts, dataStmts []string) sql.RowIter {
	return &patchStatementsRowIter{
		stmts:  append(ddlStmts, dataStmts...),
		ddlLen: len(ddlStmts),
		idx:    0,
	}
}

func (p *patchStatementsRowIter) Next(ctx *sql.Context) (sql.Row, error) {
	defer func() {
		p.idx++
	}()

	if p.idx >= len(p.stmts) {
		return nil, io.EOF
	}

	if p.stmts == nil {
		return nil, io.EOF
	}

	stmt := p.stmts[p.idx]
	diffType := diffTypeSchema
	if p.idx >= p.ddlLen {
		diffType = diffTypeData
	}

	return sql.Row{
		diffType, // diff_type
		stmt,     // statement
	}, nil
}

func (p *patchStatementsRowIter) Close(_ *sql.Context) error {
	return nil
}
