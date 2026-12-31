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

package sqlfmt

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/cmd/dolt/errhand"
	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/overrides"
	"github.com/dolthub/dolt/go/libraries/utils/set"
)

// GenerateDataDiffStatement returns any data diff in SQL statements for given table including INSERT, UPDATE and DELETE row statements.
func GenerateDataDiffStatement(ctx *sql.Context, tableName string, sch schema.Schema, row sql.Row, rowDiffType diff.ChangeType, colDiffTypes []diff.ChangeType) (string, error) {
	if len(row) != len(colDiffTypes) {
		return "", fmt.Errorf("expected the same size for columns and diff types, got %d and %d", len(row), len(colDiffTypes))
	}

	switch rowDiffType {
	case diff.Added:
		return SqlRowAsInsertStmt(ctx, row, tableName, sch)
	case diff.Removed:
		return SqlRowAsDeleteStmt(ctx, row, tableName, sch, 0)
	case diff.ModifiedNew:
		updatedCols := set.NewEmptyStrSet()
		for i, diffType := range colDiffTypes {
			if diffType != diff.None {
				updatedCols.Add(sch.GetAllCols().GetByIndex(i).Name)
			}
		}
		if updatedCols.Size() == 0 {
			return "", nil
		}
		return SqlRowAsUpdateStmt(ctx, row, tableName, sch, updatedCols)
	case diff.ModifiedOld:
		// do nothing, we only issue UPDATE for ModifiedNew
		return "", nil
	default:
		return "", fmt.Errorf("unexpected row diff type: %v", rowDiffType)
	}
}

// GenerateSqlPatchSchemaStatements examines the table schema changes in the specified TableDelta |td| and returns
// a slice of SQL path statements that represent the equivalent SQL DDL statements for those schema changes. The
// specified RootValue, |toRoot|, must be the RootValue that was used as the "To" root when computing the specified
// TableDelta.
//
// The ALTER TABLE statements that add foreign keys to an existing table are returned separately, in |addFkStmts|. A
// patch that also changes data must run them after the data changes for every table. Otherwise, replaying a change to a
// parent row triggers the new foreign key's referential actions, which can delete or modify child rows.
func GenerateSqlPatchSchemaStatements(ctx *sql.Context, toRoot doltdb.RootValue, td diff.TableDelta) (ddlStatements, addFkStmts []string, err error) {
	formatter := overrides.SchemaFormatterFromContext(ctx)
	toSchemas, err := doltdb.GetAllSchemas(ctx, toRoot)
	if err != nil {
		return nil, nil, fmt.Errorf("could not read schemas from toRoot, cause: %s", err.Error())
	}

	fromSch, toSch, err := td.GetSchemas(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("cannot retrieve schema for table %s, cause: %s", td.ToName, err.Error())
	}

	if td.IsDrop() {
		ddlStatements = append(ddlStatements, DropTableStmt(formatter, td.FromName.Name))
	} else if td.IsAdd() {
		stmt, err := GenerateCreateTableStatement(ctx, td.ToName.Name, td.ToSch, td.ToFks, td.ToFksParentSch, false)
		if err != nil {
			return nil, nil, errhand.VerboseErrorFromError(err)
		}
		ddlStatements = append(ddlStatements, stmt)
	} else {
		return generateNonCreateNonDropTableSqlSchemaDiff(ctx, formatter, td, toSchemas, fromSch, toSch)
	}

	return ddlStatements, nil, nil
}

// generateNonCreateNonDropTableSqlSchemaDiff returns any schema diff in SQL statements that is NEITHER 'CREATE TABLE' NOR 'DROP TABLE' statements.
// Statements that add foreign keys are returned separately, in |addFkStmts|.
// TODO: schema names
func generateNonCreateNonDropTableSqlSchemaDiff(ctx *sql.Context, formatter sql.SchemaFormatter, td diff.TableDelta, toSchemas map[doltdb.TableName]schema.Schema, fromSch, toSch schema.Schema) (ddlStatements, addFkStmts []string, err error) {
	if td.IsAdd() || td.IsDrop() {
		// use add and drop specific methods
		return nil, nil, nil
	}

	if td.FromName != td.ToName {
		ddlStatements = append(ddlStatements, RenameTableStmt(formatter, td.FromName.Name, td.ToName.Name))
	}

	eq := schema.SchemasAreEqual(fromSch, toSch)
	if eq && !td.HasFKChanges() {
		return ddlStatements, nil, nil
	}

	colDiffs, unionTags := diff.DiffSchColumns(fromSch, toSch)
	for _, tag := range unionTags {
		cd := colDiffs[tag]
		// SystemHidden columns are the hidden columns Dolt creates internally to back a
		// functional/expression index, so we don't include them here.
		if (cd.Old != nil && cd.Old.SystemHidden) || (cd.New != nil && cd.New.SystemHidden) {
			continue
		}
		switch cd.DiffType {
		case diff.SchDiffNone:
		case diff.SchDiffAdded:
			ddlStatements = append(ddlStatements, AlterTableAddColStmt(formatter, td.ToName.Name, GenerateCreateTableColumnDefinition(ctx, formatter, *cd.New, sql.CollationID(td.ToSch.GetCollation()))))
		case diff.SchDiffRemoved:
			ddlStatements = append(ddlStatements, AlterTableDropColStmt(formatter, td.ToName.Name, cd.Old.Name))
		case diff.SchDiffModified:
			// Ignore any primary key set changes here
			if cd.Old.IsPartOfPK != cd.New.IsPartOfPK {
				continue
			}
			if cd.Old.Name != cd.New.Name {
				ddlStatements = append(ddlStatements, AlterTableRenameColStmt(formatter, td.ToName.Name, cd.Old.Name, cd.New.Name))
			}
			if !cd.Old.TypeInfo.Equals(cd.New.TypeInfo) ||
				cd.Old.Default != cd.New.Default ||
				cd.Old.OnUpdate != cd.New.OnUpdate ||
				cd.Old.Comment != cd.New.Comment ||
				!schema.ColConstraintsAreEqual(cd.Old.Constraints, cd.New.Constraints) {
				ddlStatements = append(ddlStatements, AlterTableModifyColStmt(formatter, td.ToName.Name,
					GenerateCreateTableColumnDefinition(ctx, formatter, *cd.New, sql.CollationID(td.ToSch.GetCollation()))))
			}
		}
	}

	// Print changes between a primary key set change. It contains an ALTER TABLE DROP and an ALTER TABLE ADD
	if !schema.ColCollsAreEqual(fromSch.GetPKCols(), toSch.GetPKCols()) {
		ddlStatements = append(ddlStatements, AlterTableDropPks(formatter, td.ToName.Name))
		if toSch.GetPKCols().Size() > 0 {
			ddlStatements = append(ddlStatements, AlterTableAddPrimaryKeys(formatter, td.ToName.Name, toSch.GetPKCols().GetColumnNames()))
		}
	}

	for _, idxDiff := range diff.DiffSchIndexes(fromSch, toSch) {
		switch idxDiff.DiffType {
		case diff.SchDiffNone:
		case diff.SchDiffAdded:
			ddlStatements = append(ddlStatements, AlterTableAddIndexStmt(formatter, td.ToName.Name, idxDiff.To))
		case diff.SchDiffRemoved:
			ddlStatements = append(ddlStatements, AlterTableDropIndexStmt(formatter, td.FromName.Name, idxDiff.From))
		case diff.SchDiffModified:
			ddlStatements = append(ddlStatements, AlterTableDropIndexStmt(formatter, td.FromName.Name, idxDiff.From))
			ddlStatements = append(ddlStatements, AlterTableAddIndexStmt(formatter, td.ToName.Name, idxDiff.To))
		}
	}

	for _, fkDiff := range diff.DiffForeignKeys(td.FromFks, td.ToFks) {
		switch fkDiff.DiffType {
		case diff.SchDiffNone:
		case diff.SchDiffAdded:
			parentSch := toSchemas[fkDiff.To.ReferencedTableName]
			addFkStmts = append(addFkStmts, AlterTableAddForeignKeyStmt(formatter, fkDiff.To, toSch, parentSch))
		case diff.SchDiffRemoved:
			from := fkDiff.From
			ddlStatements = append(ddlStatements, AlterTableDropForeignKeyStmt(formatter, from.TableName, from.Name))
		case diff.SchDiffModified:
			from := fkDiff.From
			ddlStatements = append(ddlStatements, AlterTableDropForeignKeyStmt(formatter, from.TableName, from.Name))
			parentSch := toSchemas[fkDiff.To.ReferencedTableName]
			addFkStmts = append(addFkStmts, AlterTableAddForeignKeyStmt(formatter, fkDiff.To, toSch, parentSch))
		}
	}

	for _, checkDiff := range diffChecks(fromSch.Checks(), toSch.Checks()) {
		if checkDiff.from != nil {
			ddlStatements = append(ddlStatements, AlterTableDropCheckStmt(formatter, td.ToName.Name, checkDiff.from))
		}
		if checkDiff.to != nil {
			ddlStatements = append(ddlStatements, AlterTableAddCheckStmt(formatter, td.ToName.Name, checkDiff.to))
		}
	}

	// Handle charset/collation changes
	toCollation := toSch.GetCollation()
	fromCollation := fromSch.GetCollation()
	if toCollation != fromCollation {
		ddlStatements = append(ddlStatements, AlterTableCollateStmt(formatter, td.ToName.Name, fromCollation, toCollation))
	}

	// Handle adaptive encoding max row size changes
	toTargetRowSize := toSch.GetTargetRowSize()
	fromTargetRowSize := fromSch.GetTargetRowSize()
	if toTargetRowSize != fromTargetRowSize {
		ddlStatements = append(ddlStatements, fmt.Sprintf("ALTER TABLE %s TARGET_ROW_SIZE=%d;", formatter.QuoteIdentifier(td.ToName.Name), toTargetRowSize))
	}

	return ddlStatements, addFkStmts, nil
}

// currentTimestampDefault matches a stored column default that calls CURRENT_TIMESTAMP. Dolt stores this call without
// parentheses for every column type. A string literal with the same text is stored with its quotes, so it doesn't match.
var currentTimestampDefault = regexp.MustCompile(`(?i)^CURRENT_TIMESTAMP(\(\d*\))?$`)

// GenerateCreateTableColumnDefinition returns column definition for CREATE TABLE statement with no indentation
func GenerateCreateTableColumnDefinition(ctx *sql.Context, formatter sql.SchemaFormatter, col schema.Column, tableCollation sql.CollationID) string {
	colStr := GenerateCreateTableIndentedColumnDefinition(ctx, formatter, col, tableCollation)
	return strings.TrimPrefix(colStr, "  ")
}

// GenerateCreateTableIndentedColumnDefinition returns column definition for CREATE TABLE statement with no indentation
func GenerateCreateTableIndentedColumnDefinition(ctx *sql.Context, formatter sql.SchemaFormatter, col schema.Column, tableCollation sql.CollationID) string {
	var defaultVal, genVal, onUpdateVal *sql.ColumnDefaultValue
	if col.Default != "" {
		sqlType := col.TypeInfo.ToSqlType()
		_, isExtended := sqlType.(sql.ExtendedType)
		if !isExtended && currentTimestampDefault.MatchString(col.Default) {
			// Only DATETIME and TIMESTAMP columns accept CURRENT_TIMESTAMP without parentheses.
			if !types.IsDatetimeType(sqlType) && !types.IsTimestampType(sqlType) {
				col.Default = fmt.Sprintf("(%s)", col.Default)
			}
		} else if !isExtended && col.Default[0] != '(' && col.Default[len(col.Default)-1] != ')' && col.Default[0] != '\'' && col.Default[len(col.Default)-1] != '\'' && col.Default != "NULL" {
			// hacky way to determine if column default is an expression
			col.Default = fmt.Sprintf("'%s'", col.Default)
		}
		defaultVal = sql.NewUnresolvedColumnDefaultValue(col.Default)
	}
	if col.Generated != "" {
		genVal = sql.NewUnresolvedColumnDefaultValue(col.Generated)
	}
	if col.OnUpdate != "" {
		onUpdateVal = &sql.ColumnDefaultValue{
			Expr:    &sql.UnresolvedColumnDefault{ExprString: col.OnUpdate},
			Literal: true,
		}
	}

	return formatter.GenerateCreateTableColumnDefinition(
		ctx,
		&sql.Column{
			Name:          col.Name,
			Type:          col.TypeInfo.ToSqlType(),
			Default:       defaultVal,
			AutoIncrement: col.AutoIncrement,
			Nullable:      col.IsNullable(),
			Comment:       col.Comment,
			Generated:     genVal,
			Virtual:       col.Virtual,
			Hidden:        col.Hidden,
			HiddenSystem:  col.SystemHidden,
			OnUpdate:      onUpdateVal,
		}, col.Default, col.OnUpdate, tableCollation)
}

// indexColumnDDLExpressions returns the SQL expression to use for each column in |index|'s column list when
// generating CREATE TABLE / ALTER TABLE DDL. For a normal column, this is just the quoted column name. For the
// hidden column backing a functional/expression index, the hidden column's name must never be referenced
// directly in DDL sent to a real MySQL server.
func indexColumnDDLExpressions(formatter sql.SchemaFormatter, index schema.Index) []string {
	tags := index.IndexedColumnTags()
	exprs := make([]string, len(tags))
	for i, tag := range tags {
		col, _ := index.GetColumn(tag)
		if col.SystemHidden && col.Generated != "" {
			exprs[i] = col.Generated
		} else {
			exprs[i] = formatter.QuoteIdentifier(col.Name)
		}
		exprs[i] += indexColumnOrderSuffix(index, i)
	}
	return exprs
}

// indexColumnOrderSuffix returns " DESC" when column `i` of `index` is stored in descending order, and "" otherwise.
func indexColumnOrderSuffix(index schema.Index, i int) string {
	if orders := index.ColumnOrders(); i < len(orders) && orders[i].Descending {
		return " DESC"
	}
	return ""
}

// indexColumnNames returns the quoted name of each column in |index|'s column list, unconditionally, including
// columns backing a functional/expression index.
func indexColumnNames(formatter sql.SchemaFormatter, index schema.Index) []string {
	colNames := index.ColumnNames()
	quotedColNames := make([]string, len(colNames))
	for i, name := range colNames {
		quotedColNames[i] = formatter.QuoteIdentifier(name) + indexColumnOrderSuffix(index, i)
	}
	return quotedColNames
}

// GenerateCreateTableForeignKeyDefinition returns foreign key definition for CREATE TABLE statement with indentation of 2 spaces
func GenerateCreateTableForeignKeyDefinition(formatter sql.SchemaFormatter, fk doltdb.ForeignKey, sch, parentSch schema.Schema) string {
	// TAGS: Use of tags here is within a single table, so is safe
	var fkCols []string
	if fk.IsResolved() {
		for _, tag := range fk.TableColumns {
			c, _ := sch.GetAllCols().GetByTag(tag)
			fkCols = append(fkCols, c.Name)
		}
	} else {
		fkCols = append(fkCols, fk.UnresolvedFKDetails.TableColumns...)
	}

	var parentCols []string
	if parentSch != nil && fk.IsResolved() {
		for _, tag := range fk.ReferencedTableColumns {
			c, _ := parentSch.GetAllCols().GetByTag(tag)
			parentCols = append(parentCols, c.Name)
		}
	} else {
		// the referenced table is dropped, so the schema is nil or the foreign key is not resolved
		parentCols = append(parentCols, fk.UnresolvedFKDetails.ReferencedTableColumns...)
	}

	// TODO: schema name
	return formatter.GenerateCreateTableForiegnKeyDefinition(fk.Name, fkCols, fk.ReferencedTableName.Name, parentCols,
		referentialActionClause(fk.OnDelete), referentialActionClause(fk.OnUpdate))
}

// referentialActionClause returns the SQL for |action|, or an empty string if the foreign key didn't specify one.
func referentialActionClause(action doltdb.ForeignKeyReferentialAction) string {
	if action == doltdb.ForeignKeyReferentialAction_DefaultAction {
		return ""
	}
	return action.String()
}

// GenerateCreateTableCheckConstraintClause returns check constraint clause definition for CREATE TABLE statement with indentation of 2 spaces
func GenerateCreateTableCheckConstraintClause(formatter sql.SchemaFormatter, check schema.Check) string {
	return formatter.GenerateCreateTableCheckConstraintClause(check.Name(), check.Expression(), check.Enforced())
}

func DropTableStmt(formatter sql.SchemaFormatter, tableName string) string {
	var b strings.Builder
	b.WriteString("DROP TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(";")
	return b.String()
}

func DropTableIfExistsStmt(formatter sql.SchemaFormatter, tableName string) string {
	var b strings.Builder
	b.WriteString("DROP TABLE IF EXISTS ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(";")
	return b.String()
}

func AlterTableAddColStmt(formatter sql.SchemaFormatter, tableName string, newColDef string) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(" ADD ")
	b.WriteString(newColDef)
	b.WriteRune(';')
	return b.String()
}

func AlterTableModifyColStmt(formatter sql.SchemaFormatter, tableName string, newColDef string) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(" MODIFY COLUMN ")
	b.WriteString(newColDef)
	b.WriteRune(';')
	return b.String()
}

func AlterTableDropColStmt(formatter sql.SchemaFormatter, tableName string, oldColName string) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(" DROP ")
	b.WriteString(formatter.QuoteIdentifier(oldColName))
	b.WriteRune(';')
	return b.String()
}

func AlterTableRenameColStmt(formatter sql.SchemaFormatter, tableName string, oldColName string, newColName string) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(" RENAME COLUMN ")
	b.WriteString(formatter.QuoteIdentifier(oldColName))
	b.WriteString(" TO ")
	b.WriteString(formatter.QuoteIdentifier(newColName))
	b.WriteRune(';')
	return b.String()
}

func AlterTableDropPks(formatter sql.SchemaFormatter, tableName string) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(" DROP PRIMARY KEY")
	b.WriteRune(';')
	return b.String()
}

func AlterTableAddPrimaryKeys(formatter sql.SchemaFormatter, tableName string, pkColNames []string) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(" ADD PRIMARY KEY (")

	for i := 0; i < len(pkColNames); i++ {
		if i == 0 {
			b.WriteString(pkColNames[i])
		} else {
			b.WriteString("," + pkColNames[i])
		}
	}
	b.WriteRune(')')
	b.WriteRune(';')
	return b.String()
}

func RenameTableStmt(formatter sql.SchemaFormatter, fromName string, toName string) string {
	var b strings.Builder
	b.WriteString("RENAME TABLE ")
	b.WriteString(formatter.QuoteIdentifier(fromName))
	b.WriteString(" TO ")
	b.WriteString(formatter.QuoteIdentifier(toName))
	b.WriteString(";")

	return b.String()
}

func AlterTableAddIndexStmt(formatter sql.SchemaFormatter, tableName string, idx schema.Index) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	if idx.IsUnique() {
		b.WriteString(" ADD UNIQUE INDEX ")
	} else {
		b.WriteString(" ADD INDEX ")
	}
	b.WriteString(formatter.QuoteIdentifier(idx.Name()))
	b.WriteString("(" + strings.Join(indexColumnDDLExpressions(formatter, idx), ",") + ");")
	return b.String()
}

// checkDelta is a check constraint that was added (to only), dropped (from only), or changed (both).
type checkDelta struct {
	from schema.Check
	to   schema.Check
}

// diffChecks returns the check constraints that differ between two collections, matched by name. A check whose
// expression or enforcement changed is reported as a drop followed by an add.
func diffChecks(from, to schema.CheckCollection) []checkDelta {
	var deltas []checkDelta
	toByName := make(map[string]schema.Check)
	if to != nil {
		for _, c := range to.AllChecks() {
			toByName[c.Name()] = c
		}
	}
	fromByName := make(map[string]schema.Check)
	if from != nil {
		for _, c := range from.AllChecks() {
			fromByName[c.Name()] = c
			newCheck, ok := toByName[c.Name()]
			if !ok {
				deltas = append(deltas, checkDelta{from: c})
			} else if c.Expression() != newCheck.Expression() || c.Enforced() != newCheck.Enforced() {
				deltas = append(deltas, checkDelta{from: c, to: newCheck})
			}
		}
	}
	if to != nil {
		for _, c := range to.AllChecks() {
			if _, ok := fromByName[c.Name()]; !ok {
				deltas = append(deltas, checkDelta{to: c})
			}
		}
	}
	return deltas
}

func AlterTableAddCheckStmt(formatter sql.SchemaFormatter, tableName string, check schema.Check) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(" ADD ")
	b.WriteString(strings.TrimSpace(GenerateCreateTableCheckConstraintClause(formatter, check)))
	b.WriteRune(';')
	return b.String()
}

func AlterTableDropCheckStmt(formatter sql.SchemaFormatter, tableName string, check schema.Check) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(" DROP CONSTRAINT ")
	b.WriteString(formatter.QuoteIdentifier(check.Name()))
	b.WriteRune(';')
	return b.String()
}

func AlterTableDropIndexStmt(formatter sql.SchemaFormatter, tableName string, idx schema.Index) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	b.WriteString(" DROP INDEX ")
	b.WriteString(formatter.QuoteIdentifier(idx.Name()))
	b.WriteRune(';')
	return b.String()
}

func AlterTableCollateStmt(formatter sql.SchemaFormatter, tableName string, fromCollation, toCollation schema.Collation) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(formatter.QuoteIdentifier(tableName))
	toCollationId := sql.CollationID(toCollation)
	b.WriteString(" COLLATE=" + QuoteComment(toCollationId.Name()) + ";")
	return b.String()
}

func AlterDatabaseCollateStmt(formatter sql.SchemaFormatter, dbName string, fromCollation, toCollation schema.Collation) string {
	var b strings.Builder
	b.WriteString("ALTER DATABASE ")
	b.WriteString(formatter.QuoteIdentifier(dbName))
	toCollationId := sql.CollationID(toCollation)
	b.WriteString(" COLLATE=" + QuoteComment(toCollationId.Name()) + ";")
	return b.String()
}

func AlterTableAddForeignKeyStmt(formatter sql.SchemaFormatter, fk doltdb.ForeignKey, sch, parentSch schema.Schema) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(QuoteTableName(fk.TableName))
	b.WriteString(" ADD CONSTRAINT ")
	b.WriteString(formatter.QuoteIdentifier(fk.Name))
	b.WriteString(" FOREIGN KEY ")
	var childCols []string
	for _, tag := range fk.TableColumns {
		c, _ := sch.GetAllCols().GetByTag(tag)
		childCols = append(childCols, formatter.QuoteIdentifier(c.Name))
	}
	b.WriteString("(" + strings.Join(childCols, ",") + ")")
	b.WriteString(" REFERENCES ")
	var parentCols []string
	for _, tag := range fk.ReferencedTableColumns {
		c, _ := parentSch.GetAllCols().GetByTag(tag)
		parentCols = append(parentCols, formatter.QuoteIdentifier(c.Name))
	}
	b.WriteString(QuoteTableName(fk.ReferencedTableName))
	b.WriteString(" (" + strings.Join(parentCols, ",") + ")")
	if onDelete := referentialActionClause(fk.OnDelete); onDelete != "" {
		b.WriteString(" ON DELETE " + onDelete)
	}
	if onUpdate := referentialActionClause(fk.OnUpdate); onUpdate != "" {
		b.WriteString(" ON UPDATE " + onUpdate)
	}
	b.WriteRune(';')
	return b.String()
}

func AlterTableDropForeignKeyStmt(formatter sql.SchemaFormatter, tableName doltdb.TableName, fkName string) string {
	var b strings.Builder
	b.WriteString("ALTER TABLE ")
	b.WriteString(QuoteTableName(tableName))
	b.WriteString(" DROP FOREIGN KEY ")
	b.WriteString(formatter.QuoteIdentifier(fkName))
	b.WriteRune(';')
	return b.String()
}

// GenerateCreateTableStatement returns a CREATE TABLE statement for given table. This is a reasonable approximation of
// `SHOW CREATE TABLE` in the engine, but may have some differences. Callers are advised to use the engine when
// possible.
//
// |includeSystemHiddenColumns| controls how SystemHidden columns (the hidden columns Dolt creates internally to
// back a functional/expression index) are rendered. Most callers want false: SystemHidden columns never appear
// in real DDL output.
func GenerateCreateTableStatement(ctx *sql.Context, tblName string, sch schema.Schema, fks []doltdb.ForeignKey, fksParentSch map[doltdb.TableName]schema.Schema, includeSystemHiddenColumns bool) (string, error) {
	formatter := overrides.SchemaFormatterFromContext(ctx)
	colStmts := make([]string, 0, sch.GetAllCols().Size())

	schemaFormatter := overrides.SchemaFormatterFromContext(ctx)

	for _, col := range sch.GetAllCols().GetColumns() {
		if col.SystemHidden && !includeSystemHiddenColumns {
			continue
		}
		colStmts = append(colStmts, GenerateCreateTableIndentedColumnDefinition(ctx, formatter, col, sql.CollationID(sch.GetCollation())))
	}

	primaryKeyCols := sch.GetPKCols().GetColumnNames()
	if len(primaryKeyCols) > 0 {
		primaryKey := schemaFormatter.GenerateCreateTablePrimaryKeyDefinition(primaryKeyCols)
		colStmts = append(colStmts, primaryKey)
	}

	indexes := sch.Indexes().AllIndexes()
	for _, index := range indexes {
		// The primary key may or may not be declared as an index by the table. Don't print it twice if it's here.
		if isPrimaryKeyIndex(index, sch) {
			continue
		}

		var indexCols []string
		if includeSystemHiddenColumns {
			indexCols = indexColumnNames(formatter, index)
		} else {
			indexCols = indexColumnDDLExpressions(formatter, index)
		}
		definition, shouldInclude := formatter.GenerateCreateTableIndexDefinition(index.IsUnique(), index.IsSpatial(),
			index.IsFullText(), index.IsVector(), index.Name(), indexCols, index.Comment())
		if shouldInclude {
			colStmts = append(colStmts, definition)
		}
	}

	for _, fk := range fks {
		colStmts = append(colStmts, GenerateCreateTableForeignKeyDefinition(formatter, fk, sch, fksParentSch[fk.ReferencedTableName]))
	}

	for _, check := range sch.Checks().AllChecks() {
		colStmts = append(colStmts, GenerateCreateTableCheckConstraintClause(formatter, check))
	}

	coll := sql.CollationID(sch.GetCollation())
	createTableStmt := formatter.GenerateCreateTableStatement(tblName, colStmts, "", "", coll.CharacterSet().Name(), coll.Name(), sch.GetComment())
	return fmt.Sprintf("%s;", createTableStmt), nil
}

// isPrimaryKeyIndex returns whether the index given matches the table's primary key columns. Order is not considered.
func isPrimaryKeyIndex(index schema.Index, sch schema.Schema) bool {
	var pks = sch.GetPKCols().GetColumns()
	var pkMap = make(map[string]struct{})
	for _, c := range pks {
		pkMap[c.Name] = struct{}{}
	}

	indexCols := index.ColumnNames()
	if len(indexCols) != len(pks) {
		return false
	}

	for _, c := range index.ColumnNames() {
		if _, ok := pkMap[c]; !ok {
			return false
		}
	}

	return true
}
