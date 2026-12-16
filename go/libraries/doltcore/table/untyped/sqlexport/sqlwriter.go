// Copyright 2019 Dolthub, Inc.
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

package sqlexport

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/cmd/dolt/errhand"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	dsqle "github.com/dolthub/dolt/go/libraries/doltcore/sqle"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/overrides"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlfmt"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
	"github.com/dolthub/dolt/go/libraries/utils/iohelp"
)

// SqlExportWriter is a TableWriter that writes SQL drop, create and insert statements to re-create a dolt table in a
// SQL database.
type SqlExportWriter struct {
	tableName            string
	sch                  schema.Schema
	parentSchs           map[doltdb.TableName]schema.Schema
	foreignKeys          []doltdb.ForeignKey
	wr                   io.WriteCloser
	root                 doltdb.RootValue
	writtenFirstRow      bool
	writtenAutocommitOff bool
	editOpts             editor.Options
	autocommitOff        bool
}

// OpenSQLExportWriter returns a new SqlWriter for the table with the writer given.
func OpenSQLExportWriter(ctx context.Context, wr io.WriteCloser, root doltdb.RootValue, tableName string, autocommitOff bool, sch schema.Schema, editOpts editor.Options) (*SqlExportWriter, error) {
	allSchemas, err := doltdb.GetAllSchemas(ctx, root)
	if err != nil {
		return nil, err
	}

	fkc, err := root.GetForeignKeyCollection(ctx)
	if err != nil {
		return nil, errhand.BuildDError("error: failed to read foreign key struct").AddCause(err).Build()
	}

	foreignKeys, _ := fkc.KeysForTable(doltdb.TableName{Name: tableName})

	return &SqlExportWriter{
		tableName:     tableName,
		sch:           sch,
		parentSchs:    allSchemas,
		foreignKeys:   foreignKeys,
		root:          root,
		wr:            wr,
		editOpts:      editOpts,
		autocommitOff: autocommitOff,
	}, nil
}

// GetSchema returns the schema of this TableWriter.
func (w *SqlExportWriter) GetSchema() schema.Schema {
	return w.sch
}

func (w *SqlExportWriter) WriteSqlRow(ctx *sql.Context, r sql.Row) error {
	if r == nil {
		return nil
	}

	// Special case for schemas table
	if w.tableName == doltdb.SchemasTableName {
		stmt, err := sqlfmt.SqlRowAsCreateFragStmt(ctx, r)
		if err != nil {
			return err
		}
		return iohelp.WriteLine(w.wr, stmt)
	}

	// Special case for procedures table
	if w.tableName == doltdb.ProceduresTableName {
		stmt, err := sqlfmt.SqlRowAsCreateProcStmt(ctx, r)
		if err != nil {
			return err
		}
		return iohelp.WriteLine(w.wr, stmt)
	}

	// Special case for user functions table
	if w.tableName == doltdb.UserFunctionsTableName {
		stmtVal, err := sql.UnwrapAny(ctx, r[1])
		if err != nil {
			return err
		}

		stmtStr, ok := stmtVal.(string)
		if !ok {
			return fmt.Errorf("unexpected create_stmt type %T in dolt_user_functions", stmtVal)
		}

		var sqlMode string
		if len(r) > 4 && r[4] != nil {
			if s, ok, err := sql.Unwrap[string](ctx, r[4]); err != nil {
				return err
			} else if ok {
				sqlMode = s
			}
		}

		return sqlfmt.WriteFormattedUserFunction(ctx, w.wr, stmtStr, sqlMode)
	}

	if err := w.maybeWriteDropCreate(ctx); err != nil {
		return err
	}

	if err := w.maybeWriteAutocommitoff(); err != nil {
		return err
	}

	stmt, err := sqlfmt.SqlRowAsInsertStmt(ctx, r, w.tableName, w.sch)
	if err != nil {
		return err
	}

	return iohelp.WriteLine(w.wr, stmt)
}

func (w *SqlExportWriter) maybeWriteDropCreate(ctx context.Context) error {
	// Never write create table for DoltSchemasTable, DoltProceduresTable, or DoltUserFunctionsTable
	if w.tableName == doltdb.SchemasTableName || w.tableName == doltdb.ProceduresTableName || w.tableName == doltdb.UserFunctionsTableName {
		return nil
	}

	if w.writtenFirstRow {
		return nil
	}

	var b strings.Builder
	formatter := overrides.SchemaFormatterFromContext(ctx)
	b.WriteString(sqlfmt.DropTableIfExistsStmt(formatter, w.tableName))
	b.WriteRune('\n')
	sqlCtx, engine, _ := dsqle.PrepareCreateTableStmt(ctx, dsqle.NewUserSpaceDatabase(w.root, w.editOpts))
	createTableStmt, err := dsqle.GetCreateTableStmt(sqlCtx, engine, w.tableName)
	if err != nil {
		return err
	}
	b.WriteString(createTableStmt)
	if err := iohelp.WriteLine(w.wr, b.String()); err != nil {
		return err
	}
	w.writtenFirstRow = true

	return nil
}

func (w *SqlExportWriter) WriteDropCreateOnly(ctx context.Context) error {
	return w.maybeWriteDropCreate(ctx)
}

func (w *SqlExportWriter) maybeWriteAutocommitoff() error {
	if w.writtenAutocommitOff || !w.autocommitOff {
		return nil
	}

	var b strings.Builder
	b.WriteString("SET AUTOCOMMIT=0;")

	if err := iohelp.WriteLine(w.wr, b.String()); err != nil {
		return err
	}

	w.writtenAutocommitOff = true

	return nil
}

// Close should flush all writes, release resources being held
func (w *SqlExportWriter) Close(ctx context.Context) error {
	// exporting an empty table will not get any WriteRow calls, so write the drop / create here
	if err := w.maybeWriteDropCreate(ctx); err != nil {
		return err
	}

	// We have to commit the changes of this tables insert by adding a COMMIT statement.
	if w.autocommitOff {
		var b strings.Builder
		b.WriteString("COMMIT;")
		b.WriteRune('\n')
		if err := iohelp.WriteLine(w.wr, b.String()); err != nil {
			return err
		}
	}

	if w.wr != nil {
		return w.wr.Close()
	}
	return nil
}
