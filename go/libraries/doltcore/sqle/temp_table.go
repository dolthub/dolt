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

package sqle

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlutil"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/writer"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor/creation"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

type TempTable struct {
	tableName string
	dbName    string
	pkSch     sql.PrimaryKeySchema

	table *doltdb.Table
	sch   schema.Schema

	ddb         *doltdb.DoltDB
	initialRoot doltdb.RootValue
	// writeSession owns |ed|.
	writeSession dsess.WriteSession
	ed           dsess.TableWriter
	opts         editor.Options
}

var _ sql.TemporaryTable = &TempTable{}
var _ sql.Table = &TempTable{}
var _ sql.PrimaryKeyTable = &TempTable{}
var _ sql.IndexAddressableTable = &TempTable{}
var _ sql.IndexedTable = &indexedTempTable{}
var _ sql.IndexAlterableTable = &TempTable{}
var _ sql.ForeignKeyTable = &TempTable{}
var _ sql.CheckTable = &TempTable{}
var _ sql.CheckAlterableTable = &TempTable{}
var _ sql.StatisticsTable = &TempTable{}
var _ sql.AutoIncrementTable = &TempTable{}
var _ dsess.GCRootedTable = &TempTable{}
var _ dsess.TemporaryTableRooter = &TempTable{}

func NewTempTable(
	ctx *sql.Context,
	ddb *doltdb.DoltDB,
	pkSch sql.PrimaryKeySchema,
	name, db string,
	opts editor.Options,
	collation sql.CollationID,
) (*TempTable, error) {
	sess := dsess.DSessFromSess(ctx.Session)

	dbState, ok, err := sess.LookupDbState(ctx, db)
	if err != nil {
		return nil, err
	}

	if !ok {
		return nil, fmt.Errorf("database %s not found in session", db)
	}

	ws, err := dbState.WorkingSet(ctx)
	if err != nil {
		return nil, err
	}
	if ws == nil {
		return nil, doltdb.ErrOperationNotSupportedInDetachedHead
	}

	colNames := make([]string, len(pkSch.Schema))
	colKinds := make([]types.NomsKind, len(pkSch.Schema))
	for i, col := range pkSch.Schema {
		colNames[i] = col.Name
		ti, err := typeinfo.FromSqlType(col.Type)
		if err != nil {
			return nil, err
		}
		colKinds[i] = ti.NomsKind()
	}

	// NOTE: We don't support setting a schema name to qualify the table name here, so this code will not work
	//
	//	correctly with Doltgres yet.
	tags, err := doltdb.GenerateTagsForNewColumns(ctx, ws.WorkingRoot(), doltdb.TableName{Name: name}, colNames, colKinds, ws.WorkingRoot())
	if err != nil {
		return nil, err
	}

	sch, err := temporaryDoltSchema(ctx, pkSch, tags, collation)
	if err != nil {
		return nil, err
	}
	vrw := ddb.ValueReadWriter()
	ns := ddb.NodeStore()

	idx, err := durable.NewEmptyPrimaryIndex(ctx, vrw, ns, sch)
	if err != nil {
		return nil, err
	}
	set, err := durable.NewIndexSet(ctx, vrw, ns)
	if err != nil {
		return nil, err
	}

	tbl, err := doltdb.NewTable(ctx, vrw, ns, sch, idx, set, nil)
	if err != nil {
		return nil, err
	}

	newRoot, err := ws.WorkingRoot().PutTable(ctx, doltdb.TableName{Name: name}, tbl)
	if err != nil {
		return nil, err
	}

	newWs := ws.WithWorkingRoot(newRoot)

	ait, err := dsess.NewAutoIncrementTracker(ctx, db, newWs)
	if err != nil {
		return nil, err
	}

	tempTable := &TempTable{
		tableName:   name,
		dbName:      db,
		pkSch:       pkSch,
		table:       tbl,
		sch:         sch,
		ddb:         ddb,
		initialRoot: newRoot,
		opts:        opts,
	}

	tempTable.writeSession = writer.NewDetachedWriteSession(db, newWs, ait, setTempTableRoot(tempTable), opts)
	tempTable.ed, err = tempTable.writeSession.GetTableWriter(ctx, doltdb.TableName{Name: name})
	if err != nil {
		return nil, err
	}

	return tempTable, nil
}

func setTempTableRoot(t *TempTable) func(ctx *sql.Context, dbName string, newRoot doltdb.RootValue) error {
	return func(ctx *sql.Context, dbName string, newRoot doltdb.RootValue) error {
		sess := dsess.DSessFromSess(ctx.Session)

		dbState, ok, err := sess.LookupDbState(ctx, t.dbName)
		if err != nil {
			return err
		}

		if !ok {
			return fmt.Errorf("database %s not found in session", t.dbName)
		}

		ws, err := dbState.WorkingSet(ctx)
		if err != nil {
			return err
		}
		if ws == nil {
			return doltdb.ErrOperationNotSupportedInDetachedHead
		}

		return resetTempTableRoot(t, ctx, ws, newRoot)
	}
}

func resetTempTableRoot(t *TempTable, ctx *sql.Context, ws *doltdb.WorkingSet, newRoot doltdb.RootValue) error {
	newTable, _, err := newRoot.GetTable(ctx, doltdb.TableName{Name: t.tableName})
	if err != nil {
		return err
	}

	t.table = newTable
	t.sch, err = newTable.GetSchema(ctx)
	if err != nil {
		return err
	}

	newWs := ws.WithWorkingRoot(newRoot)
	ait, err := dsess.NewAutoIncrementTracker(ctx, t.dbName, newWs)
	if err != nil {
		return err
	}

	writeSession := writer.NewDetachedWriteSession(t.dbName, newWs, ait, setTempTableRoot(t), t.opts)
	ed, err := writeSession.GetTableWriter(ctx, doltdb.TableName{Name: t.tableName})
	if err != nil {
		return err
	}
	t.writeSession, t.ed = writeSession, ed

	return nil
}

// GCRoots implements dsess.GCRootedTable. The write session's root is the base for the next write, and it lags
// |t.table| after index and check DDL, so each has chunks the other does not reach.
func (t *TempTable) GCRoots(ctx context.Context, ddb *doltdb.DoltDB) ([]hash.Hash, error) {
	if ddb != t.ddb {
		return nil, nil
	}
	rootHash, err := t.ddb.RootValueGCHash(ctx, t.writeSession.GetWorkingSet().WorkingRoot())
	if err != nil {
		return nil, err
	}
	tableHash, err := t.ddb.WriteGCTable(ctx, t.table)
	if err != nil {
		return nil, err
	}
	initialRootHash, err := t.ddb.RootValueGCHash(ctx, t.initialRoot)
	if err != nil {
		return nil, err
	}
	return []hash.Hash{rootHash, tableHash, initialRootHash}, nil
}

// TemporaryTableRoot implements dsess.TemporaryTableRooter.
func (t *TempTable) TemporaryTableRoot(ctx *sql.Context) (doltdb.RootValue, error) {
	if err := t.writeSession.MaterializePending(ctx); err != nil {
		return nil, err
	}
	return t.writeSession.GetWorkingSet().WorkingRoot(), nil
}

// InitialTemporaryTableRoot implements dsess.TemporaryTableRooter.
func (t *TempTable) InitialTemporaryTableRoot() doltdb.RootValue {
	return t.initialRoot
}

// RestoreTemporaryTableRoot implements dsess.TemporaryTableRooter.
func (t *TempTable) RestoreTemporaryTableRoot(ctx *sql.Context, root doltdb.RootValue) error {
	root, err := t.rootWithCurrentAutoIncrementValue(ctx, root)
	if err != nil {
		return err
	}
	return resetTempTableRoot(t, ctx, t.writeSession.GetWorkingSet(), root)
}

// rootWithCurrentAutoIncrementValue carries this table's current AUTO_INCREMENT counter into |root|. Like the
// counter of a regular InnoDB table, it is not rolled back with the rows it generated.
func (t *TempTable) rootWithCurrentAutoIncrementValue(ctx *sql.Context, root doltdb.RootValue) (doltdb.RootValue, error) {
	hasAutoIncrement, err := t.table.HasSequenceState(ctx)
	if err != nil || !hasAutoIncrement {
		return root, err
	}

	tableName := doltdb.TableName{Name: t.tableName}
	rootTable, ok, err := root.GetTable(ctx, tableName)
	if err != nil || !ok {
		return root, err
	}
	rootSchema, err := rootTable.GetSchema(ctx)
	if err != nil {
		return root, err
	}
	if !schema.HasAutoIncrement(rootSchema) {
		return root, nil
	}

	currentValue, err := t.table.GetAutoIncrementValue(ctx)
	if err != nil {
		return root, err
	}
	rootValue, err := rootTable.GetAutoIncrementValue(ctx)
	if err != nil {
		return root, err
	}
	if currentValue == rootValue {
		return root, nil
	}

	rootTable, err = rootTable.SetAutoIncrementValue(ctx, currentValue)
	if err != nil {
		return root, err
	}
	return root.PutTable(ctx, tableName, rootTable)
}

func (t *TempTable) RowCount(ctx *sql.Context) (uint64, bool, error) {
	rows, err := t.table.GetRowData(ctx)
	if err != nil {
		return 0, false, err
	}
	cnt, err := rows.Count()
	return cnt, true, err
}

func (t *TempTable) GetIndexes(ctx *sql.Context) ([]sql.Index, error) {
	return index.DoltIndexesFromTable(ctx, t.dbName, t.tableName, t.table)
}

func (t *TempTable) PreciseMatch() bool {
	return true
}

func (t *TempTable) Name() string {
	return t.tableName
}

func (t *TempTable) String() string {
	return t.tableName
}

func (t *TempTable) Format() *types.NomsBinFormat {
	return t.table.Format()
}

func (t *TempTable) Schema(ctx *sql.Context) sql.Schema {
	return t.pkSch.Schema
}

func (t *TempTable) Collation() sql.CollationID {
	return sql.CollationID(t.sch.GetCollation())
}

func (t *TempTable) Partitions(ctx *sql.Context) (sql.PartitionIter, error) {
	rows, err := t.table.GetRowData(ctx)
	if err != nil {
		return nil, err
	}
	parts, err := partitionsFromRows(ctx, rows)
	if err != nil {
		return nil, err
	}
	return newDoltTablePartitionIter(rows, parts...), nil
}

func (t *TempTable) IsTemporary() bool {
	return true
}

// DataLength implements the sql.StatisticsTable interface.
func (t *TempTable) DataLength(ctx *sql.Context) (uint64, error) {
	idx, err := t.table.GetRowData(ctx)
	if err != nil {
		return 0, err
	}
	return idx.Count()
}

func (t *TempTable) DoltTable(ctx *sql.Context) (*doltdb.Table, error) {
	return t.table, nil
}

func (t *TempTable) DataCacheKey(ctx *sql.Context) (doltdb.DataCacheKey, bool, error) {
	return doltdb.DataCacheKey{}, false, nil
}

func (t *TempTable) PartitionRows(ctx *sql.Context, partition sql.Partition) (sql.RowIter, error) {
	return t.PartitionValueRowWriter(ctx, partition, sql.ColSet{})
}

func (t *TempTable) PartitionValueRowWriter(ctx *sql.Context, partition sql.Partition, columnIds sql.ColSet) (sql.ValueRowWriter, error) {
	return partitionRows(ctx, t.table, nil, partition, columnIds)
}

func (t *TempTable) IndexedAccess(ctx *sql.Context, lookup sql.IndexLookup) sql.IndexedTable {
	return &indexedTempTable{TempTable: t, idx: lookup.Index.(index.DoltIndex)}
}

// indexedTempTable reads a TempTable through one of its indexes. It is a separate value from the TempTable so
// that each indexed access to the table, including several in one query, reads with its own index.
type indexedTempTable struct {
	*TempTable
	idx index.DoltIndex
}

func (t *indexedTempTable) LookupPartitions(ctx *sql.Context, lookup sql.IndexLookup) (sql.PartitionIter, error) {
	return index.NewRangePartitionIter(ctx, t.TempTable, lookup)
}

func (t *indexedTempTable) PartitionRows(ctx *sql.Context, partition sql.Partition) (sql.RowIter, error) {
	return t.PartitionValueRowWriter(ctx, partition, sql.ColSet{})
}

func (t *indexedTempTable) PartitionValueRowWriter(ctx *sql.Context, partition sql.Partition, columnIds sql.ColSet) (sql.ValueRowWriter, error) {
	key, _, err := t.DataCacheKey(ctx)
	if err != nil {
		return nil, err
	}
	builder, err := index.NewIndexReaderBuilder(ctx, t.TempTable, t.idx, key, nil, t.pkSch)
	if err != nil {
		return nil, err
	}
	return builder.NewPartitionRowIter(ctx, partition, columnIds)
}

func (t *TempTable) CreateIndex(ctx *sql.Context, idx sql.IndexDef) error {
	if idx.Constraint != sql.IndexConstraint_None && idx.Constraint != sql.IndexConstraint_Unique && idx.Constraint != sql.IndexConstraint_Spatial {
		return fmt.Errorf("only the following types of index constraints are supported: none, unique, spatial")
	}
	cols := make([]string, len(idx.Columns))
	for i, c := range idx.Columns {
		cols[i] = c.Name
	}

	ret, err := creation.CreateIndex(ctx, t.table, t.Name(), idx.Name, cols, allocatePrefixLengths(idx.Columns), schema.IndexProperties{
		IsUnique:         idx.Constraint == sql.IndexConstraint_Unique,
		IsSpatial:        idx.Constraint == sql.IndexConstraint_Spatial,
		IsFullText:       false,
		IsVector:         false,
		IsUserDefined:    true,
		Comment:          idx.Comment,
		ColumnOrders:     idx.ColumnOrders(),
		OpClasses:        idx.OpClasses(),
		NullsNotDistinct: idx.NullsNotDistinct,
	}, t.opts, nil)
	if err != nil {
		return err
	}

	t.table, t.sch = ret.NewTable, ret.Sch
	// Publish the indexed table to the write session so its editor uses the new
	// schema and doesn't replace it with the pre-index schema on the next write.
	_, err = t.writeSession.FlushTable(ctx, doltdb.TableName{Name: t.tableName}, t.table)
	return err
}

func (t *TempTable) DropIndex(ctx *sql.Context, indexName string) error {
	_, err := t.sch.Indexes().RemoveIndex(indexName)
	if err != nil {
		return err
	}

	newTable, err := t.table.UpdateSchema(ctx, t.sch)
	if err != nil {
		return err
	}
	newTable, err = newTable.DeleteIndexRowData(ctx, indexName)
	if err != nil {
		return err
	}
	t.table = newTable
	_, err = t.writeSession.FlushTable(ctx, doltdb.TableName{Name: t.tableName}, t.table)
	return err
}

func (t *TempTable) RenameIndex(ctx *sql.Context, fromIndexName string, toIndexName string) error {
	_, err := t.sch.Indexes().RenameIndex(fromIndexName, toIndexName)
	if err != nil {
		return err
	}

	newTable, err := t.table.UpdateSchema(ctx, t.sch)
	if err != nil {
		return err
	}
	newTable, err = newTable.RenameIndexRowData(ctx, fromIndexName, toIndexName)
	if err != nil {
		return err
	}
	t.table = newTable
	_, err = t.writeSession.FlushTable(ctx, doltdb.TableName{Name: t.tableName}, t.table)
	return err
}

func (t *TempTable) GetDeclaredForeignKeys(ctx *sql.Context) ([]sql.ForeignKeyConstraint, error) {
	return nil, nil
}

func (t *TempTable) GetReferencedForeignKeys(ctx *sql.Context) ([]sql.ForeignKeyConstraint, error) {
	return nil, nil
}

func (t *TempTable) CreateIndexForForeignKey(ctx *sql.Context, idx sql.IndexDef) error {
	return sql.ErrTemporaryTablesForeignKeySupport.New()
}

func (t *TempTable) AddForeignKey(ctx *sql.Context, fk sql.ForeignKeyConstraint) error {
	return sql.ErrTemporaryTablesForeignKeySupport.New()
}

func (t *TempTable) UpdateForeignKey(ctx *sql.Context, fkName string, fk sql.ForeignKeyConstraint) error {
	return sql.ErrTemporaryTablesForeignKeySupport.New()
}

func (t *TempTable) DropForeignKey(ctx *sql.Context, fkName string, tableName string, schemaName string) error {
	return sql.ErrTemporaryTablesForeignKeySupport.New()
}

func (t *TempTable) GetForeignKeyEditor(ctx *sql.Context) sql.ForeignKeyEditor {
	return nil
}

func (t *TempTable) Inserter(*sql.Context) sql.RowInserter {
	return t
}

func (t *TempTable) Deleter(*sql.Context) sql.RowDeleter {
	return t
}

func (t *TempTable) Replacer(*sql.Context) sql.RowReplacer {
	return t
}

func (t *TempTable) Updater(*sql.Context) sql.RowUpdater {
	return t
}

func (t *TempTable) GetChecks(*sql.Context) ([]sql.CheckDefinition, error) {
	return checksInSchema(t.sch), nil
}

func (t *TempTable) PrimaryKeySchema(ctx *sql.Context) sql.PrimaryKeySchema {
	return t.pkSch
}

func (t *TempTable) CreateCheck(ctx *sql.Context, check *sql.CheckDefinition) error {
	sch, err := t.table.GetSchema(ctx)
	if err != nil {
		return err
	}

	check = &(*check)
	if check.Name == "" {
		check.Name = strconv.Itoa(rand.Int())
	}

	_, err = sch.Checks().AddCheck(check.Name, check.CheckExpression, check.Enforced, check.IsNotValid)
	if err != nil {
		return err
	}
	t.table, err = t.table.UpdateSchema(ctx, sch)
	if err != nil {
		return err
	}
	t.sch = sch
	_, err = t.writeSession.FlushTable(ctx, doltdb.TableName{Name: t.tableName}, t.table)
	return err
}

func (t *TempTable) DropCheck(ctx *sql.Context, chName string) error {
	err := t.sch.Checks().DropCheck(chName)
	if err != nil {
		return err
	}
	t.table, err = t.table.UpdateSchema(ctx, t.sch)
	if err != nil {
		return err
	}
	_, err = t.writeSession.FlushTable(ctx, doltdb.TableName{Name: t.tableName}, t.table)
	return err
}

func (t *TempTable) Insert(ctx *sql.Context, sqlRow sql.Row) error {
	return t.ed.Insert(ctx, sqlRow)
}

func (t *TempTable) Update(ctx *sql.Context, oldRow sql.Row, newRow sql.Row) error {
	return t.ed.Update(ctx, oldRow, newRow)
}

func (t *TempTable) Delete(ctx *sql.Context, sqlRow sql.Row) error {
	return t.ed.Delete(ctx, sqlRow)
}

func (t *TempTable) StatementBegin(ctx *sql.Context) {
	return
}

func (t *TempTable) DiscardChanges(ctx *sql.Context, errorEncountered error) error {
	return nil
}

func (t *TempTable) StatementComplete(ctx *sql.Context) error {
	return nil
}

func (t *TempTable) Close(ctx *sql.Context) error {
	return t.ed.Close(ctx)
}

func temporaryDoltSchema(ctx context.Context, pkSch sql.PrimaryKeySchema, tags []uint64, collation sql.CollationID) (sch schema.Schema, err error) {
	cols := make([]schema.Column, len(pkSch.Schema))
	for i, col := range pkSch.Schema {
		cols[i], err = sqlutil.ToDoltCol(tags[i], col)
		if err != nil {
			return nil, err
		}
	}

	sch, err = schema.SchemaFromCols(schema.NewColCollection(cols...))
	if err != nil {
		return nil, err
	}

	err = sch.SetPkOrdinals(pkSch.PkOrdinals)
	if err != nil {
		return nil, err
	}
	sch.SetCollation(schema.Collation(collation))

	return sch, nil
}

func (t *TempTable) PeekNextAutoIncrementValue(ctx *sql.Context) (uint64, error) {
	autoIncState, err := t.table.GetAutoIncrementValue(ctx)
	if err != nil {
		return 0, err
	}
	return autoIncState.CurrentValue(), nil
}

func (t *TempTable) GetNextAutoIncrementValue(ctx *sql.Context, insertVal interface{}) (uint64, error) {
	autoIncEditor, ok := t.ed.(writer.AutoIncrementGetter)
	if !ok {
		return 0, sql.ErrNoAutoIncrementCol
	}
	return autoIncEditor.GetNextAutoIncrementValue(ctx, insertVal)
}

func (t *TempTable) AutoIncrementSetter(ctx *sql.Context) sql.AutoIncrementSetter {
	return t.ed
}
