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

package writer

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/val"
)

// todo(andy): get from NodeStore
var sharePool = pool.NewBuffPool()

// lastCheckpoint numbers the checkpoints of every prollyTableWriter, so that each identifies a unique set of edits.
var lastCheckpoint atomic.Uint64

// AutoIncrementGetter is implemented by editors that support AUTO_INCREMENT to return the next value that will be
// inserted.
type AutoIncrementGetter interface {
	GetNextAutoIncrementValue(ctx *sql.Context, insertVal interface{}) (uint64, error)
}

type prollyTableWriter struct {
	tbl       *doltdb.Table
	primary   indexWriter
	secondary map[string]indexWriter

	dbName    string
	tblName   doltdb.TableName
	sch       schema.Schema
	sqlSch    sql.Schema
	writeSess *prollyWriteSession

	aiCol      schema.Column
	aiTracker  *dsess.AutoIncrementTracker
	aiAlterVal uint64
	aiAltered  bool // True when an ALTER TABLE affects the auto increment value
	aiSet      bool // True when an INSERT/UPDATE affects the auto increment value

	// edited is true when rows may have changed since the last Reset. Until then the writer holds exactly |tbl|,
	// which is already in the write session's root, so Close has nothing to materialize.
	edited bool

	errEncountered error
	// pending is true when edits from completed statements have not been materialized into the write session's
	// working set. See prollyWriteSession.deferMaterialization.
	pending bool
	// checkpoint identifies the edits of completed statements, and changes whenever they do.
	checkpoint uint64
	// view caches views of the index writers as of |checkpoint|. See pendingRows.
	view *index.PendingRows

	// open is set when GetTableWriter hands out this writer and cleared by Close. Writers are shared per table, so any
	// holder's Close clears it.
	open bool

	// lockTarget caches how this writer's table is named, and its rows identified, for row locking.
	lockTarget rowLockTarget
	// lockTimeout caches dsess.RowLockWaitTimeout for the current statement so it isn't looked up per row.
	lockTimeout      time.Duration
	lockTimeoutValid bool

	virtualExpressions []sql.Expression
}

var _ dsess.TableWriter = &prollyTableWriter{}
var _ sql.UniqueKeyConflictCheckingRowInserter = &prollyTableWriter{}

var _ UniqueKeyChangeReporter = &prollyTableWriter{}
var _ sql.UnchangedRowUpdateHandler = &prollyTableWriter{}
var _ AutoIncrementGetter = &prollyTableWriter{}

func getSecondaryProllyIndexWriters(ctx context.Context, t *doltdb.Table, schState *dsess.WriterState) (map[string]indexWriter, error) {
	s, err := t.GetIndexSet(ctx)
	if err != nil {
		return nil, err
	}

	// check session cache based on schema hash argument
	// we want to get or save the
	writers := make(map[string]indexWriter)

	for _, def := range schState.SecIndexes {
		if def.IsFullText {
			continue
		}
		defName := def.Name
		idxRows, err := s.GetIndex(ctx, schState.DoltSchema, def.Schema, defName)
		if err != nil {
			return nil, err
		}
		idxMap := durable.MapFromIndex(idxRows)

		keyDesc, _ := idxMap.Descriptors()

		targetRowSize := schState.DoltSchema.GetTargetRowSize()

		// mapping from secondary index key to primary key
		writers[defName] = prollySecondaryIndexWriter{
			name:             defName,
			mut:              idxMap.MutateInterface(),
			unique:           def.IsUnique,
			nullsNotDistinct: def.NullsNotDistinct,
			prefixLengths:    def.PrefixLengths,
			idxCols:          def.Count,
			keyMap:           def.KeyMapping,
			keyBld:           val.NewTupleBuilder(keyDesc, idxMap.NodeStore()).WithMaxRowSize(targetRowSize),
			pkMap:            def.PkMapping,
			pkBld:            val.NewTupleBuilder(schState.PkKeyDesc, idxMap.NodeStore()).WithMaxRowSize(targetRowSize),
			key:              make(sql.Row, keyDesc.Count()),
			predicate:        def.Predicate,
			virtualExprs:     def.KeyVirtualExprs,
		}
	}

	return writers, nil
}

func getSecondaryKeylessProllyWriters(ctx context.Context, t *doltdb.Table, schState *dsess.WriterState, primary prollyKeylessWriter) (map[string]indexWriter, error) {
	s, err := t.GetIndexSet(ctx)
	if err != nil {
		return nil, err
	}

	writers := make(map[string]indexWriter)

	for _, def := range schState.SecIndexes {
		if def.IsFullText {
			continue
		}
		defName := def.Name
		idxRows, err := s.GetIndex(ctx, schState.DoltSchema, def.Schema, defName)
		if err != nil {
			return nil, err
		}
		m, err := durable.ProllyMapFromIndex(idxRows)
		if err != nil {
			return nil, err
		}

		keyDesc, _ := m.Descriptors()

		targetRowSize := schState.DoltSchema.GetTargetRowSize()
		writers[defName] = prollyKeylessSecondaryWriter{
			name:             defName,
			mut:              m.Mutate(),
			primary:          primary,
			unique:           def.IsUnique,
			nullsNotDistinct: def.NullsNotDistinct,
			spatial:          def.IsSpatial,
			predicate:        def.Predicate,
			prefixLengths:    def.PrefixLengths,
			keyBld:           val.NewTupleBuilder(keyDesc, m.NodeStore()).WithMaxRowSize(targetRowSize),
			prefixBld:        val.NewTupleBuilder(keyDesc.PrefixDesc(def.Count), m.NodeStore()).WithMaxRowSize(targetRowSize),
			hashBld:          val.NewTupleBuilder(val.NewTupleDescriptor(val.Type{Enc: val.Hash128Enc}), m.NodeStore()),
			keyMap:           def.KeyMapping,
			virtualExprs:     def.KeyVirtualExprs,
		}
	}

	return writers, nil
}

// Insert implements TableWriter.
func (w *prollyTableWriter) Insert(ctx *sql.Context, sqlRow sql.Row) (err error) {
	w.edited = true
	if err = w.primary.ValidateKeyViolations(ctx, sqlRow); err != nil {
		return err
	}
	for _, wr := range w.secondary {
		if err = wr.ValidateKeyViolations(ctx, sqlRow); err != nil {
			if uke, ok := err.(secondaryUniqueKeyError); ok {
				return w.primary.(primaryIndexErrBuilder).errForSecondaryUniqueKeyError(ctx, uke)
			}
			return err
		}
	}
	// The row is known not to collide with one this transaction can see. Now wait out any other transaction that is
	// working with the same key.
	if err = w.lockRowForInsert(ctx, sqlRow); err != nil {
		return err
	}

	for _, wr := range w.secondary {
		if err = wr.Insert(ctx, sqlRow); err != nil {
			if uke, ok := err.(secondaryUniqueKeyError); ok {
				return w.primary.(primaryIndexErrBuilder).errForSecondaryUniqueKeyError(ctx, uke)
			}
			return err
		}
	}
	if err = w.primary.Insert(ctx, sqlRow); err != nil {
		return err
	}

	// TODO: need schema name in ai tracker
	w.aiSet = true

	return nil
}

// HasUniqueKeyConflict implements sql.UniqueKeyConflictCheckingRowInserter.
func (w *prollyTableWriter) HasUniqueKeyConflict(ctx *sql.Context, sqlRow sql.Row, columns []string) (bool, error) {
	pkColumns := w.sch.GetPKCols().GetColumns()
	pkNames := make([]string, len(pkColumns))
	for idx, column := range pkColumns {
		pkNames[idx] = column.Name
	}
	if len(columns) == 0 || sameColumnNames(columns, pkNames) {
		conflict, err := isUniqueKeyConflict(w.primary.ValidateKeyViolations(ctx, sqlRow))
		if err != nil || conflict || len(columns) > 0 {
			return conflict, err
		}
	}

	for _, index := range w.sch.Indexes().AllIndexes() {
		if !index.IsUnique() || (len(columns) > 0 && (index.Predicate() != "" || !sameColumnNames(columns, index.ColumnNames()))) {
			continue
		}
		indexWriter, ok := w.secondary[index.Name()]
		if !ok {
			return false, fmt.Errorf("unique index writer %q not found", index.Name())
		}
		if keylessWriter, ok := indexWriter.(prollyKeylessSecondaryWriter); ok {
			conflict, err := isUniqueKeyConflict(keylessWriter.validateUniqueKeyViolation(ctx, sqlRow))
			if err != nil || conflict || len(columns) > 0 {
				return conflict, err
			}
			continue
		}
		conflict, err := isUniqueKeyConflict(indexWriter.ValidateKeyViolations(ctx, sqlRow))
		if err != nil || conflict || len(columns) > 0 {
			return conflict, err
		}
	}
	if len(columns) == 0 {
		return false, nil
	}
	return false, fmt.Errorf("unique key conflict target does not match a unique key")
}

// isUniqueKeyConflict converts supported duplicate-key errors into a conflict result.
func isUniqueKeyConflict(err error) (bool, error) {
	if err == nil {
		return false, nil
	}
	if sql.ErrPrimaryKeyViolation.Is(err) || sql.ErrUniqueKeyViolation.Is(err) {
		return true, nil
	}
	if _, ok := err.(secondaryUniqueKeyError); ok {
		return true, nil
	}
	return false, err
}

// sameColumnNames reports whether two column-name slices contain the same names regardless of order or case.
func sameColumnNames(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	matched := make([]bool, len(right))
	for _, leftName := range left {
		found := false
		for idx, rightName := range right {
			if !matched[idx] && strings.EqualFold(leftName, rightName) {
				matched[idx] = true
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// Update implements TableWriter.
func (w *prollyTableWriter) Update(ctx *sql.Context, oldRow sql.Row, newRow sql.Row) (err error) {
	w.edited = true
	if err = w.lockRowForUpdate(ctx, oldRow, newRow); err != nil {
		return err
	}

	for _, wr := range w.secondary {
		if err := wr.Update(ctx, oldRow, newRow); err != nil {
			if uke, ok := err.(secondaryUniqueKeyError); ok {
				return w.primary.(primaryIndexErrBuilder).errForSecondaryUniqueKeyError(ctx, uke)
			}
			return err
		}
	}
	if err := w.primary.Update(ctx, oldRow, newRow); err != nil {
		return err
	}

	w.aiSet = true
	return nil
}

// UpdateUnchanged implements sql.UnchangedRowUpdateHandler. An UPDATE that sets a row to the values it already has locks the
// row, and counts as a change to it, just as one that changes it does. Other transactions that want the row wait for
// this one, and those whose snapshots predate this one's commit can't build on the row afterwards.
func (w *prollyTableWriter) UpdateUnchanged(ctx *sql.Context, sqlRow sql.Row) error {
	return w.lockRowForUnchangedUpdate(ctx, sqlRow)
}

// UniqueKeyChangeReporter is a writer that reports whether an update frees or takes a unique key.
type UniqueKeyChangeReporter interface {
	// UpdateChangesUniqueKey reports whether updating |oldRow| to |newRow| frees or takes a key in a unique index,
	// erring toward reporting a change. The primary key is not considered, and a unique partial index always
	// reports a change since any change can move a row in or out of it.
	UpdateChangesUniqueKey(oldRow sql.Row, newRow sql.Row) bool
}

// UpdateChangesUniqueKey implements UniqueKeyChangeReporter for the whole table by asking each secondary index.
func (w *prollyTableWriter) UpdateChangesUniqueKey(oldRow sql.Row, newRow sql.Row) bool {
	for _, wr := range w.secondary {
		r, ok := wr.(UniqueKeyChangeReporter)
		if !ok || r.UpdateChangesUniqueKey(oldRow, newRow) {
			return true
		}
	}
	return false
}

// Delete implements TableWriter.
func (w *prollyTableWriter) Delete(ctx *sql.Context, sqlRow sql.Row) (err error) {
	w.edited = true
	if err = w.lockRowForDelete(ctx, sqlRow); err != nil {
		return err
	}

	for _, wr := range w.secondary {
		if err := wr.Delete(ctx, sqlRow); err != nil {
			return err
		}
	}
	if err := w.primary.Delete(ctx, sqlRow); err != nil {
		return err
	}
	return nil
}

// StatementBegin implements TableWriter.
func (w *prollyTableWriter) StatementBegin(ctx *sql.Context) {
	// Table writers are reused in a session, which means we need to reset the error state resulting from previous
	// errors on every new statement.
	w.errEncountered = nil
	w.lockTimeoutValid = false
	return
}

// DiscardChanges implements TableWriter.
func (w *prollyTableWriter) DiscardChanges(ctx *sql.Context, errorEncountered error) error {
	w.lockTimeoutValid = false
	if _, ignored := errorEncountered.(sql.IgnorableError); !ignored {
		w.errEncountered = errorEncountered
	}
	err := w.primary.Discard(ctx)
	for _, secondary := range w.secondary {
		sErr := secondary.Discard(ctx)
		if sErr != nil && err == nil {
			err = sErr
		}
	}
	return err
}

// StatementComplete implements TableWriter.
func (w *prollyTableWriter) StatementComplete(ctx *sql.Context) error {
	w.lockTimeoutValid = false
	if w.hasUncommittedEdits() {
		w.newCheckpoint()
		// When materialization is deferred, the edits of completed statements are pending until it happens
		w.pending = w.pending || w.deferMaterialization()
	}
	err := w.primary.Commit(ctx)
	for _, secondary := range w.secondary {
		sErr := secondary.Commit(ctx)
		if sErr != nil && err == nil {
			err = sErr
		}
	}
	return err
}

// IndexedAccess implements sql.IndexAddressable.
func (w *prollyTableWriter) IndexedAccess(_ *sql.Context, i sql.IndexLookup) sql.IndexedTable {
	idx := index.DoltIndexFromSqlIndex(i.Index)
	return &prollyFkIndexer{
		writer: w,
		index:  idx,
	}
}

// GetIndexes implements sql.IndexAddressable.
func (w *prollyTableWriter) GetIndexes(ctx *sql.Context) ([]sql.Index, error) {
	indexes := ctx.GetIndexRegistry().IndexesByTable(w.dbName, w.tblName.Name)
	ret := make([]sql.Index, len(indexes))
	for i := range indexes {
		ret[i] = indexes[i]
	}
	return ret, nil
}

// PreciseMatch implements sql.IndexAddressable.
func (w *prollyTableWriter) PreciseMatch() bool {
	return true
}

// GetNextAutoIncrementValue implements TableWriter.
func (w *prollyTableWriter) GetNextAutoIncrementValue(ctx *sql.Context, insertVal interface{}) (uint64, error) {
	v, err := w.aiTracker.Next(ctx, w.tblName, insertVal)
	if err != nil {
		return 0, err
	}
	return v, nil
}

// SetAutoIncrementValue implements AutoIncrementSetter.
func (w *prollyTableWriter) SetAutoIncrementValue(ctx *sql.Context, val uint64) error {
	seq, err := doltdb.CoerceAutoIncrementValue(ctx, val)
	if err != nil {
		return err
	}

	w.aiAlterVal = seq
	w.aiAltered = true

	// The work above is persisted in flushAllTables
	return w.flush(ctx)
}

// AcquireAutoIncrementLock implements AutoIncrementSetter.
func (w *prollyTableWriter) AcquireAutoIncrementLock(ctx *sql.Context) (func(), error) {
	return w.aiTracker.AcquireLock(ctx, w.tblName)
}

// Close implements Closer
func (w *prollyTableWriter) Close(ctx *sql.Context) error {
	w.open = false
	// We discard data changes in DiscardChanges, but this doesn't include schema changes, which we don't want to flushAllTables
	if w.errEncountered != nil {
		return w.errEncountered
	}
	if w.deferMaterialization() {
		// Leave the statement's edits in our index writers, pending materialization into the working set.
		return w.StatementComplete(ctx)
	}
	if !w.edited {
		return w.writeSess.publish(ctx)
	}
	return w.flush(ctx)
}

func (w *prollyTableWriter) deferMaterialization() bool {
	return w.writeSess.deferMaterialization
}

func (w *prollyTableWriter) VisitGCRoots(ctx context.Context, roots func(hash.Hash)) error {
	err := w.primary.VisitGCRoots(ctx, roots)
	if err != nil {
		return err
	}
	for _, writer := range w.secondary {
		err = writer.VisitGCRoots(ctx, roots)
		if err != nil {
			return err
		}
	}
	if w.view != nil {
		err = w.view.Primary.VisitGCRoots(ctx, roots)
		if err != nil {
			return err
		}
		for _, v := range w.view.Secondary {
			err = v.VisitGCRoots(ctx, roots)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *prollyTableWriter) hasUncommittedEdits() bool {
	if w.primary.HasUncommittedEdits() {
		return true
	}
	for _, secondary := range w.secondary {
		if secondary.HasUncommittedEdits() {
			return true
		}
	}
	return false
}

// newCheckpoint is called whenever the edits of completed statements change.
func (w *prollyTableWriter) newCheckpoint() {
	w.checkpoint = lastCheckpoint.Add(1)
	w.view = nil
}

// pendingRows returns views of this writer's indexes that include the edits of completed statements, but not those
// of a statement in progress. It returns nil if any of its indexes can't provide a view.
func (w *prollyTableWriter) pendingRows(ctx *sql.Context) (*index.PendingRows, error) {
	if w.view != nil {
		return w.view, nil
	}

	secondary := make(map[string]prolly.MapView, len(w.secondary))
	for name, idx := range w.secondary {
		v, ok, err := idx.CheckpointView(ctx)
		if err != nil || !ok {
			return nil, err
		}
		secondary[name] = v
	}
	primary, ok, err := w.primary.CheckpointView(ctx)
	if err != nil || !ok {
		return nil, err
	}

	var key [8]byte
	binary.BigEndian.PutUint64(key[:], w.checkpoint)
	w.view = &index.PendingRows{
		Key:       doltdb.DataCacheKey{Hash: hash.Of(key[:])},
		Primary:   primary,
		Secondary: secondary,
	}
	return w.view, nil
}

// Reset puts the writer into a fresh state, updating the schema and index writers according to the newly given table.
func (w *prollyTableWriter) Reset(ctx *sql.Context, tbl *doltdb.Table) error {
	schState, err := writerSchema(ctx, tbl, w.tblName, w.dbName)
	if err != nil {
		return err
	}

	var newPrimary indexWriter
	var newSecondaries map[string]indexWriter
	if schema.IsKeyless(schState.DoltSchema) {
		newPrimary, err = getPrimaryKeylessProllyWriter(ctx, tbl, schState)
		if err != nil {
			return err
		}
		newSecondaries, err = getSecondaryKeylessProllyWriters(ctx, tbl, schState, newPrimary.(prollyKeylessWriter))
		if err != nil {
			return err
		}
	} else {
		newPrimary, err = getPrimaryProllyWriter(ctx, tbl, schState)
		if err != nil {
			return err
		}
		newSecondaries, err = getSecondaryProllyIndexWriters(ctx, tbl, schState)
		if err != nil {
			return err
		}
	}

	w.tbl = tbl
	w.pending = false
	w.newCheckpoint()
	w.sch = schState.DoltSchema
	w.sqlSch = schState.PkSchema.Schema
	w.primary = newPrimary
	w.lockTarget = rowLockTarget{}
	w.lockTimeoutValid = false
	w.secondary = newSecondaries
	w.aiCol = schState.AutoIncCol
	w.virtualExpressions = schState.VirtualExpressions
	w.edited = false

	return nil
}

// table materializes all changes to the primary key, secondary keys, and auto increments to a new doltdb.Table
func (w *prollyTableWriter) table(ctx *sql.Context) (tbl *doltdb.Table, err error) {
	return w.tableFromMaps(ctx, indexWriter.Map)
}

// pendingTable returns a doltdb.Table containing all edits from completed statements, excluding the edits of any
// statement in progress. It doesn't modify the writer, so it may run concurrently with other writers' flushes. Once
// the returned table is in the working set, the caller must set it as the writer's table and clear pending.
func (w *prollyTableWriter) pendingTable(ctx *sql.Context) (*doltdb.Table, error) {
	if w.hasUncommittedEdits() {
		return w.tableFromMaps(ctx, indexWriter.CheckpointMap)
	}
	return w.table(ctx)
}

// tableFromMaps builds a doltdb.Table from the maps that |getMap| returns for each index writer.
func (w *prollyTableWriter) tableFromMaps(ctx *sql.Context, getMap func(indexWriter, context.Context) (prolly.MapInterface, error)) (tbl *doltdb.Table, err error) {
	// flush primary row storage
	priMap, err := getMap(w.primary, ctx)
	if err != nil {
		return nil, err
	}
	tbl, err = w.tbl.UpdateRows(ctx, durable.IndexFromMapInterface(priMap))
	if err != nil {
		return nil, err
	}

	// flush secondary index storage
	idxSet, err := tbl.GetIndexSet(ctx)
	if err != nil {
		return nil, err
	}

	for _, secIdxWriter := range w.secondary {
		var secMap prolly.MapInterface
		secMap, err = getMap(secIdxWriter, ctx)
		if err != nil {
			return nil, err
		}

		idx := durable.IndexFromMapInterface(secMap)
		idxSet, err = idxSet.PutIndex(ctx, secIdxWriter.Name(), idx)
		if err != nil {
			return nil, err
		}
	}

	tbl, err = tbl.SetIndexSet(ctx, idxSet)
	if err != nil {
		return nil, err
	}

	if w.aiCol.AutoIncrement {
		if w.aiAltered {
			tbl, err = w.aiTracker.Set(ctx, w.tblName, tbl, w.writeSess.owner.WorkingSet().Ref(), doltdb.AutoIncrementState(w.aiAlterVal))
			if err != nil {
				return nil, err
			}
		} else if w.aiSet {
			aiVal, err := w.aiTracker.Current(ctx, w.tblName)
			if err != nil {
				return nil, err
			}
			tbl, err = tbl.SetAutoIncrementValue(ctx, aiVal)
			if err != nil {
				return nil, err
			}
		}
	}

	return tbl, nil
}

func (w *prollyTableWriter) flush(ctx *sql.Context) error {
	if w.deferMaterialization() {
		// Materialize this table along with any other pending tables, so that the root we set in the session
		// contains every completed edit.
		w.pending = true
		return w.writeSess.materializePending(ctx)
	}
	tbl, err := w.table(ctx)
	if err != nil {
		return err
	}
	_, err = w.writeSess.FlushTable(ctx, w.tblName, tbl)
	if err != nil {
		return err
	}
	return w.Reset(ctx, tbl)
}
