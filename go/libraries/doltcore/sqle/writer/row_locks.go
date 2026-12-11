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

package writer

import (
	"bytes"
	"context"
	"time"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/rowjournal"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/val"
)

// rowLockKeyer is implemented by the index writers of a table's primary index, to say how the table's rows are
// identified for row locking.
type rowLockKeyer interface {
	// rowLockKey returns the key that identifies |sqlRow| in the row journal.
	rowLockKey(ctx context.Context, sqlRow sql.Row) (val.Tuple, error)
	// rowLockCompare returns the ordering of the keys that rowLockKey returns.
	rowLockCompare() rowjournal.KeyCompare
	// rowLockKeysAreContents returns whether a row's key is derived from all of its columns, as it is in a table
	// without a primary key. Such a key identifies every row with the same contents, and changes with any update.
	rowLockKeysAreContents() bool
}

var _ rowLockKeyer = prollyIndexWriter{}
var _ rowLockKeyer = prollyKeylessWriter{}

func (m prollyIndexWriter) rowLockKey(ctx context.Context, sqlRow sql.Row) (val.Tuple, error) {
	return m.keyFromRow(ctx, sqlRow)
}

func (m prollyIndexWriter) rowLockCompare() rowjournal.KeyCompare {
	return tupleKeyCompare(m.keyBld.Desc)
}

func (m prollyIndexWriter) rowLockKeysAreContents() bool {
	return false
}

func (k prollyKeylessWriter) rowLockKey(ctx context.Context, sqlRow sql.Row) (val.Tuple, error) {
	hashId, _, err := k.tuplesFromRow(ctx, sqlRow)
	return hashId, err
}

func (k prollyKeylessWriter) rowLockCompare() rowjournal.KeyCompare {
	return bytes.Compare
}

func (k prollyKeylessWriter) rowLockKeysAreContents() bool {
	return true
}

// tupleKeyCompare returns a rowjournal.KeyCompare that orders encoded val.Tuples using |desc|.
func tupleKeyCompare(desc *val.TupleDesc) rowjournal.KeyCompare {
	return func(left, right []byte) int {
		cmp, err := desc.Compare(context.Background(), val.Tuple(left), val.Tuple(right))
		if err != nil {
			// Comparing can only fail for a key field stored out of line that can't be read. Ordering by bytes
			// keeps such keys distinct from one another, which is the safe way to be wrong for locking.
			return bytes.Compare(left, right)
		}

		return cmp
	}
}

// rowLockTarget is what a table writer needs to know to lock the rows of its table. It is worked out when first
// needed and again whenever the write session's working set changes branch.
type rowLockTarget struct {
	workingSet ref.WorkingSetRef
	relation   rowjournal.RelationKey
	keyer      rowLockKeyer
	compare    rowjournal.KeyCompare
	// keyFormat identifies the format of the keys that |keyer| makes, which changes with the table's schema.
	keyFormat hash.Hash
	valid     bool
}

// getRowLockTarget returns the cached rowLockTarget for this writer's table on |workingSet|, computing it when first
// needed or when the working set changes branch.
func (w *prollyTableWriter) getRowLockTarget(ctx *sql.Context, database string, workingSet ref.WorkingSetRef) (*rowLockTarget, bool) {
	if w.lockTarget.valid && w.lockTarget.workingSet == workingSet {
		return &w.lockTarget, true
	}

	keyer, ok := w.primary.(rowLockKeyer)
	if !ok {
		return nil, false
	}

	keyFormat, err := w.tbl.GetSchemaHash(ctx)
	if err != nil {
		return nil, false
	}

	w.lockTarget = rowLockTarget{
		workingSet: workingSet,
		relation:   dsess.RowLockRelation(database, workingSet, w.tblName),
		keyer:      keyer,
		compare:    keyer.rowLockCompare(),
		keyFormat:  keyFormat,
		valid:      true,
	}
	return &w.lockTarget, true
}

// rowLocksAndTarget returns the row journal locks and table target for the transaction of |ctx|, or false if the
// writer's changes need no row locks: because the transaction takes none, or because the changes go somewhere that
// no other transaction can see, like a temporary table.
func (w *prollyTableWriter) rowLocksAndTarget(ctx *sql.Context) (dsess.RowLocks, *rowLockTarget, bool) {
	locks, ok := dsess.RowLocksForContext(ctx)
	if !ok || w.writeSess.targetStaging {
		return dsess.RowLocks{}, nil, false
	}

	owner, ok := w.writeSess.owner.(dsess.RowLockingOwner)
	if !ok {
		return dsess.RowLocks{}, nil, false
	}

	database, workingSet, ok := owner.RowLockBranch()
	if !ok {
		return dsess.RowLocks{}, nil, false
	}

	target, ok := w.getRowLockTarget(ctx, database, workingSet)
	if !ok {
		return dsess.RowLocks{}, nil, false
	}

	return locks, target, true
}

// statementLockTimeout returns the lock wait timeout for the current statement, caching the session variable lookup
// for the duration of the statement.
func (w *prollyTableWriter) statementLockTimeout(ctx *sql.Context) time.Duration {
	if !w.lockTimeoutValid {
		w.lockTimeout = dsess.RowLockWaitTimeout(ctx)
		w.lockTimeoutValid = true
	}

	return w.lockTimeout
}

// lockRowForInsert takes the row lock that inserting |sqlRow| requires and records the insert in the row journal.
func (w *prollyTableWriter) lockRowForInsert(ctx *sql.Context, sqlRow sql.Row) error {
	locks, target, ok := w.rowLocksAndTarget(ctx)
	if !ok {
		return nil
	}

	key, err := target.keyer.rowLockKey(ctx, sqlRow)
	if err != nil {
		return err
	}

	if target.keyer.rowLockKeysAreContents() {
		return w.journalRowUpdate(ctx, locks, target, contentsCountChange(key))
	}

	return w.journalRowUpdate(ctx, locks, target, rowjournal.WriteRequest{
		Target: rowjournal.RowTarget(key),
		Op:     rowjournal.WriteInsert,
	})
}

// lockRowForUpdate takes the row locks that updating |oldRow| to |newRow| requires and records the update in the row
// journal.
func (w *prollyTableWriter) lockRowForUpdate(ctx *sql.Context, oldRow, newRow sql.Row) error {
	locks, target, ok := w.rowLocksAndTarget(ctx)
	if !ok {
		return nil
	}

	keyer := target.keyer
	oldKey, err := keyer.rowLockKey(ctx, oldRow)
	if err != nil {
		return err
	}

	newKey, err := keyer.rowLockKey(ctx, newRow)
	if err != nil {
		return err
	}

	if keyer.rowLockKeysAreContents() {
		// One fewer row has the old contents and one more has the new.
		err = w.journalRowUpdate(ctx, locks, target, rowjournal.WriteRequest{
			Target:      rowjournal.RowTarget(oldKey),
			Op:          rowjournal.WriteUpdate,
			KeysChanged: true,
			Successor:   newKey,
		})
		if err != nil {
			return err
		}

		return w.journalRowUpdate(ctx, locks, target, contentsCountChange(newKey))
	}

	if oldKey.Count() == 0 {
		// There is no old row, which happens when a conflict is resolved for a row that one side didn't have.
		return w.journalRowUpdate(ctx, locks, target, rowjournal.WriteRequest{
			Target: rowjournal.RowTarget(newKey),
			Op:     rowjournal.WriteInsert,
		})
	}

	if target.compare(oldKey, newKey) == 0 {
		return w.journalRowUpdate(ctx, locks, target, rowjournal.WriteRequest{
			Target:      rowjournal.RowTarget(oldKey),
			Op:          rowjournal.WriteUpdate,
			KeysChanged: w.UpdateChangesUniqueKey(oldRow, newRow),
		})
	}

	err = w.journalRowUpdate(ctx, locks, target, rowjournal.WriteRequest{
		Target:      rowjournal.RowTarget(oldKey),
		Op:          rowjournal.WriteUpdate,
		KeysChanged: true,
		Successor:   newKey,
	})
	if err != nil {
		return err
	}

	return w.journalRowUpdate(ctx, locks, target, rowjournal.WriteRequest{
		Target: rowjournal.RowTarget(newKey),
		Op:     rowjournal.WriteInsert,
	})
}

// lockRowForUnchangedUpdate takes the row lock that matching |sqlRow| in an UPDATE that leaves its values unchanged
// requires and records the update in the row journal. No key columns changed, so a LockNoKeyUpdate suffices.
func (w *prollyTableWriter) lockRowForUnchangedUpdate(ctx *sql.Context, sqlRow sql.Row) error {
	locks, target, ok := w.rowLocksAndTarget(ctx)
	if !ok {
		return nil
	}

	key, err := target.keyer.rowLockKey(ctx, sqlRow)
	if err != nil {
		return err
	}

	return w.journalRowUpdate(ctx, locks, target, rowjournal.WriteRequest{
		Target: rowjournal.RowTarget(key),
		Op:     rowjournal.WriteUpdate,
	})
}

// contentsCountChange returns the write to record when a row is added to a table whose rows are keyed by their
// contents. All the rows with the same contents are stored as one entry with a count, so adding one is a change to
// that entry. Two transactions that each add a row with the same contents must not both build on the same count,
// which is what recording the addition as an update of the entry prevents.
func contentsCountChange(key val.Tuple) rowjournal.WriteRequest {
	return rowjournal.WriteRequest{
		Target:      rowjournal.RowTarget(key),
		Op:          rowjournal.WriteUpdate,
		KeysChanged: true,
	}
}

// lockRowForDelete takes the row lock that deleting |sqlRow| requires and records the delete in the row journal.
func (w *prollyTableWriter) lockRowForDelete(ctx *sql.Context, sqlRow sql.Row) error {
	locks, target, ok := w.rowLocksAndTarget(ctx)
	if !ok {
		return nil
	}

	key, err := target.keyer.rowLockKey(ctx, sqlRow)
	if err != nil {
		return err
	}

	return w.journalRowUpdate(ctx, locks, target, rowjournal.WriteRequest{
		Target: rowjournal.RowTarget(key),
		Op:     rowjournal.WriteDelete,
	})
}

// journalRowUpdate records a write to a row of this writer's table in the row journal, first waiting for the lock it
// requires. It returns an error if the lock can't be had, or if a transaction that this one cannot see has committed
// a change to the row.
func (w *prollyTableWriter) journalRowUpdate(ctx *sql.Context, locks dsess.RowLocks, target *rowLockTarget, req rowjournal.WriteRequest) error {
	req.Relation = target.relation
	req.Compare = target.compare
	req.KeyFormat = target.keyFormat
	req.Timeout = w.statementLockTimeout(ctx)

	res, err := locks.Journal.Write(ctx, locks.Txn, req)
	if err != nil {
		return err
	}

	return dsess.ValidateLockResult(res, w.tblName.Name)
}

// RowLockKeys describes the keys that identify a table's rows in the row journal, which are the rows' keys in the
// table's primary index. A reader that locks the rows it returns uses it to lock them by the same keys, compared the
// same way, that the table's writer uses for the rows it changes.
type RowLockKeys struct {
	// Compare orders the keys.
	Compare rowjournal.KeyCompare
	// KeyFormat identifies the format of the keys, which changes with the table's schema.
	KeyFormat hash.Hash
}

// NewRowLockKeys returns the RowLockKeys for |tbl|, which is the table named |tblName| in the database |dbName|.
func NewRowLockKeys(ctx *sql.Context, tbl *doltdb.Table, _ doltdb.TableName, _ string) (*RowLockKeys, error) {
	sch, err := tbl.GetSchema(ctx)
	if err != nil {
		return nil, err
	}

	keyFormat, err := tbl.GetSchemaHash(ctx)
	if err != nil {
		return nil, err
	}

	var compare rowjournal.KeyCompare
	if schema.IsKeyless(sch) {
		compare = bytes.Compare
	} else {
		rowData, err := tbl.GetRowData(ctx)
		if err != nil {
			return nil, err
		}

		m, err := durable.ProllyMapFromIndex(rowData)
		if err != nil {
			return nil, err
		}

		keyDesc, _ := m.Descriptors()
		compare = tupleKeyCompare(keyDesc)
	}

	return &RowLockKeys{
		Compare:   compare,
		KeyFormat: keyFormat,
	}, nil
}
