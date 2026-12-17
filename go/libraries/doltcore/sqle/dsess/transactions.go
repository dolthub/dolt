// Copyright 2021 Dolthub, Inc.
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

package dsess

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/sirupsen/logrus"

	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/merge"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

const (
	maxTxCommitRetries = 5
)

// TransactionRowMergePolicy, when non-nil, decides each row that both a committing transaction and a concurrently
// committed transaction changed in the working set. A nil policy keeps the default merge.
var TransactionRowMergePolicy merge.RowMergePolicy

var ErrRetryTransaction = errors.New("this transaction conflicts with a committed transaction from another client")

var ErrUnresolvedConflictsCommit = errors.New("Merge conflict detected, transaction rolled back. Merge conflicts must be resolved using the dolt_conflicts and dolt_schema_conflicts tables before committing a transaction. To commit transactions with merge conflicts, set @@dolt_allow_commit_conflicts = 1")

var ErrUnresolvedConflictsAutoCommit = errors.New("Merge conflict detected, @autocommit transaction rolled back. @autocommit must be disabled so that merge conflicts can be resolved using the dolt_conflicts and dolt_schema_conflicts tables before manually committing the transaction. Alternatively, to commit transactions with merge conflicts, set @@dolt_allow_commit_conflicts = 1")

var ErrUnresolvedConstraintViolationsCommit = errors.New("Committing this transaction resulted in a working set with constraint violations, transaction rolled back. " +
	"This constraint violation may be the result of a previous merge or the result of transaction sequencing. " +
	"Constraint violations from a merge can be resolved using the dolt_constraint_violations table before committing the transaction. " +
	"To allow transactions to be committed with constraint violations from a merge or transaction sequencing set @@dolt_force_transaction_commit=1.")

// ConstraintViolationsListPrefix is the label appended before the violation list in commit errors.
const ConstraintViolationsListPrefix = "\nConstraint violations: "

type DoltTransaction struct {
	// branches holds the branch states loaded in this transaction. They're dropped when it stops being its session's
	// transaction (see DoltSession.SetTransaction). Guarded by the session's mutex.
	branches           *branchStates
	dbStartPoints      map[doltdb.DbKey]dbRoot
	savepoints         []savepoint
	postgresSavepoints bool
	tCharacteristic    sql.TransactionCharacteristic
}

type dbRoot struct {
	db       *doltdb.DoltDB
	dbName   string
	rootHash hash.Hash
}

type savepoint struct {
	roots         map[doltdb.QualifiedDbKey]doltdb.RootValue
	name          string
	dirtyBranches map[doltdb.QualifiedDbKey]bool
}

func NewDoltTransaction(
	ctx *sql.Context,
	dbs []SqlDatabase,
	tCharacteristic sql.TransactionCharacteristic,
) (*DoltTransaction, error) {
	return newDoltTransaction(ctx, dbs, tCharacteristic, func(*doltdb.DoltDB, error) bool { return false })
}

// newDoltTransaction leaves out of the transaction any database whose root can't be read and for which
// |skipOnError| returns true.
func newDoltTransaction(
	ctx *sql.Context,
	dbs []SqlDatabase,
	tCharacteristic sql.TransactionCharacteristic,
	skipOnError func(ddb *doltdb.DoltDB, err error) bool,
) (*DoltTransaction, error) {

	startPoints := make(map[doltdb.DbKey]dbRoot)
	for _, db := range dbs {
		nomsRoot, err := db.DbData().Ddb.NomsRoot(ctx)
		if err != nil {
			if skipOnError(db.DbData().Ddb, err) {
				continue
			}
			return nil, err
		}

		name := doltdb.ParseQualifiedDbName(db.Name())
		startPoints[name.DbKey()] = dbRoot{
			dbName:   name.Base,
			rootHash: nomsRoot,
			db:       db.DbData().Ddb,
		}
	}

	return &DoltTransaction{
		branches:        newBranchStates(),
		dbStartPoints:   startPoints,
		tCharacteristic: tCharacteristic,
	}, nil
}

// AddDb adds the database named to the transaction, establishing a start-point root for it. Necessary when a database
// becomes visible to a session after its transaction has already begun: when cloning a database on a read replica as it
// is first referenced, or when another session created the database concurrently after this transaction's snapshot was
// taken. The key is normalized to the base (non-revision-qualified, lowercased) name to match NewDoltTransaction and
// GetInitialRoot, since db.Name() returns the user-requested name, which may be revision-qualified or differently cased.
func (tx *DoltTransaction) AddDb(ctx *sql.Context, db SqlDatabase) error {
	nomsRoot, err := db.DbData().Ddb.NomsRoot(ctx)
	if err != nil {
		return err
	}

	name := doltdb.ParseQualifiedDbName(db.Name())
	tx.dbStartPoints[name.DbKey()] = dbRoot{
		dbName:   name.Base,
		rootHash: nomsRoot,
		db:       db.DbData().Ddb,
	}

	return nil
}

func (tx *DoltTransaction) String() string {
	// TODO: return more info (hashes need caching)
	return "DoltTransaction"
}

func (tx *DoltTransaction) IsReadOnly() bool {
	return tx.tCharacteristic == sql.ReadOnly
}

// GetInitialRoot returns the noms root hash for the db named, established when the transaction began. The dbName here
// is always the base name of the database, not the revision qualified one.
func (tx *DoltTransaction) GetInitialRoot(dbName string) (hash.Hash, bool) {
	startPoint, ok := tx.dbStartPoints[doltdb.NewDbKey(dbName)]
	return startPoint.rootHash, ok
}

// prepareDoltCommit merges a pending commit with the current HEAD without publishing it.
// The returned hash identifies the exact HEAD used to prepare the commit.
func prepareDoltCommit(ctx *sql.Context,
	dbName string,
	doltDb *doltdb.DoltDB,
	startState *doltdb.WorkingSet,
	commit *doltdb.PendingCommit,
	workingSet *doltdb.WorkingSet,
	mergeOpts editor.Options,
) (*doltdb.WorkingSet, *doltdb.PendingCommit, hash.Hash, error) {
	pending := *commit

	headRef, err := workingSet.Ref().ToHeadRef()
	if err != nil {
		return nil, nil, hash.Hash{}, err
	}

	headSpec, _ := doltdb.NewCommitSpec("HEAD")
	optCmt, err := doltDb.Resolve(ctx, headSpec, headRef)
	if err != nil {
		return nil, nil, hash.Hash{}, err
	}
	curHead, ok := optCmt.ToCommit()
	if !ok {
		return nil, nil, hash.Hash{}, doltdb.ErrGhostCommitRuntimeFailure
	}

	expectedHead, err := curHead.HashOf()
	if err != nil {
		return nil, nil, hash.Hash{}, err
	}

	// We already got a new staged root via merge or ff via commitHeads, so now apply it to the STAGED value
	// we're about to commit.
	pending.Roots.Staged = workingSet.StagedRoot()

	// We check if the branch HEAD has changed since our transaction started and perform an additional merge if so. The
	// non-dolt-commit transaction logic only merges working sets and doesn't consider the HEAD value.
	if curHead != nil {
		curRootVal, err := curHead.ResolveRootValue(ctx)
		if err != nil {
			return nil, nil, hash.Hash{}, err
		}
		curRootValHash, err := curRootVal.HashOf()
		if err != nil {
			return nil, nil, hash.Hash{}, err
		}
		headRootValHash, err := pending.Roots.Head.HashOf()
		if err != nil {
			return nil, nil, hash.Hash{}, err
		}

		if curRootValHash != headRootValHash {
			// If the branch head changed since our transaction started, then we merge
			// the existing branch head (curRootVal) into our staged root value. We
			// treat the HEAD of the branch when our transaction started as the common
			// ancestor (TODO: This will not be true in the case of destructive branch
			// updates). The merged root value becomes our new Staged root value which
			// is the value which we are trying to commit.
			start := time.Now()

			tableResolver, err := GetTableResolver(ctx, dbName)
			if err != nil {
				return nil, nil, hash.Hash{}, err
			}
			result, err := merge.MergeRoots(
				ctx,
				tableResolver,
				pending.Roots.Staged,
				curRootVal,
				pending.Roots.Head,
				curHead,
				startState,
				mergeOpts,
				merge.MergeOpts{})
			if err != nil {
				return nil, nil, hash.Hash{}, err
			}
			pending.Roots.Staged = result.Root

			// We also need to update the working set to reflect the new staged root value
			workingSet = workingSet.WithStagedRoot(pending.Roots.Staged)

			logrus.Tracef("staged and HEAD merge took %s", time.Since(start))
		}
	}

	workingSet = workingSet.ClearMerge()

	return workingSet, &pending, expectedHead, nil
}

func WaitForReplicationController(ctx *sql.Context, rsc doltdb.ReplicationStatusController) {
	if len(rsc.Wait) == 0 {
		return
	}
	_, timeout, ok := ctx.SystemVariables().GetGlobal(DoltClusterAckWritesTimeoutSecs)
	if !ok {
		return
	}
	timeoutI := timeout.(int64)
	if timeoutI == 0 {
		return
	}

	cCtx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	wg.Add(len(rsc.Wait))
	for i, f := range rsc.Wait {
		f := f
		i := i
		go func() {
			defer wg.Done()
			err := f(cCtx)
			if err == nil {
				rsc.Wait[i] = nil
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	waitFailed := false
	select {
	case <-time.After(time.Duration(timeoutI) * time.Second):
		// We timed out before all the waiters were done.
		// First we make certain to finalize everything.
		cancel(doltdb.ErrReplicationWaitFailed)
		<-done
		waitFailed = true
	case <-done:
		cancel(context.Canceled)
	}

	// Just because our waiters all completed does not mean they all
	// returned nil errors. Any non-nil entries in rsc.Wait returned an
	// error. We turn those into warnings here.
	numFailed := 0
	for i, f := range rsc.Wait {
		if f != nil {
			numFailed += 1
			if waitFailed {
				rsc.NotifyWaitFailed[i]()
			}
		}
	}
	if numFailed > 0 {
		ctx.Session.Warn(&sql.Warning{
			Level:   "Warning",
			Code:    mysql.ERQueryTimeout,
			Message: fmt.Sprintf("Timed out replication of commit to %d out of %d replicas.", numFailed, len(rsc.Wait)),
		})
	}
}

// workingSetAndHead is one branch's contribution to an atomic transaction.
// The working set is always committed, but the commit is optionally nil
type workingSetAndHead struct {
	// dbName is the revision-qualified name of the database that the working set and commit belong to
	dbName string
	// workingSet is the working set to commit, typically from the session
	workingSet *doltdb.WorkingSet
	// commit is the dolt commit to create, or nil if only the working set is being committed
	commit *doltdb.PendingCommit
}

// commitHeads atomically commits the head updates given
func (tx *DoltTransaction) commitHeads(
	ctx *sql.Context,
	changes []workingSetAndHead,
) ([]*doltdb.WorkingSet, []*doltdb.Commit, error) {
	if len(changes) == 0 {
		return nil, nil, nil
	}

	sess := DSessFromSess(ctx.Session)
	states := make([]*branchState, len(changes))
	workingSetsAtTxStart := make([]*doltdb.WorkingSet, len(changes))
	lockIDs := make([]string, len(changes))

	var startPoint dbRoot
	var baseDbKey doltdb.DbKey
	for i, change := range changes {
		state, ok, err := sess.lookupDbState(ctx, change.dbName)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			return nil, nil, sql.ErrDatabaseNotFound.New(change.dbName)
		}
		dbKey := doltdb.NewDbKey(state.dbState.dbName)

		if i > 0 && dbKey != baseDbKey {
			return nil, nil, ErrMultipleDatabases
		}

		baseDbKey = dbKey
		startPoint, ok = tx.dbStartPoints[baseDbKey]
		if !ok {
			return nil, nil, fmt.Errorf("database %s unknown to transaction", change.dbName)
		}
		states[i] = state
		workingSetsAtTxStart[i], err = startPoint.db.ResolveWorkingSetAtRoot(ctx, change.workingSet.Ref(), startPoint.rootHash)
		if err != nil {
			return nil, nil, err
		}

		lockIDs[i] = string(baseDbKey) + "\u0000" + change.workingSet.Ref().String()
	}

	name, email, _, _, err := ResolveNameEmail(ctx, DoltCommitterName, DoltCommitterEmail)
	if err != nil {
		return nil, nil, err
	}

	// All callers acquire branch locks in the same order.
	// This makes deadlock between two transactions impossible.
	sort.Strings(lockIDs)
	for i, id := range lockIDs {
		if i > 0 && id == lockIDs[i-1] {
			return nil, nil, fmt.Errorf("duplicate working set in transaction: %s", id)
		}
		if err := sess.Provider().TxLocks().Lock(ctx, id); err != nil {
			return nil, nil, err
		}
		defer sess.Provider().TxLocks().Unlock(id)
	}

	for attempt := 0; attempt < maxTxCommitRetries; attempt++ {
		updates := make([]doltdb.HeadUpdate, 0, 2*len(changes))
		workingSets := make([]*doltdb.WorkingSet, len(changes))
		// commitIdxs records the index in updates (and therefore in the returned heads) of each change's commit, or -1
		commitIdxs := make([]int, len(changes))
		for i, change := range changes {
			commitIdxs[i] = -1
			ws := change.workingSet
			existing, err := startPoint.db.ResolveWorkingSet(ctx, ws.Ref())
			newWorkingSet := errors.Is(err, doltdb.ErrWorkingSetNotFound)
			if newWorkingSet {
				existing = doltdb.EmptyWorkingSet(ws.Ref())
			} else if err != nil {
				return nil, nil, err
			}

			existingHash, err := existing.HashOf()
			if err != nil {
				return nil, nil, err
			}

			if err := tx.validateAmendedHead(ctx, startPoint.db, ws, change.commit); err != nil {
				return nil, nil, err
			}

			ff := isFfMerge
			if !newWorkingSet && !workingAndStagedEqual(existing, workingSetsAtTxStart[i]) {
				ff = notFfMerge
				ws, err = tx.mergeRoots(ctx, change.dbName, workingSetsAtTxStart[i], existing, ws, states[i].EditOpts())
				if err != nil {
					return nil, nil, err
				}
			}

			force := change.commit != nil && change.commit.Force
			if err := tx.validateWorkingSetForCommit(ctx, existing, ws, ff, force); err != nil {
				return nil, nil, err
			}

			pending := change.commit
			var expectedHead hash.Hash
			if pending != nil {
				ws, pending, expectedHead, err = prepareDoltCommit(ctx, change.dbName, startPoint.db, workingSetsAtTxStart[i], pending, ws, states[i].EditOpts())
				if err != nil {
					return nil, nil, err
				}
			}

			workingSets[i] = ws
			updates = append(updates, doltdb.WorkingSetUpdate{
				WorkingSet: ws,
				PrevHash:   existingHash,
				Meta:       tx.WorkingSetMeta(name, email),
			})
			if pending != nil {
				headRef, err := ws.Ref().ToHeadRef()
				if err != nil {
					return nil, nil, err
				}
				commitIdxs[i] = len(updates)
				updates = append(updates, doltdb.BranchHeadUpdate{
					HeadRef:       headRef,
					Root:          pending.Roots.Staged,
					CommitOptions: pending.CommitOptions,
					ExpectedHead:  expectedHead,
				})
			}
		}

		var rsc doltdb.ReplicationStatusController
		heads, err := startPoint.db.CommitHeadUpdates(ctx, updates, &rsc)
		WaitForReplicationController(ctx, rsc)

		// The amended HEAD check can go stale before the ref update, so the storage layer compares the head against
		// AmendedCommit once more, atomically with the update. A failure there surfaces the same way.
		if errors.Is(err, datas.ErrMergeNeeded) {
			for _, change := range changes {
				if change.commit != nil && !change.commit.CommitOptions.AmendedCommit.IsEmpty() {
					return nil, nil, tx.rollbackAndErr(ctx, retryTransactionError(err.Error()))
				}
			}
		}

		if errors.Is(err, datas.ErrHeadNotFound) {
			return nil, nil, tx.rollbackAndErr(ctx, deletedBranchError(ctx, startPoint.db, changes))
		}

		// An optimistic lock failure will be retried with the new current value of the working set.
		if errors.Is(err, datas.ErrOptimisticLockFailed) || errors.Is(err, datas.ErrMergeNeeded) {
			continue
		}

		if err != nil {
			return nil, nil, err
		}

		// Fill in the commits to return. The length of the list to return is the same as the number of changes, but
		// may contain nil elements for changes that didn't produce a commit.
		commits := make([]*doltdb.Commit, len(changes))
		for i, idx := range commitIdxs {
			if idx < 0 {
				continue
			}

			commits[i], err = doltdb.HashToCommit(
				ctx,
				startPoint.db.ValueReadWriter(),
				startPoint.db.NodeStore(),
				heads[idx],
			)
			if err != nil {
				return nil, nil, err
			}
		}

		for _, state := range states {
			doltdb.BranchActivityWriteEvent(ctx, state.dbState.dbName, state.head)
		}
		return workingSets, commits, nil
	}

	return nil, nil, datas.ErrOptimisticLockFailed
}

// mergeRoots merges the roots in the existing working set with the one being committed and returns the resulting
// working set. Conflicts are automatically resolved with "accept ours" if the session settings dictate it.
// Currently merges working and staged roots as necessary. HEAD roots are merged by prepareDoltCommit.
func (tx *DoltTransaction) mergeRoots(
	ctx *sql.Context,
	dbName string,
	startState *doltdb.WorkingSet,
	existingWorkingSet *doltdb.WorkingSet,
	workingSet *doltdb.WorkingSet,
	mergeOpts editor.Options,
) (*doltdb.WorkingSet, error) {
	tableResolver, err := GetTableResolver(ctx, dbName)
	if err != nil {
		return nil, err
	}

	if TransactionRowMergePolicy != nil || !rootsEqual(existingWorkingSet.WorkingRoot(), workingSet.WorkingRoot()) {
		conflicted, err := hasConvergentDeleteWithWrites(ctx, startState.WorkingRoot(), existingWorkingSet.WorkingRoot(), workingSet.WorkingRoot())
		if err != nil {
			return nil, err
		}
		if conflicted {
			return nil, tx.rollbackAndErr(ctx, retryTransactionError(""))
		}

		result, err := merge.MergeRoots(ctx, tableResolver, existingWorkingSet.WorkingRoot(), workingSet.WorkingRoot(), startState.WorkingRoot(), workingSet, startState, mergeOpts, merge.MergeOpts{RowMergePolicy: TransactionRowMergePolicy})
		if err != nil {
			return nil, err
		}
		workingSet = workingSet.WithWorkingRoot(result.Root)
	}

	if !rootsEqual(existingWorkingSet.StagedRoot(), workingSet.StagedRoot()) {
		result, err := merge.MergeRoots(ctx, tableResolver, existingWorkingSet.StagedRoot(), workingSet.StagedRoot(), startState.StagedRoot(), workingSet, startState, mergeOpts, merge.MergeOpts{})
		if err != nil {
			return nil, err
		}
		workingSet = workingSet.WithStagedRoot(result.Root)
	}

	return workingSet, nil
}

// hasConvergentDeleteWithWrites reports whether some table has a row that both the committed transaction (|committed|)
// and the committing transaction (|committing|) deleted from |base|, while the committing transaction also added or
// changed another row of that same table in a way the committed transaction did not.
//
// The row merge treats a row deleted on both sides as a convergent edit, which is right when each transaction only
// deleted it. But a primary key update is stored as the delete of the old key plus a write of the new key, so when the
// other transaction deleted the old row, merging would apply the new key on its own and resurrect a row that no serial
// order of the two transactions produces. A row merge cannot tell a moved row from an unrelated delete and write, so
// either is rejected and the committing transaction must retry. A transaction that only deletes rows still merges with
// a concurrent delete of the same rows.
func hasConvergentDeleteWithWrites(ctx *sql.Context, base, committed, committing doltdb.RootValue) (bool, error) {
	names, err := committing.GetAllTableNames(ctx, false)
	if err != nil {
		return false, err
	}
	for _, name := range names {
		rows, ok, err := keyedRowsChangedOnBothSides(ctx, name, base, committed, committing)
		if err != nil {
			return false, err
		}
		if !ok {
			continue
		}
		baseRows, committedRows, committingRows := rows[0], rows[1], rows[2]

		var convergentDelete, wrote bool
		err = prolly.DiffMaps(ctx, baseRows, committingRows, false, func(ctx context.Context, d tree.Diff) error {
			if d.Type != tree.RemovedDiff {
				if !wrote {
					var committedVal val.Tuple
					var found bool
					err := committedRows.Get(ctx, val.Tuple(d.Key), func(k, v val.Tuple) error {
						committedVal, found = v, k != nil
						return nil
					})
					if err != nil {
						return err
					}
					// The committed transaction wrote the same row, so applying it again changes nothing.
					wrote = !found || !bytes.Equal(committedVal, d.To)
				}
			} else if !convergentDelete {
				stillThere, err := committedRows.Has(ctx, val.Tuple(d.Key))
				if err != nil {
					return err
				}
				convergentDelete = !stillThere
			}
			if convergentDelete && wrote {
				return io.EOF
			}
			return nil
		})
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		if convergentDelete && wrote {
			return true, nil
		}
	}
	return false, nil
}

// keyedRowsChangedOnBothSides returns the row maps of table |name| in |base|, |committed| and |committing|, in that
// order. It returns false when the table is missing from any of them, when either side left its rows unchanged from
// |base|, when its schema differs between them, or when it is keyless.
func keyedRowsChangedOnBothSides(ctx *sql.Context, name doltdb.TableName, base, committed, committing doltdb.RootValue) ([]prolly.Map, bool, error) {
	roots := []doltdb.RootValue{base, committed, committing}
	tables := make([]*doltdb.Table, len(roots))
	rows := make([]prolly.Map, len(roots))
	for i, root := range roots {
		tbl, ok, err := root.GetTable(ctx, name)
		if err != nil || !ok {
			return nil, false, err
		}
		idx, err := tbl.GetRowData(ctx)
		if err != nil {
			return nil, false, err
		}
		if rows[i], err = durable.ProllyMapFromIndex(idx); err != nil {
			return nil, false, err
		}
		tables[i] = tbl
	}
	if rows[0].HashOf() == rows[1].HashOf() || rows[0].HashOf() == rows[2].HashOf() {
		return nil, false, nil
	}

	var schHash hash.Hash
	for i, tbl := range tables {
		h, err := tbl.GetSchemaHash(ctx)
		if err != nil {
			return nil, false, err
		}
		if i > 0 && h != schHash {
			return nil, false, nil
		}
		schHash = h
	}
	sch, err := tables[0].GetSchema(ctx)
	if err != nil {
		return nil, false, err
	}
	if schema.IsKeyless(sch) {
		return nil, false, nil
	}
	return rows, true, nil
}

// deletedBranchError returns the error for a commit that failed because a branch it changes no longer exists.
func deletedBranchError(ctx *sql.Context, db *doltdb.DoltDB, changes []workingSetAndHead) error {
	for _, change := range changes {
		headRef, err := change.workingSet.Ref().ToHeadRef()
		if err != nil {
			continue
		}
		if ok, err := db.HasRef(ctx, headRef); err == nil && !ok {
			return fmt.Errorf("%w: cannot commit changes to deleted branch '%s'", doltdb.ErrBranchNotFound, headRef.GetPath())
		}
	}
	return fmt.Errorf("%w: cannot commit changes to a deleted branch", doltdb.ErrBranchNotFound)
}

// rollback attempts a transaction rollback
func (tx *DoltTransaction) rollback(ctx *sql.Context) error {
	sess := DSessFromSess(ctx.Session)
	rollbackErr := sess.Rollback(ctx, tx)
	if rollbackErr != nil {
		return rollbackErr
	}

	// We also need to cancel out the transaction here so that a new one will begin on the next statement
	// TODO: it would be better for the engine to handle these details probably, this code is duplicated from the
	//  rollback statement implementation in the engine.
	ctx.SetTransaction(nil)
	ctx.SetIgnoreAutoCommit(false)

	return nil
}

// rollbackAndErr rolls the transaction back and returns |err|, or the rollback error when rolling back fails.
func (tx *DoltTransaction) rollbackAndErr(ctx *sql.Context, err error) error {
	if rollbackErr := tx.rollback(ctx); rollbackErr != nil {
		return rollbackErr
	}
	return err
}

// retryTransactionError returns the client facing serialization failure for a transaction that conflicts with a
// committed transaction. A non empty |detail| is placed before the retry advice.
func retryTransactionError(detail string) error {
	if detail == "" {
		return sql.ErrLockDeadlock.New(ErrRetryTransaction.Error())
	}
	return sql.ErrLockDeadlock.New(fmt.Sprintf("%s: %s", detail, ErrRetryTransaction.Error()))
}

// validateAmendedHead returns a retryable error when |pending| amends a commit that is no longer the head of the
// branch that |workingSet| belongs to. The transaction is rolled back before the error is returned. A nil
// |pending| or an ordinary commit passes without any check.
func (tx *DoltTransaction) validateAmendedHead(ctx *sql.Context, doltDb *doltdb.DoltDB, workingSet *doltdb.WorkingSet, pending *doltdb.PendingCommit) error {
	if pending == nil {
		return nil
	}
	amended := pending.CommitOptions.AmendedCommit
	if amended.IsEmpty() {
		return nil
	}

	headRef, err := workingSet.Ref().ToHeadRef()
	if err != nil {
		return err
	}
	curHeadAddr, err := doltDb.GetHashForRefStr(ctx, headRef.String())
	if err != nil {
		return err
	}
	if *curHeadAddr != amended {
		return tx.rollbackAndErr(ctx, retryTransactionError(fmt.Sprintf(
			"cannot amend head of branch '%s': is at %s but expected %s",
			headRef.GetPath(), *curHeadAddr, amended)))
	}
	return nil
}

type ffMerge bool

const (
	isFfMerge  = ffMerge(true)
	notFfMerge = ffMerge(false)
)

// validateWorkingSetForCommit validates that the working set given is legal to
// commit according to the session settings. Returns an error if the transaction
// introduces new conflicts or constraint violations relative to |existing| and
// the session settings do not allow them. Pre-existing conflicts or constraint
// violations that were already present in |existing| are permitted to remain.
//
// If dolt_allow_commit_conflicts = 0 and dolt_force_transaction_commit = 0, and
// a transaction introduces a documented conflict (either as a result of a merge
// that occurred inside the transaction, or a result of a transaction merge) that
// transaction will be rolled back.
//
// If dolt_force_transaction_commit = 0, and a transaction introduces a
// documented constraint violation (either as a result of a merge that occurred
// inside the transaction, or a result of a transaction merge) that transaction
// will be rolled back.
// TODO: should this validate staged as well?
func (tx *DoltTransaction) validateWorkingSetForCommit(ctx *sql.Context, existing, workingSet *doltdb.WorkingSet, isFf ffMerge, force bool) error {
	forceTransactionCommit, err := ctx.GetSessionVariable(ctx, ForceTransactionCommit)
	if err != nil {
		return err
	}

	forceCommit := force || forceTransactionCommit.(int8) == 1
	if isFf == isFfMerge && forceCommit {
		return nil
	}

	allowCommitConflicts, err := ctx.GetSessionVariable(ctx, AllowCommitConflicts)
	if err != nil {
		return err
	}

	hasSchemaConflicts := hasIntroducedSchemaConflicts(existing, workingSet)

	var existingRoot doltdb.RootValue
	if existing != nil {
		existingRoot = existing.WorkingRoot()
	}

	workingRoot := workingSet.WorkingRoot()
	conflictTables, tablesWithViolations, err := diff.TablesWithIntroducedConflictsAndViolations(ctx, existingRoot, workingRoot)
	if err != nil {
		return err
	}

	hasDataConflicts := len(conflictTables) > 0
	hasConstraintViolations := len(tablesWithViolations) > 0

	if hasDataConflicts || hasSchemaConflicts {
		// TODO: Sometimes this returns the wrong error. Define an internal
		// merge to be a merge that occurs inside a transaction. Define a
		// transaction merge to be the merge that resolves changes between two
		// transactions. If an internal merge creates a documented conflict and
		// the transaction merge is not a fast-forward, a retry transaction
		// error will be returned. Instead, an ErrUnresolvedConflictsCommit should
		// be returned.

		// Conflicts are never acceptable when they resulted from a merge with the existing working set -- it's equivalent
		// to hitting a write lock (which we didn't take). Always roll back and return an error in this case.
		if !isFf {
			return tx.rollbackAndErr(ctx, retryTransactionError(""))
		}

		// If there were conflicts before merge with the persisted working set, whether we allow it to be committed is a
		// session setting or per-commit --force flag.
		if !(allowCommitConflicts.(int8) == 1 || forceCommit) {
			rollbackErr := tx.rollback(ctx)
			if rollbackErr != nil {
				return rollbackErr
			}

			// Return a different error message depending on if @autocommit is enabled or not, to help
			// users understand what steps to take
			autocommit, err := isSessionAutocommit(ctx)
			if err != nil {
				return err
			}

			if autocommit {
				return ErrUnresolvedConflictsAutoCommit
			} else {
				return ErrUnresolvedConflictsCommit
			}
		}
	}

	if hasConstraintViolations {
		// Constraint violations are acceptable in the working set if force
		// transaction commit is enabled, regardless if an internal merge ( a
		// merge that occurs inside a transaction) or a transaction merge
		// created them.

		// TODO: We need to add more granularity in terms of what types of constraint violations can be committed. For example,
		// in the case of foreign_key_checks=0 you should be able to commit foreign key violations.
		if !forceCommit {
			var messageBuilder strings.Builder
			for tableIndex, tableName := range tablesWithViolations {
				table, _, err := workingRoot.GetTable(ctx, tableName)
				if err != nil {
					return err
				}

				artifactIndex, err := table.GetArtifacts(ctx)
				if err != nil {
					return err
				}

				artifactMap := durable.ProllyMapFromArtifactIndex(artifactIndex)
				cvIterator, err := artifactMap.IterAllCVs(ctx)
				if err != nil {
					return err
				}

				countByDescription := make(map[string]int, 8)
				for {
					artifact, err := cvIterator.Next(ctx)
					if err != nil {
						break
					}

					var constraintViolationMeta prolly.ConstraintViolationMeta
					err = json.Unmarshal(artifact.Metadata, &constraintViolationMeta)
					if err != nil {
						return err
					}

					var description string
					switch artifact.ArtType {
					case prolly.ArtifactTypeForeignKeyViol:
						var foreignKeyMeta merge.FkCVMeta
						err = json.Unmarshal(constraintViolationMeta.VInfo, &foreignKeyMeta)
						if err != nil {
							return err
						}
						description = fmt.Sprintf("\n"+
							"Type: Foreign Key Constraint Violation\n"+
							"\tForeignKey: %s,\n"+
							"\tTable: %s,\n"+
							"\tReferencedTable: %s,\n"+
							"\tIndex: %s,\n"+
							"\tReferencedIndex: %s", foreignKeyMeta.ForeignKey, foreignKeyMeta.Table, foreignKeyMeta.ReferencedTable, foreignKeyMeta.Index, foreignKeyMeta.ReferencedIndex)

					case prolly.ArtifactTypeUniqueKeyViol:
						var uniqueKeyMeta merge.UniqCVMeta
						err = json.Unmarshal(constraintViolationMeta.VInfo, &uniqueKeyMeta)
						if err != nil {
							return err
						}
						description = fmt.Sprintf("\n"+
							"Type: Unique Key Constraint Violation,\n"+
							"\tName: %s,\n"+
							"\tColumns: %v", uniqueKeyMeta.Name, uniqueKeyMeta.Columns)

					case prolly.ArtifactTypeNullViol:
						var nullViolationMeta merge.NullViolationMeta
						err = json.Unmarshal(constraintViolationMeta.VInfo, &nullViolationMeta)
						if err != nil {
							return err
						}
						description = fmt.Sprintf("\n"+
							"Type: Null Constraint Violation,\n"+
							"\tColumns: %v", nullViolationMeta.Columns)

					case prolly.ArtifactTypeChkConsViol:
						var checkConstraintMeta merge.CheckCVMeta
						err = json.Unmarshal(constraintViolationMeta.VInfo, &checkConstraintMeta)
						if err != nil {
							return err
						}
						description = fmt.Sprintf("\n"+
							"Type: Check Constraint Violation,\n"+
							"\tName: %s,\n"+
							"\tExpression: %v", checkConstraintMeta.Name, checkConstraintMeta.Expression)
					}
					if err != nil {
						return err
					}
					countByDescription[description]++
				}

				sortedDescriptions := make([]string, 0, len(countByDescription))
				for descriptionText := range countByDescription {
					sortedDescriptions = append(sortedDescriptions, descriptionText)
				}
				sort.Strings(sortedDescriptions)
				if tableIndex > 0 {
					messageBuilder.WriteString(", ")
				}
				for _, description := range sortedDescriptions {
					messageBuilder.WriteString(description)
					if rowCount := countByDescription[description]; rowCount > 1 {
						messageBuilder.WriteString(fmt.Sprintf(" (%d row(s))", rowCount))
					}
				}
			}

			return tx.rollbackAndErr(ctx, fmt.Errorf("%s%s%s", ErrUnresolvedConstraintViolationsCommit, ConstraintViolationsListPrefix, messageBuilder.String()))
		}
	}

	return nil
}

// hasIntroducedSchemaConflicts returns true if |workingSet| has any schema-conflicted table
// that was not already present in |existing|'s merge state.
func hasIntroducedSchemaConflicts(existing, workingSet *doltdb.WorkingSet) bool {
	if workingSet == nil || workingSet.MergeState() == nil || !workingSet.MergeState().HasSchemaConflicts() {
		return false
	}

	if existing == nil || existing.MergeState() == nil || !existing.MergeState().HasSchemaConflicts() {
		return true
	}

	existingTables := existing.MergeState().TablesWithSchemaConflicts()
	existingSet := make(map[doltdb.TableName]struct{}, len(existingTables))
	for _, tbl := range existingTables {
		existingSet[tbl] = struct{}{}
	}

	for _, tbl := range workingSet.MergeState().TablesWithSchemaConflicts() {
		if _, ok := existingSet[tbl]; !ok {
			return true
		}
	}

	return false
}

// CreateSavepoint creates a new savepoint with the name and roots given. In
// PostgreSQL mode a repeated name shadows the older savepoint until release;
// the default MySQL mode replaces it.
func (tx *DoltTransaction) CreateSavepoint(name string, roots map[doltdb.QualifiedDbKey]doltdb.RootValue, dirtyBranches map[doltdb.QualifiedDbKey]bool) {
	if !tx.postgresSavepoints {
		if existing := tx.findSavepoint(name); existing >= 0 {
			tx.savepoints = append(tx.savepoints[:existing], tx.savepoints[existing+1:]...)
		}
	}
	tx.savepoints = append(tx.savepoints, savepoint{name: name, roots: roots, dirtyBranches: dirtyBranches})
}

// findSavepoint returns the index of the savepoint with the name given, or -1 if it doesn't exist
func (tx *DoltTransaction) findSavepoint(name string) int {
	for i := len(tx.savepoints) - 1; i >= 0; i-- {
		if (tx.postgresSavepoints && tx.savepoints[i].name == name) || (!tx.postgresSavepoints && strings.EqualFold(tx.savepoints[i].name, name)) {
			return i
		}
	}
	return -1
}

// RollbackToSavepoint returns the saved branch roots and dirty flags, or nil if no such savepoint can
// be found. All savepoints created after the one being rolled back to are no longer accessible.
func (tx *DoltTransaction) RollbackToSavepoint(name string) *savepoint {
	existing := tx.findSavepoint(name)
	if existing >= 0 {
		// Clear out any savepoints past this one
		tx.savepoints = tx.savepoints[:existing+1]
		return &tx.savepoints[existing]
	}
	return nil
}

// ClearSavepoint releases the named savepoint. In PostgreSQL mode it also
// releases all savepoints created after it.
func (tx *DoltTransaction) ClearSavepoint(name string) bool {
	existing := tx.findSavepoint(name)
	if existing >= 0 {
		if tx.postgresSavepoints {
			tx.savepoints = tx.savepoints[:existing]
		} else {
			tx.savepoints = append(tx.savepoints[:existing], tx.savepoints[existing+1:]...)
		}
		return true
	}
	return false
}

// WorkingSetMeta returns the metadata to use for a commit of this transaction.
func (tx *DoltTransaction) WorkingSetMeta(name, email string) *datas.WorkingSetMeta {
	return &datas.WorkingSetMeta{
		Name:        name,
		Email:       email,
		Timestamp:   uint64(time.Now().Unix()),
		Description: "sql transaction",
	}
}

func rootsEqual(left, right doltdb.RootValue) bool {
	if left == nil || right == nil {
		return false
	}

	lh, err := left.HashOf()
	if err != nil {
		return false
	}

	rh, err := right.HashOf()
	if err != nil {
		return false
	}

	return lh == rh
}

func workingAndStagedEqual(left, right *doltdb.WorkingSet) bool {
	return rootsEqual(left.WorkingRoot(), right.WorkingRoot()) && rootsEqual(left.StagedRoot(), right.StagedRoot())
}

// isSessionAutocommit returns true if @autocommit is enabled.
func isSessionAutocommit(ctx *sql.Context) (bool, error) {
	autoCommitSessionVar, err := ctx.GetSessionVariable(ctx, sql.AutoCommitSessionVar)
	if err != nil {
		return false, err
	}
	return sql.ConvertToBool(ctx, autoCommitSessionVar)
}
