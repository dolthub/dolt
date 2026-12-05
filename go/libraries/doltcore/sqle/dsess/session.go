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

package dsess

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/variables"
	"github.com/sirupsen/logrus"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/gcctx"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/expranalysis"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/globalstate"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
	"github.com/dolthub/dolt/go/libraries/utils/config"
	"github.com/dolthub/dolt/go/libraries/utils/dynassert"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

var ErrSessionNotPersistable = errors.New("session is not persistable")

// HeadBranchNotFoundError is the error for resolving a database whose branch this session is on no longer exists:
// the branch it checked out, or the database's default branch if it hasn't checked one out. The session stays on that
// branch until it checks out another one, rather than silently moving elsewhere.
type HeadBranchNotFoundError struct {
	DbName        string
	Branch        string
	DefaultBranch bool
}

func (e HeadBranchNotFoundError) Error() string {
	if e.DefaultBranch {
		return fmt.Sprintf("cannot resolve default branch head for database '%s': '%s'", e.DbName, e.Branch)
	}
	return fmt.Sprintf("branch '%s' checked out in this session no longer exists in database '%s'; "+
		"use dolt_checkout() to check out another branch", e.Branch, e.DbName)
}

// DoltSession is the sql.Session implementation used by dolt. It is accessible through a *sql.Context instance
type DoltSession struct {
	provider DoltDatabaseProvider

	DoltgresSessObj any // This is used by Doltgres to persist objects in the session. This is not used by Dolt.
	// DoltgresPrincipalProvider supplies the SQL actor for branch control without
	// changing the authenticated connection user used by MySQL and transport code.
	DoltgresPrincipalProvider func() string

	// If non-nil, this will be returned from ValidateSession.
	// Used by sqle/cluster to put a session into a terminal err state.
	validateErr error

	fs filesys.Filesys
	sql.Session
	statsProv   sql.StatsProvider
	globalsConf config.ReadWriteConfig

	mu                    *sync.Mutex
	branchController      *branch_control.Controller
	dbCache               *DatabaseCache
	dbStates              map[doltdb.DbKey]*DatabaseSessionState
	tempTables            map[string]map[string]sql.Table
	gcSafepointController *gcctx.GCSafepointController

	// noTxBranches holds the branch states loaded while the session's transaction isn't a DoltTransaction: between
	// transactions, after one ends partway through a statement, and when transactions are disabled. A DoltTransaction
	// holds its own. Reset when a DoltTransaction becomes the session's transaction.
	noTxBranches *branchStates

	writeSessProv WriteSessFunc

	email                 string
	username              string
	notices               []any // This is used by Doltgres to store notices. This is not used by Dolt.
	branchActivityTracker *doltdb.BranchActivityTracker
}

// GetSessionVariable consults DoltgreSQL's scoped PostgreSQL settings when
// that integrator has installed a value. MySQL sessions retain GMS behavior.
func (s *DoltSession) GetSessionVariable(ctx *sql.Context, name string) (interface{}, error) {
	if reader, ok := s.DoltgresSessObj.(interface{ DoltgresSettingValue(string) (any, bool) }); ok {
		if value, found := reader.DoltgresSettingValue(name); found {
			return value, nil
		}
	}
	return s.Session.GetSessionVariable(ctx, name)
}

// DoltgresSessionLifecycle is implemented by Doltgres session state that needs
// notification when a transaction ends or its session caches must be cleared.
// Keeping this interface here avoids coupling Dolt to Doltgres packages.
type DoltgresSessionLifecycle interface {
	DoltgresTransactionEnd()
	DoltgresSessionCacheClear()
}

// DoltgresTransactionLifecycle is an optional semantic transaction hook. The
// legacy end hook above still handles resource cleanup after either outcome.
type DoltgresTransactionLifecycle interface {
	DoltgresTransactionStarted()
	DoltgresTransactionCommitted()
	DoltgresTransactionRolledBack()
	DoltgresSavepointCreated(name string)
	DoltgresSavepointRolledBack(name string)
	DoltgresSavepointReleased(name string)
}

func (d *DoltSession) notifyDoltgresTransactionStarted() {
	if lifecycle, ok := d.DoltgresSessObj.(DoltgresTransactionLifecycle); ok {
		lifecycle.DoltgresTransactionStarted()
	}
}

func (d *DoltSession) notifyDoltgresTransactionCommitted() {
	if lifecycle, ok := d.DoltgresSessObj.(DoltgresTransactionLifecycle); ok {
		lifecycle.DoltgresTransactionCommitted()
	}
	d.NotifyTransactionEnd()
}

func (d *DoltSession) notifyDoltgresTransactionRolledBack() {
	if lifecycle, ok := d.DoltgresSessObj.(DoltgresTransactionLifecycle); ok {
		lifecycle.DoltgresTransactionRolledBack()
	}
	d.NotifyTransactionEnd()
}

// NotifyTransactionEnd notifies Doltgres-owned session state that the active
// transaction has ended. It is safe to call more than once for the same
// transaction.
func (d *DoltSession) NotifyTransactionEnd() {
	if lifecycle, ok := d.DoltgresSessObj.(DoltgresSessionLifecycle); ok {
		lifecycle.DoltgresTransactionEnd()
	}
}

// ClearDoltgresSessionCache clears Doltgres's transaction-independent session
// caches without discarding transaction lifecycle state.
func (d *DoltSession) ClearDoltgresSessionCache() {
	if lifecycle, ok := d.DoltgresSessObj.(DoltgresSessionLifecycle); ok {
		lifecycle.DoltgresSessionCacheClear()
	} else {
		d.DoltgresSessObj = nil
	}
}

var _ sql.Session = (*DoltSession)(nil)
var _ sql.PersistableSession = (*DoltSession)(nil)
var _ sql.TransactionSession = (*DoltSession)(nil)
var _ expranalysis.SessionDbProvider = (*DoltSession)(nil)
var _ branch_control.ContextConvertible = (*DoltSession)(nil)

// DefaultSession creates a standalone DoltSession with fresh GMS definitions.
// It cannot attach to an existing engine.
//
// Deprecated: its bundle has no Dolt system variables, which Dolt code
// requires. Use DefaultSessionWithVariables.
func DefaultSession(pro DoltDatabaseProvider, sessFunc WriteSessFunc) *DoltSession {
	return DefaultSessionWithVariables(pro, sessFunc, variables.NewEngineVariables())
}

// DefaultSessionWithVariables creates a default session bound to an engine.
func DefaultSessionWithVariables(pro DoltDatabaseProvider, sessFunc WriteSessFunc, vars *sql.EngineVariables) *DoltSession {
	return &DoltSession{
		Session:          sql.NewBaseSessionWithVariables(vars),
		username:         "",
		email:            "",
		dbStates:         make(map[doltdb.DbKey]*DatabaseSessionState),
		noTxBranches:     newBranchStates(),
		dbCache:          newDatabaseCache(),
		provider:         pro,
		tempTables:       make(map[string]map[string]sql.Table),
		globalsConf:      config.NewMapConfig(make(map[string]string)),
		branchController: branch_control.CreateDefaultController(context.TODO()), // Default sessions are fine with the default controller
		mu:               &sync.Mutex{},
		fs:               pro.FileSystem(),
		writeSessProv:    sessFunc,
	}
}

// NewDetachedSession returns a DoltSession with fresh GMS definitions. It
// cannot attach to an existing engine.
//
// Deprecated: its bundle has no Dolt system variables, which Dolt code
// requires. Use NewDetachedSessionWithVariables.
func NewDetachedSession(
	pro DoltDatabaseProvider,
	conf config.ReadWriteConfig,
	branchController *branch_control.Controller,
	statsProvider sql.StatsProvider,
	writeSessProv WriteSessFunc,
	gcSafepointController *gcctx.GCSafepointController,
	branchActivityTracker *doltdb.BranchActivityTracker,
) (*DoltSession, error) {
	return NewDetachedSessionWithVariables(pro, conf, branchController, statsProvider, writeSessProv, gcSafepointController, branchActivityTracker, variables.NewEngineVariables())
}

// NewDetachedSessionWithVariables constructs a detached session against the
// supplied engine bundle before Dolt session initialization runs.
func NewDetachedSessionWithVariables(
	pro DoltDatabaseProvider,
	conf config.ReadWriteConfig,
	branchController *branch_control.Controller,
	statsProvider sql.StatsProvider,
	writeSessProv WriteSessFunc,
	gcSafepointController *gcctx.GCSafepointController,
	branchActivityTracker *doltdb.BranchActivityTracker,
	vars *sql.EngineVariables,
) (*DoltSession, error) {
	return NewDoltSession(
		sql.NewBaseSessionWithVariables(vars),
		pro,
		conf,
		branchController,
		statsProvider,
		writeSessProv,
		gcSafepointController,
		branchActivityTracker,
	)
}

// NewDoltSession creates a DoltSession object from a standard sql.Session and 0 or more Database objects.
// sqlSess may be any *sql.BaseSession; callers with no per-connection session should use NewDetachedSessionWithVariables.
func NewDoltSession(
	sqlSess *sql.BaseSession,
	pro DoltDatabaseProvider,
	conf config.ReadWriteConfig,
	branchController *branch_control.Controller,
	statsProvider sql.StatsProvider,
	writeSessProv WriteSessFunc,
	gcSafepointController *gcctx.GCSafepointController,
	branchActivityTracker *doltdb.BranchActivityTracker,
) (*DoltSession, error) {
	if sqlSess == nil || sqlSess.EngineVariables() == nil {
		return nil, errors.New("Dolt session requires an engine variable bundle")
	}
	username := conf.GetStringOrDefault(config.UserNameKey, "")
	email := conf.GetStringOrDefault(config.UserEmailKey, "")
	globals := config.NewPrefixConfig(conf, env.SqlServerGlobalsPrefix)

	sess := &DoltSession{
		Session:               sqlSess,
		username:              username,
		email:                 email,
		dbStates:              make(map[doltdb.DbKey]*DatabaseSessionState),
		noTxBranches:          newBranchStates(),
		dbCache:               newDatabaseCache(),
		provider:              pro,
		tempTables:            make(map[string]map[string]sql.Table),
		globalsConf:           globals,
		branchController:      branchController,
		statsProv:             statsProvider,
		mu:                    &sync.Mutex{},
		fs:                    pro.FileSystem(),
		writeSessProv:         writeSessProv,
		gcSafepointController: gcSafepointController,
		branchActivityTracker: branchActivityTracker,
	}

	return sess, nil
}

// Provider returns the RevisionDatabaseProvider for this session.
func (d *DoltSession) Provider() DoltDatabaseProvider {
	return d.provider
}

// BranchOps returns the BranchOps through which this session creates and deletes branches.
func (d *DoltSession) BranchOps() *BranchOps {
	return d.provider.BranchOps()
}

// GenericProvider returns the sql.MutableDatabaseProvider for this session. This allows access to the provider without
// incurring import cycles in some cases.
func (d *DoltSession) GenericProvider() sql.MutableDatabaseProvider {
	return d.provider
}

// StatsProvider returns the sql.StatsProvider for this session.
func (d *DoltSession) StatsProvider() sql.StatsProvider {
	return d.statsProv
}

// DSessFromSess retrieves a dolt session from a standard sql.Session
func DSessFromSess(sess sql.Session) *DoltSession {
	return sess.(*DoltSession)
}

func GetTableResolver(ctx *sql.Context, dbName string) (doltdb.TableResolver, error) {
	dSess := DSessFromSess(ctx.Session)
	if dbName == "" {
		// If no database is selected, there's no situation where we need to resolve nonlocal tables.
		return doltdb.SimpleTableResolver{}, nil
	}
	sqlDB, ok, err := dSess.Provider().SessionDatabase(ctx, dbName)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("could not load session database")
	}
	return sqlDB.GetTableResolver(), nil
}

// lookupDbState is the private version of LookupDbState, returning a struct that has more information available than
// the interface returned by the public method. Only this session's own goroutine may call it: a miss loads the database
// into this session's current transaction, and the returned branch state is unsynchronized. Other sessions use
// ActiveHead.
func (d *DoltSession) lookupDbState(ctx *sql.Context, dbName string) (*branchState, bool, error) {
	name := doltdb.ParseQualifiedDbName(dbName)
	d.mu.Lock()
	dbState, dbStateFound := d.dbStates[name.DbKey()]
	var branchState *branchState
	var ok bool
	var checkedOut, baseName string
	if dbStateFound {
		// If we got an unqualified name, use the current working set head
		if !name.IsQualified() {
			checkedOut, baseName = dbState.checkedOutRevSpec, dbState.dbName
			name = name.WithRevision(checkedOut)
		}
		branchState, ok = d.currentBranches().get(name)
	}
	d.mu.Unlock()

	if ok {
		if dbState.Err != nil {
			return nil, false, dbState.Err
		}
		return branchState, true, nil
	}

	database, ok, err := d.provider.SessionDatabase(ctx, name.Key().String())
	if err == nil && ok {
		// Add the initial state to the session for future reuse
		branchState, err = d.addDB(ctx, database)
	}
	if err != nil && checkedOut != "" && (sql.ErrDatabaseNotFound.Is(err) || errors.Is(err, doltdb.ErrBranchNotFound)) {
		return nil, false, HeadBranchNotFoundError{DbName: baseName, Branch: checkedOut}
	}
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	return branchState, true, nil
}

// MaterializePending materializes any edits pending in the write session of the database named into its working set.
// Reads through SessionState.WorkingSet and WorkingRoot do this themselves.
func (d *DoltSession) MaterializePending(ctx *sql.Context, dbName string) error {
	bs, ok, err := d.lookupDbState(ctx, dbName)
	if err != nil || !ok {
		return err
	}
	return bs.materializePending(ctx)
}

// materializeAllPending materializes the pending edits of every branch state in this session.
func (d *DoltSession) materializeAllPending(ctx *sql.Context) error {
	d.mu.Lock()
	states := d.currentBranches().all()
	d.mu.Unlock()

	for _, bs := range states {
		if err := bs.materializePending(ctx); err != nil {
			return err
		}
	}
	return nil
}

// LookupDbState returns the session state for the database named. Unqualified database names, e.g. `mydb` get resolved
// to the currently checked out HEAD, which could be a branch, a commit, a tag, etc. Revision-qualified database names,
// e.g. `mydb/branch1` get resolved to the session state for the revision named.
// A note on unqualified database names: unqualified names will resolve to a) the head last checked out with
// `dolt_checkout`, or b) the database's default branch, if this session hasn't called `dolt_checkout` yet.
// Also returns a bool indicating whether the database was found, and an error if one occurred.
func (d *DoltSession) LookupDbState(ctx *sql.Context, dbName string) (SessionState, bool, error) {
	s, ok, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	return s, true, nil
}

// droppedSinceSnapshot returns true if |err| is from reading |ddb| after a concurrent DROP DATABASE closed it. The
// provider stops listing a database before closing it, so a transaction's snapshot of the provider's databases can
// contain one which is closed. That shouldn't fail statements which don't use it.
func (d *DoltSession) droppedSinceSnapshot(ddb *doltdb.DoltDB, err error) bool {
	if !errors.Is(err, chunks.ErrStoreClosed) {
		return false
	}
	for _, db := range d.provider.DoltDatabases() {
		if db.DbData().Ddb == ddb {
			return false
		}
	}
	return true
}

// RemoveDbState invalidates any cached db state in this session, for example, if a database is dropped.
func (d *DoltSession) RemoveDbState(ctx *sql.Context, dbName string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	name := doltdb.ParseQualifiedDbName(dbName)
	delete(d.dbStates, name.DbKey())
	heads := d.currentBranches().removeDb(name)
	// also clear out any db-level caches for this db
	d.dbCache.Clear()

	// The database is gone either way, so its state is dropped even if this fails. Another session's writers belong
	// to its own goroutine and can't be inspected from here.
	if ctx != nil && ctx.Session == d {
		for _, bs := range heads {
			if err := bs.checkNoOpenWriters(); err != nil {
				return err
			}
		}
	}
	return nil
}

// RemoveBranchState removes the session state for a branch, for example, if a branch is deleted, discarding any
// uncommitted changes the session made to it. If the session has the branch checked out, it checks out the default
// head instead.
func (d *DoltSession) RemoveBranchState(ctx *sql.Context, dbName string, branchName string) error {
	baseName, _ := doltdb.SplitRevisionDbName(dbName)

	checkedOutState, ok, err := d.lookupDbState(ctx, baseName)
	if err != nil {
		return err
	}
	if !ok {
		return sql.ErrDatabaseNotFound.New(baseName)
	}

	d.mu.Lock()
	bs, hadState := d.currentBranches().remove(doltdb.NewQualifiedDbName(baseName, branchName))
	d.mu.Unlock()
	// The branch is gone either way, so its state is dropped even if this fails.
	var writersErr error
	if hadState {
		writersErr = bs.checkNoOpenWriters()
	}

	if strings.EqualFold(checkedOutState.dbState.checkedOutRevSpec, branchName) {
		db, ok := d.provider.BaseDatabase(ctx, baseName)
		if !ok {
			return sql.ErrDatabaseNotFound.New(baseName)
		}

		defaultHead, err := DefaultHead(ctx, baseName, db)
		if err != nil {
			return err
		}

		d.mu.Lock()
		checkedOutState.dbState.checkedOutRevSpec = defaultHead
		d.mu.Unlock()
	}

	// also clear out any db-level caches for this db
	d.dbCache.Clear()
	return writersErr
}

// RenameBranchState replaces all references to a renamed branch with its new name
func (d *DoltSession) RenameBranchState(ctx *sql.Context, dbName string, oldBranchName, newBranchName string) error {
	baseName, _ := doltdb.SplitRevisionDbName(dbName)

	_, ok, err := d.lookupDbState(ctx, baseName)
	if err != nil {
		return err
	}
	if !ok {
		return sql.ErrDatabaseNotFound.New(baseName)
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	branch, ok := d.currentBranches().remove(doltdb.NewQualifiedDbName(baseName, oldBranchName))
	if !ok {
		// nothing to rename
		return nil
	}
	branch.head = strings.ToLower(newBranchName)
	d.currentBranches().put(branch)

	// also clear out any db-level caches for this db
	d.dbCache.Clear()

	// The branch is renamed either way. Its write session still resolves its branch state by the old name.
	return branch.checkNoOpenWriters()
}

// SetValidateErr sets an error on this session to be returned from every call
// to ValidateSession. This is effectively a way to disable a session.
//
// Used by sql/cluster logic to make sessions on a server which has
// transitioned roles terminally error.
func (d *DoltSession) SetValidateErr(err error) {
	d.validateErr = err
}

// ValidateSession validates a working set if there are a valid sessionState with non-nil working set.
// If there is no sessionState or its current working set not defined, then no need for validation,
// so no error is returned.
func (d *DoltSession) ValidateSession(ctx *sql.Context) error {
	return d.validateErr
}

// Notices returns the set of notices currently queued in this session. Notices are specific to Doltgres sessions
// and are not used by Dolt sessions.
func (d *DoltSession) Notices() []any {
	return d.notices
}

// Notice adds a notice to the queue of the current notices in this session that have not been sent to the client yet.
// Notices are specific to Doltgres sessions and are not used by Dolt sessions.
func (d *DoltSession) Notice(notice any) {
	d.notices = append(d.notices, notice)
}

// ClearNotices clears the queued notices in this session. Notices are specific to Doltgres sessions and are not
// used by Dolt sessions.
func (d *DoltSession) ClearNotices() {
	d.notices = nil
}

// StartTransaction refreshes the state of this session and starts a new transaction.
func (d *DoltSession) StartTransaction(ctx *sql.Context, tCharacteristic sql.TransactionCharacteristic) (sql.Transaction, error) {
	// The new transaction replaces the current branch states, so it can't start while any has open table writers.
	if err := d.checkNoOpenWriters(); err != nil {
		return nil, err
	}

	// Take a snapshot of the current noms root for every database under management
	doltDatabases := d.provider.DoltDatabases()
	txDbs := make([]SqlDatabase, 0, len(doltDatabases))
	for _, db := range doltDatabases {
		// TODO: this nil check is only necessary to support UserSpaceDatabase and clusterDatabase, come up with a better set of
		//  interfaces to capture these capabilities
		ddb := db.DbData().Ddb
		if ddb != nil {
			rrd, ok := db.(RemoteReadReplicaDatabase)
			if ok && rrd.ValidReplicaState(ctx) {
				err := rrd.PullFromRemote(ctx)
				if d.droppedSinceSnapshot(ddb, err) {
					continue
				}
				if err != nil && !IgnoreReplicationErrorsWithRegistry(ctx.SystemVariables()) {
					return nil, fmt.Errorf("replication error: %w", err)
				} else if err != nil {
					WarnReplicationError(ctx, err)
				}
			}

			// TODO: this check is relatively expensive, we should cache this value when it changes instead of looking it
			//  up on each transaction start
			if _, v, ok := ctx.SystemVariables().GetGlobal(ReadReplicaRemote); ok && v != "" {
				err := ddb.Rebase(ctx)
				if d.droppedSinceSnapshot(ddb, err) {
					continue
				}
				if err != nil && !IgnoreReplicationErrorsWithRegistry(ctx.SystemVariables()) {
					return nil, err
				} else if err != nil {
					WarnReplicationError(ctx, err)
				}
			}

			txDbs = append(txDbs, db)
		}
	}

	tx, err := newDoltTransaction(ctx, txDbs, tCharacteristic, d.droppedSinceSnapshot)
	if err != nil {
		return nil, err
	}
	_, tx.postgresSavepoints = d.DoltgresSessObj.(DoltgresTransactionLifecycle)

	// The engine sets the transaction after this call as well, but since we begin accessing data below, we need to set
	// this now to avoid seeding the session state with stale data in some cases. The duplication is harmless since the
	// code below cannot error. Setting it drops any branch states loaded by the replication updates in the block above.
	ctx.SetTransaction(tx)
	tx.tempTableRoots, err = d.snapshotTemporaryTableRoots(ctx)
	if err != nil {
		ctx.SetTransaction(nil)
		return nil, err
	}
	d.notifyDoltgresTransactionStarted()

	// Set session vars for every DB in this session using their current branch head
	for _, db := range doltDatabases {
		// faulty settings can make it impossible to load particular DB branch states, so we ignore any errors in this
		// loop and just decline to set the session vars. Throwing an error on transaction start in these cases makes it
		// impossible for the user to correct any problems.
		bs, ok, err := d.lookupDbState(ctx, db.Name())
		if err != nil || !ok {
			continue
		}

		_ = d.setDbSessionVars(ctx, bs, false)
	}

	// Starting any transaction counts as a read of the given branch. We'll record in the branch activity.
	cdb := ctx.Session.GetCurrentDatabase()
	db, rev := doltdb.SplitRevisionDbName(cdb)
	if rev != "" {
		doltdb.BranchActivityReadEvent(ctx, db, rev)
	} else {
		rev, ok, err := d.CurrentHead(ctx, cdb)
		if err == nil && ok {
			doltdb.BranchActivityReadEvent(ctx, db, rev)
		}
		// Ignore errors here, we just won't log the read activity
	}

	return tx, nil
}

// currentBranches returns the branch states that lookups resolve to: the session's DoltTransaction's, or
// noTxBranches if its transaction isn't one. Callers hold d.mu.
func (d *DoltSession) currentBranches() *branchStates {
	if tx, ok := d.GetTransaction().(*DoltTransaction); ok {
		return tx.branches
	}
	return d.noTxBranches
}

// checkNoOpenWriters returns an error if any current branch state has open table writers.
func (d *DoltSession) checkNoOpenWriters() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.currentBranches().checkNoOpenWriters()
}

// SetTransaction implements sql.Session. A DoltTransaction's branch states are dropped when it stops being the
// session's transaction, and the session's own are dropped when a DoltTransaction starts being it. Neither may have
// open table writers then. The change happens either way, so a violation can only panic under dynamic asserts.
func (d *DoltSession) SetTransaction(tx sql.Transaction) {
	d.mu.Lock()
	defer d.mu.Unlock()
	prevTx, prevOk := d.Session.GetTransaction().(*DoltTransaction)
	nextTx, nextOk := tx.(*DoltTransaction)
	if prevOk && prevTx != nextTx {
		_ = prevTx.branches.checkNoOpenWriters()
	}
	if nextOk && nextTx != prevTx {
		_ = d.noTxBranches.checkNoOpenWriters()
		d.noTxBranches = newBranchStates()
	}
	d.Session.SetTransaction(tx)
}

// CommitTransaction commits the in-progress transaction. Depending on session settings, this may write only a new
// working sets, or may additionally create a new dolt commit for the current HEAD.
func (d *DoltSession) CommitTransaction(ctx *sql.Context, tx sql.Transaction) error {
	// A statement that runs as part of another, as in a trigger, can't end that statement's transaction. Procedures
	// that would are rejected before they run; this catches any that aren't.
	if ctx.IsSubStatement() {
		return sql.ErrCommitNotAllowedInSubStatement.New()
	}
	if err := d.materializeAllPending(ctx); err != nil {
		return err
	}
	dirties := d.dirtyWorkingSets()

	if len(dirties) == 0 {
		// Even without a batch to publish, a successful COMMIT ends the transaction.
		// The engine clears transaction state only on COMMIT statements, but other kinds of statements that implicitly
		// deal with transactions (e.g. merge) need this state clear here, so that they get a new transaction
		// on the next statement.
		d.notifyDoltgresTransactionCommitted()
		ctx.SetTransaction(nil)
		return nil
	}

	performDoltCommitVar, err := d.Session.GetSessionVariable(ctx, DoltCommitOnTransactionCommit)
	if err != nil {
		return err
	}

	peformDoltCommitInt, ok := performDoltCommitVar.(int8)
	if !ok {
		return fmt.Errorf("Unexpected type for var %s: %T", DoltCommitOnTransactionCommit, performDoltCommitVar)
	}

	if peformDoltCommitInt == 1 {
		return d.doltCommit(ctx, tx, dirties)
	}

	_, err = d.commitBranchStates(ctx, dirties, tx, nil)
	return err
}

// doltCommit performs a dolt commit for the current transaction.
// If @@dolt_multi_branch_commit is enabled, all dirty working sets are committed with corresponding dolt commits on
// their respective branch HEADS. Otherwise, at most one branch may be dirty, regardless of the selected database
// or checked out branch.
func (d *DoltSession) doltCommit(ctx *sql.Context, tx sql.Transaction, dirties []*branchState) error {
	multiBranchCommit, err := GetBooleanSystemVar(ctx, DoltMultiBranchCommit)
	if err != nil {
		return err
	}

	if len(dirties) > 1 && !multiBranchCommit {
		return ErrDirtyWorkingSets
	}

	message := "Transaction commit"
	doltCommitMessageVar, err := d.Session.GetSessionVariable(ctx, DoltCommitOnTransactionCommitMessage)
	if err != nil {
		return err
	}

	doltCommitMessageString, ok := doltCommitMessageVar.(string)
	if !ok && doltCommitMessageVar != nil {
		return fmt.Errorf("Unexpected type for var %s: %T", DoltCommitOnTransactionCommitMessage, doltCommitMessageVar)
	}

	trimmedString := strings.TrimSpace(doltCommitMessageString)
	if strings.TrimSpace(doltCommitMessageString) != "" {
		message = trimmedString
	}

	dbName := ctx.GetCurrentDatabase()
	if dbName == "" {
		return fmt.Errorf("cannot dolt_commit with no database selected")
	}

	commitStagedProps, _, err := NewCommitStagedProps(ctx, message)
	if err != nil {
		return err
	}

	return d.doltCommitBranchStates(ctx, tx, dirties, commitStagedProps)
}

// doltCommitBranchStates performs a dolt commit for the given branch states. A new commit is created for each head
// in addition to working sets being persisted.
func (d *DoltSession) doltCommitBranchStates(
	ctx *sql.Context,
	tx sql.Transaction,
	branches []*branchState,
	commitStagedProps actions.CommitStagedProps,
) error {
	var baseName string
	pending := make([]*doltdb.PendingCommit, len(branches))

	for i, branch := range branches {
		if i > 0 && !strings.EqualFold(baseName, branch.dbState.dbName) {
			return ErrMultipleDatabases
		}

		baseName = branch.dbState.dbName
		name := branch.RevisionDbName()
		if err := d.validateDoltCommit(name, branch); err != nil {
			return err
		}

		if err := branch_control.CheckAccessForBranch(ctx, branch.dbState.dbName, branch.head, branch_control.Permissions_Merge); err != nil {
			return err
		}
		var err error
		pending[i], err = d.PendingCommitAllStaged(ctx, name, branch, commitStagedProps)
		if err != nil {
			return err
		}
	}

	_, err := d.commitBranchStates(ctx, branches, tx, pending)
	return err
}

// commitBranchStates atomically updates working sets and HEADs for the branch states provided.
// A nil pending slice requests working-set-only updates. Otherwise, the |pending| slice must be the same length as
// |states|. Each index in |pending| contains a pending commit corresponding to the branch state at the same index in
// |states|, or nil if that branch state is a working-set only update.
func (d *DoltSession) commitBranchStates(
	ctx *sql.Context,
	states []*branchState,
	tx sql.Transaction,
	pending []*doltdb.PendingCommit,
) ([]*doltdb.Commit, error) {
	if ctx.IsSubStatement() {
		return nil, sql.ErrCommitNotAllowedInSubStatement.New()
	}
	dtx, ok := tx.(*DoltTransaction)
	if !ok {
		return nil, fmt.Errorf("expected a DoltTransaction")
	}

	if len(states) != len(pending) && pending != nil {
		return nil, fmt.Errorf("pending commits must be the same length as states")
	}

	changes := make([]workingSetAndHead, len(states))
	for i, state := range states {
		ws, err := state.WorkingSet(ctx)
		if err != nil {
			return nil, err
		}
		var commit *doltdb.PendingCommit
		if pending != nil {
			commit = pending[i]
		}
		if commit != nil {
			ws = ws.WithWorkingRoot(commit.Roots.Working).WithStagedRoot(commit.Roots.Staged)
		}
		changes[i] = workingSetAndHead{
			dbName:     state.RevisionDbName(),
			workingSet: ws,
			commit:     commit,
		}
	}

	_, commits, err := dtx.commitHeads(ctx, changes)
	if err != nil {
		return nil, err
	}

	// The engine clears transactions for COMMIT, but other callers (including stored procedures) must clear them
	// themselves so the next statement starts a new transaction. This drops |states|, so lookups until then load
	// from the database, which now has these commits.
	ctx.SetTransaction(nil)
	d.notifyDoltgresTransactionCommitted()
	return commits, nil
}

func (d *DoltSession) validateDoltCommit(currDb string, dirtyBranchState *branchState) error {
	if currDb == "" {
		return fmt.Errorf("cannot dolt_commit with no database selected")
	}
	currDbBaseName, rev := doltdb.SplitRevisionDbName(currDb)
	dirtyDbBaseName := dirtyBranchState.dbState.dbName

	if !strings.EqualFold(currDbBaseName, dirtyDbBaseName) {
		return fmt.Errorf("no changes to dolt_commit on database %s", currDbBaseName)
	}

	d.mu.Lock()
	dbState, ok := d.dbStates[doltdb.NewDbKey(currDbBaseName)]
	d.mu.Unlock()

	if !ok {
		return fmt.Errorf("no database state found for %s", currDbBaseName)
	}

	if rev == "" {
		rev = dbState.checkedOutRevSpec
	}

	if !strings.EqualFold(rev, dirtyBranchState.head) {
		return fmt.Errorf("no changes to dolt_commit on branch %s", rev)
	}

	return nil
}

var ErrDirtyWorkingSets = errors.New("Cannot commit changes on more than one branch / database")

var ErrMultipleDatabases = errors.New("Cannot atomically commit changes to more than one database")

// dirtyWorkingSets returns all dirty working sets for this session
func (d *DoltSession) dirtyWorkingSets() []*branchState {
	d.mu.Lock()
	defer d.mu.Unlock()
	var dirtyStates []*branchState
	for _, branchState := range d.currentBranches().all() {
		if branchState.isDirty() {
			dirtyStates = append(dirtyStates, branchState)
		}
	}

	sort.Slice(dirtyStates, func(i, j int) bool {
		return dirtyStates[i].RevisionDbName() < dirtyStates[j].RevisionDbName()
	})
	return dirtyStates
}

// DirtyDatabases returns the names of databases who have outstanding changes in this session and need to be committed
// in a SQL transaction before they are visible to other sessions.
func (d *DoltSession) DirtyDatabases() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	var dbNames []string
	for _, dbState := range d.dbStates {
		for _, branchState := range d.currentBranches().forDb(doltdb.NewQualifiedDbName(dbState.dbName, "")) {
			if branchState.isDirty() {
				dbNames = append(dbNames, dbState.dbName)
				break
			}
		}
	}
	return dbNames
}

// DirtyBranch identifies one branch of one database with uncommitted changes.
type DirtyBranch struct {
	DbName string // base name, never revision-qualified
	Branch string
}

// DirtyBranches returns every (database, branch) pair with uncommitted changes.
// Unlike DirtyDatabases it distinguishes branches within a database.
func (d *DoltSession) DirtyBranches() []DirtyBranch {
	d.mu.Lock()
	defer d.mu.Unlock()
	var dirty []DirtyBranch
	for _, branchState := range d.currentBranches().all() {
		if branchState.isDirty() {
			dirty = append(dirty, DirtyBranch{DbName: branchState.dbState.dbName, Branch: branchState.head})
		}
	}
	return dirty
}

// IsBranchDirty reports whether |branch| of |dbName| has uncommitted changes.
// |dbName| must be a base name, not revision-qualified.
func (d *DoltSession) IsBranchDirty(dbName, branch string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	branchState, ok := d.currentBranches().get(doltdb.NewQualifiedDbName(dbName, branch))
	return ok && branchState.isDirty()
}

// IsWritingDatabase reports whether the current transaction has uncommitted changes to, or has a table writer open on,
// any branch of |dbName|. An open table writer belongs to a statement that is still running. |dbName| must be a base
// name, not revision-qualified.
func (d *DoltSession) IsWritingDatabase(dbName string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, branchState := range d.currentBranches().forDb(doltdb.ParseQualifiedDbName(dbName)) {
		if branchState.isDirty() || (branchState.writeSession != nil && branchState.writeSession.HasOpenTableWriters()) {
			return true
		}
	}
	return false
}

// CommitWorkingSet commits the named working set without creating a new dolt commit.
// Only the named working set may have pending changes, or ErrDirtyWorkingSets is returned.
//
// This is a specialized method for use mainly by stored procedures and internal state management. Clients should
// typically use CommitTransaction, which performs additional checks, instead of this method. CommitTransaction also
// automatically handles pending changes on multiple heads correctly.
func (d *DoltSession) CommitWorkingSet(ctx *sql.Context, dbName string, tx sql.Transaction) error {
	state, ok, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return err
	}
	if !ok {
		return sql.ErrDatabaseNotFound.New(dbName)
	}
	if err = state.materializePending(ctx); err != nil {
		return err
	}

	for _, dirty := range d.dirtyWorkingSets() {
		if dirty != state {
			return ErrDirtyWorkingSets
		}
	}

	_, err = d.commitBranchStates(ctx, []*branchState{state}, tx, nil)
	return err
}

// DoltCommit commits the currently checked out working set, creating a new dolt commit with the properties given.
// Clients should typically use CommitTransaction, which performs additional checks, instead of this method.
// If there are multiple dirty working sets, this method returns ErrDirtyWorkingSets.
// Use DoltCommitMulti to commit multiple across multiple branches in one transaction.
func (d *DoltSession) DoltCommit(
	ctx *sql.Context,
	dbName string,
	tx sql.Transaction,
	commit *doltdb.PendingCommit,
) (*doltdb.Commit, error) {
	if len(d.dirtyWorkingSets()) > 1 {
		return nil, ErrDirtyWorkingSets
	}

	commits, err := d.DoltCommitMulti(ctx, tx, []string{dbName}, []*doltdb.PendingCommit{commit})
	if err != nil {
		return nil, err
	}

	return commits[0], nil
}

// DoltCommitMulti commits a new commit for the databases named, using the pending commits provided.
// |dbNames| name the revision database names to commit (e.g. `mydb@branch1`)
// |pending| contains the pending commit for each branch named, in the same order. A nil entry commits no dolt commit
// for that branch, only a working set update.
// This method does not enforce that all the branches named are dirty, or that no other dirty working sets exist.
// Callers must choose the semantics of which branches they wish to commit, which of them will have corresponding
// HEAD updates, and enforce their own business logic checks.
func (d *DoltSession) DoltCommitMulti(
	ctx *sql.Context,
	tx sql.Transaction,
	dbNames []string,
	pending []*doltdb.PendingCommit,
) ([]*doltdb.Commit, error) {
	if len(dbNames) != len(pending) {
		return nil, fmt.Errorf("expected one pending commit per branch")
	}

	states := make([]*branchState, len(dbNames))
	for i, dbName := range dbNames {
		state, ok, err := d.lookupDbState(ctx, dbName)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, sql.ErrDatabaseNotFound.New(dbName)
		}
		if err = state.materializePending(ctx); err != nil {
			return nil, err
		}
		states[i] = state
	}

	return d.commitBranchStates(ctx, states, tx, pending)
}

// PendingCommitAllStaged returns a pending commit with all tables staged. Returns nil if there are no changes to stage.
func (d *DoltSession) PendingCommitAllStaged(ctx *sql.Context, dbName string, branchState *branchState, props actions.CommitStagedProps) (*doltdb.PendingCommit, error) {
	roots, err := branchState.roots(ctx)
	if err != nil {
		return nil, err
	}

	roots, err = actions.StageAllTables(ctx, roots, true)
	if err != nil {
		return nil, err
	}

	return d.newPendingCommit(ctx, dbName, branchState, roots, props)
}

// NewPendingCommit returns a new |doltdb.PendingCommit| for the database named, using the roots given, adding any
// merge parent from an in progress merge as appropriate. The session working set is not updated with these new roots,
// but they are set in the returned |doltdb.PendingCommit|. If there are no changes staged, this method returns nil.
func (d *DoltSession) NewPendingCommit(
	ctx *sql.Context,
	dbName string,
	roots doltdb.Roots,
	props actions.CommitStagedProps,
) (*doltdb.PendingCommit, error) {
	branchState, ok, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("session state for database %s not found", dbName)
	}

	return d.newPendingCommit(ctx, dbName, branchState, roots, props)
}

// newPendingCommit returns a new |doltdb.PendingCommit| for the database and head named by |branchState|
// See NewPendingCommit
func (d *DoltSession) newPendingCommit(ctx *sql.Context, dbName string, branchState *branchState, roots doltdb.Roots, props actions.CommitStagedProps) (*doltdb.PendingCommit, error) {
	headCommit := branchState.headCommit

	ws, err := branchState.WorkingSet(ctx)
	if err != nil {
		return nil, err
	}
	if ws == nil {
		return nil, doltdb.ErrOperationNotSupportedInDetachedHead
	}

	var mergeParentCommits []*doltdb.Commit
	if ws.MergeCommitParents() {
		mergeParentCommits = []*doltdb.Commit{ws.MergeState().Commit()}
	} else if props.Amend {
		numParentsHeadForAmend := headCommit.NumParents()

		for i := 0; i < numParentsHeadForAmend; i++ {
			optCmt, err := headCommit.GetParent(ctx, i)
			if err != nil {
				return nil, err
			}
			parentCommit, ok := optCmt.ToCommit()
			if !ok {
				return nil, doltdb.ErrGhostCommitEncountered
			}

			mergeParentCommits = append(mergeParentCommits, parentCommit)
		}

		// If the commit message isn't set and we're amending the previous commit,
		// go ahead and set the commit message from the current HEAD
		if props.Message == "" && props.Amend {
			meta, err := headCommit.GetCommitMeta(ctx)
			if err != nil {
				return nil, err
			}
			props.Message = meta.Description
		}
	}

	var amendedCommit hash.Hash
	if props.Amend {
		var err error
		amendedCommit, err = headCommit.HashOf()
		if err != nil {
			return nil, err
		}
	}

	tableResolver, err := GetTableResolver(ctx, dbName)
	if err != nil {
		return nil, err
	}
	pendingCommit, err := actions.GetCommitStaged(ctx, tableResolver, roots, ws, mergeParentCommits, amendedCommit, branchState.dbData.Ddb, props)
	if err != nil {
		// Special case for nothing staged, which is not an error
		if _, ok := err.(actions.NothingStaged); !ok {
			return nil, err
		}
	}

	return pendingCommit, nil
}

// Rollback rolls the given transaction back
func (d *DoltSession) Rollback(ctx *sql.Context, tx sql.Transaction) error {
	d.notifyDoltgresTransactionRolledBack()
	restoreTempTables := ctx.GetIgnoreAutoCommit()
	if !restoreTempTables {
		autocommit, err := isSessionAutocommit(ctx)
		if err != nil {
			return err
		}
		restoreTempTables = !autocommit
	}

	// Drop the branch states and let a new transaction begin next statement.
	states := &d.noTxBranches
	var tempTableRoots tempTableRoots
	if dtx, ok := tx.(*DoltTransaction); ok {
		states = &dtx.branches
		tempTableRoots = dtx.tempTableRoots
	}
	err := func() error {
		d.mu.Lock()
		defer d.mu.Unlock()
		if err := (*states).checkNoOpenWriters(); err != nil {
			return err
		}
		*states = newBranchStates()
		return nil
	}()
	if err != nil {
		return err
	}
	if !restoreTempTables {
		return nil
	}
	return d.restoreTemporaryTableRoots(ctx, tempTableRoots)
}

// VisitGCRoots invokes the provided keep function for every root in this session for the database named.
// As part of GC, ongoing *DoltSessions are asked to make their roots available to the GC process.
// A *DoltSession has the following roots:
// 1) All of the branchStates for the database.
// 2) If there is an active transaction, the initial root for that transaction and any roots for any savepoints of that transaction.
// 3) Working set roots in any writeSession.
// 4) The roots of any temporary tables in the database.
func (d *DoltSession) VisitGCRoots(ctx context.Context, dbName string, keep func(hash.Hash)) error {
	name := doltdb.ParseQualifiedDbName(dbName)
	dbKey := name.DbKey()

	d.mu.Lock()
	dbState, dbStateFound := d.dbStates[dbKey]
	heads := d.currentBranches().forDb(name)
	d.mu.Unlock()

	if dbStateFound {
		for _, head := range heads {
			if head.headRoot != nil {
				h, err := head.headRoot.HashOf()
				if err != nil {
					return err
				}
				keep(h)
			} else if head.headCommit != nil {
				h, err := head.headCommit.HashOf()
				if err != nil {
					return err
				}
				keep(h)
			} else if head.workingSet != nil {
				hashes, err := head.dbData.Ddb.WorkingSetGCHashes(ctx, head.workingSet)
				if err != nil {
					return err
				}
				for _, h := range hashes {
					keep(h)
				}
			}
			// The working set can hold changes beyond the head commit.
			if head.writeSession != nil && head.workingSet != nil {
				hashes, err := head.dbData.Ddb.WorkingSetGCHashes(ctx, head.workingSet)
				if err != nil {
					return err
				}
				for _, h := range hashes {
					keep(h)
				}
				// Edits pending materialization only exist in the write session's table writers.
				if head.writeSession.HasPendingEdits() {
					err = head.writeSession.VisitGCRoots(ctx, keep)
					if err != nil {
						return err
					}
				}
			}
		}
		if err := d.visitTempTableGCRoots(ctx, dbState, keep); err != nil {
			return err
		}
	}

	tx := d.GetTransaction()
	if tx == nil {
		return nil
	}

	dtx, ok := tx.(*DoltTransaction)
	if !ok {
		// weird...
		return nil
	}

	h, has := dtx.GetInitialRoot(dbName)
	if has {
		keep(h)
	}

	keepTempTableRoots := func(roots tempTableRoots) error {
		for key, rv := range roots {
			if key.db != dbKey {
				continue
			}
			start, ok := dtx.dbStartPoints[dbKey]
			if !ok {
				return fmt.Errorf("database %s unknown to transaction", dbName)
			}
			// Like a savepoint's branch roots, temporary table roots live only in memory.
			h, err := start.db.RootValueGCHash(ctx, rv)
			if err != nil {
				return err
			}
			keep(h)
		}
		return nil
	}
	if err := keepTempTableRoots(dtx.tempTableRoots); err != nil {
		return err
	}

	for _, savepoint := range dtx.savepoints {
		for key, rv := range savepoint.roots {
			if key.Db != dbKey {
				continue
			}
			start, ok := dtx.dbStartPoints[dbKey]
			if !ok {
				return fmt.Errorf("database %s unknown to transaction", dbName)
			}
			// A savepoint's root lives only in memory, and |keep| requires a stored chunk.
			h, err := start.db.RootValueGCHash(ctx, rv)
			if err != nil {
				return err
			}
			keep(h)
		}
		if err := keepTempTableRoots(savepoint.tempTableRoots); err != nil {
			return err
		}
	}

	return nil
}

// visitTempTableGCRoots keeps the roots of the temporary tables stored in |dbState|'s database. They outlive the
// session's branch states, so it doesn't look for the database's DoltDB there.
func (d *DoltSession) visitTempTableGCRoots(ctx context.Context, dbState *DatabaseSessionState, keep func(hash.Hash)) error {
	ddb := dbState.ddb
	for _, tables := range d.tempTables {
		for _, tbl := range tables {
			rooted, ok := tbl.(GCRootedTable)
			if !ok {
				return fmt.Errorf("temporary table %s does not provide GC roots", tbl.Name())
			}
			hashes, err := rooted.GCRoots(ctx, ddb)
			if err != nil {
				return err
			}
			for _, h := range hashes {
				keep(h)
			}
		}
	}
	return nil
}

// CreateSavepoint creates a new savepoint for this transaction with the name given. A previously created savepoint
// with the same name will be overwritten.
func (d *DoltSession) CreateSavepoint(ctx *sql.Context, tx sql.Transaction, savepointName string) error {
	dtx, ok := tx.(*DoltTransaction)
	if !ok {
		return fmt.Errorf("expected a DoltTransaction")
	}

	if err := d.materializeAllPending(ctx); err != nil {
		return err
	}

	roots := make(map[doltdb.QualifiedDbKey]doltdb.RootValue)
	for _, db := range d.provider.DoltDatabases() {
		// TODO: See TODO in CreateTransaction about needing to skip clusterDatabase and UserSpaceDatabases here :-/. (aaron@, 2025/03)
		ddb := db.DbData().Ddb
		if ddb != nil {
			branchState, ok, err := d.lookupDbState(ctx, db.Name())
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("session state for database %s not found", db.Name())
			}
			ws, err := branchState.WorkingSet(ctx)
			if err != nil {
				return err
			}
			if ws != nil {
				roots[branchState.key()] = ws.WorkingRoot()
			}
		}
	}

	// A physical database can have several branch states in this session.
	dirtyBranches := make(map[doltdb.QualifiedDbKey]bool)
	d.mu.Lock()
	branches := d.currentBranches().all()
	d.mu.Unlock()
	for _, branch := range branches {
		ws, err := branch.WorkingSet(ctx)
		if err != nil {
			return err
		}
		if ws != nil {
			roots[branch.key()] = ws.WorkingRoot()
			dirtyBranches[branch.key()] = branch.dirty
		}
	}

	tempTableRoots, err := d.snapshotTemporaryTableRoots(ctx)
	if err != nil {
		return err
	}

	dtx.CreateSavepoint(savepointName, roots, dirtyBranches, tempTableRoots)
	if lifecycle, ok := d.DoltgresSessObj.(DoltgresTransactionLifecycle); ok {
		lifecycle.DoltgresSavepointCreated(savepointName)
	}
	return nil
}

// RollbackToSavepoint sets this session's root to the one saved in the savepoint name. It's an error if no savepoint
// with that name exists.
func (d *DoltSession) RollbackToSavepoint(ctx *sql.Context, tx sql.Transaction, savepointName string) error {
	dtx, ok := tx.(*DoltTransaction)
	if !ok {
		return fmt.Errorf("expected a DoltTransaction")
	}

	point := dtx.RollbackToSavepoint(savepointName)
	if point == nil {
		return sql.ErrSavepointDoesNotExist.New(savepointName)
	}

	// Branches first edited after the savepoint weren't in its map. Their
	// saved value is the value at transaction start, not the latest persisted value.
	restore := make(map[doltdb.QualifiedDbKey]doltdb.RootValue, len(point.roots))
	for key, root := range point.roots {
		restore[key] = root
	}
	for _, branch := range d.dirtyWorkingSets() {
		key := branch.key()
		if _, ok := restore[key]; ok {
			continue
		}
		start, ok := dtx.dbStartPoints[key.Db]
		if !ok {
			return fmt.Errorf("database %s unknown to transaction", key.Db)
		}
		wsRef, _ := branch.workingSetRef()
		ws, err := start.db.ResolveWorkingSetAtRoot(ctx, wsRef, start.rootHash)
		if err != nil {
			return err
		}
		restore[key] = ws.WorkingRoot()
	}
	for key, root := range restore {
		dbName := key.String()
		err := d.SetWorkingRoot(ctx, dbName, root)
		if err != nil {
			return err
		}
		branch, _, err := d.lookupDbState(ctx, dbName)
		if err != nil {
			return err
		}
		branch.dirty = point.dirtyBranches[key]
	}
	if err := d.restoreTemporaryTableRoots(ctx, point.tempTableRoots); err != nil {
		return err
	}
	if lifecycle, ok := d.DoltgresSessObj.(DoltgresTransactionLifecycle); ok {
		lifecycle.DoltgresSavepointRolledBack(savepointName)
	}

	return nil
}

// ReleaseSavepoint removes the savepoint name from the transaction. It's an error if no savepoint with that name
// exists.
func (d *DoltSession) ReleaseSavepoint(ctx *sql.Context, tx sql.Transaction, savepointName string) error {
	dtx, ok := tx.(*DoltTransaction)
	if !ok {
		return fmt.Errorf("expected a DoltTransaction")
	}

	existed := dtx.ClearSavepoint(savepointName)
	if !existed {
		return sql.ErrSavepointDoesNotExist.New(savepointName)
	}
	if lifecycle, ok := d.DoltgresSessObj.(DoltgresTransactionLifecycle); ok {
		lifecycle.DoltgresSavepointReleased(savepointName)
	}

	return nil
}

// GetDoltDB returns the *DoltDB for a given database by name
func (d *DoltSession) GetDoltDB(ctx *sql.Context, dbName string) (*doltdb.DoltDB, bool) {
	branchState, ok, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return nil, false
	}
	if !ok {
		return nil, false
	}

	return branchState.dbData.Ddb, true
}

func (d *DoltSession) GetDbData(ctx *sql.Context, dbName string) (env.DbData[*sql.Context], bool) {
	branchState, ok, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return env.DbData[*sql.Context]{}, false
	}
	if !ok {
		return env.DbData[*sql.Context]{}, false
	}

	return branchState.dbData, true
}

// GetRoots returns the current roots for a given database associated with the session, with any pending edits
// materialized into the working root.
func (d *DoltSession) GetRoots(ctx *sql.Context, dbName string) (doltdb.Roots, bool) {
	branchState, ok, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return doltdb.Roots{}, false
	}
	if !ok {
		return doltdb.Roots{}, false
	}
	roots, err := branchState.roots(ctx)
	if err != nil {
		return doltdb.Roots{}, false
	}
	return roots, true
}

// GetBranchActivityTracker returns the branch activity tracker for this session
func (d *DoltSession) GetBranchActivityTracker() *doltdb.BranchActivityTracker {
	return d.branchActivityTracker
}

// ResolveRootForRef returns the root value for the ref given, which refers to either a commit spec or is one of the
// special identifiers |WORKING| or |STAGED|
// Returns the root value associated with the identifier given, its commit time and its hash string. The hash string
// for special identifiers |WORKING| or |STAGED| would be itself, 'WORKING' or 'STAGED', respectively.
func (d *DoltSession) ResolveRootForRef(ctx *sql.Context, dbName, refStr string) (doltdb.RootValue, *types.Timestamp, string, error) {
	if refStr == doltdb.Working || refStr == doltdb.Staged {
		// TODO: get from working set / staged update time
		now := types.Timestamp(time.Now())
		// TODO: no current database
		roots, _ := d.GetRoots(ctx, ctx.GetCurrentDatabase())
		if refStr == doltdb.Working {
			return roots.Working, &now, refStr, nil
		} else if refStr == doltdb.Staged {
			return roots.Staged, &now, refStr, nil
		}
	}

	var root doltdb.RootValue
	var commitTime *types.Timestamp
	cs, err := doltdb.NewCommitSpec(refStr)
	if err != nil {
		return nil, nil, "", err
	}

	dbData, ok := d.GetDbData(ctx, dbName)
	if !ok {
		return nil, nil, "", sql.ErrDatabaseNotFound.New(dbName)
	}

	headRef, err := d.CWBHeadRef(ctx, dbName)
	if err == doltdb.ErrOperationNotSupportedInDetachedHead {
		// leave head ref nil, we may not need it (commit hash)
	} else if err != nil {
		return nil, nil, "", err
	}

	optCmt, err := dbData.Ddb.Resolve(ctx, cs, headRef)
	if err != nil {
		return nil, nil, "", err
	}
	cm, ok := optCmt.ToCommit()
	if !ok {
		return nil, nil, "", doltdb.ErrGhostCommitRuntimeFailure
	}

	root, err = cm.GetRootValue(ctx)
	if err != nil {
		return nil, nil, "", err
	}

	meta, err := cm.GetCommitMeta(ctx)
	if err != nil {
		return nil, nil, "", err
	}

	t := meta.Committer.Date.Time()
	commitTime = (*types.Timestamp)(&t)

	commitHash, err := cm.HashOf()
	if err != nil {
		return nil, nil, "", err
	}

	return root, commitTime, commitHash.String(), nil
}

// SetWorkingRoot sets a new root value for the session for the database named. This is the primary mechanism by which data
// changes are communicated to the engine and persisted back to disk. All data changes should be followed by a call to
// update the session's root value via this method.
// The dbName given should generally be a revision-qualified database name.
// Data changes contained in the |newRoot| aren't persisted until this session is committed.
func (d *DoltSession) SetWorkingRoot(ctx *sql.Context, dbName string, newRoot doltdb.RootValue) error {
	branchState, _, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return err
	}
	return d.setWorkingRootOf(ctx, branchState, newRoot)
}

func (d *DoltSession) setWorkingRootOf(ctx *sql.Context, branchState *branchState, newRoot doltdb.RootValue) error {
	existingWorkingSet, err := branchState.WorkingSet(ctx)
	if err != nil {
		return err
	}
	if existingWorkingSet == nil {
		return doltdb.ErrOperationNotSupportedInDetachedHead
	}
	if rootsEqual(existingWorkingSet.WorkingRoot(), newRoot) {
		return nil
	}

	if branchState.readOnly {
		return fmt.Errorf("cannot set root on read-only session")
	}
	return d.setWorkingSetOf(ctx, branchState, existingWorkingSet.WithWorkingRoot(newRoot))
}

// SetStagingRoot sets the staging root for the session's current database. This is useful when editing the staged
// table without messing with the HEAD or working trees.
func (d *DoltSession) SetStagingRoot(ctx *sql.Context, dbName string, newRoot doltdb.RootValue) error {
	branchState, _, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return err
	}
	return d.setStagingRootOf(ctx, branchState, newRoot)
}

func (d *DoltSession) setStagingRootOf(ctx *sql.Context, branchState *branchState, newRoot doltdb.RootValue) error {
	existingWorkingSet, err := branchState.WorkingSet(ctx)
	if err != nil {
		return err
	}
	if existingWorkingSet == nil {
		return doltdb.ErrOperationNotSupportedInDetachedHead
	}
	if rootsEqual(existingWorkingSet.StagedRoot(), newRoot) {
		return nil
	}

	if branchState.readOnly {
		return fmt.Errorf("cannot set root on read-only session")
	}
	return d.setWorkingSetOf(ctx, branchState, existingWorkingSet.WithStagedRoot(newRoot))
}

// SetRoots sets new roots for the session for the database named. Typically, clients should only set the working root,
// via setRoot. This method is for clients that need to update more of the session state, such as the dolt_ functions.
// Unlike setting the working root, this method always marks the database state dirty.
func (d *DoltSession) SetRoots(ctx *sql.Context, dbName string, roots doltdb.Roots) error {
	sessionState, _, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return err
	}

	ws, err := sessionState.WorkingSet(ctx)
	if err != nil {
		return err
	}
	if ws == nil {
		return doltdb.ErrOperationNotSupportedInDetachedHead
	}

	workingSet := ws.WithWorkingRoot(roots.Working).WithStagedRoot(roots.Staged)
	return d.SetWorkingSet(ctx, dbName, workingSet)
}

// MergeGlobals merges the sequence state recorded in |root| into the database's global
// state, raising any tracked sequence that |root| is further along on.
//
// It cannot lower a sequence. Global sequence state is a high-water mark across every
// branch, so a caller that has moved a working set backwards (dolt_reset --hard) is only
// telling the tracker about relations it may not have seen, not undoing allocations.
func (d *DoltSession) MergeGlobals(ctx *sql.Context, dbName string, root doltdb.RootValue) error {
	sessionState, _, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return err
	}

	err = sessionState.dbState.globalState.MergeRoots(ctx, root)
	if err != nil {
		return err
	}

	return nil
}

func (d *DoltSession) SetFileSystem(fs filesys.Filesys) {
	d.fs = fs
}

func (d *DoltSession) GetFileSystem() filesys.Filesys {
	return d.fs
}

// SetWorkingSet sets the working set for this session.
func (d *DoltSession) SetWorkingSet(ctx *sql.Context, dbName string, ws *doltdb.WorkingSet) error {
	if ws == nil {
		panic("attempted to set a nil working set for the session")
	}

	branchState, _, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return err
	}
	return d.setWorkingSetOf(ctx, branchState, ws)
}

func (d *DoltSession) setWorkingSetOf(ctx *sql.Context, branchState *branchState, ws *doltdb.WorkingSet) error {
	cur, ok := branchState.workingSetRef()
	if !ok {
		return doltdb.ErrOperationNotSupportedInDetachedHead
	}
	if ws.Ref() != cur {
		return fmt.Errorf("must switch working sets with SwitchWorkingSet")
	}
	if branchState.writeSession != nil && branchState.writeSession.HasPendingEdits() {
		// |ws| was derived from the working set before these edits, since reading it would have materialized them, so
		// setting it would discard them.
		err := fmt.Errorf("cannot set the working set of %s: it has edits made after the working set was read", branchState.RevisionDbName())
		dynassert.Assert(false, "%s", err.Error())
		return err
	}
	if err := branchState.replaceWorkingSet(ctx, ws); err != nil {
		return err
	}

	if err := d.setDbSessionVars(ctx, branchState, true); err != nil {
		return err
	}

	branchState.dirty = true
	return nil
}

// ForkWorkingSet returns the WorkingSetOwner for a write session that starts from |ws|, a working set ahead of the
// branch state for |dbName|, such as a table rewrite's. Each flush keeps the fork's working set and puts its working
// root, or its staged root under |targetStaging|, into that branch state, as SetWorkingRoot and SetStagingRoot do.
// That replaces the branch state's root wholesale, so a flush fails if anything else has changed it since the fork was
// created or last flushed.
func (d *DoltSession) ForkWorkingSet(ctx *sql.Context, dbName string, ws *doltdb.WorkingSet, targetStaging bool) (WorkingSetOwner, error) {
	branchState, _, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return nil, err
	}
	roots, err := branchState.roots(ctx)
	if err != nil {
		return nil, err
	}
	o := &forkedWorkingSetOwner{sess: d, bs: branchState, ws: ws, targetStaging: targetStaging}
	o.base = o.target(roots)
	return o, nil
}

// isCurrentBranchState reports whether |bs| is still this session's state for its branch, rather than one dropped
// by the end of a transaction or the removal of its database or branch.
func (d *DoltSession) isCurrentBranchState(bs *branchState) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.currentBranches().contains(bs)
}

// setFlushedWorkingSet sets |bs|'s working set to |ws|, which its own write session flushed table writers into, so
// they aren't reset. Like SetWorkingRoot, it does nothing if the roots are unchanged, so a flush without edits
// doesn't make the branch state dirty.
func (d *DoltSession) setFlushedWorkingSet(ctx *sql.Context, bs *branchState, ws *doltdb.WorkingSet) error {
	if bs.workingSet == nil {
		return doltdb.ErrOperationNotSupportedInDetachedHead
	}
	if rootsEqual(bs.workingSet.WorkingRoot(), ws.WorkingRoot()) && rootsEqual(bs.workingSet.StagedRoot(), ws.StagedRoot()) {
		return nil
	}
	if bs.readOnly {
		return fmt.Errorf("cannot set root on read-only session")
	}
	bs.workingSet = ws
	if err := d.setDbSessionVars(ctx, bs, true); err != nil {
		return err
	}
	bs.dirty = true
	return nil
}

// SwitchWorkingSet switches to a new working set for this session. Unlike SetWorkingSet, this method expresses no
// intention to eventually persist any uncommitted changes. Rather, this method only changes the in memory state of
// this session. It's equivalent to starting a new session with the working set reference provided. If the current
// session is dirty, this method returns an error. Clients can only switch branches with a clean working set, and so
// must either commit or rollback any changes before attempting to switch working sets.
func (d *DoltSession) SwitchWorkingSet(
	ctx *sql.Context,
	dbName string,
	wsRef ref.WorkingSetRef,
) error {
	headRef, err := wsRef.ToHeadRef()
	if err != nil {
		return err
	}

	d.mu.Lock()

	baseName, _ := doltdb.SplitRevisionDbName(dbName)
	dbState, ok := d.dbStates[doltdb.NewDbKey(baseName)]
	if !ok {
		d.mu.Unlock()
		return sql.ErrDatabaseNotFound.New(dbName)
	}
	dbState.checkedOutRevSpec = headRef.GetPath()

	d.mu.Unlock()

	// bootstrap the db state as necessary
	branchState, ok, err := d.lookupDbState(ctx, baseName+doltdb.DbRevisionDelimiter+headRef.GetPath())
	if err != nil {
		return err
	}

	if !ok {
		return sql.ErrDatabaseNotFound.New(dbName)
	}

	ctx.SetCurrentDatabase(baseName)

	return d.setDbSessionVars(ctx, branchState, false)
}

func (d *DoltSession) WorkingSet(ctx *sql.Context, dbName string) (*doltdb.WorkingSet, error) {
	// TODO: need to make sure we use a revision qualified DB name here
	sessionState, _, err := d.LookupDbState(ctx, dbName)
	if err != nil {
		return nil, err
	}
	ws, err := sessionState.WorkingSet(ctx)
	if err != nil {
		return nil, err
	}
	if ws == nil {
		return nil, doltdb.ErrOperationNotSupportedInDetachedHead
	}
	return ws, nil
}

// GetHeadCommit returns the parent commit of the current session.
func (d *DoltSession) GetHeadCommit(ctx *sql.Context, dbName string) (*doltdb.Commit, error) {
	branchState, ok, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, sql.ErrDatabaseNotFound.New(dbName)
	}

	return branchState.headCommit, nil
}

// SetSessionVariable is defined on sql.Session. We intercept it here to interpret the special semantics of the system
// vars that we define. Otherwise we pass it on to the base implementation.
func (d *DoltSession) SetSessionVariable(ctx *sql.Context, key string, value interface{}) error {
	if ok, db := IsHeadRefKey(key); ok {
		v, ok := value.(string)
		if !ok {
			return doltdb.ErrInvalidBranchOrHash
		}
		return d.setHeadRefSessionVar(ctx, db, v)
	}
	if IsReadOnlyVersionKey(key) {
		return sql.ErrSystemVariableReadOnly.New(key)
	}

	if strings.EqualFold(key, "foreign_key_checks") {
		return d.setForeignKeyChecksSessionVar(ctx, key, value)
	}

	return d.Session.SetSessionVariable(ctx, key, value)
}

func (d *DoltSession) setHeadRefSessionVar(ctx *sql.Context, db, value string) error {
	headRef, err := ref.Parse(value)
	if err != nil {
		return err
	}

	ws, err := ref.WorkingSetRefForHead(headRef)
	if err != nil {
		return err
	}
	err = d.SwitchWorkingSet(ctx, db, ws)
	if errors.Is(err, doltdb.ErrWorkingSetNotFound) {
		return fmt.Errorf("%w; %s: '%s'", doltdb.ErrBranchNotFound, err, value)
	}
	return err
}

func (d *DoltSession) setForeignKeyChecksSessionVar(ctx *sql.Context, key string, value interface{}) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.Session.SetSessionVariable(ctx, key, value)
}

// addDB adds the database given to this session. This establishes a starting root value for this session, as well as
// other state tracking metadata. Returns the branch state it adds.
func (d *DoltSession) addDB(ctx *sql.Context, db SqlDatabase) (*branchState, error) {
	name := doltdb.NewQualifiedDbName(db.AliasedName(), db.Revision())
	key := name.Key()
	baseName := string(key.Db)

	DefineSystemVariablesForDBInRegistry(d.EngineVariables().System, baseName)

	tx, usingDoltTransaction := d.GetTransaction().(*DoltTransaction)

	// If this database isn't part of the transaction's start-point snapshot, it became visible to this session after the
	// transaction began (e.g. another session created it concurrently, or it was cloned on first reference). Register it
	// now with its current root so that TransactionRoot and friends can resolve it, instead of erroring out. See AddDb.
	// We only do this for databases backed by a DoltDB, matching StartTransaction, which skips databases with a nil Ddb
	// (e.g. UserSpaceDatabase, clusterDatabase) when taking its snapshot.
	if usingDoltTransaction && db.DbData().Ddb != nil {
		if _, ok := tx.GetInitialRoot(baseName); !ok {
			if err := tx.AddDb(ctx, db); err != nil {
				return nil, err
			}
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	sessionState, sessionStateExists := d.dbStates[key.Db]

	// Before computing initial state for the DB, check to see if we have it in the cache
	var dbState InitialDbState
	var dbStateCached bool
	if usingDoltTransaction {
		nomsRoot, ok := tx.GetInitialRoot(baseName)
		if ok && sessionStateExists {
			dbState, dbStateCached = d.dbCache.GetCachedInitialDbState(doltdb.DataCacheKey{Hash: nomsRoot}, name)
		}
	}

	if !dbStateCached {
		var err error
		dbState, err = db.InitialDBState(ctx)
		if err != nil {
			return nil, err
		}
	}

	if !sessionStateExists {
		sessionState = newEmptyDatabaseSessionState()
		d.dbStates[key.Db] = sessionState

		var err error
		sessionState.tmpFileDir, err = dbState.DbData.Rsw.TempTableFilesDir()
		if err != nil {
			if errors.Is(err, env.ErrDoltRepositoryNotFound) {
				return nil, env.ErrFailedToAccessDB.New(dbState.Db.Name())
			}
			return nil, err
		}

		sessionState.dbName = baseName
		sessionState.ddb = dbState.DbData.Ddb

		baseDb, ok := d.provider.BaseDatabase(ctx, baseName)
		if !ok {
			return nil, fmt.Errorf("unable to find database %s, this is a bug", baseName)
		}

		// The checkedOutRevSpec should be the checked out branch of the database if available, or the revision
		// string otherwise
		sessionState.checkedOutRevSpec, err = DefaultHead(ctx, baseName, baseDb)
		if err != nil {
			return nil, err
		}
	}

	if !dbStateCached && usingDoltTransaction {
		nomsRoot, ok := tx.GetInitialRoot(baseName)
		if ok {
			d.dbCache.CacheInitialDbState(doltdb.DataCacheKey{Hash: nomsRoot}, name, dbState)
		}
	}

	// TODO: get rid of all repo state reader / writer stuff. Until we do, swap out the reader with one of our own, and
	//  the writer with one that errors out
	// TODO: this no longer gets called at session creation time, so the error handling below never occurs when a
	//  database is deleted out from under a running server
	adapter := NewSessionStateAdapter(d, db.Name(), dbState.Remotes, dbState.Branches, dbState.Backups)
	if existing, ok := d.currentBranches().get(name); ok {
		if err := existing.checkNoOpenWriters(); err != nil {
			return nil, err
		}
	}
	branchState := d.currentBranches().add(sessionState, db.Revision(), db.RevisionType())
	branchState.readOnly = dbState.ReadOnly
	branchState.dbData = dbState.DbData
	branchState.dbData.Rsr = adapter
	branchState.dbData.Rsw = adapter

	// TODO: figure out how to cast this to dsqle.SqlDatabase without creating import cycles
	// Or better yet, get rid of EditOptions from the database, it's a session setting
	editOpts := db.(interface{ EditOptions() editor.Options }).EditOptions()

	if dbState.Err != nil {
		sessionState.Err = dbState.Err
	} else {
		// If the dbState doesn't have a working set yet, try to
		// initialize one – this will only initialize a working set
		// if the database is a branch revision database.
		if dbState.WorkingSet == nil {
			if err := initializeBranchWorkingSet(ctx, db, &dbState); err != nil {
				return nil, err
			}
		}

		if dbState.WorkingSet != nil {
			branchState.workingSet = dbState.WorkingSet

			// TODO: this is pretty clunky, there is a silly dependency between InitialDbState and globalstate.StateProvider
			//  that's hard to express with the current types
			stateProvider, ok := db.(globalstate.GlobalStateProvider)
			if !ok {
				return nil, fmt.Errorf("database does not contain global state store")
			}
			sessionState.globalState = stateProvider.GetGlobalState()

			tracker, err := GetAutoIncrementTracker(ctx, sessionState.globalState)
			if err != nil {
				return nil, err
			}
			branchState.writeSession = d.writeSessProv(key.String(), branchWorkingSetOwner{d, branchState}, tracker, editOpts)
			branchState.writeSession.SetDeferMaterialization(true)
		}
	}

	// WorkingSet is nil in the case of a read-only, detached head DB
	if dbState.HeadCommit != nil {
		headRoot, err := dbState.HeadCommit.GetRootValue(ctx)
		if err != nil {
			return nil, err
		}
		branchState.headRoot = headRoot
	} else if dbState.HeadRoot != nil {
		branchState.headRoot = dbState.HeadRoot
	}

	branchState.headCommit = dbState.HeadCommit
	return branchState, nil
}

func (d *DoltSession) DatabaseCache(ctx *sql.Context) *DatabaseCache {
	return d.dbCache
}

// GCRootedTable is a table whose chunks are not reachable from any of the session's roots.
type GCRootedTable interface {
	// GCRoots stores what the table holds only in memory, and returns the hashes that GC of |ddb| must keep.
	// It returns nothing if the table is stored elsewhere: it may have outlived a dropped database of the same name.
	GCRoots(ctx context.Context, ddb *doltdb.DoltDB) ([]hash.Hash, error)
}

// TemporaryTableRooter exposes the root containing a temporary table's current contents so transactions can
// snapshot and restore them.
type TemporaryTableRooter interface {
	TemporaryTableRoot(ctx *sql.Context) (doltdb.RootValue, error)
	RestoreTemporaryTableRoot(ctx *sql.Context, root doltdb.RootValue) error
}

func (d *DoltSession) snapshotTemporaryTableRoots(ctx *sql.Context) (tempTableRoots, error) {
	roots := make(tempTableRoots)
	for db, tables := range d.tempTables {
		for name, tbl := range tables {
			rooter, ok := tbl.(TemporaryTableRooter)
			if !ok {
				return nil, fmt.Errorf("temporary table %s does not provide a transaction root", tbl.Name())
			}
			root, err := rooter.TemporaryTableRoot(ctx)
			if err != nil {
				return nil, err
			}
			roots[tempTableKey{db: doltdb.NewDbKey(db), name: name}] = root
		}
	}
	return roots, nil
}

func (d *DoltSession) restoreTemporaryTableRoots(ctx *sql.Context, roots tempTableRoots) error {
	for key, root := range roots {
		tbl, ok := d.tempTables[string(key.db)][key.name]
		if !ok {
			continue
		}
		rooter, ok := tbl.(TemporaryTableRooter)
		if !ok {
			return fmt.Errorf("temporary table %s does not provide a transaction root", tbl.Name())
		}
		if err := rooter.RestoreTemporaryTableRoot(ctx, root); err != nil {
			return err
		}
	}
	return nil
}

func (d *DoltSession) AddTemporaryTable(ctx *sql.Context, db string, tbl sql.Table) error {
	db = strings.ToLower(db)
	name := strings.ToLower(tbl.Name())
	key := tempTableKey{db: doltdb.NewDbKey(db), name: name}

	var root doltdb.RootValue
	rooter, ok := tbl.(TemporaryTableRooter)
	if ok {
		var err error
		root, err = rooter.TemporaryTableRoot(ctx)
		if err != nil {
			return err
		}
	}

	if _, exists := d.tempTables[db]; !exists {
		d.tempTables[db] = make(map[string]sql.Table)
	}
	d.tempTables[db][name] = tbl

	if !ok {
		return nil
	}
	if dtx, ok := d.GetTransaction().(*DoltTransaction); ok {
		if dtx.tempTableRoots == nil {
			dtx.tempTableRoots = make(tempTableRoots)
		}
		if _, exists := dtx.tempTableRoots[key]; !exists {
			dtx.tempTableRoots[key] = root
		}
		for i := range dtx.savepoints {
			if dtx.savepoints[i].tempTableRoots == nil {
				dtx.savepoints[i].tempTableRoots = make(tempTableRoots)
			}
			if _, exists := dtx.savepoints[i].tempTableRoots[key]; !exists {
				dtx.savepoints[i].tempTableRoots[key] = root
			}
		}
	}
	return nil
}

func (d *DoltSession) DropTemporaryTable(ctx *sql.Context, db, name string) {
	db = strings.ToLower(db)
	name = strings.ToLower(name)
	delete(d.tempTables[db], name)

	key := tempTableKey{db: doltdb.NewDbKey(db), name: name}
	if dtx, ok := d.GetTransaction().(*DoltTransaction); ok {
		delete(dtx.tempTableRoots, key)
		for i := range dtx.savepoints {
			delete(dtx.savepoints[i].tempTableRoots, key)
		}
	}
}

func (d *DoltSession) GetTemporaryTable(ctx *sql.Context, db, name string) (sql.Table, bool) {
	tmpTbl, exists := d.tempTables[strings.ToLower(db)][strings.ToLower(name)]
	return tmpTbl, exists
}

// GetAllTemporaryTables returns all temp tables for this session.
func (d *DoltSession) GetAllTemporaryTables(ctx *sql.Context, db string) ([]sql.Table, error) {
	tmpTables := make([]sql.Table, 0)
	for _, tbl := range d.tempTables[strings.ToLower(db)] {
		tmpTables = append(tmpTables, tbl)
	}
	return tmpTables, nil
}

// CWBHeadRef returns the branch ref for this session HEAD for the database named
func (d *DoltSession) CWBHeadRef(ctx *sql.Context, dbName string) (ref.DoltRef, error) {
	branchState, ok, err := d.lookupDbState(ctx, dbName)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, sql.ErrDatabaseNotFound.New(dbName)
	}

	if branchState.revisionType != RevisionTypeBranch {
		return nil, doltdb.ErrOperationNotSupportedInDetachedHead
	}

	return ref.NewBranchRef(branchState.head), nil
}

// CurrentHead returns the current head for the db named, which must be unqualified. Used for bootstrap resolving the
// correct session head when a database name from the client is unqualified.
func (d *DoltSession) CurrentHead(ctx *sql.Context, dbName string) (string, bool, error) {
	name := doltdb.ParseQualifiedDbName(dbName)
	if name.IsQualified() {
		return "", false, nil
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if dbState, ok := d.dbStates[name.DbKey()]; ok {
		return dbState.checkedOutRevSpec, true, nil
	}
	return "", false, nil
}

// SetCurrentDatabase implements sql.Session. It holds d.mu so that ActiveHead can read the current database from
// another session.
func (d *DoltSession) SetCurrentDatabase(dbName string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.Session.SetCurrentDatabase(dbName)
}

// ActiveHead returns the head this session is on in the database |baseName|, for callers in other sessions. That's the
// revision of its current database if it's a revision of |baseName|, or the head it has checked out in |baseName| if
// its current database is |baseName| itself. Returns false if its current database is some other one. Unlike the
// lookups this session uses itself, it reads only state guarded by d.mu and never loads anything into this session.
func (d *DoltSession) ActiveHead(ctx *sql.Context, baseName string) (string, bool, error) {
	key := doltdb.NewDbKey(baseName)
	d.mu.Lock()
	current := doltdb.ParseQualifiedDbName(d.Session.GetCurrentDatabase())
	var head string
	var checkedOut bool
	if current.DbKey() == key {
		head = current.Revision
		if head == "" {
			if dbState, ok := d.dbStates[key]; ok {
				head, checkedOut = dbState.checkedOutRevSpec, true
			}
		}
	}
	d.mu.Unlock()

	if current.DbKey() != key {
		return "", false, nil
	}
	if current.IsQualified() || checkedOut {
		return head, true, nil
	}

	// This session hasn't loaded |baseName| yet, so it will start on the default head.
	db, ok := d.provider.BaseDatabase(ctx, baseName)
	if !ok {
		return "", false, sql.ErrDatabaseNotFound.New(baseName)
	}
	head, err := DefaultHead(ctx, baseName, db)
	if err != nil {
		return "", false, err
	}
	return head, true, nil
}

func (d *DoltSession) Username() string {
	return d.username
}

func (d *DoltSession) Email() string {
	return d.email
}

// setDbSessionVars updates the three session vars that track the value of the session root hashes
func (d *DoltSession) setDbSessionVars(ctx *sql.Context, state *branchState, force bool) error {
	// This check is important even when we are forcing an update, because it updates the idea of staleness
	varsStale := d.dbSessionVarsStale(ctx, state)
	if !varsStale && !force {
		return nil
	}

	baseName := state.dbState.dbName

	// Different DBs have different requirements for what state is set, so we are maximally permissive on what's expected
	// in the state object here
	if wsRef, ok := state.workingSetRef(); ok {
		headRef, err := wsRef.ToHeadRef()
		if err != nil {
			return err
		}

		err = d.Session.SetSessionVariable(ctx, HeadRefKey(baseName), headRef.String())
		if err != nil {
			return err
		}
	}

	// Every caller has just loaded or set |state|'s working set, so what's stored is current.
	roots := state.storedRoots()

	if roots.Working != nil {
		h, err := roots.Working.HashOf()
		if err != nil {
			return err
		}
		err = d.Session.SetSessionVariable(ctx, WorkingKey(baseName), h.String())
		if err != nil {
			return err
		}
	}

	if roots.Staged != nil {
		h, err := roots.Staged.HashOf()
		if err != nil {
			return err
		}
		err = d.Session.SetSessionVariable(ctx, StagedKey(baseName), h.String())
		if err != nil {
			return err
		}
	}

	if state.headCommit != nil {
		h, err := state.headCommit.HashOf()
		if err != nil {
			return err
		}
		err = d.Session.SetSessionVariable(ctx, HeadKey(baseName), h.String())
		if err != nil {
			return err
		}
	}

	return nil
}

// dbSessionVarsStale returns whether the session vars for the database with the state provided need to be updated in
// the session
func (d *DoltSession) dbSessionVarsStale(ctx *sql.Context, state *branchState) bool {
	dtx, ok := ctx.GetTransaction().(*DoltTransaction)
	if !ok {
		return true
	}

	return d.dbCache.CacheSessionVars(state, dtx)
}

func (d *DoltSession) WithGlobals(conf config.ReadWriteConfig) *DoltSession {
	nd := *d
	nd.globalsConf = conf
	return &nd
}

// PersistGlobal implements sql.PersistableSession
func (d *DoltSession) PersistGlobal(ctx *sql.Context, sysVarName string, value interface{}) error {
	if d.globalsConf == nil {
		return ErrSessionNotPersistable
	}

	vars := d.EngineVariables().System
	sysVar, _, err := validatePersistableSysVarInRegistry(vars, sysVarName)
	if err != nil {
		return err
	}

	// Fall back to setPersistedValue because EncodeValue rejects un-widened AST types (e.g. int8).
	if sysVarType, ok := sysVar.GetType().(sql.SystemVariableType); ok {
		if encoded, err := sysVarType.EncodeValue(value); err == nil {
			value = encoded
		}
	} else if strings.EqualFold(sysVar.GetName(), sql.SqlModeSessionVar) {
		// Fall back to setPersistedValue because already-valid string modes error in ConvertSqlModeBitmask.
		if s, err := sql.ConvertSqlModeBitmask(value); err == nil {
			value = s
		}
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	return setPersistedValue(d.globalsConf, sysVar.GetName(), value)
}

// RemovePersistedGlobal implements sql.PersistableSession
func (d *DoltSession) RemovePersistedGlobal(sysVarName string) error {
	if d.globalsConf == nil {
		return ErrSessionNotPersistable
	}

	vars := d.EngineVariables().System
	sysVar, _, err := validatePersistableSysVarInRegistry(vars, sysVarName)
	if err != nil {
		return err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	return d.globalsConf.Unset([]string{sysVar.GetName()})
}

// RemoveAllPersistedGlobals implements sql.PersistableSession
func (d *DoltSession) RemoveAllPersistedGlobals() error {
	if d.globalsConf == nil {
		return ErrSessionNotPersistable
	}

	allVars := make([]string, d.globalsConf.Size())
	i := 0
	d.globalsConf.Iter(func(k, v string) bool {
		allVars[i] = k
		i++
		return false
	})

	d.mu.Lock()
	defer d.mu.Unlock()
	return d.globalsConf.Unset(allVars)
}

// GetPersistedValue implements sql.PersistableSession
func (d *DoltSession) GetPersistedValue(k string) (interface{}, error) {
	if d.globalsConf == nil {
		return nil, ErrSessionNotPersistable
	}

	vars := d.EngineVariables().System
	return getPersistedValueInRegistry(vars, d.globalsConf, k)
}

// SystemVariablesInConfig returns a list of System Variables associated with the session
func (d *DoltSession) SystemVariablesInConfig() ([]sql.SystemVariable, error) {
	if d.globalsConf == nil {
		return nil, ErrSessionNotPersistable
	}
	vars := d.EngineVariables().System
	sysVars, _, err := SystemVariablesInConfigWithRegistry(vars, d.globalsConf)
	if err != nil {
		return nil, err
	}
	return sysVars, nil
}

// GetBranch implements the interface branch_control.Context.
func (d *DoltSession) GetBranch(ctx *sql.Context) (string, error) {
	currentDb := d.Session.GetCurrentDatabase()

	// no branch if there's no current db
	if currentDb == "" {
		return "", nil
	}

	bs, _, err := d.lookupDbState(ctx, currentDb)
	if err != nil {
		return "", err
	}

	if bs != nil {
		if wsRef, ok := bs.workingSetRef(); ok {
			branchRef, err := wsRef.ToHeadRef()
			if err != nil {
				return "", err
			}
			return branchRef.GetPath(), nil
		}
	}
	// A nil working set probably means that we're not on a branch (like we may be on a commit), so we return an empty string
	return "", nil
}

// GetRebasedBranch lets branch control checks on a rebase working branch also apply to the branch being rebased. It
// returns the branch being rebased when |branch| of |database| is the working branch of an active rebase, and an empty
// string otherwise.
func (d *DoltSession) GetRebasedBranch(ctx *sql.Context, database, branch string) (string, error) {
	if !strings.HasPrefix(branch, doltdb.RebaseWorkingBranchPrefix) {
		return "", nil
	}
	bs, ok, err := d.LookupDbState(ctx, doltdb.RevisionDbName(database, branch))
	if err != nil || !ok {
		return "", err
	}
	ws, err := bs.WorkingSet(ctx)
	if err != nil {
		return "", err
	}
	if ws == nil || !ws.RebaseActive() {
		return "", nil
	}
	return ws.RebaseState().Branch(), nil
}

// GetUser implements the interface branch_control.Context.
func (d *DoltSession) GetUser() string {
	if d.DoltgresPrincipalProvider != nil {
		return d.DoltgresPrincipalProvider()
	}
	return d.Session.Client().User
}

// GetHost implements the interface branch_control.Context.
func (d *DoltSession) GetHost() string {
	return d.Session.Client().Address
}

// GetController implements the interface branch_control.Context.
func (d *DoltSession) GetController() *branch_control.Controller {
	return d.branchController
}

// Implement sql.LifecycleAwareSession, allowing for GC safepoints to be aware of
// outstanding SQL operations.
func (d *DoltSession) CommandBegin() error {
	if d.gcSafepointController != nil {
		return d.gcSafepointController.SessionCommandBegin(d)
	}
	return nil
}

func (d *DoltSession) CommandEnd() {
	if d.gcSafepointController != nil {
		d.gcSafepointController.SessionCommandEnd(d)
	}
}

func (d *DoltSession) SessionEnd() {
	if d.gcSafepointController != nil {
		d.gcSafepointController.SessionEnd(d)
	}
}

func (d *DoltSession) Validate() {
	// If this gets called, valctx context validation is enabled
	// and the purpose is to validate that this session is
	// registered with an open command on our current
	// gcSafepointController.
	if d.gcSafepointController == nil {
		panic("DoltSession.Validate called. Expected to have a gcSafepointController but did not.")
	}
	d.gcSafepointController.Validate(d)
}

// dolt_gc accesses the safepoint controller for the current
// sql engine through here.
func (d *DoltSession) GCSafepointController() *gcctx.GCSafepointController {
	return d.gcSafepointController
}

// initializeBranchWorkingSet checks if |db| is a branch revision database, and if |dbState|
// does not have a working set yet, then a new, empty working set is created and set in |dbState|.
// If |db| is NOT a branch revision database, or |dbState| already has a working set, then this
// function will not do anything.
func initializeBranchWorkingSet(ctx *sql.Context, db SqlDatabase, dbState *InitialDbState) error {
	revisionDb, isRevisionDb := db.(RevisionDatabase)
	if !isRevisionDb || revisionDb.RevisionType() != RevisionTypeBranch || dbState.WorkingSet != nil {
		return nil
	}

	branchRef := ref.NewBranchRef(revisionDb.Revision())
	wsRef, err := ref.WorkingSetRefForHead(branchRef)
	if err != nil {
		return err
	}

	commit, err := dbState.DbData.Ddb.ResolveCommitRef(ctx, branchRef)
	if err != nil {
		return err
	}

	headRoot, err := commit.GetRootValue(ctx)
	if err != nil {
		return err
	}

	dbState.WorkingSet = doltdb.EmptyWorkingSet(wsRef).
		WithWorkingRoot(headRoot).WithStagedRoot(headRoot)

	ctx.GetLogger().Warnf("initializing empty working set for branch %s", revisionDb.Revision())

	return dbState.DbData.Ddb.UpdateWorkingSet(ctx, wsRef, dbState.WorkingSet,
		hash.Hash{}, doltdb.TodoWorkingSetMeta(), nil)
}

// validatePersistableSysVarInRegistry validates a persisted setting against
// the definitions owned by one engine.
func validatePersistableSysVarInRegistry(vars sql.SystemVariableRegistry, name string) (sql.SystemVariable, interface{}, error) {
	sysVar, val, ok := vars.GetGlobal(name)
	if !ok {
		return nil, nil, sql.ErrUnknownSystemVariable.New(name)
	}
	if sysVar.IsReadOnly() {
		return nil, nil, sql.ErrSystemVariableReadOnly.New(name)
	}
	return sysVar, val, nil
}

// getPersistedValueInRegistry decodes a persisted value using one engine's
// variable definition and current value type.
func getPersistedValueInRegistry(vars sql.SystemVariableRegistry, conf config.ReadableConfig, k string) (interface{}, error) {
	v, err := conf.GetString(k)
	if err != nil {
		return nil, err
	}

	_, value, err := validatePersistableSysVarInRegistry(vars, k)
	if err != nil {
		return nil, err
	}

	var res interface{}
	switch value.(type) {
	case int8:
		v = asIntIfBoolValue(v)
		var tmp int64
		tmp, err = strconv.ParseInt(v, 10, 8)
		res = int8(tmp)
	case int, int16, int32, int64:
		v = asIntIfBoolValue(v)
		res, err = strconv.ParseInt(v, 10, 64)
	case uint, uint8, uint16, uint32, uint64:
		v = asIntIfBoolValue(v)
		res, err = strconv.ParseUint(v, 10, 64)
	case float32, float64:
		res, err = strconv.ParseFloat(v, 64)
	case bool:
		return nil, sql.ErrInvalidType.New(value)
	case string:
		if strings.EqualFold(k, sql.SqlModeSessionVar) {
			// Fall through to return v because modern comma-delimited mode strings error in ParseUint.
			if bitmask, err := strconv.ParseUint(v, 10, 64); err == nil {
				if s, err := sql.ConvertSqlModeBitmask(bitmask); err == nil {
					return s, nil
				}
			}
		}
		return v, nil
	default:
		return nil, sql.ErrInvalidType.New(value)
	}

	if err != nil {
		return nil, err
	}

	return res, nil
}

func asIntIfBoolValue(v string) string {
	lower := strings.ToLower(v)
	if lower == "true" {
		return "1"
	} else if lower == "false" {
		return "0"
	}

	return v
}

// setPersistedValue casts and persists a key value pair assuming thread safety
func setPersistedValue(conf config.WritableConfig, key string, value interface{}) error {
	switch v := value.(type) {
	case int:
		return config.SetInt(conf, key, int64(v))
	case int8:
		return config.SetInt(conf, key, int64(v))
	case int16:
		return config.SetInt(conf, key, int64(v))
	case int32:
		return config.SetInt(conf, key, int64(v))
	case int64:
		return config.SetInt(conf, key, v)
	case uint:
		return config.SetUint(conf, key, uint64(v))
	case uint8:
		return config.SetUint(conf, key, uint64(v))
	case uint16:
		return config.SetUint(conf, key, uint64(v))
	case uint32:
		return config.SetUint(conf, key, uint64(v))
	case uint64:
		return config.SetUint(conf, key, v)
	case float32:
		return config.SetFloat(conf, key, float64(v))
	case float64:
		return config.SetFloat(conf, key, v)
	case *apd.Decimal:
		f64, _ := v.Float64()
		return config.SetFloat(conf, key, f64)
	case string:
		return config.SetString(conf, key, v)
	case bool:
		if v {
			return config.SetInt(conf, key, 1)
		} else {
			return config.SetInt(conf, key, 0)
		}
	default:
		return sql.ErrInvalidType.New(v)
	}
}

// SystemVariablesInConfigWithRegistry reads persisted defaults from one
// registry without mutating definitions already registered in that engine.
// Custom non-MySQL definitions must implement PersistedVariableDefinitionCloner.
func SystemVariablesInConfigWithRegistry(vars sql.SystemVariableRegistry, conf config.ReadableConfig) ([]sql.SystemVariable, []string, error) {
	return systemVariablesInConfig(vars, conf)
}

// PersistedVariableDefinitionCloner supplies an independent definition when
// loading a persisted default for a custom system variable.
type PersistedVariableDefinitionCloner interface {
	CloneSystemVariable() sql.SystemVariable
}

func systemVariablesInConfig(vars sql.SystemVariableRegistry, conf config.ReadableConfig) ([]sql.SystemVariable, []string, error) {
	allVars := make([]sql.SystemVariable, conf.Size())
	var missingKeys []string
	i := 0
	var err error
	var def interface{}
	conf.Iter(func(k, v string) bool {
		def, err = getPersistedValueInRegistry(vars, conf, k)
		if err != nil {
			if sql.ErrUnknownSystemVariable.Is(err) {
				err = nil
				missingKeys = append(missingKeys, k)
				return false
			}
			err = fmt.Errorf("key: '%s'; %w", k, err)
			return true
		}
		// getPersistedVal already checked for errors
		sysVar, _, _ := vars.GetGlobal(k)
		switch v := sysVar.(type) {
		case *sql.MysqlSystemVariable:
			copy := *v
			if v.Scope != nil {
				scope := *v.Scope
				copy.Scope = &scope
			}
			sysVar = &copy
		case PersistedVariableDefinitionCloner:
			sysVar = v.CloneSystemVariable()
		default:
			err = fmt.Errorf("persisted variable %q has no independent definition factory (%T)", k, sysVar)
			return true
		}
		sysVar.SetDefault(def)
		allVars[i] = sysVar
		i++
		return false
	})
	if err != nil {
		return nil, nil, err
	}
	return allVars[:i], missingKeys, nil
}

var initMu = sync.Mutex{}

// InitPersistedSystemVarsWithRegistry loads defaults into one engine registry.
func InitPersistedSystemVarsWithRegistry(vars sql.SystemVariableRegistry, dEnv *env.DoltEnv) error {
	return initPersistedSystemVars(vars, dEnv)
}

func initPersistedSystemVars(vars sql.SystemVariableRegistry, dEnv *env.DoltEnv) error {
	initMu.Lock()
	defer initMu.Unlock()

	// Find all persisted global variables and load their values into this registry.
	persistedGlobalVars, err := findPersistedGlobalVarsInRegistry(vars, dEnv)
	if err != nil {
		return err
	}
	vars.AddSystemVariables(persistedGlobalVars)
	return nil
}

// PersistSystemVarDefaultsWithRegistry persists generated defaults from one
// engine registry, including that engine's server_uuid.
func PersistSystemVarDefaultsWithRegistry(vars sql.SystemVariableRegistry, dEnv *env.DoltEnv) error {
	return persistSystemVarDefaults(vars, dEnv)
}

func persistSystemVarDefaults(vars sql.SystemVariableRegistry, dEnv *env.DoltEnv) error {
	initMu.Lock()
	defer initMu.Unlock()

	// Find all persisted global variables and load their values into this registry.
	persistedGlobalVars, err := findPersistedGlobalVarsInRegistry(vars, dEnv)
	if err != nil {
		return err
	}

	// Ensure the @@server_uuid value is persisted
	var globalConfig config.ReadWriteConfig
	if localConf, ok := dEnv.Config.GetConfig(env.LocalConfig); ok {
		globalConfig = config.NewPrefixConfig(localConf, env.SqlServerGlobalsPrefix)
	} else if globalConf, ok := dEnv.Config.GetConfig(env.GlobalConfig); ok {
		globalConfig = config.NewPrefixConfig(globalConf, env.SqlServerGlobalsPrefix)
	} else {
		return fmt.Errorf("unable to find local or global Dolt configuration")
	}
	return persistServerUuidFromRegistry(vars, persistedGlobalVars, globalConfig)
}

// findPersistedGlobalVars searches the local and global configuration for the specified Dolt environment |dEnv| and
// finds all global persisted system variables. Since global system vars can be persisted in either the local or
// global configuration stores, this function searches both.
func findPersistedGlobalVarsInRegistry(vars sql.SystemVariableRegistry, dEnv *env.DoltEnv) (persistedGlobalVars []sql.SystemVariable, err error) {
	foundConfig := false
	for _, confScope := range []env.ConfigScope{env.LocalConfig, env.GlobalConfig} {
		if conf, ok := dEnv.Config.GetConfig(confScope); ok {
			foundConfig = true
			pfxConfig := config.NewPrefixConfig(conf, env.SqlServerGlobalsPrefix)
			globalVars, missingKeys, err := systemVariablesInConfig(vars, pfxConfig)
			if err != nil {
				return nil, err
			}

			persistedGlobalVars = append(persistedGlobalVars, globalVars...)
			for _, k := range missingKeys {
				logrus.Warnf("persisted system variable %s was not loaded since its definition does not exist.", k)
			}
		}
	}

	if !foundConfig {
		logrus.Warn("no local or global Dolt configuration found; session is not persistable")
	}

	return persistedGlobalVars, nil
}

// persistServerUuid searches the set of persisted global variables from |persistedGlobalVars| to see if the
// global @@server_uuid variable has been persisted already. If not, it is persisted to the Dolt configuration
// file specified by |globalConfig|.
//
// The @@server_uuid system variable is unique in that it has a non-deterministic default value, so unlike other
// system variables, we need to persist the default so that the value is stable across invocations. This could
// be generalized more in the GMS layer by adding a "DefaultPersisted" property to the @@server_uuid system var
// definition, but since this is the only system variable that currently needs this, we just handle it here.
func persistServerUuidFromRegistry(vars sql.SystemVariableRegistry, persistedGlobalVars []sql.SystemVariable, globalConfig config.ReadWriteConfig) error {
	foundServerUuidSysVar := false
	for _, persistedGlobalVar := range persistedGlobalVars {
		if persistedGlobalVar == nil {
			continue
		}
		if persistedGlobalVar.GetName() == "server_uuid" {
			foundServerUuidSysVar = true
		}
	}

	// if @@server_uuid hasn't been persisted yet, then we need to persist its generated default value
	if !foundServerUuidSysVar {
		_, value, ok := vars.GetGlobal("server_uuid")
		if !ok {
			return fmt.Errorf("unable to find @@server_uuid system variable definition")
		}
		return setPersistedValue(globalConfig, "server_uuid", value)
	}

	return nil
}

// TransactionRoot returns the noms root for the given database in the current transaction
func TransactionRoot(ctx *sql.Context, db SqlDatabase) (hash.Hash, error) {
	tx, ok := ctx.GetTransaction().(*DoltTransaction)
	// We don't have a real transaction in some cases (esp. PREPARE), in which case we need to use the tip of the data
	if !ok {
		return db.DbData().Ddb.NomsRoot(ctx)
	}

	nomsRoot, ok := tx.GetInitialRoot(db.Name())
	if !ok {
		return hash.Hash{}, fmt.Errorf("could not resolve initial root for database %s", db.Name())
	}

	return nomsRoot, nil
}

// DefaultHead returns the head for the database given when one isn't specified
func DefaultHead(ctx *sql.Context, baseName string, db SqlDatabase) (string, error) {
	head := ""

	// First check the global variable for the default branch
	_, val, ok := ctx.SystemVariables().GetGlobal(DefaultBranchKey(baseName))
	if ok {
		head = val.(string)
		branchRef, err := ref.Parse(head)
		if err == nil {
			head = branchRef.GetPath()
		} else {
			head = ""
			// continue to below
		}
	}

	// Fall back to the database's initially checked out branch
	if head == "" {
		rsr := db.DbData().Rsr
		if rsr != nil {
			headRef, err := rsr.CWBHeadRef(ctx)
			if err != nil {
				return "", err
			}
			head = headRef.GetPath()
		}
	}

	if head == "" {
		head = db.Revision()
	}

	return head, nil
}

// WriteSessFunc is a constructor that session builders use to
// create fresh table editors.
// The indirection avoids a writer/dsess package import cycle.
type WriteSessFunc func(dbName string, owner WorkingSetOwner, aiTracker *AutoIncrementTracker, opts editor.Options) WriteSession
