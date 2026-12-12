// Copyright 2022 Dolthub, Inc.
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

package cluster

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/sirupsen/logrus"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
)

var _ doltdb.CommitHook = (*commithook)(nil)
var _ doltdb.NotifyWaitFailedCommitHook = (*commithook)(nil)

type commithook struct {
	nextPushAttempt      time.Time
	lastSuccess          time.Time
	nextHeadIncomingTime time.Time
	lgr                  atomic.Value

	// As a primary, the last time the standby answered a push or a
	// heartbeat. As a standby, the last time the primary committed to us.
	lastContact time.Time
	// Heartbeat failure logging is debounced. heartbeatFailingSince is
	// zero while heartbeats are succeeding. The first failure is logged
	// immediately and later ones at most every
	// heartbeatFailureLogInterval, with a count of the failures in between.
	heartbeatFailingSince     time.Time
	nextHeartbeatFailureLog   time.Time
	unloggedHeartbeatFailures int

	currentError *string
	cond         *sync.Cond
	rootLgr      *logrus.Entry
	// When we first start replicating to the destination, we lazily
	// instantiate the remote and we do not treat failures as terminal.
	destDBF func(context.Context) (*doltdb.DoltDB, error)
	// This database, which we are replicating from. In our current
	// configuration, it is local to this server process.
	srcDB *doltdb.DoltDB
	// The standby replica to which the new root gets replicated.
	destDB *doltdb.DoltDB

	sqlCtxFactory SqlContextFactory
	// waitNotify is set by controller when it needs to track whether the
	// commithooks are caught up with replicating to the standby.
	waitNotify      func()
	cancelReplicate func()

	remotename string
	tempDir    string
	remoteurl  string
	dbname     string
	role       Role
	// |mu| must be held for all accesses.
	progressNotifier ProgressNotifier

	wg             sync.WaitGroup
	mu             sync.Mutex
	running        bool
	shutdown       atomic.Bool
	lastPushedHead hash.Hash
	nextHead       hash.Hash

	// If this is true, the waitF returned by Execute() will fast fail if
	// we are not already caught up, instead of blocking on a successCh
	// actually indicated we are caught up. This is set to by a call to
	// NotifyWaitFailed(), an optional interface on CommitHook.
	fastFailReplicationWait bool

	// Circuit breaker probe scheduling. While fastFailReplicationWait is
	// true, most commits fast-fail their replication wait. Periodically we
	// let one commit through as a real wait (a "probe"); if it replicates
	// within the ack timeout, we close the breaker. nextProbeAt is the
	// earliest time the next probe may be issued. probeBudget is the most
	// recently observed replication-wait timeout. We learn it by observation
	// so that we appropriately space probes without needing to plumb the
	// dolt_cluster_ack_writes_timeout_secs sysvar into the hook.
	nextProbeAt time.Time
	probeBudget time.Duration
	// heartbeatTimeout bounds each heartbeat RPC. It is overridable in tests.
	heartbeatTimeout time.Duration
	// destDBOpenTimeout bounds opening the standby's database. It is
	// overridable in tests.
	destDBOpenTimeout time.Duration
	// nowFunc returns the current time. It is time.Now in production and is
	// overridable in tests to make probe scheduling deterministic.
	nowFunc func() time.Time
}

var errDestDBRootHashMoved error = errors.New("cluster/commithook: standby replication: destination database root hash moved during our write, while it is assumed we are the only writer.")

var errHeartbeatRejected error = errors.New("standby did not accept the heartbeat commit")

const defaultHeartbeatTimeout = 5 * time.Second

// Opening the standby resolves its name, establishes a connection and
// authenticates, so it gets longer than a heartbeat RPC over an established
// connection. The replicate thread waits on the open, and new writes do not
// cancel it, so keep this short.
const defaultDestDBOpenTimeout = 15 * time.Second

const heartbeatFailureLogInterval = 1 * time.Minute

const logFieldThread = "thread"
const logFieldRole = "role"

func newCommitHook(lgr *logrus.Logger, remotename, remoteurl, dbname string, role Role, destDBF func(context.Context) (*doltdb.DoltDB, error), srcDB *doltdb.DoltDB, tempDir string) *commithook {
	var ret commithook
	ret.rootLgr = lgr.WithField(logFieldThread, "Standby Replication - "+dbname+" to "+remotename)
	ret.lgr.Store(ret.rootLgr.WithField(logFieldRole, string(role)))
	ret.remotename = remotename
	ret.remoteurl = remoteurl
	ret.dbname = dbname
	ret.role = role
	ret.destDBF = destDBF
	ret.srcDB = srcDB
	ret.tempDir = tempDir
	ret.nowFunc = time.Now
	ret.heartbeatTimeout = defaultHeartbeatTimeout
	ret.destDBOpenTimeout = defaultDestDBOpenTimeout
	ret.cond = sync.NewCond(&ret.mu)
	return &ret
}

func (h *commithook) Run(bt *sql.BackgroundThreads, ctxF SqlContextFactory) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.running {
		return fmt.Errorf("cluster/commithook: replication of %s to %s is already running", h.dbname, h.remotename)
	}
	h.running = true
	h.sqlCtxFactory = ctxF
	return bt.Add("Standby Replication - "+h.dbname+" to "+h.remotename, h.run)
}

func (h *commithook) run(ctx context.Context) {
	// The hook comes up attempting to replicate the current head.
	h.logger().Tracef("cluster/commithook: background thread: running.")
	h.wg.Add(2)
	go h.replicate(ctx)
	go h.tick(ctx)
	<-ctx.Done()
	h.logger().Tracef("cluster/commithook: background thread: requested shutdown, signaling replication thread.")
	h.mu.Lock()
	if h.cancelReplicate != nil {
		h.cancelReplicate()
		h.cancelReplicate = nil
	}
	h.cond.Signal()
	h.mu.Unlock()
	h.wg.Wait()
	h.logger().Tracef("cluster/commithook: background thread: completed.")
}

func (h *commithook) replicate(ctx context.Context) {
	defer h.wg.Done()
	defer h.logger().Tracef("cluster/commithook: background thread: replicate: shutdown.")
	h.mu.Lock()
	defer h.mu.Unlock()
	// Only this thread uses |h.destDB|, so it closes it on the way out.
	defer func() {
		if h.destDB != nil {
			_ = h.destDB.Close()
			h.destDB = nil
		}
	}()
	shouldHeartbeat := false
	for !h.shutdown.Load() {
		lgr := h.logger()
		// Shutdown for context canceled.
		if ctx.Err() != nil {
			lgr.Tracef("cluster/commithook replicate thread exiting; saw ctx.Err(): %v", ctx.Err())
			if h.shouldReplicate() {
				// attempt a last true-up of our standby as we shutdown
				// TODO: context.WithDeadline based on config / convention?
				h.attemptReplicate(context.Background())
			}
			return
		}
		if h.primaryNeedsInit() {
			lgr.Tracef("cluster/commithook: fetching current head.")
			func() {
				sqlCtx, err := h.sqlCtxFactory(ctx)
				if err != nil {
					lgr.Warningf("standby replication thread failed to load database root: could not create sql.Context: %v", err)
					return
				}
				defer sql.SessionEnd(sqlCtx.Session)
				sql.SessionCommandBegin(sqlCtx.Session)
				defer sql.SessionCommandEnd(sqlCtx.Session)

				// When the replicate thread comes up, it attempts to replicate the current head.
				datasDB := doltdb.ExposeDatabaseFromDoltDB(h.srcDB)
				cs := datas.ChunkStoreFromDatabase(datasDB)
				h.nextHead, err = cs.Root(sqlCtx)
				if err != nil {
					// TODO: if err != nil, something is really wrong; should shutdown or backoff.
					lgr.Warningf("standby replication thread failed to load database root: %v", err)
					h.nextHead = hash.Hash{}
				}

				// We do not know when this head was written, but we
				// are starting to try to replicate it now.
				h.nextHeadIncomingTime = time.Now()
			}()
		} else if h.shouldReplicate() {
			h.attemptReplicate(ctx)
			shouldHeartbeat = false
		} else {
			lgr.Tracef("cluster/commithook: background thread: waiting for signal.")
			if h.waitNotify != nil {
				h.waitNotify()
			}
			caughtUp := h.isCaughtUp()
			if caughtUp {
				h.fastFailReplicationWait = false

				// If we ABA on h.nextHead, so that it gets set
				// to one value, then another, then back to the
				// first, then the setter for B can make an
				// outstanding wait while we are replicating
				// the first set to A. We can be back to
				// nextHead == A by the time we complete
				// replicating the first A and we will have the
				// outstanding waiter for the work for B but we
				// will be fully quiesced. We make sure to
				// notify B of success here.
				if h.progressNotifier.HasWaiters() {
					a := h.progressNotifier.BeginAttempt()
					h.progressNotifier.RecordSuccess(a)
				}
			}
			if shouldHeartbeat {
				h.attemptHeartbeat(ctx)

				// attemptHeartbeat releases |h.mu| for part of
				// its work. We could miss a shutdown signal
				// here, but the shutdown signal is always
				// delivered after the shared Context is
				// canceled. We check the context again here so
				// that we don't fail to shutdown if we miss a
				// shutdown signal.
				if ctx.Err() != nil {
					continue
				}
			} else if caughtUp {
				shouldHeartbeat = true
			}
			h.cond.Wait()
			lgr.Tracef("cluster/commithook: background thread: woken up.")
		}
	}
}

// called with h.mu locked.
func (h *commithook) shouldReplicate() bool {
	if h.isCaughtUp() {
		return false
	}
	return (h.nextPushAttempt == (time.Time{}) || time.Now().After(h.nextPushAttempt))
}

// called with h.mu locked. Returns true if the standby is true-d up, false
// otherwise. Different from shouldReplicate() in that it does not care about
// nextPushAttempt, for example. Used in Controller.waitForReplicate.
func (h *commithook) isCaughtUp() bool {
	if h.role != RolePrimary {
		return true
	}
	if h.nextHead == (hash.Hash{}) {
		return false
	}
	return h.nextHead == h.lastPushedHead
}

// called with h.mu locked.
func (h *commithook) primaryNeedsInit() bool {
	return h.role == RolePrimary && h.nextHead == (hash.Hash{})
}

// Called by the replicate thread to periodically heartbeat liveness to a
// standby if we are a primary. The heartbeat commits the standby's current
// root over itself, so it does not change either database. Its result is
// reported through status(): a failure sets currentError and a success clears
// it and updates lastContact.
//
// preconditions: h.mu is locked and shouldReplicate() returned false.
func (h *commithook) attemptHeartbeat(ctx context.Context) {
	if h.role != RolePrimary {
		return
	}
	head := h.lastPushedHead
	if head.IsEmpty() {
		return
	}
	destDB := h.destDB
	parentCtx := ctx
	ctx, h.cancelReplicate = context.WithCancel(ctx)
	defer func() {
		if h.cancelReplicate != nil {
			h.cancelReplicate()
		}
		h.cancelReplicate = nil
	}()
	timeout := h.heartbeatTimeout
	// We do not take a sql.Context here. Our
	// sql Session lifecycle events are for
	// accessing srcDB, not destDB.
	h.mu.Unlock()
	var err error
	if destDB == nil {
		destDB, err = h.openDestDB(ctx)
		if err != nil {
			destDB = nil
			err = fmt.Errorf("error fetching destDB: %w", err)
		}
	}
	if err == nil {
		datasDB := doltdb.ExposeDatabaseFromDoltDB(destDB)
		cs := datas.ChunkStoreFromDatabase(datasDB)
		hbCtx, cancel := context.WithTimeout(ctx, timeout)
		var ok bool
		// This is the round trip heartbeat. Setting head to itself is always a no-op.
		ok, err = cs.Commit(hbCtx, head, head)
		cancel()
		if err == nil && !ok {
			err = errHeartbeatRejected
		}
	}
	h.mu.Lock()
	// Keep a destDB we opened. As after a failed push, close it after a
	// failed heartbeat so that the next attempt opens the standby again.
	if destDB != nil {
		h.destDB = destDB
		if err != nil {
			h.closeDestDBWithLock(destDB)
		}
	}
	// Do not report a heartbeat that was canceled by shutdown, or one for a
	// head we are no longer responsible for because our role changed.
	if h.shutdown.Load() || parentCtx.Err() != nil || h.role != RolePrimary || h.lastPushedHead != head {
		return
	}
	if err == nil {
		h.currentError = nil
		h.recordContactWithLock()
	} else {
		h.currentError = new(string)
		*h.currentError = fmt.Sprintf("heartbeat to standby failed: %v", err)
		h.recordHeartbeatFailureWithLock(err)
	}
}

// recordContactWithLock records that the standby answered us just now. The
// caller must hold h.mu.
func (h *commithook) recordContactWithLock() {
	now := h.nowFunc()
	h.lastContact = now
	if !h.heartbeatFailingSince.IsZero() {
		h.logger().Infof("cluster/commithook: standby is reachable again after heartbeats failed for %v", now.Sub(h.heartbeatFailingSince).Round(time.Second))
	}
	h.resetHeartbeatFailuresWithLock()
}

// recordHeartbeatFailureWithLock logs a failed heartbeat, debounced. The
// caller must hold h.mu.
func (h *commithook) recordHeartbeatFailureWithLock(err error) {
	now := h.nowFunc()
	lgr := h.logger()
	if h.heartbeatFailingSince.IsZero() {
		h.heartbeatFailingSince = now
		h.nextHeartbeatFailureLog = now.Add(heartbeatFailureLogInterval)
		lgr.Warnf("cluster/commithook: heartbeat to standby failed: %v", err)
		return
	}
	h.unloggedHeartbeatFailures++
	if now.Before(h.nextHeartbeatFailureLog) {
		return
	}
	lgr.Warnf("cluster/commithook: heartbeat to standby has been failing for %v; %d failures since the last report: %v", now.Sub(h.heartbeatFailingSince).Round(time.Second), h.unloggedHeartbeatFailures, err)
	h.nextHeartbeatFailureLog = now.Add(heartbeatFailureLogInterval)
	h.unloggedHeartbeatFailures = 0
}

// The caller must hold h.mu.
func (h *commithook) resetHeartbeatFailuresWithLock() {
	h.heartbeatFailingSince = time.Time{}
	h.nextHeartbeatFailureLog = time.Time{}
	h.unloggedHeartbeatFailures = 0
}

// Called by the replicate thread to push the nextHead to the destDB and set
// its root to the new value.
//
// preconditions: h.mu is locked and shouldReplicate() returned true.
// when this function returns, h.mu is locked.
func (h *commithook) attemptReplicate(ctx context.Context) {
	lgr := h.logger()
	toPush := h.nextHead
	incomingTime := h.nextHeadIncomingTime
	destDB := h.destDB
	ctx, h.cancelReplicate = context.WithCancel(ctx)
	defer func() {
		if h.cancelReplicate != nil {
			h.cancelReplicate()
		}
		h.cancelReplicate = nil
	}()
	attempt := h.progressNotifier.BeginAttempt()
	defer h.progressNotifier.RecordFailure(attempt)
	h.mu.Unlock()

	sqlCtx, err := h.sqlCtxFactory(ctx)
	if err != nil {
		h.mu.Lock()
		h.currentError = new(string)
		*h.currentError = fmt.Sprintf("could not replicate to standby: error creating sql.Context: %v.", err)
		lgr.Warnf("cluster/commithook: could not replicate to standby: error creating sql.Context: %v.", err)
		if toPush == h.nextHead {
			h.nextPushAttempt = time.Now().Add(1 * time.Second)
		}
		return
	}
	defer sql.SessionEnd(sqlCtx.Session)
	sql.SessionCommandBegin(sqlCtx.Session)
	defer sql.SessionCommandEnd(sqlCtx.Session)

	if destDB == nil {
		lgr.Tracef("cluster/commithook: attempting to fetch destDB.")
		var err error
		destDB, err = h.openDestDB(sqlCtx)
		if err != nil {
			h.mu.Lock()
			h.currentError = new(string)
			*h.currentError = fmt.Sprintf("could not replicate to standby: error fetching destDB: %v", err)
			lgr.Warnf("cluster/commithook: could not replicate to standby: error fetching destDB: %v.", err)
			// TODO: We could add some backoff here.
			if toPush == h.nextHead {
				h.nextPushAttempt = time.Now().Add(1 * time.Second)
			}
			return
		}
		lgr.Tracef("cluster/commithook: fetched destDB")
		h.mu.Lock()
		h.destDB = destDB
		h.mu.Unlock()
	}

	lgr.Tracef("cluster/commithook: pushing chunks for root hash %v to destDB", toPush.String())
	err = destDB.PullChunks(sqlCtx, h.tempDir, h.srcDB, []hash.Hash{toPush}, nil, nil)
	if err == nil {
		lgr.Tracef("cluster/commithook: successfully pushed chunks, setting root")
		datasDB := doltdb.ExposeDatabaseFromDoltDB(destDB)
		cs := datas.ChunkStoreFromDatabase(datasDB)
		var curRootHash hash.Hash
		if err = cs.Rebase(sqlCtx); err == nil {
			if curRootHash, err = cs.Root(sqlCtx); err == nil {
				var ok bool
				ok, err = cs.Commit(sqlCtx, toPush, curRootHash)
				if err == nil && !ok {
					err = errDestDBRootHashMoved
				}
			}
		}
	}

	h.mu.Lock()
	if h.role == RolePrimary {
		if err == nil {
			h.currentError = nil
			lgr.Tracef("cluster/commithook: successfully Committed chunks on destDB")
			h.lastPushedHead = toPush
			h.lastSuccess = incomingTime
			h.recordContactWithLock()
			h.nextPushAttempt = time.Time{}
			h.progressNotifier.RecordSuccess(attempt)
		} else {
			h.currentError = new(string)
			*h.currentError = fmt.Sprintf("failed to commit chunks on destDB: %v", err)
			lgr.Warnf("cluster/commithook: failed to commit chunks on destDB: %v", err)
			h.closeDestDBWithLock(destDB)
			// add some delay if a new head didn't come in while we were pushing.
			if toPush == h.nextHead {
				// TODO: We could add some backoff here.
				h.nextPushAttempt = time.Now().Add(1 * time.Second)
			}
		}
	}
}

// openDestDB opens the standby's database, bounded by h.destDBOpenTimeout
// rather than the heartbeat timeout. Call it without holding h.mu.
func (h *commithook) openDestDB(ctx context.Context) (*doltdb.DoltDB, error) {
	openCtx, cancel := context.WithTimeout(ctx, h.destDBOpenTimeout)
	defer cancel()
	return h.destDBF(openCtx)
}

// closeDestDBWithLock closes |destDB| if it is still h.destDB, so the next push
// or heartbeat reopens the standby's database. The caller must hold h.mu.
func (h *commithook) closeDestDBWithLock(destDB *doltdb.DoltDB) {
	if h.destDB == destDB {
		h.destDB = nil
		_ = destDB.Close()
	}
}

func (h *commithook) status() (replicationLag *time.Duration, lastUpdate *time.Time, lastContact *time.Time, currentErr *string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.role == RolePrimary {
		if h.lastPushedHead != (hash.Hash{}) {
			replicationLag = new(time.Duration)
			if h.nextHead != h.lastPushedHead {
				// We return the wallclock time between now and the last time we were
				// successful. If h.nextHeadIncomingTime is significantly earlier than
				// time.Now(), because the server has not received a write in a long
				// time, then this metric may report a high number when the number of
				// seconds of writes outstanding could actually be much smaller.
				// Operationally, failure to replicate a write for a long time is a
				// problem that merits investigation, regardless of how many pending
				// writes are failing to replicate.
				*replicationLag = time.Now().Sub(h.lastSuccess)
			}
		}

	}

	if h.lastSuccess != (time.Time{}) {
		lastUpdate = new(time.Time)
		*lastUpdate = h.lastSuccess
	}

	if h.lastContact != (time.Time{}) {
		lastContact = new(time.Time)
		*lastContact = h.lastContact
	}

	currentErr = h.currentError

	return
}

func (h *commithook) logger() *logrus.Entry {
	return h.lgr.Load().(*logrus.Entry)
}

// TODO: Would be more efficient to only tick when we have outstanding work...
func (h *commithook) tick(ctx context.Context) {
	defer h.wg.Done()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for !h.shutdown.Load() {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.cond.Signal()
		}
	}
}

func (h *commithook) databaseWasDropped() {
	h.shutdown.Store(true)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cancelReplicate != nil {
		h.cancelReplicate()
		h.cancelReplicate = nil
	}
	h.cond.Signal()
}

func (h *commithook) recordSuccessfulRemoteSrvCommit() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.role != RoleStandby {
		return
	}
	h.lastSuccess = time.Now()
	h.lastContact = h.lastSuccess
	h.currentError = nil
}

func (h *commithook) setRole(role Role) {
	h.mu.Lock()
	defer h.mu.Unlock()
	// Reset head-to-push and timers here. When we transition into Primary,
	// the replicate() loop will take these from the current chunk store.
	h.currentError = nil
	h.nextHead = hash.Hash{}
	h.lastPushedHead = hash.Hash{}
	h.lastSuccess = time.Time{}
	h.lastContact = time.Time{}
	h.resetHeartbeatFailuresWithLock()
	h.nextPushAttempt = time.Time{}
	h.nextProbeAt = time.Time{}
	h.probeBudget = 0
	h.role = role
	h.lgr.Store(h.rootLgr.WithField(logFieldRole, string(role)))
	if h.cancelReplicate != nil {
		h.cancelReplicate()
		h.cancelReplicate = nil
	}
	if role == RoleDetectedBrokenConfig {
		h.currentError = &errDetectedBrokenConfigStr
	}
	h.cond.Signal()
}

func (h *commithook) setWaitNotify(f func()) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if f != nil {
		if h.waitNotify != nil {
			return false
		}
		f()
	}
	h.waitNotify = f
	return true
}

var errDetectedBrokenConfigStr = "error: more than one server was configured as primary in the same epoch. this server has stopped accepting writes. choose a primary in the cluster and call dolt_assume_cluster_role() on servers in the cluster to start replication at a higher epoch"

// Execute on this commithook updates the target root hash we're attempting to
// replicate and wakes the replication thread.
func (h *commithook) Execute(ctx context.Context, ds datas.Dataset, db *doltdb.DoltDB) (func(context.Context) error, error) {
	lgr := h.logger()
	lgr.Tracef("cluster/commithook: Execute called post commit")
	root, err := db.NomsRoot(ctx)
	if err != nil {
		lgr.Errorf("cluster/commithook: Execute: error retrieving local database root: %v", err)
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	lgr = h.logger()
	if h.role != RolePrimary {
		lgr.Warnf("cluster/commithook received commit callback for a commit on %s, but we are not role primary; not replicating the commit, which is likely to be lost.", ds.ID())
		return nil, nil
	}
	if root != h.nextHead {
		lgr.Tracef("signaling replication thread to push new head: %v", root.String())
		h.nextHeadIncomingTime = time.Now()
		h.nextHead = root
		h.nextPushAttempt = time.Time{}
		h.cond.Signal()
	}
	var waitF func(context.Context) error
	if !h.isCaughtUp() {
		now := h.nowFunc()
		if h.fastFailReplicationWait && now.Before(h.nextProbeAt) {
			// The breaker is open and it is not yet time to probe;
			// fast-fail this commit's replication wait.
			waitF = func(ctx context.Context) error {
				return fmt.Errorf("circuit breaker for replication to %s/%s is open. this commit did not necessarily replicate successfully.", h.remotename, h.dbname)
			}
		} else {
			// Either the breaker is closed and this is a normal
			// replication wait, or the breaker is open and this commit
			// is our periodic probe. In both cases we block on real
			// replication progress.
			//
			// If we are probing, push nextProbeAt out now, before we
			// release h.mu, so that a burst of commits arriving at the
			// probe boundary do not all become probes. The wait closure
			// refines nextProbeAt when it completes.
			probing := h.fastFailReplicationWait
			if probing {
				h.nextProbeAt = now.Add(h.probeBudget)
			}
			start := now
			inner := h.progressNotifier.Wait()
			waitF = func(ctx context.Context) error {
				err := inner(ctx)
				h.mu.Lock()
				defer h.mu.Unlock()
				if err == nil {
					// Replication made progress within the ack
					// timeout. If this was a probe, close the
					// breaker.
					if probing {
						h.fastFailReplicationWait = false
					}
				} else if errors.Is(err, doltdb.ErrReplicationWaitFailed) {
					// We waited the full ack timeout without seeing
					// progress. Learn that budget by observation and
					// use it to schedule the next probe.
					end := h.nowFunc()
					h.probeBudget = end.Sub(start)
					h.nextProbeAt = end.Add(h.probeBudget)
				}
				return err
			}
		}
	}
	return waitF, nil
}

func (h *commithook) NotifyWaitFailed() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.fastFailReplicationWait = true
}

func (h *commithook) ExecuteForWorkingSets() bool {
	return true
}

func (h *commithook) ExecuteForReplicaWrite() bool {
	return false
}
