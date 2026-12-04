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

package cluster

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

func TestCommitHookStartsNotCaughtUp(t *testing.T) {
	srcEnv := dtestutils.CreateTestEnv()
	ctx := context.Background()
	t.Cleanup(func() {
		srcEnv.Close()
	})
	destEnv := dtestutils.CreateTestEnv()
	t.Cleanup(func() {
		destEnv.Close()
	})

	hook := newCommitHook(logrus.StandardLogger(), "origin", "https://localhost:50051/mydb", "mydb", RolePrimary, func(context.Context) (*doltdb.DoltDB, error) {
		return destEnv.DoltDB(ctx), nil
	}, srcEnv.DoltDB(ctx), t.TempDir())

	require.False(t, hook.isCaughtUp())
}

func TestCommitHookReopensDestDBAfterFailedPush(t *testing.T) {
	srcEnv := dtestutils.CreateTestEnv()
	ctx := context.Background()
	t.Cleanup(func() {
		srcEnv.Close()
	})

	opens := 0
	hook := newCommitHook(logrus.StandardLogger(), "origin", "https://localhost:50051/mydb", "mydb", RolePrimary, func(ctx context.Context) (*doltdb.DoltDB, error) {
		opens++
		return doltdb.LoadDoltDB(ctx, types.Format_DOLT, doltdb.InMemDoltDB, filesys.LocalFS)
	}, srcEnv.DoltDB(ctx), t.TempDir())
	hook.sqlCtxFactory = func(context.Context) (*sql.Context, error) {
		return sql.NewEmptyContext(), nil
	}

	hook.mu.Lock()
	defer hook.mu.Unlock()
	// The source does not have this head, so pushing it fails.
	hook.nextHead = hash.Of([]byte("missing"))
	hook.attemptReplicate(ctx)
	require.NotNil(t, hook.currentError)
	require.Nil(t, hook.destDB)

	hook.attemptReplicate(ctx)
	require.Equal(t, 2, opens)
}

// fakeClock is a manually-advanced clock used to make the commithook's probe
// scheduling deterministic in tests. It is safe for concurrent use because the
// wait closure reads it from a separate goroutine.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// failWait deterministically simulates a replication wait that times out after
// the ack timeout: it runs waitF, advances the clock by budget, then cancels
// the context with doltdb.ErrReplicationWaitFailed exactly as the ack-writes
// machinery does. The clock is advanced before the cancel, and the closure only
// reads its end time after the context is canceled, so the observed budget is
// deterministic.
func failWait(c *fakeClock, waitF func(context.Context) error, budget time.Duration) error {
	ctx, cancel := context.WithCancelCause(context.Background())
	errc := make(chan error, 1)
	go func() {
		errc <- waitF(ctx)
	}()
	c.advance(budget)
	cancel(doltdb.ErrReplicationWaitFailed)
	return <-errc
}

// progressWait deterministically simulates a replication push completing within
// the ack timeout: it runs waitF and delivers replication progress via the
// progress notifier. The waiter's channel is registered synchronously in
// Execute before waitF is run here, so RecordSuccess reliably wakes it.
func progressWait(hook *commithook, waitF func(context.Context) error) error {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(context.Canceled)
	errc := make(chan error, 1)
	go func() {
		errc <- waitF(ctx)
	}()
	hook.mu.Lock()
	a := hook.progressNotifier.BeginAttempt()
	hook.progressNotifier.RecordSuccess(a)
	hook.mu.Unlock()
	return <-errc
}

// TestCommitHookCircuitBreakerClosesWhileBusy proves the circuit breaker can
// close once replication is progressing within the ack timeout, even though the
// replication thread never fully quiesces because writes keep arriving.
//
// The hook is a primary that has never fully trued up its standby, so it is
// never "caught up" for the duration of the test. We drive Execute() directly
// and simulate replication *progress* (a completed push) without ever marking
// ourselves caught up, modeling a continuously-written-to primary.
//
// Before the probe change, once the breaker opened it could only close when the
// replication thread fully quiesced (nextHead == lastPushedHead), which never
// happens here -- so every subsequent commit fast-failed forever and the final
// probe assertion (require.NoError) fails. That is the red/green boundary.
func TestCommitHookCircuitBreakerClosesWhileBusy(t *testing.T) {
	srcEnv := dtestutils.CreateTestEnv()
	ctx := context.Background()
	t.Cleanup(func() { srcEnv.Close() })
	destEnv := dtestutils.CreateTestEnv()
	t.Cleanup(func() { destEnv.Close() })

	clock := &fakeClock{t: time.Unix(1000, 0)}

	hook := newCommitHook(logrus.StandardLogger(), "origin", "https://localhost:50051/mydb", "mydb", RolePrimary, func(context.Context) (*doltdb.DoltDB, error) {
		return destEnv.DoltDB(ctx), nil
	}, srcEnv.DoltDB(ctx), t.TempDir())
	hook.nowFunc = clock.now

	// A primary that has never pushed is not caught up, and stays that way
	// for the whole test: we never set lastPushedHead, so we model writes
	// that arrive faster than the standby fully trues up.
	require.False(t, hook.isCaughtUp())

	const ackBudget = 5 * time.Second

	// 1. The first commit's replication wait times out. In production this is
	//    what opens the breaker: the wait returns ErrReplicationWaitFailed and
	//    the ack-writes machinery then calls NotifyWaitFailed().
	waitF, err := hook.Execute(ctx, datas.Dataset{}, srcEnv.DoltDB(ctx))
	require.NoError(t, err)
	require.NotNil(t, waitF)
	require.ErrorIs(t, failWait(clock, waitF, ackBudget), doltdb.ErrReplicationWaitFailed)
	hook.NotifyWaitFailed()

	hook.mu.Lock()
	require.True(t, hook.fastFailReplicationWait)
	probeAt := hook.nextProbeAt
	hook.mu.Unlock()
	// The probe was scheduled in the future, spaced by the observed budget.
	require.True(t, probeAt.After(clock.now()))

	// 2. While the breaker is open and before the next probe is due, commits
	//    fast-fail immediately without blocking, even given a live context.
	waitF, err = hook.Execute(ctx, datas.Dataset{}, srcEnv.DoltDB(ctx))
	require.NoError(t, err)
	require.NotNil(t, waitF)
	require.Error(t, waitF(context.Background()))

	// 3. Advance the clock past the scheduled probe time.
	clock.set(probeAt.Add(time.Nanosecond))

	// 4. The next commit is issued as a real probe. Replication makes progress
	//    (a push completes) but we never mark ourselves caught up. The probe
	//    observes that progress within the ack timeout and closes the breaker.
	waitF, err = hook.Execute(ctx, datas.Dataset{}, srcEnv.DoltDB(ctx))
	require.NoError(t, err)
	require.NotNil(t, waitF)
	require.NoError(t, progressWait(hook, waitF))

	// The improvement: the breaker is closed even though we never fully
	// quiesced.
	require.False(t, hook.isCaughtUp())
	hook.mu.Lock()
	require.False(t, hook.fastFailReplicationWait)
	hook.mu.Unlock()

	// 5. With the breaker closed, subsequent commits block on real progress
	//    again rather than fast-failing.
	waitF, err = hook.Execute(ctx, datas.Dataset{}, srcEnv.DoltDB(ctx))
	require.NoError(t, err)
	require.NotNil(t, waitF)
	require.ErrorIs(t, failWait(clock, waitF, ackBudget), doltdb.ErrReplicationWaitFailed)
}

// TestCommitHookReplicateClosesDestDB checks that the replicate thread closes the destination it fetched when it
// exits, as it does when the database is dropped.
func TestCommitHookReplicateClosesDestDB(t *testing.T) {
	ctx := context.Background()
	srcEnv := dtestutils.CreateTestEnv()
	t.Cleanup(func() { srcEnv.Close() })
	destDB, err := doltdb.LoadDoltDBWithParams(ctx, types.Format_DOLT, "file://"+t.TempDir(), filesys.LocalFS, map[string]interface{}{
		dbfactory.DisableSingletonCacheParam: "true",
	})
	require.NoError(t, err)

	hook := newCommitHook(logrus.StandardLogger(), "origin", "https://localhost:50051/mydb", "mydb", RolePrimary, func(context.Context) (*doltdb.DoltDB, error) {
		return destDB, nil
	}, srcEnv.DoltDB(ctx), t.TempDir())
	hook.destDB = destDB // as fetched by an earlier push
	hook.databaseWasDropped()
	hook.wg.Add(1)
	hook.replicate(ctx)

	require.Nil(t, hook.destDB)
	_, err = destDB.GetBranches(ctx)
	require.ErrorIs(t, err, chunks.ErrStoreClosed)
}

// heartbeatTestHook returns a primary commithook which is caught up to a
// standby stored in a local directory. Each call to the hook's destDBF opens
// the standby again, or returns the error in |*openErr| if it is set.
func heartbeatTestHook(t *testing.T, lgr *logrus.Logger, clock *fakeClock, openErr *error) *commithook {
	ctx := context.Background()
	srcEnv := dtestutils.CreateTestEnv()
	t.Cleanup(func() { srcEnv.Close() })

	destURL := "file://" + t.TempDir()
	open := func(ctx context.Context) (*doltdb.DoltDB, error) {
		return doltdb.LoadDoltDBWithParams(ctx, types.Format_DOLT, destURL, filesys.LocalFS, map[string]interface{}{
			dbfactory.DisableSingletonCacheParam: "true",
		})
	}
	destDB, err := open(ctx)
	require.NoError(t, err)
	require.NoError(t, destDB.WriteEmptyRepo(ctx, "main", "test", "test@example.com"))
	destRoot, err := destDB.NomsRoot(ctx)
	require.NoError(t, err)
	require.NoError(t, destDB.Close())

	hook := newCommitHook(lgr, "origin", "https://localhost:50051/mydb", "mydb", RolePrimary, func(ctx context.Context) (*doltdb.DoltDB, error) {
		if *openErr != nil {
			return nil, *openErr
		}
		return open(ctx)
	}, srcEnv.DoltDB(ctx), t.TempDir())
	hook.nowFunc = clock.now
	hook.nextHead = destRoot
	hook.lastPushedHead = destRoot
	t.Cleanup(func() {
		if hook.destDB != nil {
			hook.destDB.Close()
		}
	})
	return hook
}

// TestCommitHookHeartbeatReportsStatus checks that an idle primary's
// heartbeats to its standby are reported in its status: a failed heartbeat
// sets the current error and a successful one clears it and updates the
// last contact time.
func TestCommitHookHeartbeatReportsStatus(t *testing.T) {
	ctx := context.Background()
	lgr, _ := logtest.NewNullLogger()
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	var openErr error
	hook := heartbeatTestHook(t, lgr, clock, &openErr)
	hook.mu.Lock()
	defer hook.mu.Unlock()

	// The heartbeat opens the standby, since no push has opened it yet.
	hook.attemptHeartbeat(ctx)
	require.Nil(t, hook.currentError)
	require.NotNil(t, hook.destDB)
	require.Equal(t, clock.now(), hook.lastContact)

	// The standby cannot be reached.
	contacted := clock.now()
	clock.advance(time.Second)
	hook.closeDestDBWithLock(hook.destDB)
	openErr = errors.New("connection refused")
	hook.attemptHeartbeat(ctx)
	require.NotNil(t, hook.currentError)
	require.Contains(t, *hook.currentError, "heartbeat to standby failed")
	require.Contains(t, *hook.currentError, "connection refused")
	require.Equal(t, contacted, hook.lastContact)

	require.Nil(t, hook.destDB)
	lag, lastUpdate, lastContact, currentErr := statusWithLock(hook)
	// A failed heartbeat does not change the replication lag of an idle primary.
	require.Equal(t, time.Duration(0), *lag)
	require.Nil(t, lastUpdate)
	require.Equal(t, contacted, *lastContact)
	require.Equal(t, hook.currentError, currentErr)

	// The standby is healthy again.
	openErr = nil
	clock.advance(time.Second)
	hook.attemptHeartbeat(ctx)
	require.Nil(t, hook.currentError)
	require.Equal(t, clock.now(), hook.lastContact)

	// Changing role forgets the last contact.
	hook.mu.Unlock()
	hook.setRole(RoleStandby)
	hook.mu.Lock()
	_, _, lastContact, _ = statusWithLock(hook)
	require.Nil(t, lastContact)
}

// TestCommitHookHeartbeatOpensStandbyBeyondTimeout checks that a heartbeat
// which must open the standby again gives the open longer than one heartbeat
// timeout. Otherwise, a standby which takes longer than that to connect to
// is never reached again while the primary is idle.
func TestCommitHookHeartbeatOpensStandbyBeyondTimeout(t *testing.T) {
	ctx := context.Background()
	lgr, _ := logtest.NewNullLogger()
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	var openErr error
	hook := heartbeatTestHook(t, lgr, clock, &openErr)
	hook.heartbeatTimeout = 10 * time.Millisecond
	open := hook.destDBF
	hook.destDBF = func(ctx context.Context) (*doltdb.DoltDB, error) {
		time.Sleep(10 * hook.heartbeatTimeout)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return open(ctx)
	}
	hook.mu.Lock()
	defer hook.mu.Unlock()

	hook.attemptHeartbeat(ctx)
	require.Nil(t, hook.currentError)
	require.NotNil(t, hook.destDB)
	require.Equal(t, clock.now(), hook.lastContact)
}

// TestCommitHookHeartbeatFailureLogging checks that a run of failed
// heartbeats logs its first failure at once, then at most once per
// heartbeatFailureLogInterval, and logs when the standby answers again.
func TestCommitHookHeartbeatFailureLogging(t *testing.T) {
	ctx := context.Background()
	lgr, logs := logtest.NewNullLogger()
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	openErr := errors.New("connection refused")
	hook := heartbeatTestHook(t, lgr, clock, &openErr)
	hook.mu.Lock()
	defer hook.mu.Unlock()

	heartbeatEvery := func(d time.Duration, n int) {
		for i := 0; i < n; i++ {
			clock.advance(d)
			hook.attemptHeartbeat(ctx)
		}
	}
	requireLogs := func(level logrus.Level, contains ...string) {
		t.Helper()
		entries := logs.AllEntries()
		require.Len(t, entries, 1)
		require.Equal(t, level, entries[0].Level)
		for _, c := range contains {
			require.Contains(t, entries[0].Message, c)
		}
		logs.Reset()
	}

	heartbeatEvery(time.Second, 1)
	requireLogs(logrus.WarnLevel, "heartbeat to standby failed", "connection refused")

	heartbeatEvery(time.Second, int(heartbeatFailureLogInterval/time.Second)-1)
	require.Empty(t, logs.AllEntries())

	heartbeatEvery(time.Second, 1)
	requireLogs(logrus.WarnLevel, "has been failing for 1m0s", "60 failures since the last report", "connection refused")

	heartbeatEvery(time.Second, 30)
	require.Empty(t, logs.AllEntries())

	openErr = nil
	heartbeatEvery(time.Second, 1)
	requireLogs(logrus.InfoLevel, "reachable again after heartbeats failed for 1m31s")

	heartbeatEvery(time.Second, 5)
	require.Empty(t, logs.AllEntries())

	// A new run of failures logs its first failure at once.
	hook.closeDestDBWithLock(hook.destDB)
	openErr = errors.New("connection reset")
	heartbeatEvery(time.Second, 1)
	requireLogs(logrus.WarnLevel, "heartbeat to standby failed", "connection reset")
}

// TestCommitHookHeartbeatOpenTimeout checks that an open of the standby
// that does not finish is ended by the open timeout and reported.
func TestCommitHookHeartbeatOpenTimeout(t *testing.T) {
	ctx := context.Background()
	lgr, _ := logtest.NewNullLogger()
	clock := &fakeClock{t: time.Unix(1_000_000, 0)}
	var openErr error
	hook := heartbeatTestHook(t, lgr, clock, &openErr)
	hook.destDBOpenTimeout = 10 * time.Millisecond
	hook.destDBF = func(ctx context.Context) (*doltdb.DoltDB, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	hook.mu.Lock()
	defer hook.mu.Unlock()

	hook.attemptHeartbeat(ctx)
	require.NotNil(t, hook.currentError)
	require.Contains(t, *hook.currentError, "error fetching destDB")
	require.Contains(t, *hook.currentError, context.DeadlineExceeded.Error())
	require.Nil(t, hook.destDB)
}

func statusWithLock(h *commithook) (*time.Duration, *time.Time, *time.Time, *string) {
	h.mu.Unlock()
	defer h.mu.Lock()
	return h.status()
}
