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
//
// This file incorporates work covered by the following copyright and
// permission notice:
//
// Copyright 2016 Attic Labs, Inc. All rights reserved.
// Licensed under the Apache License, version 2.0:
// http://www.apache.org/licenses/LICENSE-2.0

package datas

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

func TestLocalDatabase(t *testing.T) {
	suite.Run(t, &LocalDatabaseSuite{})
}

func TestRemoteDatabase(t *testing.T) {
	suite.Run(t, &RemoteDatabaseSuite{})
}

type DatabaseSuite struct {
	suite.Suite
	storage *chunks.TestStorage
	db      *database
	makeDb  func(chunks.ChunkStore) Database
}

type LocalDatabaseSuite struct {
	DatabaseSuite
}

func (suite *LocalDatabaseSuite) SetupTest() {
	suite.storage = &chunks.TestStorage{}
	suite.makeDb = NewDatabase
	suite.db = suite.makeDb(suite.storage.NewViewWithDefaultFormat()).(*database)
}

type RemoteDatabaseSuite struct {
	DatabaseSuite
}

func (suite *RemoteDatabaseSuite) SetupTest() {
	suite.storage = &chunks.TestStorage{}
	suite.makeDb = func(cs chunks.ChunkStore) Database {
		return NewDatabase(cs)
	}
	suite.db = suite.makeDb(suite.storage.NewViewWithDefaultFormat()).(*database)
}

func (suite *DatabaseSuite) TearDownTest() {
	suite.db.Close()
}

func (suite *RemoteDatabaseSuite) TestWriteRefToNonexistentValue() {
	ds, err := suite.db.GetDataset(context.Background(), "foo")
	suite.NoError(err)
	r, err := types.NewRef(types.Bool(true), suite.db.Format())
	suite.NoError(err)
	_, err = CommitValue(context.Background(), suite.db, ds, r)
	suite.Error(err)
}

func (suite *DatabaseSuite) TestWorkingSetUpdateRequiresHead() {
	ctx := context.Background()
	root, err := suite.db.WriteValue(ctx, types.String("working root"))
	suite.Require().NoError(err)
	update := WorkingSetUpdate{
		WorkingSetDS: "workingSets/heads/main",
		WorkingSet: WorkingSetSpec{
			Meta:        &WorkingSetMeta{},
			WorkingRoot: root,
			StagedRoot:  root,
		},
		HeadDS: "refs/heads/main",
	}

	// The head doesn't exist, so neither does the working set afterward
	_, err = suite.db.CommitDatasets(ctx, []DatasetUpdate{update})
	suite.ErrorIs(err, ErrHeadNotFound)
	ws, err := suite.db.GetDataset(ctx, update.WorkingSetDS)
	suite.Require().NoError(err)
	suite.False(ws.HasHead())

	head, err := suite.db.GetDataset(ctx, update.HeadDS)
	suite.Require().NoError(err)
	_, err = CommitValue(ctx, suite.db, head, types.String("initial"))
	suite.Require().NoError(err)
	datasets, err := suite.db.CommitDatasets(ctx, []DatasetUpdate{update})
	suite.Require().NoError(err)
	suite.True(datasets[0].HasHead())
}

func (suite *DatabaseSuite) TestCommitDatasetsAtomic() {
	ctx := context.Background()
	root, err := suite.db.WriteValue(ctx, types.String("working root"))
	suite.Require().NoError(err)
	var updates []DatasetUpdate
	for _, name := range []string{
		"a",
		"b",
		"c",
	} {
		head, err := suite.db.GetDataset(ctx, "refs/heads/"+name)
		suite.Require().NoError(err)
		head, err = CommitValue(ctx, suite.db, head, types.String("initial"))
		suite.Require().NoError(err)
		expectedHead, _ := head.MaybeHeadAddr()
		wsID := "workingSets/heads/" + name
		updates = append(updates,
			WorkingSetUpdate{
				WorkingSetDS: wsID,
				WorkingSet: WorkingSetSpec{
					Meta:        &WorkingSetMeta{},
					WorkingRoot: root,
					StagedRoot:  root,
				},
			},
			&CommitUpdate{
				CommitDS:     head,
				ExpectedHead: expectedHead,
				WorkingSetDS: wsID,
				RootVal:      types.String("next"),
				CommitOpts: CommitOptions{
					Meta: &CommitMeta{},
				},
			},
		)
	}
	before, err := suite.db.rt.Root(ctx)
	suite.Require().NoError(err)
	empty, err := suite.db.CommitDatasets(ctx, nil)
	suite.Require().NoError(err)
	suite.Empty(empty)
	unchanged, err := suite.db.rt.Root(ctx)
	suite.Require().NoError(err)
	suite.Equal(before, unchanged)

	// A stale lock on the last working set must not publish any earlier updates.
	stale := append([]DatasetUpdate(nil), updates...)
	last := stale[4].(WorkingSetUpdate)
	last.PrevWsHash = root.TargetHash()
	stale[4] = last
	_, err = suite.db.CommitDatasets(ctx, stale)
	suite.ErrorIs(err, ErrOptimisticLockFailed)
	after, err := suite.db.rt.Root(ctx)
	suite.Require().NoError(err)
	suite.Equal(before, after)

	// Pointer and value updates obey the same branch-head checks.
	stale = append([]DatasetUpdate(nil), updates...)
	lastCommit := *stale[5].(*CommitUpdate)
	lastCommit.ExpectedHead = hash.Of([]byte("stale prepared head"))
	stale[5] = &lastCommit
	_, err = suite.db.CommitDatasets(ctx, stale)
	suite.ErrorIs(err, ErrMergeNeeded)
	after, err = suite.db.rt.Root(ctx)
	suite.Require().NoError(err)
	suite.Equal(before, after)

	// An up-to-date dataset is not sufficient if the commit was prepared against
	// a different head. Validate the caller's expected head in the atomic update.
	stale = append([]DatasetUpdate(nil), updates...)
	lastCommit = *stale[5].(*CommitUpdate)
	lastCommit.ExpectedHead = root.TargetHash()
	stale[5] = lastCommit
	_, err = suite.db.CommitDatasets(ctx, stale)
	suite.ErrorIs(err, ErrMergeNeeded)
	after, err = suite.db.rt.Root(ctx)
	suite.Require().NoError(err)
	suite.Equal(before, after)

	_, err = suite.db.CommitDatasets(ctx, append(updates, updates[0]))
	suite.ErrorContains(err, "duplicate dataset update")

	datasets, err := suite.db.CommitDatasets(ctx, updates)
	suite.Require().NoError(err)
	suite.Require().Len(datasets, 6)
	for i, ds := range datasets {
		suite.Equal(updates[i].DatasetID(), ds.ID())
		suite.True(ds.HasHead())
		if i%2 == 1 {
			suite.True(mustHeadValue(ds).Equals(types.String("next")))
		}
	}
	// Reusing the original optimistic locks cannot change any part of the batch.
	before, err = suite.db.rt.Root(ctx)
	suite.Require().NoError(err)
	_, err = suite.db.CommitDatasets(ctx, updates)
	suite.ErrorIs(err, ErrOptimisticLockFailed)
	after, err = suite.db.rt.Root(ctx)
	suite.Require().NoError(err)
	suite.Equal(before, after)
}

// gcCommitBarrier pauses publication after the batch's chunks have been written,
// so GC can enter finalization before ValueStore.Commit tries to enter.
type gcCommitBarrier struct {
	rootTracker
	ready   chan hash.Hash
	proceed chan struct{}
}

func (b gcCommitBarrier) Commit(ctx context.Context, current, last hash.Hash) (bool, error) {
	b.ready <- current
	<-b.proceed
	return b.rootTracker.Commit(ctx, current, last)
}

type pausedGCSafepoint struct {
	vs      *types.ValueStore
	ready   chan struct{}
	proceed chan struct{}
}

func (p pausedGCSafepoint) BeginGC(context.Context, func(hash.Hash) bool) error {
	p.vs.PurgeCaches()
	return nil
}

func (p pausedGCSafepoint) EstablishPreFinalizeSafepoint(context.Context) error { return nil }

func (p pausedGCSafepoint) EstablishPostFinalizeSafepoint(context.Context) error {
	close(p.ready)
	<-p.proceed
	return nil
}

func (p pausedGCSafepoint) CancelSafepoint() {}

// gcWaitContext models preemption after Err reads nil but before the caller
// registers its condition-variable wait. All other context methods are unchanged.
type gcWaitContext struct {
	context.Context
	beforeErrReturn func()
}

func (c *gcWaitContext) Err() error {
	err := c.Context.Err()
	if c.beforeErrReturn != nil {
		f := c.beforeErrReturn
		c.beforeErrReturn = nil
		f()
	}
	return err
}

func TestCommitDatasetsGCCancellation(t *testing.T) {
	for _, schedule := range []string{"already_cancelled", "before_wait", "registered_waiter", "uncancelled"} {
		t.Run(schedule, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				bg := context.Background()
				storage := &chunks.MemoryStorage{}
				db := NewDatabase(storage.NewView()).(*database)
				defer db.Close()
				var updates []DatasetUpdate
				for _, name := range []string{"refs/heads/a", "refs/heads/b"} {
					ds, err := db.GetDataset(bg, name)
					require.NoError(t, err)
					ds, err = CommitValue(bg, db, ds, types.String("initial"))
					require.NoError(t, err)
					head, _ := ds.MaybeHeadAddr()
					updates = append(updates, CommitUpdate{
						CommitDS: ds, ExpectedHead: head, RootVal: types.String("next"),
						CommitOpts: CommitOptions{Meta: &CommitMeta{}},
					})
				}
				before, err := db.rt.Root(bg)
				require.NoError(t, err)
				barrier := gcCommitBarrier{db.rt, make(chan hash.Hash), make(chan struct{})}
				db.rt = barrier
				cctx, cancel := context.WithCancel(bg)
				defer cancel()
				ctx := &gcWaitContext{Context: cctx}
				type result struct {
					datasets []Dataset
					err      error
				}
				done := make(chan result, 1)
				go func() {
					datasets, err := db.CommitDatasets(ctx, updates)
					done <- result{datasets, err}
				}()
				pendingRoot := <-barrier.ready
				pause := pausedGCSafepoint{db.ValueStore, make(chan struct{}), make(chan struct{})}
				gcDone := make(chan error, 1)
				go func() {
					gcDone <- db.GC(bg, chunks.GCConfig{Mode: chunks.GCMode_Full},
						hash.HashSet{}, hash.NewHashSet(pendingRoot), pause)
				}()
				<-pause.ready

				switch schedule {
				case "already_cancelled":
					cancel()
					close(barrier.proceed)
				case "before_wait":
					checked, resume := make(chan struct{}), make(chan struct{})
					ctx.beforeErrReturn = func() { close(checked); <-resume }
					close(barrier.proceed)
					<-checked
					cancel()
					// Give the notifier a chance to broadcast while Err is paused.
					// Wait below observes quiescence after Err has returned.
					for i := 0; i < 64; i++ {
						runtime.Gosched()
					}
					close(resume)
				default:
					close(barrier.proceed)
					synctest.Wait()
					select {
					case <-done:
						t.Fatal("batch returned before GC finalization was released")
					default:
					}
					if schedule == "registered_waiter" {
						cancel()
					}
				}
				synctest.Wait()
				var got result
				returned := false
				select {
				case got = <-done:
					returned = true
				default:
				}
				if schedule != "uncancelled" && !returned {
					t.Error("cancelled batch did not return while GC was paused")
				}
				after, err := db.Root(bg)
				require.NoError(t, err)
				if after != before {
					t.Error("batch changed the root while GC was paused")
				}
				close(pause.proceed)
				require.NoError(t, <-gcDone)
				if !returned {
					got = <-done
				}
				if schedule == "uncancelled" {
					require.NoError(t, got.err)
					require.Len(t, got.datasets, len(updates))
				} else if !errors.Is(got.err, context.Canceled) || len(got.datasets) != 0 {
					t.Errorf("cancelled batch returned %d datasets and error %v", len(got.datasets), got.err)
				}
				for _, update := range updates {
					ds, err := db.GetDataset(bg, update.DatasetID())
					require.NoError(t, err)
					want := types.String("initial")
					if schedule == "uncancelled" {
						want = types.String("next")
					}
					if !mustHeadValue(ds).Equals(want) {
						t.Errorf("batch left an unexpected head for %s", ds.ID())
					}
				}
			})
		})
	}
}

func (suite *DatabaseSuite) TestCommitDatasetsStandaloneBranchWorkingSetPrecondition() {
	ctx := context.Background()
	root, err := suite.db.WriteValue(ctx, types.String("working"))
	suite.Require().NoError(err)
	ws, err := suite.db.GetDataset(ctx, "workingSets/heads/locked")
	suite.Require().NoError(err)
	ws, err = suite.db.UpdateWorkingSet(ctx, ws, WorkingSetSpec{
		Meta:        &WorkingSetMeta{},
		WorkingRoot: root,
		StagedRoot:  root,
	}, hash.Hash{})
	suite.Require().NoError(err)
	wsHash, _ := ws.MaybeHeadAddr()
	head, err := suite.db.GetDataset(ctx, "refs/heads/main")
	suite.Require().NoError(err)
	update := CommitUpdate{
		CommitDS:     head,
		WorkingSetDS: ws.ID(),
		RootVal:      types.String("commit"),
		CommitOpts: CommitOptions{
			Meta: &CommitMeta{},
		},
	}
	before, err := suite.db.rt.Root(ctx)
	suite.Require().NoError(err)
	_, err = suite.db.CommitDatasets(ctx, []DatasetUpdate{update})
	suite.ErrorIs(err, ErrOptimisticLockFailed)
	after, err := suite.db.rt.Root(ctx)
	suite.Require().NoError(err)
	suite.Equal(before, after)

	update.PrevWsHash = wsHash
	_, err = suite.db.CommitDatasets(ctx, []DatasetUpdate{update})
	suite.Require().NoError(err)
	unchanged, err := suite.db.GetDataset(ctx, ws.ID())
	suite.Require().NoError(err)
	actual, _ := unchanged.MaybeHeadAddr()
	suite.Equal(wsHash, actual, "checking a working set must not update it")
}

// interleavedDatasetUpdate changes the database after building an update, but
// before CommitDatasets attempts to publish its batch.
type interleavedDatasetUpdate struct {
	DatasetUpdate
	afterBuild func()
}

func (u interleavedDatasetUpdate) build(ctx context.Context, db valueBuilder) (writtenDatasetUpdate, error) {
	h, err := u.DatasetUpdate.build(ctx, db)
	if err == nil {
		u.afterBuild()
	}
	return h, err
}

func (suite *DatabaseSuite) TestCommitDatasetsHeadChangesDuringBuild() {
	for _, mode := range []string{
		"ordinary",
		"force",
		"amend",
	} {
		suite.Run(mode, func() {
			ctx := context.Background()
			ds, err := suite.db.GetDataset(ctx, "refs/heads/"+mode)
			suite.Require().NoError(err)
			ds, err = CommitValue(ctx, suite.db, ds, types.String("initial"))
			suite.Require().NoError(err)
			expected, _ := ds.MaybeHeadAddr()
			root, err := suite.db.WriteValue(ctx, types.String("working root"))
			suite.Require().NoError(err)
			opts := CommitOptions{
				Meta: &CommitMeta{},
			}
			switch mode {
			case "force":
				opts.Force = true
			case "amend":
				opts.AmendedCommit = expected
			}
			var concurrentRoot hash.Hash
			updates := []DatasetUpdate{
				WorkingSetUpdate{
					WorkingSetDS: "workingSets/heads/other-" + mode,
					WorkingSet: WorkingSetSpec{
						Meta:        &WorkingSetMeta{},
						WorkingRoot: root,
						StagedRoot:  root,
					},
				},
				interleavedDatasetUpdate{
					DatasetUpdate: CommitUpdate{
						CommitDS:     ds,
						ExpectedHead: expected,
						RootVal:      types.String("batch"),
						CommitOpts:   opts,
					},
					afterBuild: func() {
						_, err := CommitValue(ctx, suite.db, ds, types.String("concurrent"))
						suite.Require().NoError(err)
						concurrentRoot, err = suite.db.rt.Root(ctx)
						suite.Require().NoError(err)
					},
				},
			}
			_, err = suite.db.CommitDatasets(ctx, updates)
			suite.ErrorIs(err, ErrMergeNeeded)
			actual, err := suite.db.rt.Root(ctx)
			suite.Require().NoError(err)
			suite.Equal(concurrentRoot, actual)
			ws, err := suite.db.GetDataset(ctx, "workingSets/heads/other-"+mode)
			suite.Require().NoError(err)
			suite.False(ws.HasHead())
		})
	}
}

// commitInterleavingStore changes the persisted root after preconditions have been
// checked, forcing the publisher to retry against a new dataset map.
type commitInterleavingStore struct {
	chunks.ChunkStore
	beforeCommit func()
}

func (s *commitInterleavingStore) Commit(ctx context.Context, current, last hash.Hash) (bool, error) {
	if s.beforeCommit != nil {
		hook := s.beforeCommit
		s.beforeCommit = nil
		hook()
	}
	return s.ChunkStore.Commit(ctx, current, last)
}

func (suite *DatabaseSuite) TestCommitDatasetsRechecksPreconditionsOnRetry() {
	for _, changedID := range []string{
		"refs/heads/main",
		"refs/heads/unrelated",
	} {
		suite.Run(changedID, func() {
			ctx := context.Background()
			storage := &chunks.TestStorage{}
			writer := NewDatabase(storage.NewViewWithDefaultFormat()).(*database)
			defer writer.Close()
			head, err := writer.GetDataset(ctx, "refs/heads/main")
			suite.Require().NoError(err)
			head, err = CommitValue(ctx, writer, head, types.String("initial"))
			suite.Require().NoError(err)
			expectedHead, _ := head.MaybeHeadAddr()
			store := &commitInterleavingStore{
				ChunkStore: storage.NewViewWithDefaultFormat(),
			}
			publisher := NewDatabase(store).(*database)
			defer publisher.Close()
			other, err := writer.GetDataset(ctx, changedID)
			suite.Require().NoError(err)
			var concurrentRoot hash.Hash
			store.beforeCommit = func() {
				_, err := CommitValue(ctx, writer, other, types.String("concurrent"))
				suite.Require().NoError(err)
				concurrentRoot, err = writer.rt.Root(ctx)
				suite.Require().NoError(err)
			}
			root, err := publisher.WriteValue(ctx, types.String("working"))
			suite.Require().NoError(err)
			builds := 0
			updates := []DatasetUpdate{
				WorkingSetUpdate{
					WorkingSetDS: "workingSets/heads/main",
					WorkingSet: WorkingSetSpec{
						Meta:        &WorkingSetMeta{},
						WorkingRoot: root,
						StagedRoot:  root,
					},
				},
				interleavedDatasetUpdate{
					DatasetUpdate: CommitUpdate{
						CommitDS:     head,
						ExpectedHead: expectedHead,
						RootVal:      types.String("batch"),
						CommitOpts: CommitOptions{
							Meta: &CommitMeta{},
						},
					},
					afterBuild: func() {
						builds++
					},
				},
			}
			_, err = publisher.CommitDatasets(ctx, updates)
			if changedID == head.ID() {
				suite.ErrorIs(err, ErrMergeNeeded)
				actual, err := publisher.rt.Root(ctx)
				suite.Require().NoError(err)
				suite.Equal(concurrentRoot, actual)
				ws, err := publisher.GetDataset(ctx, "workingSets/heads/main")
				suite.Require().NoError(err)
				suite.False(ws.HasHead())
			} else {
				suite.Require().NoError(err)
				published, err := publisher.GetDataset(ctx, head.ID())
				suite.Require().NoError(err)
				suite.True(mustHeadValue(published).Equals(types.String("batch")))
				concurrent, err := publisher.GetDataset(ctx, changedID)
				suite.Require().NoError(err)
				suite.True(mustHeadValue(concurrent).Equals(types.String("concurrent")))
			}
			suite.Equal(1, builds, "root retries must reuse the built value")
			suite.Nil(store.beforeCommit, "the concurrent write must have run")
		})
	}
}

// resultReadErrorStore fails reads only after the underlying store acknowledges
// publication. Purging the value cache makes result materialization use Get.
type resultReadErrorStore struct {
	chunks.ChunkStore
	afterCommit func()
	readErr     error
	commits     int
}

func (s *resultReadErrorStore) Get(ctx context.Context, h hash.Hash) (chunks.Chunk, error) {
	if s.readErr != nil {
		return chunks.EmptyChunk, s.readErr
	}
	return s.ChunkStore.Get(ctx, h)
}

func (s *resultReadErrorStore) Commit(ctx context.Context, current, last hash.Hash) (bool, error) {
	ok, err := s.ChunkStore.Commit(ctx, current, last)
	if ok && err == nil && s.afterCommit != nil {
		s.commits++
		s.afterCommit()
	}
	return ok, err
}

func TestCommitDatasetsResultReadFailure(t *testing.T) {
	for _, kind := range []string{"commit", "prebuilt", "working set"} {
		for _, existing := range []bool{false, true} {
			for _, cold := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/existing=%t/cold=%t", kind, existing, cold), func(t *testing.T) {
					ctx := context.Background()
					storage := &chunks.TestStorage{}
					store := &resultReadErrorStore{ChunkStore: storage.NewViewWithDefaultFormat()}
					db := NewDatabase(store).(*database)
					defer db.Close()
					build := func(ds Dataset, value string) DatasetUpdate {
						opts := CommitOptions{Meta: &CommitMeta{Description: value}}
						expected, _ := ds.MaybeHeadAddr()
						switch kind {
						case "commit":
							return CommitUpdate{CommitDS: ds, ExpectedHead: expected, RootVal: types.String(value), CommitOpts: opts}
						case "prebuilt":
							commit, err := db.BuildNewCommit(ctx, ds, types.String(value), opts)
							require.NoError(t, err)
							return PrebuiltCommitUpdate{CommitDS: ds, Commit: commit}
						default:
							root, err := db.WriteValue(ctx, types.String(value))
							require.NoError(t, err)
							return WorkingSetUpdate{WorkingSetDS: ds.ID(), PrevWsHash: expected, WorkingSet: WorkingSetSpec{
								Meta: &WorkingSetMeta{Description: value}, WorkingRoot: root, StagedRoot: root,
							}}
						}
					}
					var updates []DatasetUpdate
					// Deliberately use non-lexical order and distinct contents.
					for _, name := range []string{"z", "a"} {
						prefix := "refs/heads/"
						if kind == "working set" {
							prefix = "workingSets/heads/"
						}
						ds, err := db.GetDataset(ctx, prefix+name)
						require.NoError(t, err)
						if existing {
							initial, err := db.CommitDatasets(ctx, []DatasetUpdate{build(ds, "initial "+name)})
							require.NoError(t, err)
							ds = initial[0]
						}
						updates = append(updates, build(ds, "new "+name))
					}
					before, err := store.Root(ctx)
					require.NoError(t, err)
					store.afterCommit = func() {
						if cold {
							db.PurgeCaches()
						}
						store.readErr = errors.New("chunk read failed after publication")
					}
					results, commitErr := db.CommitDatasets(ctx, updates)
					require.Equal(t, 1, store.commits)
					// A separate view must observe the persisted heads, not the writer's cache.
					reader := NewDatabase(storage.NewViewWithDefaultFormat())
					defer reader.Close()
					after, err := ChunkStoreFromDatabase(reader).Root(ctx)
					require.NoError(t, err)
					require.NotEqual(t, before, after)
					published := make([]Dataset, len(updates))
					for i, update := range updates {
						published[i], err = reader.GetDataset(ctx, update.DatasetID())
						require.NoError(t, err)
						require.True(t, published[i].HasHead())
					}
					require.NoError(t, commitErr, "acknowledged publication must return its snapshots")
					require.Len(t, results, len(updates))
					for i, ds := range results {
						require.Equal(t, updates[i].DatasetID(), ds.ID())
						require.Same(t, db, ds.Database())
						require.Equal(t, published[i].head, ds.head)
					}
				})
			}
		}
	}
}

func (suite *DatabaseSuite) TestTolerateUngettableRefs() {
	suite.Nil(suite.db.ReadValue(context.Background(), hash.Hash{}))
}

func (suite *DatabaseSuite) TestRebase() {
	datasetID := "ds1"
	ds1, err := suite.db.GetDataset(context.Background(), datasetID)
	suite.NoError(err)

	// Setup:
	// ds1: |a| <- |b|
	ds1, _ = CommitValue(context.Background(), suite.db, ds1, types.String("a"))
	b := types.String("b")
	ds1, err = CommitValue(context.Background(), suite.db, ds1, b)
	suite.NoError(err)
	suite.True(mustHeadValue(ds1).Equals(b))

	interloper := suite.makeDb(suite.storage.NewViewWithDefaultFormat())
	defer interloper.Close()

	// Concurrent change, to move root out from under my feet:
	// ds1: |a| <- |b| <- |e|
	e := types.String("e")
	ds, err := interloper.GetDataset(context.Background(), datasetID)
	suite.NoError(err)
	iDS, concErr := CommitValue(context.Background(), interloper, ds, e)
	suite.NoError(concErr)
	suite.True(mustHeadValue(iDS).Equals(e))

	// suite.ds shouldn't see the above change yet
	ds, err = suite.db.GetDataset(context.Background(), datasetID)
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(b))

	err = ChunkStoreFromDatabase(suite.db).Rebase(context.Background())
	suite.NoError(err)
	ds, err = suite.db.GetDataset(context.Background(), datasetID)
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(e))
}

func (suite *DatabaseSuite) TestCommitProperlyTracksRoot() {
	id1, id2 := "testdataset", "othertestdataset"

	db1 := suite.makeDb(suite.storage.NewViewWithDefaultFormat())
	defer db1.Close()
	ds1, err := db1.GetDataset(context.Background(), id1)
	suite.NoError(err)
	ds1HeadVal := types.String("Commit value for " + id1)
	ds1, err = CommitValue(context.Background(), db1, ds1, ds1HeadVal)
	suite.NoError(err)

	db2 := suite.makeDb(suite.storage.NewViewWithDefaultFormat())
	defer db2.Close()
	ds2, err := db2.GetDataset(context.Background(), id2)
	suite.NoError(err)
	ds2HeadVal := types.String("Commit value for " + id2)
	ds2, err = CommitValue(context.Background(), db2, ds2, ds2HeadVal)
	suite.NoError(err)

	suite.EqualValues(ds1HeadVal, mustHeadValue(ds1))
	suite.EqualValues(ds2HeadVal, mustHeadValue(ds2))
	suite.False(mustHeadValue(ds2).Equals(ds1HeadVal))
	suite.False(mustHeadValue(ds1).Equals(ds2HeadVal))
}

func (suite *DatabaseSuite) TestDatabaseCommit() {
	datasetID := "ds1"
	datasets, err := suite.db.Datasets(context.Background())
	suite.NoError(err)
	suite.Zero(datasets.Len())

	// |a|
	ds, err := suite.db.GetDataset(context.Background(), datasetID)
	suite.NoError(err)
	a := types.String("a")
	ds2, err := CommitValue(context.Background(), suite.db, ds, a)
	suite.NoError(err)

	// ds2 matches the Datasets Map in suite.db
	suiteDS, err := suite.db.GetDataset(context.Background(), datasetID)
	suite.NoError(err)
	headAddr := mustHeadAddr(suiteDS)
	suite.True(mustHeadAddr(ds2) == headAddr)

	// ds2 has |a| at its head
	h, ok, err := ds2.MaybeHeadValue()
	suite.NoError(err)
	suite.True(ok)
	suite.True(h.Equals(a))
	comm, err := CommitFromValue(suite.db.Format(), mustHead(ds2))
	suite.NoError(err)
	suite.Equal(uint64(1), comm.Height())

	ds = ds2
	aCommitAddr := mustHeadAddr(ds) // to be used to test disallowing of non-fastforward commits below

	// |a| <- |b|
	b := types.String("b")
	ds, err = CommitValue(context.Background(), suite.db, ds, b)
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(b))
	comm, err = CommitFromValue(suite.db.Format(), mustHead(ds))
	suite.NoError(err)
	suite.Equal(uint64(2), comm.Height())

	// |a| <- |b|
	//   \----|c|
	// Should be disallowed.
	c := types.String("c")
	_, err = suite.db.Commit(context.Background(), ds, c, newOpts(suite.db, aCommitAddr))
	suite.Error(err)
	suite.True(mustHeadValue(ds).Equals(b))

	// |a| <- |b| <- |d|
	d := types.String("d")
	ds, err = CommitValue(context.Background(), suite.db, ds, d)
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(d))
	comm, err = CommitFromValue(suite.db.Format(), mustHead(ds))
	suite.NoError(err)
	suite.Equal(uint64(3), comm.Height())

	// Attempt to recommit |b| with |a| as parent.
	// Should be disallowed.
	_, err = suite.db.Commit(context.Background(), ds, b, newOpts(suite.db, aCommitAddr))
	suite.Error(err)
	suite.True(mustHeadValue(ds).Equals(d))

	// Add a commit to a different datasetId
	ds, err = suite.db.GetDataset(context.Background(), "otherDS")
	suite.NoError(err)
	_, err = CommitValue(context.Background(), suite.db, ds, a)
	suite.NoError(err)

	// Get a fresh database, and verify that both datasets are present
	newDB := suite.makeDb(suite.storage.NewViewWithDefaultFormat())
	defer newDB.Close()
	datasets2, err := newDB.Datasets(context.Background())
	suite.NoError(err)
	l, err := datasets2.Len()
	suite.NoError(err)
	suite.Equal(uint64(2), l)
}

func newOpts(vrw types.ValueReadWriter, parent hash.Hash) CommitOptions {
	return CommitOptions{
		Parents: []hash.Hash{parent},
		Meta: &CommitMeta{
			Author:    CommitIdent{Date: CommitDateAt(time.UnixMilli(0))},
			Committer: CommitIdent{Date: CommitDateAt(time.UnixMilli(0))},
		},
	}
}

func (suite *DatabaseSuite) TestDatabaseDuplicateCommit() {
	datasetID := "ds1"
	ds, err := suite.db.GetDataset(context.Background(), datasetID)
	suite.NoError(err)
	datasets, err := suite.db.Datasets(context.Background())
	suite.NoError(err)
	suite.Zero(datasets.Len())

	v := types.String("Hello")
	_, err = CommitValue(context.Background(), suite.db, ds, v)
	suite.NoError(err)

	_, err = CommitValue(context.Background(), suite.db, ds, v)
	suite.IsType(ErrMergeNeeded, err)
}

func (suite *DatabaseSuite) TestPrebuiltCommitUpdate() {
	ctx := context.Background()
	ds, err := suite.db.GetDataset(ctx, "prebuilt")
	suite.Require().NoError(err)
	commit, err := suite.db.BuildNewCommit(ctx, ds, types.String("root"), CommitOptions{
		Meta: &CommitMeta{},
	})
	suite.Require().NoError(err)
	updated, err := suite.db.CommitDatasets(ctx, []DatasetUpdate{PrebuiltCommitUpdate{
		CommitDS: ds,
		Commit:   commit,
	}})
	suite.Require().NoError(err)
	_, err = suite.db.CommitDatasets(ctx, []DatasetUpdate{PrebuiltCommitUpdate{
		CommitDS: ds,
		Commit:   commit,
	}})
	suite.ErrorIs(err, ErrMergeNeeded)
	_, err = suite.db.CommitDatasets(ctx, []DatasetUpdate{&PrebuiltCommitUpdate{
		CommitDS: updated[0],
		Commit:   commit,
	}})
	suite.ErrorIs(err, ErrAlreadyCommitted)
	actual, err := suite.db.GetDataset(ctx, ds.ID())
	suite.Require().NoError(err)
	before, _ := updated[0].MaybeHeadAddr()
	after, _ := actual.MaybeHeadAddr()
	suite.Equal(before, after)
}

// TestBuildNewCommitHeadChecks verifies the head relationship that BuildNewCommit enforces for ordinary, amend,
// and force commits.
func (suite *DatabaseSuite) TestBuildNewCommitHeadChecks() {
	// See https://github.com/dolthub/dolt/issues/9072
	ctx := context.Background()
	ds, err := suite.db.GetDataset(ctx, "testdataset")
	suite.NoError(err)

	// dataset: |a|
	ds, err = CommitValue(ctx, suite.db, ds, types.String("a"))
	suite.NoError(err)
	commitA := mustHeadAddr(ds)
	meta := newOpts(suite.db, commitA).Meta

	suite.Run("amend with no head fails", func() {
		empty, err := suite.db.GetDataset(ctx, "emptydataset")
		suite.NoError(err)
		_, err = suite.db.BuildNewCommit(ctx, empty, types.String("x"), CommitOptions{
			Meta: meta, AmendedCommit: commitA,
		})
		suite.ErrorIs(err, ErrMergeNeeded)
		suite.ErrorContains(err, "dataset has no head")
	})

	suite.Run("amend of the current head succeeds", func() {
		commit, err := suite.db.BuildNewCommit(ctx, ds, types.String("a2"), CommitOptions{
			Meta: meta, AmendedCommit: commitA,
		})
		suite.NoError(err)
		suite.NotNil(commit)
	})

	// dataset: |a| <- |b|
	ds, err = CommitValue(ctx, suite.db, ds, types.String("b"))
	suite.NoError(err)
	commitB := mustHeadAddr(ds)

	suite.Run("amend of a stale head fails", func() {
		// The amend was created against commit a but the head has since moved to commit b.
		_, err := suite.db.BuildNewCommit(ctx, ds, types.String("x"), CommitOptions{
			Meta: meta, AmendedCommit: commitA,
		})
		suite.ErrorIs(err, ErrMergeNeeded)
		suite.ErrorContains(err, "is at "+commitB.String()+" but expected "+commitA.String())
	})

	suite.Run("ordinary commit without the head as a parent fails", func() {
		_, err := suite.db.BuildNewCommit(ctx, ds, types.String("x"), newOpts(suite.db, commitA))
		suite.ErrorIs(err, ErrMergeNeeded)
	})

	suite.Run("force skips head validation", func() {
		opts := newOpts(suite.db, commitA)
		opts.Force = true
		commit, err := suite.db.BuildNewCommit(ctx, ds, types.String("x"), opts)
		suite.NoError(err)
		suite.NotNil(commit)
	})

	suite.Run("force and amend together fail", func() {
		_, err := suite.db.BuildNewCommit(ctx, ds, types.String("x"), CommitOptions{
			Meta: meta, Force: true, AmendedCommit: commitB,
		})
		suite.ErrorContains(err, "mutually exclusive")
	})
}

func (suite *DatabaseSuite) TestDatabaseDelete() {
	datasetID1, datasetID2 := "ds1", "ds2"
	ds1, err := suite.db.GetDataset(context.Background(), datasetID1)
	suite.NoError(err)
	ds2, err := suite.db.GetDataset(context.Background(), datasetID2)
	suite.NoError(err)
	datasets, err := suite.db.Datasets(context.Background())
	suite.NoError(err)
	suite.Zero(datasets.Len())

	// ds1: |a|
	a := types.String("a")
	ds1, err = CommitValue(context.Background(), suite.db, ds1, a)
	suite.NoError(err)
	suite.True(mustHeadValue(ds1).Equals(a))

	// ds1: |a|, ds2: |b|
	b := types.String("b")
	ds2, err = CommitValue(context.Background(), suite.db, ds2, b)
	suite.NoError(err)
	suite.True(mustHeadValue(ds2).Equals(b))

	ds1, err = suite.db.Delete(context.Background(), ds1, "")
	suite.NoError(err)
	currDS2, err := suite.db.GetDataset(context.Background(), datasetID2)
	suite.NoError(err)
	suite.True(mustHeadValue(currDS2).Equals(b))
	currDS1, err := suite.db.GetDataset(context.Background(), datasetID1)
	suite.NoError(err)
	_, present := currDS1.MaybeHead()
	suite.False(present, "Dataset %s should not be present", datasetID1)

	// Get a fresh database, and verify that only ds2 is present
	newDB := suite.makeDb(suite.storage.NewViewWithDefaultFormat())
	defer newDB.Close()
	datasets, err = newDB.Datasets(context.Background())
	suite.NoError(err)
	l, err := datasets.Len()
	suite.NoError(err)
	suite.Equal(uint64(1), l)
	newDS, err := newDB.GetDataset(context.Background(), datasetID2)
	suite.NoError(err)
	present = newDS.HasHead()
	suite.True(present, "Dataset %s should be present", datasetID2)
}

func (suite *DatabaseSuite) TestCommitWithConcurrentChunkStoreUse() {
	datasetID := "ds1"
	ds1, err := suite.db.GetDataset(context.Background(), datasetID)
	suite.NoError(err)

	// Setup:
	// ds1: |a| <- |b|
	ds1, _ = CommitValue(context.Background(), suite.db, ds1, types.String("a"))
	b := types.String("b")
	ds1, err = CommitValue(context.Background(), suite.db, ds1, b)
	suite.NoError(err)
	suite.True(mustHeadValue(ds1).Equals(b))

	// Craft DB that will allow me to move the backing ChunkStore while suite.db isn't looking
	interloperCS := suite.storage.NewViewWithDefaultFormat()
	interloper := suite.makeDb(interloperCS)
	defer interloper.Close()

	// Change ds2 behind suite.db's back. This shouldn't block changes to ds1 via suite.db below.
	// ds1: |a| <- |b|
	// ds2: |stuff|
	stf := types.String("stuff")
	ds2, err := interloper.GetDataset(context.Background(), "ds2")
	suite.NoError(err)
	ds2, concErr := CommitValue(context.Background(), interloper, ds2, stf)
	suite.NoError(concErr)
	suite.True(mustHeadValue(ds2).Equals(stf))

	// Change ds1 via suite.db, which should proceed without a problem
	c := types.String("c")
	ds1, err = CommitValue(context.Background(), suite.db, ds1, c)
	suite.NoError(err)
	suite.True(mustHeadValue(ds1).Equals(c))

	// Change ds1 behind suite.db's back. Will block changes to ds1 below.
	// ds1: |a| <- |b| <- |c| <- |e|
	e := types.String("e")
	interloperCS.Rebase(context.Background())
	iDS, err := interloper.GetDataset(context.Background(), "ds1")
	suite.NoError(err)
	iDS, concErr = CommitValue(context.Background(), interloper, iDS, e)
	suite.NoError(concErr)
	suite.True(mustHeadValue(iDS).Equals(e))
	v := mustHeadValue(iDS)
	suite.True(v.Equals(e), "%s", v.(types.String))

	// Attempted Concurrent change, which should fail due to the above
	nope := types.String("nope")
	_, err = CommitValue(context.Background(), suite.db, ds1, nope)
	suite.Error(err)
}

func (suite *DatabaseSuite) TestDeleteWithConcurrentChunkStoreUse() {
	datasetID := "ds1"
	ds1, err := suite.db.GetDataset(context.Background(), datasetID)
	suite.Require().NoError(err)

	// Setup:
	// ds1: |a| <- |b|
	ds1, _ = CommitValue(context.Background(), suite.db, ds1, types.String("a"))
	b := types.String("b")
	ds1, err = CommitValue(context.Background(), suite.db, ds1, b)
	suite.Require().NoError(err)
	suite.Require().True(mustHeadValue(ds1).Equals(b))

	// Craft DB that will allow me to move the backing ChunkStore while suite.db isn't looking
	interloper := suite.makeDb(suite.storage.NewViewWithDefaultFormat())
	defer interloper.Close()

	// Concurrent change, to move root out from under my feet:
	// ds1: |a| <- |b| <- |e|
	e := types.String("e")
	iDS, err := interloper.GetDataset(context.Background(), datasetID)
	suite.Require().NoError(err)
	iDS, concErr := CommitValue(context.Background(), interloper, iDS, e)
	suite.Require().NoError(concErr)
	suite.Require().True(mustHeadValue(iDS).Equals(e))

	// Attempt to delete ds1 via suite.db, which should fail due to the above
	_, err = suite.db.Delete(context.Background(), ds1, "")
	suite.Require().Error(err)

	// Concurrent change, but to some other dataset. This shouldn't stop changes to ds1.
	// ds1: |a| <- |b| <- |e|
	// ds2: |stuff|
	stf := types.String("stuff")
	otherDS, err := suite.db.GetDataset(context.Background(), "other")
	suite.Require().NoError(err)
	iDS, concErr = CommitValue(context.Background(), suite.db, otherDS, stf)
	suite.Require().NoError(concErr)
	suite.Require().True(mustHeadValue(iDS).Equals(stf))

	// Attempted concurrent delete, which should proceed without a problem
	ds1, err = suite.db.Delete(context.Background(), ds1, "")
	suite.Require().NoError(err)
	present := ds1.HasHead()
	suite.False(present, "Dataset %s should not be present", datasetID)
}

func (suite *DatabaseSuite) TestSetHead() {
	var err error
	datasetID := "ds1"

	// |a| <- |b|
	ds, err := suite.db.GetDataset(context.Background(), datasetID)
	suite.NoError(err)
	a := types.String("a")
	ds, err = CommitValue(context.Background(), suite.db, ds, a)
	suite.NoError(err)
	aCommitAddr := mustHeadAddr(ds) // To use in non-FF SetHeadToCommit() below.

	b := types.String("b")
	ds, err = CommitValue(context.Background(), suite.db, ds, b)
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(b))
	bCommitAddr := mustHeadAddr(ds) // To use in FF SetHeadToCommit() below.

	ds, err = suite.db.SetHead(context.Background(), ds, aCommitAddr, "")
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(a))

	ds, err = suite.db.SetHead(context.Background(), ds, bCommitAddr, "")
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(b))
}

func (suite *DatabaseSuite) TestFastForward() {
	datasetID := "ds1"

	// |a| <- |b| <- |c|
	ds, err := suite.db.GetDataset(context.Background(), datasetID)
	suite.NoError(err)
	a := types.String("a")
	ds, err = CommitValue(context.Background(), suite.db, ds, a)
	suite.NoError(err)
	aCommitAddr := mustHeadAddr(ds) // To use in non-FF cases below.

	b := types.String("b")
	ds, err = CommitValue(context.Background(), suite.db, ds, b)
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(b))

	c := types.String("c")
	ds, err = CommitValue(context.Background(), suite.db, ds, c)
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(c))
	cCommitAddr := mustHeadAddr(ds) // To use in FastForward() below.

	// FastForward should disallow this, as |a| is not a descendant of |c|
	_, err = suite.db.FastForward(context.Background(), ds, aCommitAddr, "", nil)
	suite.Error(err)

	// Move Head back to something earlier in the lineage, so we can test FastForward
	ds, err = suite.db.SetHead(context.Background(), ds, aCommitAddr, "")
	suite.NoError(err)
	suite.True(mustHeadValue(ds).Equals(a))

	// This should succeed, because while |a| is not a direct parent of |c|, it is an ancestor.
	ds, err = suite.db.FastForward(context.Background(), ds, cCommitAddr, "", nil)
	suite.Require().NoError(err)
	suite.True(mustHeadValue(ds).Equals(c))
}

// A push to a remote whose working set has unstaged changes, such as ignored tables, must replace the working
// root with the one the pusher built, and only if the working root is still the one the pusher built it from.
func (suite *DatabaseSuite) TestFastForwardWithDirtyWorkingSet() {
	ctx := context.Background()
	writeRoot := func(s string) types.Ref {
		r, err := suite.db.WriteValue(ctx, types.String(s))
		suite.Require().NoError(err)
		return r
	}

	head, err := suite.db.GetDataset(ctx, "refs/heads/main")
	suite.Require().NoError(err)
	head, err = CommitValue(ctx, suite.db, head, types.String("base"))
	suite.Require().NoError(err)
	baseCommitAddr := mustHeadAddr(head)
	head, err = CommitValue(ctx, suite.db, head, types.String("pushed"))
	suite.Require().NoError(err)
	pushedCommitAddr := mustHeadAddr(head)
	head, err = suite.db.SetHead(ctx, head, baseCommitAddr, "")
	suite.Require().NoError(err)

	baseRoot := writeRoot("base")
	pushedRoot := writeRoot("pushed")
	dirtyWorkingRoot := writeRoot("base plus ignored tables")
	newWorkingRoot := writeRoot("pushed plus ignored tables")

	wsID := "workingSets/heads/main"
	ws, err := suite.db.GetDataset(ctx, wsID)
	suite.Require().NoError(err)
	_, err = suite.db.UpdateWorkingSet(ctx, ws, WorkingSetSpec{
		Meta:        &WorkingSetMeta{},
		WorkingRoot: dirtyWorkingRoot,
		StagedRoot:  baseRoot,
	}, hash.Hash{})
	suite.Require().NoError(err)

	_, err = suite.db.FastForward(ctx, head, pushedCommitAddr, wsID, nil)
	suite.ErrorIs(err, ErrDirtyWorkspace, "a dirty working set requires a working root update")

	staleUpdate := &DirtyWorkingRootUpdate{ExpectedWorkingRoot: writeRoot("concurrently changed").TargetHash(), NewWorkingRoot: newWorkingRoot.TargetHash()}
	_, err = suite.db.FastForward(ctx, head, pushedCommitAddr, wsID, staleUpdate)
	suite.ErrorIs(err, ErrDirtyWorkspace, "the working root changed since the update was built")

	update := &DirtyWorkingRootUpdate{ExpectedWorkingRoot: dirtyWorkingRoot.TargetHash(), NewWorkingRoot: newWorkingRoot.TargetHash()}
	_, err = suite.db.FastForward(ctx, head, pushedCommitAddr, wsID, update)
	suite.Require().NoError(err)

	ws, err = suite.db.GetDataset(ctx, wsID)
	suite.Require().NoError(err)
	wsHead, err := ws.HeadWorkingSet()
	suite.Require().NoError(err)
	suite.Equal(newWorkingRoot.TargetHash(), wsHead.WorkingAddr)
	suite.Require().NotNil(wsHead.StagedAddr)
	suite.Equal(pushedRoot.TargetHash(), *wsHead.StagedAddr)
}

func (suite *DatabaseSuite) TestDatabaseHeightOfRefs() {
	r1, err := suite.db.WriteValue(context.Background(), types.String("hello"))
	suite.NoError(err)
	suite.Equal(uint64(1), r1.Height())

	r2, err := suite.db.WriteValue(context.Background(), r1)
	suite.NoError(err)
	suite.Equal(uint64(2), r2.Height())
	suite.Equal(uint64(3), mustRef(suite.db.WriteValue(context.Background(), r2)).Height())
}

func (suite *DatabaseSuite) TestMetaOption() {
	ctx := context.Background()
	ds, err := suite.db.GetDataset(ctx, "ds1")
	suite.NoError(err)

	ds, err = suite.db.Commit(ctx, ds, types.String("a"), CommitOptions{Meta: &CommitMeta{Author: CommitIdent{Name: "arv"}}})
	suite.NoError(err)
	meta, err := GetCommitMeta(ctx, mustHead(ds))
	suite.Equal("arv", meta.Author.Name)
}
