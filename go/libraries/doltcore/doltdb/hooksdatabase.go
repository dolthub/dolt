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

package doltdb

import (
	"context"
	"errors"
	"sync"

	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

type hooksDatabase struct {
	datas.Database
	db    *DoltDB
	hooks *commitHooks
	rsc   *ReplicationStatusController
}

// commitHooks is a concurrency-safe container for the CommitHooks registered on
// a DoltDB. A single *commitHooks is shared by pointer across every
// hooksDatabase value derived from the same DoltDB (hooksDatabase values are
// copied freely as writes flow through the database). Guarding the hook slice
// with a mutex lets hooks be registered via (*DoltDB).PrependCommitHooks while
// other goroutines - the commit path and the cluster replication threads - read
// them, without racing on the DoltDB's db field.
type commitHooks struct {
	mu    sync.RWMutex
	hooks []CommitHook
}

func newCommitHooks() *commitHooks {
	return &commitHooks{}
}

// prepend registers |hooks| at the front of the existing hooks.
func (ch *commitHooks) prepend(hooks ...CommitHook) {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.hooks = append(append(make([]CommitHook, 0, len(hooks)+len(ch.hooks)), hooks...), ch.hooks...)
}

// close unregisters every hook and closes those that implement [CloseableCommitHook].
func (ch *commitHooks) close() error {
	ch.mu.Lock()
	hooks := ch.hooks
	ch.hooks = nil
	ch.mu.Unlock()
	var errs []error
	for _, h := range hooks {
		if c, ok := h.(CloseableCommitHook); ok {
			errs = append(errs, c.Close())
		}
	}
	return errors.Join(errs...)
}

// get returns a copy of the currently registered hooks.
func (ch *commitHooks) get() []CommitHook {
	ch.mu.RLock()
	defer ch.mu.RUnlock()
	toret := make([]CommitHook, len(ch.hooks))
	copy(toret, ch.hooks)
	return toret
}

// CommitHook is an abstraction for executing arbitrary commands after atomic database commits
type CommitHook interface {
	// Execute is arbitrary read-only function whose arguments are new Dataset commit into a specific Database.
	// The returned values are a callback function and an error. The callback function is
	// a Wait function which is optional. If returned, it will be registered with the ReplicationStatusController. If the
	// hook implements NotifyWaitFailedCommitHook, it will be notified if the Wait function returns an error.
	// The |Error| returned is actually ignored by the caller. It exists primarily for for unit testing. Any error which
	// happens in a hook should be logged by the hook itself.
	Execute(ctx context.Context, ds datas.Dataset, db *DoltDB) (func(context.Context) error, error)
	// ExecuteForWorkingSets returns whether or not the hook should be executed for working set updates
	ExecuteForWorkingSets() bool
	// ExecuteForReplicaWrite returns whether or not the hook should be executed
	// for writes received through the remotesapi endpoint as a cluster standby
	// replica. Hooks like auto GC and stats should return true, while replication
	// hooks (cluster replication, push-on-write) should return false to avoid
	// replication loops.
	ExecuteForReplicaWrite() bool
}

// NotifyWaitFailedCommitHook is an optional interface that can be implemented by CommitHooks.
// If a commit hook supports this interface, it can be notified if waiting for
// replication in the callback returned by |Execute| failed to complete in time
// or returned an error.
type NotifyWaitFailedCommitHook interface {
	NotifyWaitFailed()
}

// CloseableCommitHook is an optional interface for a CommitHook that holds resources, such as an open remote
// database. [DoltDB.Close] closes the hooks registered on it that implement it, so such a hook must be registered on
// only one DoltDB.
type CloseableCommitHook interface {
	CommitHook
	Close() error
}

func (db hooksDatabase) withReplicationStatusController(rsc *ReplicationStatusController) hooksDatabase {
	db.rsc = rsc
	return db
}

func (db hooksDatabase) PostCommitHooks() []CommitHook {
	return db.hooks.get()
}

func (db hooksDatabase) ExecuteCommitHooks(ctx context.Context, ds datas.Dataset, replicaWrite bool) {
	hooks := db.hooks.get()
	isWorkingSet := ref.IsWorkingSet(ds.ID())
	var wg sync.WaitGroup
	rsc := db.rsc
	var ioff int
	if rsc != nil {
		ioff = len(rsc.Wait)
		rsc.Wait = append(rsc.Wait, make([]func(context.Context) error, len(hooks))...)
		rsc.NotifyWaitFailed = append(rsc.NotifyWaitFailed, make([]func(), len(hooks))...)
	}
	for il, hook := range hooks {
		if (!isWorkingSet || hook.ExecuteForWorkingSets()) && (!replicaWrite || hook.ExecuteForReplicaWrite()) {
			i := il
			hook := hook
			wg.Add(1)
			go func() {
				defer wg.Done()
				// The error returned is intentionally ignored here. Hooks are expected to log errors themselves. The interface returns
				// the error primarily for testing purposes.
				f, _ := hook.Execute(ctx, ds, db.db)
				if rsc != nil {
					rsc.Wait[i+ioff] = f
					if nf, ok := hook.(NotifyWaitFailedCommitHook); ok {
						rsc.NotifyWaitFailed[i+ioff] = nf.NotifyWaitFailed
					} else {
						rsc.NotifyWaitFailed[i+ioff] = func() {}
					}
				}
			}()
		}
	}
	wg.Wait()
	if rsc != nil {
		j := ioff
		for i := ioff; i < len(rsc.Wait); i++ {
			// compact out any nil entries
			if rsc.Wait[i] != nil {
				rsc.Wait[j] = rsc.Wait[i]
				rsc.NotifyWaitFailed[j] = rsc.NotifyWaitFailed[i]
				j++
			}
		}
		rsc.Wait = rsc.Wait[:j]
		rsc.NotifyWaitFailed = rsc.NotifyWaitFailed[:j]
	}
}

func (db hooksDatabase) CommitDatasets(ctx context.Context, updates []datas.DatasetUpdate) ([]datas.Dataset, error) {
	datasets, err := db.Database.CommitDatasets(ctx, updates)
	if err != nil {
		return nil, err
	}

	for _, ds := range datasets {
		db.ExecuteCommitHooks(ctx, ds, false)
	}
	return datasets, nil
}

func (db hooksDatabase) Commit(ctx context.Context, ds datas.Dataset, v types.Value, opts datas.CommitOptions) (datas.Dataset, error) {
	ds, err := db.Database.Commit(ctx, ds, v, opts)
	if err == nil {
		db.ExecuteCommitHooks(ctx, ds, false)
	}
	return ds, err
}

func (db hooksDatabase) WriteCommit(ctx context.Context, ds datas.Dataset, commit *datas.Commit) (datas.Dataset, error) {
	ds, err := db.Database.WriteCommit(ctx, ds, commit)
	if err == nil {
		db.ExecuteCommitHooks(ctx, ds, false)
	}
	return ds, err
}

func (db hooksDatabase) SetHead(ctx context.Context, ds datas.Dataset, newHeadAddr hash.Hash, ws string, preconditions ...datas.Precondition) (datas.Dataset, error) {
	ds, err := db.Database.SetHead(ctx, ds, newHeadAddr, ws, preconditions...)
	if err == nil {
		db.ExecuteCommitHooks(ctx, ds, false)
	}
	return ds, err
}

func (db hooksDatabase) FastForward(ctx context.Context, ds datas.Dataset, newHeadAddr hash.Hash, workingSetPath string, dirtyWorking *datas.DirtyWorkingRootUpdate) (datas.Dataset, error) {
	ds, err := db.Database.FastForward(ctx, ds, newHeadAddr, workingSetPath, dirtyWorking)
	if err == nil {
		db.ExecuteCommitHooks(ctx, ds, false)
	}
	return ds, err
}

func (db hooksDatabase) Delete(ctx context.Context, ds datas.Dataset, workingSetPath string, preconditions ...datas.Precondition) (datas.Dataset, error) {
	ds, err := db.Database.Delete(ctx, ds, workingSetPath, preconditions...)
	if err == nil {
		db.ExecuteCommitHooks(ctx, datas.NewHeadlessDataset(ds.Database(), ds.ID()), false)
	}
	return ds, err
}

func (db hooksDatabase) UpdateWorkingSet(ctx context.Context, ds datas.Dataset, workingSet datas.WorkingSetSpec, prevHash hash.Hash) (datas.Dataset, error) {
	ds, err := db.Database.UpdateWorkingSet(ctx, ds, workingSet, prevHash)
	if err == nil {
		db.ExecuteCommitHooks(ctx, ds, false)
	}
	return ds, err
}

func (db hooksDatabase) Tag(ctx context.Context, ds datas.Dataset, commitAddr hash.Hash, opts datas.TagOptions) (datas.Dataset, error) {
	ds, err := db.Database.Tag(ctx, ds, commitAddr, opts)
	if err == nil {
		db.ExecuteCommitHooks(ctx, ds, false)
	}
	return ds, err
}

func (db hooksDatabase) SetTuple(ctx context.Context, ds datas.Dataset, val []byte) (datas.Dataset, error) {
	ds, err := db.Database.SetTuple(ctx, ds, val)
	if err == nil {
		db.ExecuteCommitHooks(ctx, ds, false)
	}
	return ds, err
}
