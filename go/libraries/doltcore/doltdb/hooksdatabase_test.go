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

package doltdb

import (
	"context"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/types"
)

type closeCountingHook struct {
	closes int
}

func (h *closeCountingHook) Execute(context.Context, datas.Dataset, *DoltDB) (func(context.Context) error, error) {
	return nil, nil
}
func (h *closeCountingHook) ExecuteForWorkingSets() bool  { return false }
func (h *closeCountingHook) ExecuteForReplicaWrite() bool { return false }
func (h *closeCountingHook) Close() error {
	h.closes++
	return nil
}

func TestDoltDBCloseClosesCommitHooks(t *testing.T) {
	ctx := context.Background()
	ddb, err := LoadDoltDB(ctx, types.Format_DOLT, InMemDoltDB, filesys.LocalFS)
	require.NoError(t, err)
	closeable := &closeCountingHook{}
	ddb.PrependCommitHooks(ctx, closeable)

	require.NoError(t, ddb.Close())
	require.NoError(t, ddb.Close())
	assert.Equal(t, 1, closeable.closes)
	assert.Empty(t, ddb.db.PostCommitHooks())
}

type recordingHook struct {
	mu    sync.Mutex
	heads map[string]bool
}

func (h *recordingHook) Execute(_ context.Context, ds datas.Dataset, _ *DoltDB) (func(context.Context) error, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.heads[ds.ID()] = ds.HasHead()
	return func(context.Context) error { return nil }, nil
}
func (h *recordingHook) ExecuteForWorkingSets() bool  { return true }
func (h *recordingHook) ExecuteForReplicaWrite() bool { return false }

func TestExecuteCommitHooksForRootUpdate(t *testing.T) {
	ctx := context.Background()
	ddb, err := LoadDoltDB(ctx, types.Format_DOLT, InMemDoltDB, filesys.LocalFS)
	require.NoError(t, err)
	defer ddb.Close()
	require.NoError(t, ddb.WriteEmptyRepo(ctx, "main", "Bill Billerson", "bigbillieb@fake.horse"))
	mainRef := ref.NewBranchRef("main")
	head, err := ddb.ResolveCommitRef(ctx, mainRef)
	require.NoError(t, err)
	headAddr, err := head.HashOf()
	require.NoError(t, err)
	require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("unchanged"), head, nil))

	hook := &recordingHook{heads: make(map[string]bool)}
	ddb.PrependCommitHooks(ctx, hook)

	addedRef := ref.NewBranchRef("added")
	var rsc ReplicationStatusController
	err = ddb.ExecuteCommitHooksForRootUpdate(ctx, &rsc, func() error {
		// Write through the unwrapped database, so only ExecuteCommitHooksForRootUpdate runs the hooks.
		ds, err := ddb.db.Database.GetDataset(ctx, addedRef.String())
		if err != nil {
			return err
		}
		if _, err = ddb.db.Database.SetHead(ctx, ds, headAddr, ""); err != nil {
			return err
		}
		ds, err = ddb.db.Database.GetDataset(ctx, mainRef.String())
		if err != nil {
			return err
		}
		_, err = ddb.db.Database.Delete(ctx, ds, "")
		return err
	})
	require.NoError(t, err)

	ids := make([]string, 0, len(hook.heads))
	for id := range hook.heads {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	assert.Equal(t, []string{addedRef.String(), mainRef.String()}, ids)
	assert.True(t, hook.heads[addedRef.String()])
	assert.False(t, hook.heads[mainRef.String()])
	assert.Len(t, rsc.Wait, 2)
	assert.Len(t, rsc.NotifyWaitFailed, 2)
}
