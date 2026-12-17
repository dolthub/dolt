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

package nbs

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/constants"
)

func newTestRotatingGCCopier(t *testing.T) (*NomsBlockStore, *rotatingGCCopier, *UnlimitedQuotaProvider) {
	ctx := context.Background()
	q := NewUnlimitedMemQuotaProvider()
	st, err := NewLocalStore(ctx, constants.FormatDoltString, t.TempDir(), defaultMemTableSize, q, false)
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	tfp, ok := st.persister.(tableFilePersister)
	require.True(t, ok)
	// A 1-byte limit rotates on every chunk.
	gcc, err := newRotatingGCCopier(chunks.NoArchive, tfp, st, 1, false)
	require.NoError(t, err)
	return st, gcc, q
}

func addTestChunks(t *testing.T, gcc *rotatingGCCopier, prefix string, n int) {
	for i := 0; i < n; i++ {
		c := chunks.NewChunk([]byte(fmt.Sprintf("%s-%03d", prefix, i)))
		require.NoError(t, gcc.addChunk(context.Background(), ChunkToCompressedChunk(c)))
	}
}

// cancel must not release |specs| while rotate goroutines are still appending to it.
func TestRotatingGCCopierCancelWaitsForRotate(t *testing.T) {
	st, gcc, q := newTestRotatingGCCopier(t)
	addTestChunks(t, gcc, "rotate-cancel-chunk", 8)
	require.NoError(t, gcc.cancel(context.Background()))
	require.NoError(t, st.Close())
	require.Equal(t, uint64(0), q.Usage(), "leaked chunkSource references after cancel")
}

func TestRotatingGCCopierFinalizeThenCancel(t *testing.T) {
	ctx := context.Background()
	st, gcc, q := newTestRotatingGCCopier(t)
	addTestChunks(t, gcc, "finalize-cancel-chunk", 8)
	specs, err := gcc.finalize(ctx)
	require.NoError(t, err)
	require.Len(t, specs.specs, 8)
	require.Len(t, specs.sourceSet, 8)
	require.NoError(t, gcc.cancel(ctx))
	require.NoError(t, gcc.cancel(ctx))
	_, err = gcc.finalize(ctx)
	require.Error(t, err)
	require.NoError(t, st.Close())
	require.Equal(t, uint64(0), q.Usage(), "leaked chunkSource references after cancel")
}

// Sessions can keep committing to a store while GC is copying its chunks. Each
// rotate goroutine reads nbs.tables in newlyWrittenSources.append to open the
// table file it just wrote, and each Commit replaces nbs.tables. This test
// overlaps the two so that -race reports any unsynchronized access.
func TestRotatingGCCopierFinalizeWithConcurrentCommits(t *testing.T) {
	ctx := context.Background()
	st, gcc, _ := newTestRotatingGCCopier(t)

	started := make(chan struct{})
	stop := make(chan struct{})
	commitErr := make(chan error, 1)
	// The committing session: put a chunk and commit it as the new root, over
	// and over, until |stop| is closed.
	go func() {
		commitErr <- func() error {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return nil
				default:
				}
				root, err := st.Root(ctx)
				if err != nil {
					return err
				}
				c := chunks.NewChunk([]byte(fmt.Sprintf("concurrent-commit-%06d", i)))
				if err := st.Put(ctx, c, noopGetAddrs); err != nil {
					return err
				}
				if _, err := st.Commit(ctx, c.Hash(), root); err != nil {
					return err
				}
				if i == 0 {
					close(started)
				}
			}
		}()
	}()

	// Don't start copying until a commit has landed, so that commits are already
	// in progress when the first rotate goroutine runs.
	select {
	case <-started:
	case err := <-commitErr:
		require.NoError(t, err)
		t.Fatal("commit goroutine exited early")
	}
	// Every chunk rotates, so this spawns 16 goroutines which each call append.
	addTestChunks(t, gcc, "rotate-append-chunk", 16)
	// finalize waits for those goroutines. Stopping the commits only after it
	// returns keeps them running for every append.
	_, err := gcc.finalize(ctx)
	close(stop)
	require.NoError(t, <-commitErr)
	require.NoError(t, err)
	require.NoError(t, gcc.cancel(ctx))
}
