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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
)

func TestSaveHashesPropagatesGetAddrsError(t *testing.T) {
	ctx := context.Background()
	_, _, _, st := makeStoreWithFakes(t)
	defer st.Close()

	c := chunks.NewChunk([]byte("chunk-whose-getaddrs-fails"))
	require.NoError(t, st.Put(ctx, c, noopGetAddrs))
	ok, err := st.Commit(ctx, c.Hash(), hash.Hash{})
	require.NoError(t, err)
	require.True(t, ok)

	errTraverse := errors.New("injected getAddrs failure")
	failingGetAddrs := func(chunks.Chunk, func(hash.Hash) error) error {
		return errTraverse
	}
	noopFilter := func(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil }

	ms, err := st.MarkAndSweepChunks(ctx, failingGetAddrs, noopFilter, st, chunks.GCConfig{
		Mode:                chunks.GCMode_Full,
		IncrementalFileSize: chunks.IncrementalGCTablesDisabled,
	}, false)
	require.NoError(t, err)
	defer ms.Close(ctx)

	require.ErrorIs(t, ms.SaveHashes(ctx, hash.NewHashSet(c.Hash())), errTraverse)
}

// A Commit parked in waitForGC releases |nbs.mu|. If the GC ends and a new
// one begins before the Commit reacquires it, the new GC has not seen the
// root being published, and the Commit must report it to the new keeper.
//
// As in TestWaitForGCNotTrappedAcrossCycles, holding |nbs.mu| across
// lockedEndGC and lockedBeginGC makes the new GC win that race.
func TestCommitRechecksKeeperAcrossGCCycles(t *testing.T) {
	// |blockOn| picks the chunk GC 1's keeper blocks on: the new root
	// itself, or an already persisted chunk in the memtable being flushed.
	for _, blockOnRoot := range []bool{true, false} {
		name := "memtable"
		if blockOnRoot {
			name = "root"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			_, _, _, st := makeStoreWithFakes(t)
			defer st.Close()

			cA := chunks.NewChunk([]byte("root-A"))
			x := chunks.NewChunk([]byte("already-persisted"))
			require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
			require.NoError(t, st.Put(ctx, x, noopGetAddrs))
			ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			cB := chunks.NewChunk([]byte("root-B"))
			require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
			require.NoError(t, st.Put(ctx, x, noopGetAddrs))

			blockOn := x.Hash()
			if blockOnRoot {
				blockOn = cB.Hash()
			}
			blocked := make(chan struct{}, 1)
			require.NoError(t, st.BeginGC(ctx, func(h hash.Hash) bool {
				if h != blockOn {
					return false
				}
				select {
				case blocked <- struct{}{}:
				default:
				}
				return true
			}, chunks.GCMode_Full))

			done := make(chan error, 1)
			go func() {
				ok, err := st.Commit(ctx, cB.Hash(), cA.Hash())
				if err == nil && !ok {
					err = errors.New("commit returned false")
				}
				done <- err
			}()

			// Commit holds |nbs.mu| until it parks in waitForGC.
			<-blocked
			st.mu.Lock()
			st.lockedEndGC()
			// Read after |done|, which orders them after the Commit.
			var gc2SawRoot, gc2SawRootLate bool
			require.NoError(t, st.lockedBeginGC(ctx, func(h hash.Hash) bool {
				if h == cB.Hash() {
					// Called with |nbs.mu| held.
					gc2SawRootLate = gc2SawRootLate || st.upstream.root == cB.Hash()
					gc2SawRoot = true
				}
				return false
			}))
			st.mu.Unlock()

			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("Commit stayed parked")
			}
			st.EndGC(chunks.GCMode_Full)
			require.True(t, gc2SawRoot, "Commit published a root without reporting it to GC 2's keeper")
			require.False(t, gc2SawRootLate, "GC 2 learned of the root after it was published")
		})
	}
}

// A Commit parked in waitForGC while flushing the memtable must not publish
// over a root another Commit published in the meantime.
func TestCommitAfterGCWaitRechecksLast(t *testing.T) {
	ctx := context.Background()
	_, _, _, st := makeStoreWithFakes(t)
	defer st.Close()

	cA := chunks.NewChunk([]byte("root-A"))
	x := chunks.NewChunk([]byte("already-persisted"))
	require.NoError(t, st.Put(ctx, cA, noopGetAddrs))
	require.NoError(t, st.Put(ctx, x, noopGetAddrs))
	ok, err := st.Commit(ctx, cA.Hash(), hash.Hash{})
	require.NoError(t, err)
	require.True(t, ok)

	cB := chunks.NewChunk([]byte("root-B"))
	cC := chunks.NewChunk([]byte("root-C"))
	require.NoError(t, st.Put(ctx, cB, noopGetAddrs))
	require.NoError(t, st.Put(ctx, cC, noopGetAddrs))
	require.NoError(t, st.Put(ctx, x, noopGetAddrs))

	// Block the first memtable flush only, so the second Commit can land.
	blocked := make(chan struct{})
	var blockedOnce bool
	require.NoError(t, st.BeginGC(ctx, func(h hash.Hash) bool {
		if h == x.Hash() && !blockedOnce {
			blockedOnce = true
			close(blocked)
			return true
		}
		return false
	}, chunks.GCMode_Full))

	type res struct {
		ok  bool
		err error
	}
	done := make(chan res, 1)
	go func() {
		ok, err := st.Commit(ctx, cB.Hash(), cA.Hash())
		done <- res{ok, err}
	}()

	<-blocked
	// Acquiring |nbs.mu| means the first Commit is parked.
	st.mu.Lock()
	st.mu.Unlock()
	ok, err = st.Commit(ctx, cC.Hash(), cA.Hash())
	require.NoError(t, err)
	require.True(t, ok)
	st.EndGC(chunks.GCMode_Full)

	select {
	case r := <-done:
		require.NoError(t, r.err)
		require.False(t, r.ok, "Commit published over a root it did not expect")
	case <-time.After(5 * time.Second):
		t.Fatal("Commit stayed parked")
	}
	root, err := st.Root(ctx)
	require.NoError(t, err)
	require.Equal(t, cC.Hash(), root)
}
