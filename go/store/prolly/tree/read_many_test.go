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

package tree

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly/message"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

type spyChunkStore struct {
	chunks.ChunkStore
	getManyCalls  atomic.Int64
	getManyHashes atomic.Int64
	onGetMany     func(ctx context.Context, hashes hash.HashSet)
	concurrentCB  bool
}

func (s *spyChunkStore) GetMany(ctx context.Context, hashes hash.HashSet, found func(context.Context, *chunks.Chunk)) error {
	s.getManyCalls.Add(1)
	s.getManyHashes.Add(int64(len(hashes)))
	if s.onGetMany != nil {
		s.onGetMany(ctx, hashes)
	}
	if !s.concurrentCB {
		return s.ChunkStore.GetMany(ctx, hashes, found)
	}
	var collected []*chunks.Chunk
	if err := s.ChunkStore.GetMany(ctx, hashes, func(_ context.Context, c *chunks.Chunk) {
		cp := *c
		collected = append(collected, &cp)
	}); err != nil {
		return err
	}
	var wg sync.WaitGroup
	for _, c := range collected {
		wg.Add(1)
		go func(ch *chunks.Chunk) {
			defer wg.Done()
			found(ctx, ch)
		}(c)
	}
	wg.Wait()
	return nil
}

func newIsolatedNodeStore(cs chunks.ChunkStore) *nodeStore {
	return &nodeStore{
		store: cs,
		cache: newChunkCache(4 * 1024 * 1024),
		bp:    pool.NewBuffPool(),
		bbp:   &blobBuilderPool,
	}
}

func TestNodeStoreReadMany(t *testing.T) {
	ctx := context.Background()

	makeNodes := func(t *testing.T, ns NodeStore, n int) ([]hash.Hash, []*Node) {
		t.Helper()
		addrs := make([]hash.Hash, n)
		nodes := make([]*Node, n)
		for i := 0; i < n; i++ {
			kb := val.NewTupleBuilder(keyDesc, ns)
			vb := val.NewTupleBuilder(valDesc, ns)
			kb.PutInt64(0, int64(i))
			vb.PutInt64(0, int64(i*10))
			k, err := kb.Build(ctx, ns.Pool())
			require.NoError(t, err)
			v, err := vb.Build(ctx, ns.Pool())
			require.NoError(t, err)
			nd := newLeafNode([]Item{Item(k)}, []Item{Item(v)})
			h, err := ns.Write(ctx, nd)
			require.NoError(t, err)
			addrs[i] = h
			nodes[i] = nd
		}
		return addrs, nodes
	}

	t.Run("empty input skips ChunkStore", func(t *testing.T) {
		ts := &chunks.TestStorage{}
		spy := &spyChunkStore{ChunkStore: ts.NewViewWithFormat(types.Format_DOLT.VersionString())}
		ns := newIsolatedNodeStore(spy)

		got, err := ns.ReadMany(ctx, nil)
		require.NoError(t, err)
		require.Empty(t, got)
		require.Equal(t, int64(0), spy.getManyCalls.Load())
	})

	t.Run("100 percent cache hit skips ChunkStore and avoids map allocs", func(t *testing.T) {
		ts := &chunks.TestStorage{}
		spy := &spyChunkStore{ChunkStore: ts.NewViewWithFormat(types.Format_DOLT.VersionString())}
		ns := newIsolatedNodeStore(spy)

		addrs, want := makeNodes(t, ns, 32)
		spy.getManyCalls.Store(0)

		got, err := ns.ReadMany(ctx, addrs)
		require.NoError(t, err)
		require.Len(t, got, len(want))
		for i := range want {
			require.Equal(t, want[i].HashOf(), got[i].HashOf())
		}
		require.Equal(t, int64(0), spy.getManyCalls.Load())

		allocs := testing.AllocsPerRun(50, func() {
			_, _ = ns.ReadMany(ctx, addrs)
		})
		// Only the returned []*Node slice should be allocated on a 100% cache hit.
		require.LessOrEqual(t, allocs, float64(1))
	})

	t.Run("partial hit fetches only missed hashes and populates cache", func(t *testing.T) {
		ts := &chunks.TestStorage{}
		spy := &spyChunkStore{ChunkStore: ts.NewViewWithFormat(types.Format_DOLT.VersionString())}
		ns := newIsolatedNodeStore(spy)

		addrs, want := makeNodes(t, ns, 20)
		ns.PurgeCaches()
		// Warm the first 8 and last 4 nodes in cache; middle 8 miss.
		for _, idx := range []int{0, 1, 2, 3, 4, 5, 6, 7, 16, 17, 18, 19} {
			_, err := ns.Read(ctx, addrs[idx])
			require.NoError(t, err)
		}
		spy.getManyCalls.Store(0)
		spy.getManyHashes.Store(0)

		got, err := ns.ReadMany(ctx, addrs)
		require.NoError(t, err)
		require.Len(t, got, len(want))
		for i := range want {
			require.NotNil(t, got[i])
			require.Equal(t, want[i].HashOf(), got[i].HashOf())
		}
		require.Equal(t, int64(1), spy.getManyCalls.Load())
		require.Equal(t, int64(8), spy.getManyHashes.Load())

		// Second ReadMany must be a 100% cache hit.
		spy.getManyCalls.Store(0)
		got2, err := ns.ReadMany(ctx, addrs)
		require.NoError(t, err)
		require.Len(t, got2, len(want))
		require.Equal(t, int64(0), spy.getManyCalls.Load())
	})

	t.Run("duplicate hashes deduplicated in GetMany", func(t *testing.T) {
		ts := &chunks.TestStorage{}
		spy := &spyChunkStore{ChunkStore: ts.NewViewWithFormat(types.Format_DOLT.VersionString())}
		ns := newIsolatedNodeStore(spy)

		addrs, want := makeNodes(t, ns, 4)
		ns.PurgeCaches()

		req := hash.HashSlice{addrs[0], addrs[1], addrs[0], addrs[2], addrs[1], addrs[0]}
		got, err := ns.ReadMany(ctx, req)
		require.NoError(t, err)
		require.Len(t, got, len(req))
		require.Equal(t, want[0].HashOf(), got[0].HashOf())
		require.Equal(t, want[1].HashOf(), got[1].HashOf())
		require.Equal(t, want[0].HashOf(), got[2].HashOf())
		require.Equal(t, want[2].HashOf(), got[3].HashOf())
		require.Equal(t, want[1].HashOf(), got[4].HashOf())
		require.Equal(t, want[0].HashOf(), got[5].HashOf())
		// Unique missed hashes: addrs[0], addrs[1], addrs[2] = 3.
		require.Equal(t, int64(3), spy.getManyHashes.Load())
	})

	t.Run("missing chunk returns error", func(t *testing.T) {
		ts := &chunks.TestStorage{}
		spy := &spyChunkStore{ChunkStore: ts.NewViewWithFormat(types.Format_DOLT.VersionString())}
		ns := newIsolatedNodeStore(spy)

		addrs, _ := makeNodes(t, ns, 2)
		ns.PurgeCaches()
		missing := hash.Of([]byte("nonexistent-chunk"))

		_, err := ns.ReadMany(ctx, hash.HashSlice{addrs[0], missing, addrs[1]})
		require.ErrorContains(t, err, missing.String())
		require.Equal(t, int64(3), spy.getManyHashes.Load())
	})

	t.Run("concurrent GetMany callbacks race-free", func(t *testing.T) {
		ts := &chunks.TestStorage{}
		spy := &spyChunkStore{
			ChunkStore:   ts.NewViewWithFormat(types.Format_DOLT.VersionString()),
			concurrentCB: true,
		}
		ns := newIsolatedNodeStore(spy)

		addrs, want := makeNodes(t, ns, 32)
		ns.PurgeCaches()

		got, err := ns.ReadMany(ctx, addrs)
		require.NoError(t, err)
		require.Len(t, got, len(want))
		for i := range want {
			require.Equal(t, want[i].HashOf(), got[i].HashOf())
		}
	})

	t.Run("purge during GetMany drops stale cache inserts", func(t *testing.T) {
		ts := &chunks.TestStorage{}
		var ns *nodeStore
		spy := &spyChunkStore{
			ChunkStore: ts.NewViewWithFormat(types.Format_DOLT.VersionString()),
			onGetMany: func(_ context.Context, _ hash.HashSet) {
				ns.PurgeCaches()
			},
		}
		ns = newIsolatedNodeStore(spy)

		addrs, _ := makeNodes(t, ns, 8)
		ns.PurgeCaches()

		got, err := ns.ReadMany(ctx, addrs)
		require.NoError(t, err)
		require.Len(t, got, len(addrs))

		// Because cache was purged during GetMany, none of the fetched entries should be cached.
		for _, a := range addrs {
			_, _, ok := ns.cache.get(a)
			require.False(t, ok)
		}
	})
}

func TestFetchLeafNodeSpanExactBoundaries(t *testing.T) {
	ctx := context.Background()
	ns := NewTestNodeStore()
	s := message.NewProllyMapSerializer(keyDesc, valDesc, ns.Pool())

	const total = 25_000
	chkr, err := newEmptyChunker(ctx, ns, s)
	require.NoError(t, err)
	kb := val.NewTupleBuilder(keyDesc, ns)
	vb := val.NewTupleBuilder(valDesc, ns)
	for i := 0; i < total; i++ {
		kb.PutInt64(0, int64(i))
		vb.PutInt64(0, int64(i))
		vb.PutInt64(1, int64(i+1))
		vb.PutInt64(2, int64(i+2))
		vb.PutInt64(3, int64(i+3))
		k, err := kb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		v, err := vb.Build(ctx, ns.Pool())
		require.NoError(t, err)
		require.NoError(t, chkr.AddPair(ctx, Item(k), Item(v)))
	}
	root, err := chkr.Done(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, root.Level(), 2, "expected height >= 3 tree")

	rootLoaded, err := root.LoadSubtrees()
	require.NoError(t, err)
	require.GreaterOrEqual(t, rootLoaded.Count(), 3)

	c0 := rootLoaded.GetSubtreeCount(0)
	c1 := rootLoaded.GetSubtreeCount(1)

	// Start exactly on the boundary of root's second subtree (c0):
	// recursiveFetchLeafNodeSpan must skip subtree 0 completely (LocalStart == 0).
	span, err := fetchLeafNodeSpan(ctx, ns, root, c0, c0+50)
	require.NoError(t, err)
	require.Equal(t, 0, span.LocalStart, "exact subtree boundary must not fetch preceding dead leaf")
	require.Equal(t, 1, len(span.Leaves))

	// Range spanning across root children 0..1 while ending early inside child 1 (with child 2+ still present):
	// break outer must not fetch children of root child 2+.
	sm := StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]{
		Root:      root,
		NodeStore: ns,
		Order:     keyDesc,
	}
	testRanges := [][2]uint64{
		{0, c0},
		{c0, c0 + 1},
		{c0, c0 + c1},
		{c0 - 5, c0 + 5},
		{c0 - 1, c0 + c1 + 10},
		{c0 + c1, total},
	}
	for _, r := range testRanges {
		start, stop := r[0], r[1]
		spanIter, err := sm.FetchOrdinalRange(ctx, start, stop)
		require.NoError(t, err)
		ordIter, err := sm.IterOrdinalRange(ctx, start, stop)
		require.NoError(t, err)

		var got int64
		for {
			sk, sv, serr := spanIter.Next(ctx)
			ok, ov, oerr := ordIter.Next(ctx)
			if serr == io.EOF || oerr == io.EOF {
				require.Equal(t, io.EOF, serr, "range [%d, %d)", start, stop)
				require.Equal(t, io.EOF, oerr, "range [%d, %d)", start, stop)
				break
			}
			require.NoError(t, serr)
			require.NoError(t, oerr)
			require.Equal(t, ok, sk)
			require.Equal(t, ov, sv)
			got++
		}
		require.Equal(t, int64(stop-start), got)
	}
}
