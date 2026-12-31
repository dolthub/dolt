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
	"fmt"
	"io"
	"testing"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly/message"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func setupReadManyBenchStore(b *testing.B, count int) (*nodeStore, hash.HashSlice) {
	b.Helper()
	ctx := context.Background()
	ts := &chunks.TestStorage{}
	cs := ts.NewViewWithFormat(types.Format_DOLT.VersionString())
	ns := &nodeStore{
		store: cs,
		cache: newChunkCache(16 * 1024 * 1024),
		bp:    pool.NewBuffPool(),
		bbp:   &blobBuilderPool,
	}

	addrs := make(hash.HashSlice, count)
	kb := val.NewTupleBuilder(keyDesc, ns)
	vb := val.NewTupleBuilder(valDesc, ns)
	for i := 0; i < count; i++ {
		kb.PutInt64(0, int64(i))
		vb.PutInt64(0, int64(i))
		vb.PutInt64(1, int64(i+1))
		k, err := kb.Build(ctx, ns.Pool())
		if err != nil {
			b.Fatal(err)
		}
		v, err := vb.Build(ctx, ns.Pool())
		if err != nil {
			b.Fatal(err)
		}
		nd := newLeafNode([]Item{Item(k)}, []Item{Item(v)})
		h, err := ns.Write(ctx, nd)
		if err != nil {
			b.Fatal(err)
		}
		addrs[i] = h
	}
	return ns, addrs
}

func BenchmarkReadManyCacheHit(b *testing.B) {
	ctx := context.Background()
	for _, n := range []int{32, 256} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			ns, addrs := setupReadManyBenchStore(b, n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				nodes, err := ns.ReadMany(ctx, addrs)
				if err != nil || len(nodes) != n {
					b.Fatalf("ReadMany failed: len=%d err=%v", len(nodes), err)
				}
			}
		})
	}
}

func BenchmarkReadManyPartialHit(b *testing.B) {
	ctx := context.Background()
	const n = 256
	ns, addrs := setupReadManyBenchStore(b, n)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		ns.PurgeCaches()
		for j := 0; j < n/2; j++ {
			if _, err := ns.Read(ctx, addrs[j]); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		nodes, err := ns.ReadMany(ctx, addrs)
		if err != nil || len(nodes) != n {
			b.Fatalf("ReadMany failed: len=%d err=%v", len(nodes), err)
		}
	}
}

func BenchmarkReadManyAllMiss(b *testing.B) {
	ctx := context.Background()
	const n = 256
	ns, addrs := setupReadManyBenchStore(b, n)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		ns.PurgeCaches()
		b.StartTimer()
		nodes, err := ns.ReadMany(ctx, addrs)
		if err != nil || len(nodes) != n {
			b.Fatalf("ReadMany failed: len=%d err=%v", len(nodes), err)
		}
	}
}

func BenchmarkFetchOrdinalRangeCached(b *testing.B) {
	ctx := context.Background()
	ts := &chunks.TestStorage{}
	cs := ts.NewViewWithFormat(types.Format_DOLT.VersionString())
	ns := &nodeStore{
		store: cs,
		cache: newChunkCache(64 * 1024 * 1024),
		bp:    pool.NewBuffPool(),
		bbp:   &blobBuilderPool,
	}
	s := message.NewProllyMapSerializer(keyDesc, valDesc, ns.Pool())

	const total = 50_000
	chkr, err := newEmptyChunker(ctx, ns, s)
	if err != nil {
		b.Fatal(err)
	}
	kb := val.NewTupleBuilder(keyDesc, ns)
	vb := val.NewTupleBuilder(valDesc, ns)
	for i := 0; i < total; i++ {
		kb.PutInt64(0, int64(i))
		vb.PutInt64(0, int64(i))
		vb.PutInt64(1, int64(i+1))
		vb.PutInt64(2, int64(i+2))
		vb.PutInt64(3, int64(i+3))
		k, err := kb.Build(ctx, ns.Pool())
		if err != nil {
			b.Fatal(err)
		}
		v, err := vb.Build(ctx, ns.Pool())
		if err != nil {
			b.Fatal(err)
		}
		if err := chkr.AddPair(ctx, Item(k), Item(v)); err != nil {
			b.Fatal(err)
		}
	}
	root, err := chkr.Done(ctx)
	if err != nil {
		b.Fatal(err)
	}
	sm := StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]{
		Root:      root,
		NodeStore: ns,
		Order:     keyDesc,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		iter, err := sm.FetchOrdinalRange(ctx, 0, total)
		if err != nil {
			b.Fatal(err)
		}
		for {
			_, _, err := iter.Next(ctx)
			if err == io.EOF {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}
