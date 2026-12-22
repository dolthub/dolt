// Copyright 2021 Dolthub, Inc.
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
	"math"
	"math/rand"
	"os"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/gen/fb/serial"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly/message"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func TestRoundTripInts(t *testing.T) {
	tups, _ := AscendingUintTuples(10)
	keys := make([]val.Tuple, len(tups))
	values := make([]val.Tuple, len(tups))
	for i := range tups {
		keys[i] = tups[i][0]
		values[i] = tups[i][1]
	}
	require.True(t, sumTupleSize(keys)+sumTupleSize(values) < message.MaxVectorOffset)

	nd := NewTupleLeafNode(keys, values)
	assert.True(t, nd.IsLeaf())
	assert.Equal(t, len(keys), int(nd.count))
	for i := range keys {
		assert.Equal(t, keys[i], val.Tuple(nd.GetKey(i)))
		assert.Equal(t, values[i], val.Tuple(nd.GetValue(i)))
	}
}

func TestRoundTripNodeItems(t *testing.T) {
	for trial := 0; trial < 100; trial++ {
		keys, values := randomNodeItemPairs(t, (rand.Int()%101)+50)
		require.True(t, sumSize(keys)+sumSize(values) < message.MaxVectorOffset)

		nd := newLeafNode(keys, values)
		assert.True(t, nd.IsLeaf())
		assert.Equal(t, len(keys), int(nd.count))
		for i := range keys {
			assert.Equal(t, keys[i], nd.GetKey(i))
			assert.Equal(t, values[i], nd.GetValue(i))
		}
	}
}

func BenchmarkNodeGet(b *testing.B) {
	const (
		count int = 128
		mask  int = 0x7f
	)
	tuples, _ := AscendingUintTuples(count)
	assert.Len(b, tuples, count)
	keys := make([]Item, count)
	vals := make([]Item, count)
	for i := range tuples {
		keys[i] = Item(tuples[i][0])
		vals[i] = Item(tuples[i][1])
	}
	nd := newLeafNode(keys, vals)

	var pm serial.ProllyTreeNode
	err := serial.InitProllyTreeNodeRoot(&pm, nd.msg, serial.MessagePrefixSz)
	require.NoError(b, err)
	b.ResetTimer()

	b.Run("ItemAccess Get", func(b *testing.B) {
		var k Item
		for i := 0; i < b.N; i++ {
			k = nd.GetKey(i & mask)
		}
		assert.NotNil(b, k)
	})
	b.Run("Flatbuffers Get", func(b *testing.B) {
		var k Item
		for i := 0; i < b.N; i++ {
			k = flatbuffersGetKey(i&mask, pm)
		}
		assert.NotNil(b, k)
	})
}

// Node.Get() without cached offset metadata
func flatbuffersGetKey(i int, pm serial.ProllyTreeNode) (key []byte) {
	buf := pm.KeyItemsBytes()
	start := pm.KeyOffsets(i)
	stop := pm.KeyOffsets(i + 1)
	key = buf[start:stop]
	return
}

func TestNodeHashValueCompatibility(t *testing.T) {
	keys, values := randomNodeItemPairs(t, (rand.Int()%101)+50)
	nd := newLeafNode(keys, values)
	nbf := types.Format_DOLT
	th, err := ValueFromNode(nd).Hash(nbf)
	require.NoError(t, err)
	assert.Equal(t, nd.HashOf(), th)

	h1 := hash.Parse("kvup5vdur99ush7c18g0kjc6rhdkfdgo")
	h2 := hash.Parse("7e54ill10nji9oao1ja88buh9itaj7k9")
	msg := message.NewAddressMapSerializer(sharedPool).Serialize(
		[][]byte{[]byte("chopin"), []byte("listz")},
		[][]byte{h1[:], h2[:]},
		[]uint64{},
		0)
	nd, fileId, err := NodeFromBytes(msg)
	require.NoError(t, err)
	assert.Equal(t, fileId, serial.AddressMapFileID)
	th, err = ValueFromNode(nd).Hash(nbf)
	require.NoError(t, err)
	assert.Equal(t, nd.HashOf(), th)
}

func TestNodeDecodeValueCompatibility(t *testing.T) {
	keys, values := randomNodeItemPairs(t, (rand.Int()%101)+50)
	nd := newLeafNode(keys, values)

	ts := &chunks.TestStorage{}
	cs := ts.NewView()
	ns := NewNodeStore(cs)
	vs := types.NewValueStore(cs)
	h, err := ns.Write(context.Background(), nd)
	require.NoError(t, err)

	v, err := vs.ReadValue(context.Background(), h)
	require.NoError(t, err)
	assert.Equal(t, nd.bytes(), []byte(v.(types.SerialMessage)))
}

func randomNodeItemPairs(t *testing.T, count int) (keys, values []Item) {
	keys = make([]Item, count)
	for i := range keys {
		sz := (rand.Int() % 41) + 10
		keys[i] = make(Item, sz)
		_, err := rand.Read(keys[i])
		assert.NoError(t, err)
	}

	values = make([]Item, count)
	copy(values, keys)
	rand.Shuffle(len(values), func(i, j int) {
		values[i], values[j] = values[j], values[i]
	})

	return
}

func sumSize(items []Item) (sz uint64) {
	for _, item := range items {
		sz += uint64(len(item))
	}
	return
}

func sumTupleSize(items []val.Tuple) (sz uint64) {
	for _, item := range items {
		sz += uint64(len(item))
	}
	return
}

func TestSamples(t *testing.T) {
	tests := []struct {
		data Samples
		sum  float64
		mean float64
		std  float64
	}{
		{
			data: Samples{1},
			sum:  1.0,
			mean: 1.0,
			std:  0.0,
		},
		{
			data: Samples{1, 2, 3, 4, 5},
			sum:  15.0,
			mean: 3.0,
			std:  math.Sqrt(2),
		},
	}

	for _, test := range tests {
		assert.Equal(t, test.sum, test.data.sum())
		assert.Equal(t, test.mean, test.data.mean())
		assert.Equal(t, test.std, test.data.stdDev())
	}
}

func TestCompareCollatedChunkDiffer(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12342
	ctx := context.Background()
	utf8Default := sql.Collation_utf8mb4_0900_ai_ci

	// Build the same input two different ways: as a single chunk vs. broken into
	// tiny chunks that split UTF-8 runes across chunk boundaries. The comparator
	// must produce the same result either way.
	splitInto := func(s string, size int) [][]byte {
		out := make([][]byte, 0)
		b := []byte(s)
		for len(b) > 0 {
			n := size
			if n > len(b) {
				n = len(b)
			}
			out = append(out, b[:n:n])
			b = b[n:]
		}
		return out
	}

	cases := []struct {
		name      string
		l, r      string
		collation sql.CollationID
		want      int
	}{
		{
			name:      "case-insensitive equal",
			l:         "Hello, world!",
			r:         "HELLO, WORLD!",
			collation: utf8Default,
			want:      0,
		},
		{
			name:      "case-insensitive differs",
			l:         "Hello, world!",
			r:         "Hello, zorld!",
			collation: utf8Default,
			want:      -1,
		},
		{
			name:      "prefix is less",
			l:         "abc",
			r:         "abcd",
			collation: utf8Default,
			want:      -1,
		},
		{
			name:      "binary collation, lowercase greater",
			l:         "ABC",
			r:         "abc",
			collation: sql.Collation_utf8mb4_bin,
			want:      -1,
		},
		{
			name:      "multi-byte runes equal across boundaries",
			l:         "café résumé naïve",
			r:         "café résumé naïve",
			collation: utf8Default,
			want:      0,
		},
		{
			name:      "multi-byte runes differ deep in stream",
			l:         "café résumé naïve",
			r:         "café résumé naïvf",
			collation: utf8Default,
			want:      -1,
		},
		{
			name:      "ignorable zero width space interior",
			l:         "b\u200bob",
			r:         "bob",
			collation: sql.Collation_utf8mb4_unicode_ci,
			want:      0,
		},
		{
			name:      "ignorable zero width space trailing",
			l:         "bob",
			r:         "bob\u200b",
			collation: sql.Collation_utf8mb4_unicode_ci,
			want:      0,
		},
		{
			name:      "consecutive ignorable runes across chunk boundaries",
			l:         "\u200b\u200béob",
			r:         "eob",
			collation: sql.Collation_utf8mb4_unicode_ci,
			want:      0,
		},
		{
			name:      "general_ci does not skip zero width space",
			l:         "b\u200bob",
			r:         "bob",
			collation: sql.Collation_utf8mb4_general_ci,
			want:      1,
		},
		{
			name:      "invalid utf8 byte maps to replacement rune",
			l:         "b\xff\u200bob",
			r:         "b\ufffdob",
			collation: sql.Collation_utf8mb4_unicode_ci,
			want:      0,
		},
		{
			name:      "invalid utf8 byte ordering is transitive",
			l:         "a\xffz",
			r:         "a\xfeb",
			collation: sql.Collation_utf8mb4_unicode_ci,
			want:      1,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, chunk := range []int{1, 2, 3, 7, 128} {
				d := &fakeChunkDiffer{
					lChunks: splitInto(c.l, chunk),
					rChunks: splitInto(c.r, chunk),
				}
				got, err := compareCollatedChunkDiffer(ctx, d, c.collation)
				require.NoError(t, err, "chunk size %d", chunk)
				assert.Equal(t, c.want, got, "chunk size %d", chunk)
			}
		})
	}
}

// fakeChunkDiffer yields fixed lists of (left, right) byte chunks for testing the differ-based
// comparison helpers. It records the number of Next calls so tests can verify the loop stops
// early once the result is known. When the two chunk lists have different lengths the trailing
// side is yielded as (chunk, nil) or (nil, chunk) until exhausted, then Next returns io.EOF.
type fakeChunkDiffer struct {
	lChunks, rChunks [][]byte
	li, ri           int
	calls            int
}

func (d *fakeChunkDiffer) Next(_ context.Context) ([]byte, []byte, error) {
	d.calls++
	var l, r []byte
	if d.li < len(d.lChunks) {
		l = d.lChunks[d.li]
		d.li++
	}
	if d.ri < len(d.rChunks) {
		r = d.rChunks[d.ri]
		d.ri++
	}
	if l == nil && r == nil {
		return nil, nil, io.EOF
	}
	return l, r, nil
}

// writeRecordingNodeStore records the hash of every Node written through it.
type writeRecordingNodeStore struct {
	NodeStore
	written hash.HashSet
}

func (ns writeRecordingNodeStore) Write(ctx context.Context, nd *Node) (hash.Hash, error) {
	h, err := ns.NodeStore.Write(ctx, nd)
	if err == nil {
		ns.written.Insert(h)
	}
	return h, err
}

// TestWalkNodesSkipsKeyAddresses checks that WalkNodes and WalkAddresses only
// descend into the child refs of internal nodes, not into addresses embedded
// in their keys.
func TestWalkNodesSkipsKeyAddresses(t *testing.T) {
	ctx := context.Background()
	ns := writeRecordingNodeStore{NodeStore: NewTestNodeStore(), written: hash.NewHashSet()}

	kd := val.NewTupleDescriptor(
		val.Type{Enc: val.Int64Enc},
		val.Type{Enc: val.CommitAddrEnc},
	)
	vd := val.NewTupleDescriptor(val.Type{Enc: val.Int64Enc, Nullable: true})
	// |missing| is not present in the store.
	missing := hash.Of([]byte("x"))

	chkr, err := newEmptyChunker(ctx, ns, message.NewProllyMapSerializer(kd, vd, ns.Pool()))
	require.NoError(t, err)
	kb := val.NewTupleBuilder(kd, ns)
	vb := val.NewTupleBuilder(vd, ns)
	for i := 0; i < 20_000; i++ {
		kb.PutInt64(0, int64(i))
		kb.PutCommitAddr(1, missing)
		k, err := kb.Build(ctx, sharedPool)
		require.NoError(t, err)
		vb.PutInt64(0, int64(i))
		v, err := vb.Build(ctx, sharedPool)
		require.NoError(t, err)
		require.NoError(t, chkr.AddPair(ctx, Item(k), Item(v)))
	}
	root, err := chkr.Done(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, root.Level(), 2)

	// The root's message yields its key-embedded addresses alongside its child refs.
	msgAddrs := 0
	require.NoError(t, walkAddresses(ctx, root, func(context.Context, hash.Hash) error {
		msgAddrs++
		return nil
	}))
	require.Greater(t, msgAddrs, root.Count())

	visited := hash.NewHashSet()
	require.NoError(t, WalkNodes(ctx, root, ns, func(_ context.Context, nd *Node) error {
		require.False(t, visited.Has(nd.HashOf()))
		visited.Insert(nd.HashOf())
		return nil
	}))
	assert.Equal(t, ns.written.Size(), visited.Size())
	for h := range ns.written {
		assert.True(t, visited.Has(h))
	}

	addrs := hash.NewHashSet()
	require.NoError(t, WalkAddresses(ctx, root, ns, func(_ context.Context, addr hash.Hash) error {
		addrs.Insert(addr)
		return nil
	}))
	assert.True(t, addrs.Has(missing))
	for h := range visited {
		if h != root.HashOf() {
			assert.True(t, addrs.Has(h))
		}
	}
}

func TestNodeStoreReadManyMissingChunk(t *testing.T) {
	ctx := context.Background()
	keys, values := randomNodeItemPairs(t, 10)
	ts := &chunks.TestStorage{}
	ns := NewNodeStore(ts.NewView())
	present, err := ns.Write(ctx, newLeafNode(keys, values))
	require.NoError(t, err)

	nodes, err := ns.ReadMany(ctx, hash.HashSlice{present})
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	assert.Equal(t, present, nodes[0].HashOf())

	missing := hash.Of([]byte("TestNodeStoreReadManyMissingChunk"))
	_, err = ns.ReadMany(ctx, hash.HashSlice{present, missing})
	require.ErrorContains(t, err, missing.String())
}

func TestOverlayNodeStore(t *testing.T) {
	t.Parallel()

	t.Run("spills to temp file when exceeding memory budget", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		base := &writeCountingNodeStore{NodeStore: NewTestNodeStore()}
		overlay := newOverlayNodeStore(base, 1) // force spill to temp file

		n1 := newLeafNode([]Item{[]byte("k1")}, []Item{[]byte("v1")})
		h1, err := overlay.Write(ctx, n1)
		require.NoError(t, err)
		require.Equal(t, 0, base.writes)
		require.NotNil(t, overlay.spill)
		spillPath := overlay.spill.Name()

		got, err := overlay.Read(ctx, h1)
		require.NoError(t, err)
		require.Equal(t, []byte("k1"), []byte(got.GetKey(0)))

		require.NoError(t, overlay.Close())
		_, statErr := os.Stat(spillPath)
		require.ErrorIs(t, statErr, os.ErrNotExist)
		require.NoError(t, overlay.Close())
	})
}
