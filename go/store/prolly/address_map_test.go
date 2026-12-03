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

package prolly

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly/tree"
)

func TestAddressMap(t *testing.T) {
	t.Run("smoke test address map", func(t *testing.T) {
		ctx := context.Background()
		ns := tree.NewTestNodeStore()
		addr, err := ns.Write(ctx, tree.NewEmptyTestNode())
		require.NoError(t, err)
		pairs := randomAddressPairs(10_000, addr)

		empty, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)
		editor := empty.Editor()

		for _, p := range pairs {
			err = editor.Add(ctx, p.name(), p.addr())
			assert.NoError(t, err)
		}
		am, err := editor.Flush(ctx)
		assert.NoError(t, err)

		rand.Shuffle(len(pairs), func(i, j int) {
			pairs[i], pairs[j] = pairs[j], pairs[i]
		})

		for _, p := range pairs {
			var act hash.Hash
			act, err = am.Get(ctx, p.name())
			assert.NoError(t, err)
			assert.Equal(t, p.addr(), act)
		}
	})
}

func TestAddressMapKeyLength(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()
	addr, err := ns.Write(ctx, tree.NewEmptyTestNode())
	require.NoError(t, err)

	t.Run("keys over the limit are refused", func(t *testing.T) {
		empty, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)
		editor := empty.Editor()
		for _, n := range []int{MaxAddressMapKeyLength + 1, 32 * 1024, 64*1024 + 10, 64*1024 + 11} {
			name := strings.Repeat("n", n)
			assert.ErrorIs(t, editor.Add(ctx, name, addr), ErrAddressMapKeyTooLong)
			assert.ErrorIs(t, editor.Update(ctx, name, addr), ErrAddressMapKeyTooLong)
		}
		am, err := editor.Flush(ctx)
		require.NoError(t, err)
		cnt, err := am.Count()
		require.NoError(t, err)
		assert.Equal(t, 0, cnt)
	})

	t.Run("many keys at the limit round trip", func(t *testing.T) {
		empty, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)
		editor := empty.Editor()
		names := make([]string, 64)
		for i := range names {
			prefix := fmt.Sprintf("%03d", i)
			names[i] = prefix + strings.Repeat("n", MaxAddressMapKeyLength-len(prefix))
			require.NoError(t, editor.Add(ctx, names[i], addr))
		}
		am, err := editor.Flush(ctx)
		require.NoError(t, err)
		assert.Greater(t, am.Height(), 1)
		for _, name := range names {
			act, err := am.Get(ctx, name)
			require.NoError(t, err)
			assert.Equal(t, addr, act)
		}
	})
}

func TestAddressMapIterKeyRange(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()
	addr, err := ns.Write(ctx, tree.NewEmptyTestNode())
	require.NoError(t, err)

	t.Run("empty map", func(t *testing.T) {
		am, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)

		var got []string
		err = am.IterKeyRange(ctx, "", "", func(name string, _ hash.Hash) (bool, error) {
			got = append(got, name)
			return false, nil
		})
		require.NoError(t, err)
		assert.Empty(t, got)

		err = am.IterKeyRange(ctx, "a", "z", func(name string, _ hash.Hash) (bool, error) {
			got = append(got, name)
			return false, nil
		})
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("bounds, early stop, and errors", func(t *testing.T) {
		empty, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)

		keys := []string{
			"\x00r\x00t1",
			"\x00r1\x00events",
			"\x00r1\x00state",
			"\x00r10\x00events",
			"\x00r10\x00state",
			"\x00r100\x00events",
			"\x00\xff\x00tbl",
			"bare_a",
			"bare_b",
			"bare_c",
		}
		editor := empty.Editor()
		for _, k := range keys {
			require.NoError(t, editor.Add(ctx, k, addr))
		}

		am, err := editor.Flush(ctx)
		require.NoError(t, err)

		collect := func(start, stop string) []string {
			var res []string
			err := am.IterKeyRange(ctx, start, stop, func(name string, h hash.Hash) (bool, error) {
				require.Equal(t, addr, h)
				res = append(res, name)
				return false, nil
			})
			require.NoError(t, err)
			return res
		}

		assert.Equal(t, keys, collect("", ""))
		assert.Equal(t, []string{"\x00r1\x00events", "\x00r1\x00state"}, collect("\x00r1\x00", "\x00r1\x01"))
		assert.Equal(t, []string{"\x00r10\x00events", "\x00r10\x00state"}, collect("\x00r10\x00", "\x00r10\x01"))
		assert.Equal(t, []string{"\x00\xff\x00tbl"}, collect("\x00\xff\x00", "\x00\xff\x01"))
		assert.Equal(t, []string{"bare_a", "bare_b", "bare_c"}, collect("\x01", ""))
		assert.Equal(t, []string{"\x00r\x00t1", "\x00r1\x00events"}, collect("", "\x00r1\x00state"))
		assert.Empty(t, collect("\x00r2\x00", "\x00r2\x01"))
		assert.Empty(t, collect("bare_c", "bare_a"))
		assert.Empty(t, collect("bare_b", "bare_b"))

		// Early stop must not visit subsequent entries.
		var stopped []string
		err = am.IterKeyRange(ctx, "\x01", "", func(name string, _ hash.Hash) (bool, error) {
			stopped = append(stopped, name)
			return true, nil
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"bare_a"}, stopped)

		// Callback errors stop iteration and propagate.
		sentinel := errors.New("boom")
		var visited int
		err = am.IterKeyRange(ctx, "", "", func(_ string, _ hash.Hash) (bool, error) {
			visited++
			if visited == 2 {
				return false, sentinel
			}

			return false, nil
		})
		assert.ErrorIs(t, err, sentinel)
		assert.Equal(t, 2, visited)
	})

	t.Run("multi-level tree range scan", func(t *testing.T) {
		empty, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)

		editor := empty.Editor()
		for i := 0; i < 1500; i++ {
			s := fmt.Sprintf("r%d", i)
			require.NoError(t, editor.Add(ctx, "\x00"+s+"\x00events", addr))
			require.NoError(t, editor.Add(ctx, "\x00"+s+"\x00state", addr))
		}

		require.NoError(t, editor.Add(ctx, "bare_tbl", addr))

		am, err := editor.Flush(ctx)
		require.NoError(t, err)
		require.Greater(t, am.Height(), 1)

		for _, s := range []string{"r0", "r1", "r10", "r100", "r999", "r1499"} {
			var got []string
			err = am.IterKeyRangeBytes(ctx, []byte("\x00"+s+"\x00"), []byte("\x00"+s+"\x01"), func(name []byte, h hash.Hash) (bool, error) {
				require.Equal(t, addr, h)
				got = append(got, string(name))
				return false, nil
			})
			require.NoError(t, err)
			assert.Equal(t, []string{"\x00" + s + "\x00events", "\x00" + s + "\x00state"}, got)
		}

		var bare []string
		err = am.IterKeyRangeBytes(ctx, []byte{1}, nil, func(name []byte, _ hash.Hash) (bool, error) {
			bare = append(bare, string(name))
			return false, nil
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"bare_tbl"}, bare)

		// Start greater than every key in a multi-level tree with an open stop must yield empty.
		var pastEnd []string
		err = am.IterKeyRangeBytes(ctx, []byte("zzz_after_all"), nil, func(name []byte, _ hash.Hash) (bool, error) {
			pastEnd = append(pastEnd, string(name))
			return false, nil
		})
		require.NoError(t, err)
		assert.Empty(t, pastEnd)
	})
}

func TestDiffAddressMaps(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()
	addr1, err := ns.Write(ctx, tree.NewEmptyTestNode())
	require.NoError(t, err)

	addr2 := hash.Of([]byte("different-target-hash"))

	empty, err := NewEmptyAddressMap(ns)
	require.NoError(t, err)

	// Identical empty maps produce no diffs.
	var diffs []AddressMapDiff
	err = DiffAddressMaps(ctx, empty, empty, func(d AddressMapDiff) (bool, error) {
		diffs = append(diffs, d)
		return false, nil
	})
	require.NoError(t, err)
	assert.Empty(t, diffs)

	// Build a multi-level map with 1,500 schemas (3,000 tables).
	ed := empty.Editor()
	for i := 0; i < 1500; i++ {
		s := fmt.Sprintf("r%d", i)
		require.NoError(t, ed.Add(ctx, "\x00"+s+"\x00events", addr1))
		require.NoError(t, ed.Add(ctx, "\x00"+s+"\x00state", addr1))
	}

	am1, err := ed.Flush(ctx)
	require.NoError(t, err)
	require.Greater(t, am1.Height(), 1)

	// Identical non-empty maps short-circuit cleanly.
	err = DiffAddressMaps(ctx, am1, am1, func(d AddressMapDiff) (bool, error) {
		diffs = append(diffs, d)
		return false, nil
	})
	require.NoError(t, err)
	assert.Empty(t, diffs)

	// Modify one, delete one, and add one in am2.
	ed2 := am1.Editor()
	require.NoError(t, ed2.Update(ctx, "\x00r500\x00events", addr2))
	require.NoError(t, ed2.Delete(ctx, "\x00r10\x00state"))
	require.NoError(t, ed2.Add(ctx, "\x00r1500\x00events", addr2))
	am2, err := ed2.Flush(ctx)
	require.NoError(t, err)

	err = DiffAddressMaps(ctx, am1, am2, func(d AddressMapDiff) (bool, error) {
		diffs = append(diffs, d)
		return false, nil
	})
	require.NoError(t, err)
	assert.Equal(t, []AddressMapDiff{
		{Key: "\x00r10\x00state", From: addr1, Type: tree.RemovedDiff},
		{Key: "\x00r1500\x00events", To: addr2, Type: tree.AddedDiff},
		{Key: "\x00r500\x00events", From: addr1, To: addr2, Type: tree.ModifiedDiff},
	}, diffs)

	// Early stop terminates iteration immediately.
	var stopped []AddressMapDiff
	err = DiffAddressMaps(ctx, am1, am2, func(d AddressMapDiff) (bool, error) {
		stopped = append(stopped, d)
		return true, nil
	})
	require.NoError(t, err)
	assert.Len(t, stopped, 1)

	// Callback error propagates.
	sentinel := errors.New("diff err")
	err = DiffAddressMaps(ctx, am1, am2, func(_ AddressMapDiff) (bool, error) {
		return false, sentinel
	})
	assert.ErrorIs(t, err, sentinel)
}

type addrPair struct {
	n []byte
	h hash.Hash
}

func (a addrPair) name() string {
	return string(a.n)
}

func (a addrPair) addr() hash.Hash {
	return a.h
}

func randomAddressPairs(cnt int, addr hash.Hash) (ap []addrPair) {
	buf := make([]byte, cnt*20*2)
	testRand.Read(buf)

	ap = make([]addrPair, cnt)
	for i := range ap {
		o := i * 40
		ap[i].n = buf[o : o+20]
		ap[i].h = addr
	}
	sort.Slice(ap, func(i, j int) bool {
		return bytes.Compare(ap[i].n, ap[j].n) < 0
	})

	return
}
