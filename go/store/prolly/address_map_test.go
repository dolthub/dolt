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

func TestAddressMapIterPrefix(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()
	addr, err := ns.Write(ctx, tree.NewEmptyTestNode())
	require.NoError(t, err)

	t.Run("empty map", func(t *testing.T) {
		am, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)

		var got []string
		err = am.IterPrefix(ctx, "refs/heads/", func(name string, _ hash.Hash) (bool, error) {
			got = append(got, name)
			return false, nil
		})
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("prefix boundaries, early stop, and errors", func(t *testing.T) {
		empty, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)

		keys := []string{
			"a\xffa",
			"a\xffz",
			"b",
			"refs/heads/alpha",
			"refs/heads/main",
			"refs/heads0/not-a-head",
			"refs/remotes/origin/main",
			"refs/tags/v1",
			"workingSets/heads/main",
			"\xff\x00",
			"\xff\xff",
		}
		sort.Strings(keys)

		editor := empty.Editor()
		for _, k := range keys {
			require.NoError(t, editor.Add(ctx, k, addr))
		}

		am, err := editor.Flush(ctx)
		require.NoError(t, err)

		collect := func(prefix string) []string {
			var res []string
			err := am.IterPrefix(ctx, prefix, func(name string, h hash.Hash) (bool, error) {
				require.Equal(t, addr, h)
				res = append(res, name)
				return false, nil
			})
			require.NoError(t, err)
			return res
		}

		assert.Equal(t, keys, collect(""))
		assert.Equal(t, []string{"refs/heads/alpha", "refs/heads/main"}, collect("refs/heads/"))
		assert.Equal(t, []string{"refs/heads/alpha", "refs/heads/main", "refs/heads0/not-a-head"}, collect("refs/heads"))
		assert.Equal(t, []string{"refs/tags/v1"}, collect("refs/tags/"))
		assert.Equal(t, []string{
			"refs/heads/alpha",
			"refs/heads/main",
			"refs/heads0/not-a-head",
			"refs/remotes/origin/main",
			"refs/tags/v1",
		}, collect("refs/"))
		assert.Equal(t, []string{"a\xffa", "a\xffz"}, collect("a\xff"))
		assert.Equal(t, []string{"\xff\x00", "\xff\xff"}, collect("\xff"))
		assert.Equal(t, []string{"\xff\xff"}, collect("\xff\xff"))
		assert.Empty(t, collect("refs/workspaces/"))

		// Early stop must not visit subsequent entries.
		var stopped []string
		err = am.IterPrefix(ctx, "refs/heads/", func(name string, _ hash.Hash) (bool, error) {
			stopped = append(stopped, name)
			return true, nil
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"refs/heads/alpha"}, stopped)

		// Callback errors stop iteration and propagate.
		sentinel := errors.New("prefix boom")
		var visited int
		err = am.IterPrefix(ctx, "refs/", func(_ string, _ hash.Hash) (bool, error) {
			visited++
			if visited == 2 {
				return false, sentinel
			}

			return false, nil
		})
		assert.ErrorIs(t, err, sentinel)
		assert.Equal(t, 2, visited)
	})

	t.Run("multi-level tree prefix scan", func(t *testing.T) {
		empty, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)

		editor := empty.Editor()
		for i := 0; i < 600; i++ {
			require.NoError(t, editor.Add(ctx, fmt.Sprintf("refs/heads/b%04d", i), addr))
			require.NoError(t, editor.Add(ctx, fmt.Sprintf("workingSets/heads/b%04d", i), addr))
		}

		require.NoError(t, editor.Add(ctx, "refs/tags/t1", addr))
		require.NoError(t, editor.Add(ctx, "refs/tags/t2", addr))

		am, err := editor.Flush(ctx)
		require.NoError(t, err)
		require.Greater(t, am.Height(), 1)

		var tags []string
		err = am.IterPrefixBytes(ctx, []byte("refs/tags/"), func(name []byte, h hash.Hash) (bool, error) {
			require.Equal(t, addr, h)
			tags = append(tags, string(name))
			return false, nil
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"refs/tags/t1", "refs/tags/t2"}, tags)

		headCount := 0
		err = am.IterPrefix(ctx, "refs/heads/", func(_ string, _ hash.Hash) (bool, error) {
			headCount++
			return headCount >= 2, nil
		})
		require.NoError(t, err)
		assert.Equal(t, 2, headCount)
	})
}

func TestDiffAddressMapsPrefix(t *testing.T) {
	ctx := context.Background()
	ns := tree.NewTestNodeStore()
	addr1, err := ns.Write(ctx, tree.NewEmptyTestNode())
	require.NoError(t, err)
	addr2 := hash.Of([]byte("addr2"))

	buildMap := func(entries map[string]hash.Hash) AddressMap {
		empty, err := NewEmptyAddressMap(ns)
		require.NoError(t, err)

		ed := empty.Editor()
		for k, v := range entries {
			require.NoError(t, ed.Add(ctx, k, v))
		}

		am, err := ed.Flush(ctx)
		require.NoError(t, err)
		return am
	}

	t.Run("identical maps produce no diffs", func(t *testing.T) {
		am := buildMap(map[string]hash.Hash{
			"refs/heads/main":        addr1,
			"workingSets/heads/main": addr1,
		})

		var count int
		err := DiffAddressMapsPrefix(ctx, am, am, []byte("refs/"), func(_ context.Context, _ tree.Diff) error {
			count++
			return nil
		})
		require.NoError(t, err)
		assert.Zero(t, count)
	})

	t.Run("multi-level diff ignores out-of-prefix changes", func(t *testing.T) {
		fromEntries := make(map[string]hash.Hash)
		toEntries := make(map[string]hash.Hash)
		for i := 0; i < 600; i++ {
			b := fmt.Sprintf("refs/heads/b%04d", i)
			ws := fmt.Sprintf("workingSets/heads/b%04d", i)
			fromEntries[b] = addr1
			toEntries[b] = addr1
			fromEntries[ws] = addr1
			// Modify many working sets outside "refs/".
			if i%2 == 0 {
				toEntries[ws] = addr2
			} else {
				toEntries[ws] = addr1
			}
		}

		// Apply targeted changes inside "refs/".
		delete(toEntries, "refs/heads/b0010")
		toEntries["refs/heads/b0020"] = addr2
		toEntries["refs/heads/new_branch"] = addr2
		toEntries["refs/tags/v1"] = addr1
		toEntries["workingSets/heads/new_branch"] = addr2

		fromMap := buildMap(fromEntries)
		toMap := buildMap(toEntries)
		require.Greater(t, fromMap.Height(), 1)
		require.Greater(t, toMap.Height(), 1)

		type gotDiff struct {
			key string
			typ tree.DiffType
		}
		var got []gotDiff
		err := DiffAddressMapsPrefix(ctx, fromMap, toMap, []byte("refs/"), func(_ context.Context, d tree.Diff) error {
			got = append(got, gotDiff{key: string(d.Key), typ: d.Type})
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, []gotDiff{
			{key: "refs/heads/b0010", typ: tree.RemovedDiff},
			{key: "refs/heads/b0020", typ: tree.ModifiedDiff},
			{key: "refs/heads/new_branch", typ: tree.AddedDiff},
			{key: "refs/tags/v1", typ: tree.AddedDiff},
		}, got)
	})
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
