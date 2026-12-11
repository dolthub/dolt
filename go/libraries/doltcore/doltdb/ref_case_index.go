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
	"errors"
	"slices"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
)

var (
	refsPrefixBytes = []byte("refs/")
	errMissingNode  = errors.New("missing node in store")
)

// fallibleNodeStore wraps a tree.NodeStore so that reading a chunk that has
// been collected by GC returns errMissingNode instead of panicking in Read.
type fallibleNodeStore struct {
	tree.NodeStore
}

func (f fallibleNodeStore) Read(ctx context.Context, addr hash.Hash) (*tree.Node, error) {
	nodes, err := f.NodeStore.ReadMany(ctx, hash.HashSlice{addr})
	if err != nil {
		return nil, err
	}

	if len(nodes) == 0 || nodes[0] == nil {
		return nil, errMissingNode
	}

	return nodes[0], nil
}

type refKeyDiff struct {
	key   string
	added bool
}

// refCaseIndex maintains a content-addressed in-memory index mapping
// case-folded ref keys under "refs/" to their exact stored keys. It is kept in
// sync with the current StoreRoot AddressMap via O(Δ log R) prefix diffs rather
// than O(R) full scans.
type refCaseIndex struct {
	mu          sync.Mutex
	initialized bool
	lastMap     prolly.AddressMap
	lastHash    hash.Hash
	byLower     map[string][]string
	rebuilds    uint64
	diffs       uint64
}

func (idx *refCaseIndex) reset() {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	idx.initialized = false
	idx.lastMap = prolly.AddressMap{}
	idx.lastHash = hash.Hash{}
	idx.byLower = nil
}

func (idx *refCaseIndex) check(ctx context.Context, datasets prolly.AddressMap, targetID string, except ...ref.DoltRef) error {
	targetRef, err := ref.Parse(targetID) // defaults to ref.BranchRefType prefix
	if err != nil {
		return nil
	}

	sameType := ref.PrefixForType(targetRef.GetType())

	idx.mu.Lock()
	defer idx.mu.Unlock()

	if err := idx.syncLocked(ctx, datasets); err != nil {
		return err
	}

	candidates := idx.byLower[foldKey(targetID)]
	for _, name := range candidates {
		if !strings.HasPrefix(name, sameType) || name == targetID || !strings.EqualFold(name, targetID) {
			continue
		}

		existing, err := ref.Parse(name)
		if err != nil {
			return err
		}

		exempt := false
		for _, e := range except {
			if ref.Equals(e, existing) {
				exempt = true
				break
			}
		}

		if exempt {
			continue
		}

		return &ExistingRefError{Ref: existing}
	}

	return nil
}

func (idx *refCaseIndex) syncLocked(ctx context.Context, datasets prolly.AddressMap) error {
	curHash := datasets.HashOf()
	if idx.initialized && curHash == idx.lastHash {
		return nil
	}

	if idx.initialized {
		if err := idx.applyDiffLocked(ctx, datasets, curHash); err == nil {
			return nil
		}

		// If diffing failed because the caller canceled the context, propagate
		// the cancellation. Otherwise (e.g., GC collected chunks of lastMap),
		// fall back to rebuilding the index from the current map.
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}

	return idx.rebuildLocked(ctx, datasets, curHash)
}

func (idx *refCaseIndex) applyDiffLocked(ctx context.Context, datasets prolly.AddressMap, curHash hash.Hash) error {
	fromMap, err := prolly.NewAddressMap(idx.lastMap.Node(), fallibleNodeStore{NodeStore: idx.lastMap.NodeStore()})
	if err != nil {
		return err
	}

	// Collect all ref additions and removals before mutating byLower so that
	// any error mid-diff leaves the cached state consistent.
	var changes []refKeyDiff
	err = prolly.DiffAddressMapsPrefix(ctx, fromMap, datasets, refsPrefixBytes, func(_ context.Context, d tree.Diff) error {
		switch d.Type {
		case tree.AddedDiff:
			changes = append(changes, refKeyDiff{key: string(d.Key), added: true})
		case tree.RemovedDiff:
			changes = append(changes, refKeyDiff{key: string(d.Key)})
		}

		return nil
	})
	if err != nil {
		return err
	}

	for _, c := range changes {
		if c.added {
			idx.addKeyLocked(c.key)
		} else {
			idx.removeKeyLocked(c.key)
		}
	}

	idx.lastMap = datasets
	idx.lastHash = curHash
	idx.diffs++
	return nil
}

func (idx *refCaseIndex) rebuildLocked(ctx context.Context, datasets prolly.AddressMap, curHash hash.Hash) error {
	newByLower := make(map[string][]string)
	err := datasets.IterPrefixBytes(ctx, refsPrefixBytes, func(name []byte, _ hash.Hash) (bool, error) {
		key := string(name)
		lower := foldKey(key)
		newByLower[lower] = append(newByLower[lower], key)
		return false, nil
	})
	if err != nil {
		return err
	}

	idx.byLower = newByLower
	idx.lastMap = datasets
	idx.lastHash = curHash
	idx.initialized = true
	idx.rebuilds++
	return nil
}

func (idx *refCaseIndex) addKeyLocked(key string) {
	lower := foldKey(key)
	names := idx.byLower[lower]
	if slices.Contains(names, key) {
		return
	}

	names = append(names, key)
	if len(names) > 1 {
		slices.Sort(names)
	}

	idx.byLower[lower] = names
}

func (idx *refCaseIndex) removeKeyLocked(key string) {
	lower := foldKey(key)
	names := idx.byLower[lower]
	for i, n := range names {
		if n == key {
			if len(names) == 1 {
				delete(idx.byLower, lower)
			} else {
				idx.byLower[lower] = append(names[:i], names[i+1:]...)
			}

			return
		}
	}
}

// foldKey returns a canonical simple-Unicode case-folded key for |s| such that
// strings.EqualFold(a, b) implies foldKey(a) == foldKey(b).
func foldKey(s string) string {
	hasUpper := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			return foldKeyUnicode(s)
		}

		if c >= 'A' && c <= 'Z' {
			hasUpper = true
		}
	}

	if !hasUpper {
		return s
	}

	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}

		b[i] = c
	}

	return string(b)
}

func foldKeyUnicode(s string) string {
	var b strings.Builder
	b.Grow(len(s))

	for _, r := range s {
		if r < utf8.RuneSelf {
			if r >= 'A' && r <= 'Z' {
				r += 'a' - 'A'
			}

			b.WriteByte(byte(r))
			continue
		}

		// Pick a canonical representative for r's unicode.SimpleFold cycle:
		// prefer an ASCII lowercase rune if present (matching the ASCII fast
		// path for e.g. '\u017f' -> 's' and '\u212a' -> 'k'), otherwise use
		// the minimum rune in the cycle.
		canonical := r
		asciiLower := rune(-1)
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if f >= 'a' && f <= 'z' {
				asciiLower = f
			}

			if f < canonical {
				canonical = f
			}
		}

		if asciiLower >= 0 {
			b.WriteByte(byte(asciiLower))
		} else {
			b.WriteRune(canonical)
		}
	}

	return b.String()
}
