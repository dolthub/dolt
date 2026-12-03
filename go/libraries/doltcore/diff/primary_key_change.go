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

package diff

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// UnmatchedRows is a bitmask describing rows left unmatched across a primary
// key change.
type UnmatchedRows uint8

const (
	// UnmatchedNone reports that every row matched under a common primary key.
	UnmatchedNone UnmatchedRows = 0
	// UnmatchedKeyConflict reports that some rows had a duplicate or NULL
	// primary key across the change and were left unmatched.
	UnmatchedKeyConflict UnmatchedRows = 1
	// UnmatchedDisjointKeys reports that no row could match across the change.
	UnmatchedDisjointKeys UnmatchedRows = 2
)

// Has reports whether u includes flag.
func (u UnmatchedRows) Has(flag UnmatchedRows) bool {
	return u&flag != 0
}

// AlignedSide holds one side of a primary-key-aligned diff.
type AlignedSide struct {
	Map            prolly.Map
	Schema         schema.Schema
	Unpaired       prolly.Map
	UnpairedSchema schema.Schema
	UnpairedCount  int
	rekeyer        *durable.RowRekeyer
}

// IterUnpaired calls cb for each unmatched row in its original schema.
func (s AlignedSide) IterUnpaired(ctx context.Context, cb func(k, v val.Tuple) error) error {
	if s.UnpairedCount == 0 {
		return nil
	}
	return iterMap(ctx, s.Unpaired, cb)
}

// UnpairedKey returns the key under Schema of the unmatched row (k, v).
func (s AlignedSide) UnpairedKey(ctx context.Context, k, v val.Tuple) (val.Tuple, error) {
	if s.rekeyer == nil {
		return k, nil
	}
	return s.rekeyer.KeyTuple(ctx, k, v)
}

// Alignment holds both sides of a primary-key-aligned diff.
type Alignment struct {
	From         AlignedSide
	To           AlignedSide
	Unmatched    UnmatchedRows
	DisjointKeys bool
}

// KeyMatchMode describes how rows from two schemas are matched across a diff.
type KeyMatchMode uint8

const (
	// KeyMatchUnknown is the zero value for an uninitialized KeyMatchPlan.
	KeyMatchUnknown KeyMatchMode = iota
	// KeyMatchDirect matches rows directly without rekeying.
	KeyMatchDirect
	// KeyMatchRekey rekeys one or both sides to KeyMatchPlan.KeySchema.
	KeyMatchRekey
	// KeyMatchDisjoint leaves every row unmatched.
	KeyMatchDisjoint
)

// KeyMatchPlan describes how two schemas match rows across a diff.
type KeyMatchPlan struct {
	Mode      KeyMatchMode
	KeySchema schema.Schema
}

// PlanKeyMatch decides once how rows from fromSch and toSch should be matched.
func PlanKeyMatch(fromSch, toSch schema.Schema) (KeyMatchPlan, error) {
	if schema.IsEmpty(fromSch) || schema.IsEmpty(toSch) {
		return KeyMatchPlan{Mode: KeyMatchDirect}, nil
	}
	fromKeyless, toKeyless := schema.IsKeyless(fromSch), schema.IsKeyless(toSch)
	if fromKeyless != toKeyless {
		return KeyMatchPlan{Mode: KeyMatchDisjoint}, nil
	}
	if fromKeyless || schema.EqualPrimaryKeyEncoding(fromSch, toSch) {
		return KeyMatchPlan{Mode: KeyMatchDirect}, nil
	}

	keySch, ok, err := schema.CommonPrimaryKey(fromSch, toSch)
	if err != nil {
		return KeyMatchPlan{}, err
	}
	if !ok {
		return KeyMatchPlan{Mode: KeyMatchDisjoint}, nil
	}
	return KeyMatchPlan{Mode: KeyMatchRekey, KeySchema: keySch}, nil
}

// AlignPrimaryKeys plans and aligns fromMap and toMap to a common primary key.
func AlignPrimaryKeys(ctx context.Context, fromMap, toMap prolly.Map, fromSch, toSch schema.Schema) (Alignment, error) {
	plan, err := PlanKeyMatch(fromSch, toSch)
	if err != nil {
		return Alignment{}, err
	}
	return AlignWithPlan(ctx, plan, fromMap, toMap, fromSch, toSch)
}

// AlignWithPlan aligns fromMap and toMap according to plan.
func AlignWithPlan(ctx context.Context, plan KeyMatchPlan, fromMap, toMap prolly.Map, fromSch, toSch schema.Schema) (Alignment, error) {
	switch plan.Mode {
	case KeyMatchDirect:
		return Alignment{
			From: AlignedSide{Map: fromMap, Schema: fromSch},
			To:   AlignedSide{Map: toMap, Schema: toSch},
		}, nil
	case KeyMatchDisjoint:
		return unpairBoth(ctx, fromMap, toMap, fromSch, toSch)
	case KeyMatchRekey:
		return alignToKey(ctx, fromMap, toMap, fromSch, toSch, plan.KeySchema)
	default:
		return Alignment{}, fmt.Errorf("unknown key match mode: %d", plan.Mode)
	}
}

func alignToKey(ctx context.Context, fromMap, toMap prolly.Map, fromSch, toSch, keySch schema.Schema) (Alignment, error) {
	fromSide := AlignedSide{Map: fromMap, Schema: fromSch}
	toSide := AlignedSide{Map: toMap, Schema: toSch}
	var err error
	if !schema.EqualPrimaryKeyEncoding(fromSch, keySch) {
		if fromSide, err = rekeyTo(ctx, fromMap, fromSch, keySch); err != nil {
			return Alignment{}, err
		}
	}
	if !schema.EqualPrimaryKeyEncoding(toSch, keySch) {
		if toSide, err = rekeyTo(ctx, toMap, toSch, keySch); err != nil {
			return Alignment{}, err
		}
	}
	unmatched := UnmatchedNone
	if fromSide.UnpairedCount+toSide.UnpairedCount > 0 {
		unmatched = UnmatchedKeyConflict
	}
	return Alignment{From: fromSide, To: toSide, Unmatched: unmatched}, nil
}

func unpairBoth(ctx context.Context, fromMap, toMap prolly.Map, fromSch, toSch schema.Schema) (Alignment, error) {
	fromSide, err := unpairMap(ctx, fromMap, fromSch)
	if err != nil {
		return Alignment{}, err
	}
	toSide, err := unpairMap(ctx, toMap, toSch)
	if err != nil {
		return Alignment{}, err
	}
	unmatched := UnmatchedNone
	if fromSide.UnpairedCount > 0 && toSide.UnpairedCount > 0 {
		unmatched = UnmatchedDisjointKeys
	}
	return Alignment{From: fromSide, To: toSide, Unmatched: unmatched, DisjointKeys: true}, nil
}

func rekeyTo(ctx context.Context, srcMap prolly.Map, srcSch, keySch schema.Schema) (AlignedSide, error) {
	plan, ok, err := schema.NewRekeyPlan(srcSch, keySch, schema.WithNameResolution())
	if err != nil {
		return AlignedSide{}, err
	}
	if !ok {
		return AlignedSide{}, fmt.Errorf("internal error: could not rekey schema after alignment")
	}
	ns := newMemOverlayNodeStore(srcMap.NodeStore())
	rk, ok := durable.NewRowRekeyer(ns, plan)
	if !ok {
		return AlignedSide{}, fmt.Errorf("internal error: could not construct row rekeyer after alignment")
	}
	newSch := plan.Target()
	rekeyed, unpaired, err := rekeyMap(ctx, ns, rk, srcMap, newSch)
	if err != nil {
		return AlignedSide{}, err
	}
	n, err := unpaired.Count()
	if err != nil {
		return AlignedSide{}, err
	}
	return AlignedSide{
		Map:            rekeyed,
		Schema:         newSch,
		Unpaired:       unpaired,
		UnpairedSchema: srcSch,
		UnpairedCount:  n,
		rekeyer:        rk,
	}, nil
}

// rekeyMap builds temporary rekeyed and unmatched maps in ns (an in-memory
// overlay over srcMap.NodeStore()) so read-only diff queries never write
// chunks to the database's persistent chunk store.
func rekeyMap(ctx context.Context, ns tree.NodeStore, rk *durable.RowRekeyer, srcMap prolly.Map, targetSch schema.Schema) (prolly.Map, prolly.Map, error) {
	targetKD, targetVD := targetSch.GetMapDescriptors(ns)
	rekeyedEmpty, err := prolly.NewMapFromTuples(ctx, ns, targetKD, targetVD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	srcKD, srcVD := srcMap.Descriptors()
	unpairedEmpty, err := prolly.NewMapFromTuples(ctx, ns, srcKD, srcVD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}

	mut := rekeyedEmpty.Mutate()
	unpairedMut := unpairedEmpty.Mutate()
	firstSeen := map[string]val.Tuple{}
	duplicated := map[string]struct{}{}

	err = iterMap(ctx, srcMap, func(k, v val.Tuple) error {
		nk, err := rk.KeyTuple(ctx, k, v)
		if err != nil {
			return err
		}
		keyStr := string(nk)
		if _, dup := duplicated[keyStr]; dup {
			return unpairedMut.Put(ctx, k, v)
		}
		status, err := rk.TargetKeyStatus(ctx, mut, nk)
		if err != nil {
			return err
		}
		switch status {
		case durable.RekeyStatusNullKey:
			return unpairedMut.Put(ctx, k, v)
		case durable.RekeyStatusDuplicateKey:
			duplicated[keyStr] = struct{}{}
			if err = mut.Delete(ctx, nk); err != nil {
				return err
			}
			firstKey := firstSeen[keyStr]
			delete(firstSeen, keyStr)
			if err = srcMap.Get(ctx, firstKey, func(fk, fv val.Tuple) error {
				if fk == nil {
					return nil
				}
				return unpairedMut.Put(ctx, fk, fv)
			}); err != nil {
				return err
			}
			return unpairedMut.Put(ctx, k, v)
		}
		nv, err := rk.ValTuple(ctx, k, v)
		if err != nil {
			return err
		}
		firstSeen[keyStr] = append(val.Tuple(nil), k...)
		return mut.Put(ctx, nk, nv)
	})
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}

	rekeyed, err := mut.Map(ctx)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	unpaired, err := unpairedMut.Map(ctx)
	return rekeyed, unpaired, err
}

func iterMap(ctx context.Context, m prolly.Map, cb func(k, v val.Tuple) error) error {
	iter, err := m.IterAll(ctx)
	if err != nil {
		return err
	}
	for i := 0; ; i++ {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		k, v, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err = cb(k, v); err != nil {
			return err
		}
	}
}

func unpairMap(ctx context.Context, srcMap prolly.Map, srcSch schema.Schema) (AlignedSide, error) {
	n, err := srcMap.Count()
	if err != nil {
		return AlignedSide{}, err
	}
	keyDesc, valDesc := srcMap.Descriptors()
	empty, err := prolly.NewMapFromTuples(ctx, newMemOverlayNodeStore(srcMap.NodeStore()), keyDesc, valDesc)
	if err != nil {
		return AlignedSide{}, err
	}
	return AlignedSide{
		Map:            empty,
		Schema:         srcSch,
		Unpaired:       srcMap,
		UnpairedSchema: srcSch,
		UnpairedCount:  n,
	}, nil
}

// memOverlayNodeStore buffers prolly tree node Write calls in memory while
// delegating Read misses to base, so read-only diff queries never persist
// temporary prolly tree nodes to the database chunk store. RowRekeyer only
// copies raw field bytes and does not allocate new out-of-line blobs.
type memOverlayNodeStore struct {
	tree.NodeStore
	mu    sync.RWMutex
	nodes map[hash.Hash]*tree.Node
}

func newMemOverlayNodeStore(base tree.NodeStore) *memOverlayNodeStore {
	return &memOverlayNodeStore{
		NodeStore: base,
		nodes:     make(map[hash.Hash]*tree.Node),
	}
}

func (s *memOverlayNodeStore) Write(_ context.Context, nd *tree.Node) (hash.Hash, error) {
	h := nd.HashOf()
	s.mu.Lock()
	s.nodes[h] = nd
	s.mu.Unlock()
	return h, nil
}

func (s *memOverlayNodeStore) Read(ctx context.Context, ref hash.Hash) (*tree.Node, error) {
	s.mu.RLock()
	nd, ok := s.nodes[ref]
	s.mu.RUnlock()
	if ok {
		return nd, nil
	}
	return s.NodeStore.Read(ctx, ref)
}

func (s *memOverlayNodeStore) ReadMany(ctx context.Context, refs hash.HashSlice) ([]*tree.Node, error) {
	out := make([]*tree.Node, len(refs))
	var missing hash.HashSlice
	var missingIdx []int
	s.mu.RLock()
	for i, ref := range refs {
		if nd, ok := s.nodes[ref]; ok {
			out[i] = nd
		} else {
			missing = append(missing, ref)
			missingIdx = append(missingIdx, i)
		}
	}
	s.mu.RUnlock()
	if len(missing) == 0 {
		return out, nil
	}
	fetched, err := s.NodeStore.ReadMany(ctx, missing)
	if err != nil {
		return nil, err
	}
	for i, idx := range missingIdx {
		out[idx] = fetched[i]
	}
	return out, nil
}

func alignIndexesToKey(ctx context.Context, from, to durable.Index, fromSch, toSch, keySch schema.Schema) (Alignment, error) {
	fromMap, err := durable.ProllyMapFromIndex(from)
	if err != nil {
		return Alignment{}, err
	}
	toMap, err := durable.ProllyMapFromIndex(to)
	if err != nil {
		return Alignment{}, err
	}
	return alignToKey(ctx, fromMap, toMap, fromSch, toSch, keySch)
}

func alignIndexes(ctx context.Context, from, to durable.Index, fromSch, toSch schema.Schema) (Alignment, error) {
	fromMap, err := durable.ProllyMapFromIndex(from)
	if err != nil {
		return Alignment{}, err
	}
	toMap, err := durable.ProllyMapFromIndex(to)
	if err != nil {
		return Alignment{}, err
	}
	return AlignPrimaryKeys(ctx, fromMap, toMap, fromSch, toSch)
}
