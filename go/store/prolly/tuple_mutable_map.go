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
	"context"
	"io"
	"strconv"
	"strings"

	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly/message"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

const (
	defaultMaxPending = 64 * 1024
)

// MutableMap is an ordered collection of val.Tuple backed by a Prolly Tree.
// Writes to the map are queued in a skip.List and periodically flushed when
// the maximum number of pending writes is exceeded.

type GenericMutableMap[MapType MapInterface, TreeMap tree.MapInterface[val.Tuple, val.Tuple, *val.TupleDesc]] struct {
	flusher MutableMapFlusher[MapType, TreeMap]
	// tuples contains the primary Prolly Tree and skip.List for this map.
	tuples tree.MutableMap[val.Tuple, val.Tuple, *val.TupleDesc, TreeMap]
	// flushedCheckpoint is the state Revert restores once a flush has
	// changed |tuples.Static| since the last Checkpoint. While it is nil,
	// the checkpoint is |tuples.Static| plus |tuples.Edits| up to its
	// checkpoint. While it is set, |tuples.Edits| holds only
	// post-checkpoint writes. It is set only by flushPending, cleared by
	// Checkpoint and Revert, and never aliases |tuples.Edits|.
	flushedCheckpoint *tree.MutableMap[val.Tuple, val.Tuple, *val.TupleDesc, TreeMap]
	// keyDesc and valDesc are tuples descriptors for the map.
	keyDesc *val.TupleDesc
	valDesc *val.TupleDesc
	// buffer size
	maxPending int
}

type MutableMap = GenericMutableMap[Map, tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]]

// MapInterface materializes all pending and applied mutations in the GenericMutableMap, producing the resulting MapInterface.
func (mut *GenericMutableMap[M, T]) MapInterface(ctx context.Context) (MapInterface, error) {
	return mut.Map(ctx)
}

// Map materializes all pending and applied mutations in the GenericMutableMap, producing the specific MapInterface implementation
// that the struct has been specialized with.
func (mut *GenericMutableMap[M, T]) Map(ctx context.Context) (M, error) {
	return mut.flusher.Map(ctx, mut)
}

// VisitGCRoots passes every chunk address reachable from the pending state of
// this map to |roots|: the addresses referenced by the roots of its static
// trees and any out-of-band values referenced by its in-memory edits. It does
// not write to the NodeStore.
func (mut *GenericMutableMap[M, T]) VisitGCRoots(ctx context.Context, roots func(hash.Hash)) error {
	if err := visitMutableTreeGCRoots(ctx, mut.tuples, mut.keyDesc, mut.valDesc, roots); err != nil {
		return err
	}
	if mut.flushedCheckpoint != nil {
		return visitMutableTreeGCRoots(ctx, *mut.flushedCheckpoint, mut.keyDesc, mut.valDesc, roots)
	}
	return nil
}

func visitMutableTreeGCRoots[T tree.MapInterface[val.Tuple, val.Tuple, *val.TupleDesc]](ctx context.Context, tuples tree.MutableMap[val.Tuple, val.Tuple, *val.TupleDesc, T], kd, vd *val.TupleDesc, roots func(hash.Hash)) error {
	// Visit what the root references rather than the root: the root node is in memory, and needn't be a chunk in the
	// store. A table's primary index root, for one, is stored inline in the table's chunk.
	err := tree.WalkNodeAddresses(ctx, tuples.Static.GetRoot(), func(_ context.Context, addr hash.Hash) error {
		roots(addr)
		return nil
	})
	if err != nil {
		return err
	}
	for it := tuples.Edits.IterAtStart(); ; it.Advance() {
		k, v := it.Current()
		if k == nil {
			break
		}
		visitTupleAddresses(val.Tuple(k), kd, roots)
		if v != nil {
			visitTupleAddresses(val.Tuple(v), vd, roots)
		}
	}
	return nil
}

// visitTupleAddresses passes the chunk addresses stored within |tup| to |cb|, matching the addresses that would be
// recorded for |tup| when it is serialized into a tree node.
func visitTupleAddresses(tup val.Tuple, td *val.TupleDesc, cb func(hash.Hash)) {
	val.IterAddressFields(td, func(i int, _ val.Type) {
		addr := tup.GetField(i)
		if len(addr) > 0 && !hash.New(addr).IsEmpty() {
			cb(hash.New(addr))
		}
	})
	val.IterAdaptiveFields(td, func(i int, _ val.Type) {
		av := val.AdaptiveValue(tup.GetField(i))
		if av.IsOutOfBand() {
			cb(hash.New(av[len(av)-hash.ByteLen:]))
		}
	})
}

// NewEmptyMutableMap creates an empty [MutableMap] with descriptors |keyDesc|
// and |valDesc|.
func NewEmptyMutableMap(ctx context.Context, ns tree.NodeStore, keyDesc, valDesc *val.TupleDesc) (*MutableMap, error) {
	m, err := NewMapFromTuples(ctx, ns, keyDesc, valDesc)
	if err != nil {
		return nil, err
	}
	return m.Mutate(), nil
}

// newMutableMap returns a new MutableMap.
func newMutableMap(m Map) *MutableMap {
	return &MutableMap{
		tuples:     m.tuples.Mutate(),
		keyDesc:    m.keyDesc,
		valDesc:    m.valDesc,
		maxPending: defaultMaxPending,
		flusher:    ProllyFlusher{},
	}
}

// newMutableMapWithDescriptors returns a new MutableMap with the key and value TupleDescriptors overridden to the
// values specified in |kd| and |vd|. This is useful if you are rewriting the data in a map to change its schema.
func newMutableMapWithDescriptors(m Map, kd, vd *val.TupleDesc) *MutableMap {
	return &MutableMap{
		tuples:     m.tuples.Mutate(),
		keyDesc:    kd,
		valDesc:    vd,
		maxPending: defaultMaxPending,
		flusher:    ProllyFlusher{},
	}
}

func (mut *GenericMutableMap[M, T]) flushWithSerializer(ctx context.Context, s message.Serializer) (T, error) {
	return mut.flusher.ApplyMutationsWithSerializer(ctx, s, mut)
}

// WithMaxPending returns a MutableMap with a new pending buffer size.
func (mut *GenericMutableMap[M, T]) WithMaxPending(max int) *GenericMutableMap[M, T] {
	ret := *mut
	ret.maxPending = max
	return &ret
}

// NodeStore returns the map's NodeStore
func (mut *GenericMutableMap[M, T]) NodeStore() tree.NodeStore {
	return mut.tuples.Static.GetNodeStore()
}

// Put adds the Tuple pair |key|, |value| to the MutableMap.
func (mut *GenericMutableMap[M, T]) Put(ctx context.Context, key, value val.Tuple) error {
	if err := mut.tuples.Put(ctx, key, value); err != nil {
		return err
	}
	return mut.flushIfFull(ctx)
}

// Delete deletes the pair keyed by |key| from the MutableMap.
func (mut *GenericMutableMap[M, T]) Delete(ctx context.Context, key val.Tuple) error {
	if err := mut.tuples.Delete(ctx, key); err != nil {
		return err
	}
	return mut.flushIfFull(ctx)
}

// flushIfFull flushes our edits once they hold more than |maxPending| entries. Superseded entries stay in memory until a
// flush, so they count too.
func (mut *GenericMutableMap[M, T]) flushIfFull(ctx context.Context) error {
	if mut.tuples.Edits.NodeCount() > mut.maxPending {
		return mut.flushPending(ctx)
	}
	return nil
}

// Get fetches the Tuple pair keyed by |key|, if it exists, and passes it to |cb|.
// If the |key| is not present in the MutableMap, a nil Tuple pair is passed to |cb|.
func (mut *GenericMutableMap[M, T]) Get(ctx context.Context, key val.Tuple, cb tree.KeyValueFn[val.Tuple, val.Tuple]) (err error) {
	return mut.tuples.Get(ctx, key, cb)
}

// GetPrefix fetches the first Tuple pair with a key matching |key| in the fields of |prefixDesc|, and passes it to
// |cb|. If no key matches, a nil Tuple pair is passed to |cb|.
func (mut *GenericMutableMap[M, T]) GetPrefix(ctx context.Context, key val.Tuple, prefixDesc *val.TupleDesc, cb tree.KeyValueFn[val.Tuple, val.Tuple]) (err error) {
	// A pending delete of the first matching key in the edits can shadow a different matching key in the static
	// tree, so we merge the two.
	rng, err := PrefixRange(ctx, key, prefixDesc)
	if err != nil {
		return err
	}
	iter, err := mut.IterRange(ctx, rng)
	if err != nil {
		return err
	}
	k, v, err := iter.Next(ctx)
	if err == io.EOF {
		return cb(nil, nil)
	} else if err != nil {
		return err
	}
	return cb(k, v)
}

// Has returns true if |key| is present in the MutableMap.
func (mut *GenericMutableMap[M, T]) Has(ctx context.Context, key val.Tuple) (ok bool, err error) {
	return mut.tuples.Has(ctx, key)
}

// HasPrefix returns true if a key with a matching prefix to |key| is present in the MutableMap.
func (mut *GenericMutableMap[M, T]) HasPrefix(ctx context.Context, key val.Tuple, prefixDesc *val.TupleDesc) (ok bool, err error) {
	err = mut.GetPrefix(ctx, key, prefixDesc, func(k, _ val.Tuple) error {
		ok = k != nil
		return nil
	})
	return
}

// Checkpoint records a checkpoint that can be reverted to.
func (mut *GenericMutableMap[M, T]) Checkpoint(context.Context) error {
	mut.flushedCheckpoint = nil
	mut.tuples.Edits.Checkpoint()
	return nil
}

// Revert discards writes made since the last checkpoint.
func (mut *GenericMutableMap[M, T]) Revert(ctx context.Context) {
	if mut.flushedCheckpoint != nil {
		mut.tuples = *mut.flushedCheckpoint
		mut.flushedCheckpoint = nil
		return
	}
	mut.tuples.Edits.Revert(ctx)
}

// HasUncheckpointedEdits returns true if writes have been made since the last checkpoint.
func (mut *GenericMutableMap[M, T]) HasUncheckpointedEdits() bool {
	return mut.flushedCheckpoint != nil || mut.tuples.Edits.EditedSinceCheckpoint()
}

// CheckpointMap materializes the map as of the last checkpoint, excluding any writes made since. Unlike Revert, it
// leaves |mut| unchanged.
func (mut *GenericMutableMap[M, T]) CheckpointMap(ctx context.Context) (M, error) {
	if !mut.HasUncheckpointedEdits() {
		return mut.Map(ctx)
	}
	var cp tree.MutableMap[val.Tuple, val.Tuple, *val.TupleDesc, T]
	if mut.flushedCheckpoint != nil {
		cp = *mut.flushedCheckpoint
	} else {
		var err error
		if cp, err = mut.checkpointState(ctx); err != nil {
			var m M
			return m, err
		}
	}
	tmp := &GenericMutableMap[M, T]{
		flusher:    mut.flusher,
		tuples:     cp,
		keyDesc:    mut.keyDesc,
		valDesc:    mut.valDesc,
		maxPending: mut.maxPending,
	}
	return tmp.Map(ctx)
}

// CheckpointMapInterface is CheckpointMap, returning a MapInterface.
func (mut *GenericMutableMap[M, T]) CheckpointMapInterface(ctx context.Context) (MapInterface, error) {
	return mut.CheckpointMap(ctx)
}

// flushPending applies |tuples.Edits| to |tuples.Static| and truncates them.
func (mut *GenericMutableMap[M, T]) flushPending(ctx context.Context) error {
	if mut.flushedCheckpoint == nil {
		// This flush changes |tuples.Static|, the base of the checkpoint.
		cp, err := mut.checkpointState(ctx)
		if err != nil {
			return err
		}
		mut.flushedCheckpoint = &cp
	}
	sm, err := mut.flusher.ApplyMutationsWithSerializer(ctx, mut.flusher.GetDefaultSerializer(ctx, mut), mut)
	if err != nil {
		return err
	}
	mut.tuples.Static = sm
	mut.tuples.Edits.Truncate() // reuse skip list
	return nil
}

// checkpointState returns a copy of the state Revert would restore while |flushedCheckpoint| is nil.
func (mut *GenericMutableMap[M, T]) checkpointState(ctx context.Context) (tree.MutableMap[val.Tuple, val.Tuple, *val.TupleDesc, T], error) {
	if !mut.tuples.Edits.HasCheckpointedEdits() {
		return tree.MutableMap[val.Tuple, val.Tuple, *val.TupleDesc, T]{
			Edits:  mut.tuples.Edits.EmptyCopy(),
			Static: mut.tuples.Static,
		}, nil
	}
	cp := mut.tuples.Copy()
	return cp, cp.Edits.Revert(ctx)
}

// IterAll returns a mutableMapIter that iterates over the entire MutableMap.
func (mut *GenericMutableMap[M, T]) IterAll(ctx context.Context) (MapIter, error) {
	rng := Range{Fields: nil, Desc: mut.keyDesc}
	return mut.IterRange(ctx, rng)
}

// IterKeyRange iterates over a physical key range defined by |start| and
// |stop|. If |start| and/or |stop| is nil, the range will be open
// towards that end.
func (mut *GenericMutableMap[M, T]) IterKeyRange(ctx context.Context, start, stop val.Tuple) (MapIter, error) {
	treeIter, err := mut.tuples.Static.IterKeyRange(ctx, start, stop)
	if err != nil {
		return nil, err
	}
	memIter, err := memIterFromKeyRange(ctx, mut.tuples.Edits, mut.keyDesc, start, stop)
	if err != nil {
		return nil, err
	}
	return &mutableMapIter[val.Tuple, val.Tuple, *val.TupleDesc]{
		memory: memIter,
		prolly: treeIter,
		order:  mut.keyDesc,
	}, nil
}

// IterRange returns a MapIter that iterates over a Range.
func (mut *GenericMutableMap[M, T]) IterRange(ctx context.Context, rng Range) (MapIter, error) {
	treeIter, err := treeIterFromRange(ctx, mut.tuples.Static.GetRoot(), mut.tuples.Static.GetNodeStore(), rng)
	if err != nil {
		return nil, err
	}
	memIter, err := memIterFromRange(ctx, mut.tuples.Edits, rng)
	if err != nil {
		return nil, err
	}

	// |rng.Desc| may only describe a prefix of our keys, so we order the merge by the whole key
	iter := &mutableMapIter[val.Tuple, val.Tuple, *val.TupleDesc]{
		memory: memIter,
		prolly: treeIter,
		order:  mut.keyDesc,
	}

	return filteredIter{iter: iter, rng: rng}, err
}

// IterRangeReverse returns a MapIter that iterates over a Range backwards.
func (mut *GenericMutableMap[M, T]) IterRangeReverse(ctx context.Context, rng Range) (MapIter, error) {
	treeIter, err := treeIterFromRangeReverse(ctx, mut.tuples.Static.GetRoot(), mut.tuples.Static.GetNodeStore(), rng)
	if err != nil {
		return nil, err
	}
	memIter, err := memIterFromRangeReverse(ctx, mut.tuples.Edits, rng)
	if err != nil {
		return nil, err
	}

	iter := &mutableMapIter[val.Tuple, val.Tuple, *val.TupleDesc]{
		memory:  memIter,
		prolly:  treeIter,
		order:   mut.keyDesc,
		reverse: true,
	}

	return filteredIter{iter: iter, rng: rng}, nil
}

// Descriptors returns the key and value val.TupleDesc.
func (mut *GenericMutableMap[M, T]) Descriptors() (*val.TupleDesc, *val.TupleDesc) {
	return mut.keyDesc, mut.valDesc
}

// KeyDesc returns the key val.TupleDesc.
func (mut *GenericMutableMap[M, T]) KeyDesc() *val.TupleDesc {
	return mut.keyDesc
}

// ValDesc returns the value val.TupleDesc.
func (mut *GenericMutableMap[M, T]) ValDesc() *val.TupleDesc {
	return mut.valDesc
}

// Pool returns the pool.BuffPool of the map's NodeStore.
func (mut *GenericMutableMap[M, T]) Pool() pool.BuffPool {
	return mut.NodeStore().Pool()
}

type tupleIter struct {
	tuples []val.Tuple
}

var _ TupleIter = &tupleIter{}

func (s *tupleIter) Next(context.Context) (k, v val.Tuple) {
	if len(s.tuples) > 0 {
		k, v = s.tuples[0], s.tuples[1]
		s.tuples = s.tuples[2:]
	}
	return
}

// mutationIter wraps a TupleIter as a MutationIter.
type mutationIter struct {
	iter TupleIter
}

var _ tree.MutationIter = mutationIter{}

func (m mutationIter) NextMutation(ctx context.Context) (mutation tree.Mutation) {
	k, v := m.iter.Next(ctx)
	return tree.Mutation{
		Key:   tree.Item(k),
		Value: tree.Item(v),
	}
}

func (m mutationIter) Close() error {
	return nil
}

func debugFormat(ctx context.Context, m *MutableMap) (string, error) {
	kd, vd := m.keyDesc, m.valDesc

	editIter := m.tuples.Edits.IterAtStart()
	iter, err := m.tuples.Static.IterAll(ctx)
	if err != nil {
		return "", err
	}

	var sb strings.Builder
	sb.WriteString("Mutable Map {\n")

	c := strconv.Itoa(m.tuples.Edits.Count())
	sb.WriteString("\tedits (count: " + c + ") {\n")
	for {
		k, v := editIter.Current()
		if k == nil {
			break
		}
		sb.WriteString("\t\t")
		sb.WriteString(kd.Format(ctx, k))
		sb.WriteString(": ")
		sb.WriteString(vd.Format(ctx, v))
		sb.WriteString(",\n")
		editIter.Advance()
	}
	sb.WriteString("\t},\n")

	ci, err := m.tuples.Static.Count()
	if err != nil {
		return "", err
	}

	c = strconv.Itoa(ci)
	sb.WriteString("\tTree (count: " + c + ") {\n")
	for {
		k, v, err := iter.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", err
		}
		sb.WriteString("\t\t")
		sb.WriteString(kd.Format(ctx, k))
		sb.WriteString(": ")
		sb.WriteString(vd.Format(ctx, v))
		sb.WriteString(",\n")
	}
	sb.WriteString("\t}\n}\n")
	return sb.String(), nil
}

type ProllyFlusher struct{}

func (f ProllyFlusher) GetDefaultSerializer(ctx context.Context, mut *GenericMutableMap[Map, tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]]) message.Serializer {
	return message.NewProllyMapSerializer(mut.keyDesc, mut.valDesc, mut.NodeStore().Pool())
}

func (f ProllyFlusher) Map(ctx context.Context, mut *GenericMutableMap[Map, tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]]) (Map, error) {
	s := f.GetDefaultSerializer(ctx, mut)
	treeMap, err := f.ApplyMutationsWithSerializer(ctx, s, mut)
	if err != nil {
		return Map{}, err
	}
	return Map{
		tuples:  treeMap,
		keyDesc: mut.keyDesc,
		valDesc: mut.valDesc,
	}, nil
}

var _ MutableMapFlusher[Map, tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]] = ProllyFlusher{}

func (f ProllyFlusher) ApplyMutations(ctx context.Context, m *GenericMutableMap[Map, tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]]) (tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc], error) {
	serializer := message.NewProllyMapSerializer(m.keyDesc, m.valDesc, m.NodeStore().Pool())
	return f.ApplyMutationsWithSerializer(ctx, serializer, m)
}

func (f ProllyFlusher) ApplyMutationsWithSerializer(
	ctx context.Context,
	serializer message.Serializer,
	m *GenericMutableMap[Map, tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]],
) (tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc], error) {
	newRoot, err := tree.ApplyMutations(ctx, m.NodeStore(), m.tuples.Static.GetRoot(), m.keyDesc, serializer, m.tuples.Mutations())
	if err != nil {
		return tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]{}, err
	}
	return tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]{
		Root:      newRoot,
		NodeStore: m.NodeStore(),
		Order:     m.keyDesc,
	}, nil
}
