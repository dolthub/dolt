// Copyright 2022 Dolthub, Inc.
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
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/zeebo/xxh3"

	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly/message"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

type ArtifactType uint8

const (
	// ArtifactTypeConflict is the type for conflicts.
	ArtifactTypeConflict ArtifactType = iota + 1
	// ArtifactTypeForeignKeyViol is the type for foreign key violations.
	ArtifactTypeForeignKeyViol
	// ArtifactTypeUniqueKeyViol is the type for unique key violations.
	ArtifactTypeUniqueKeyViol
	// ArtifactTypeChkConsViol is the type for check constraint violations.
	ArtifactTypeChkConsViol
	// ArtifactTypeNullViol is the type for nullability violations.
	ArtifactTypeNullViol
)

const (
	artifactMapPendingBufferSize = 650_000

	// violationInfoHashSize is the byte length of the violation-info hash suffix in artifact keys.
	// We use [hash.ByteLen] (20) so the fourth key field matches the commit-hash field size and the
	// key descriptor stays uniform. The hash is derived from the violation info via xxh3 so
	// multiple violations of the same type for the same row get distinct keys.
	violationInfoHashSize = hash.ByteLen

	// violationInfoHashSeed is used for the second xxh3 call when building the 20-byte suffix.
	// It is the 64-bit golden-ratio constant (2^64/φ) so the extra 4 bytes come from a different
	// hash than the first 16, improving distribution across the full key suffix.
	violationInfoHashSeed = uint64(0x9e3779b97f4a7c15)
)

type ArtifactMap struct {
	tuples tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]
	// the description of the source table where these artifacts come from
	srcKeyDesc *val.TupleDesc
	keyDesc    *val.TupleDesc
	valDesc    *val.TupleDesc
}

func (m ArtifactMap) Has(ctx context.Context, key val.Tuple) (ok bool, err error) {
	return m.tuples.Has(ctx, key)
}

func (m ArtifactMap) ValDesc() *val.TupleDesc {
	return m.valDesc
}

func (m ArtifactMap) KeyDesc() *val.TupleDesc {
	return m.keyDesc
}

var _ MapInterface = (*ArtifactMap)(nil)

// NewArtifactMap creates an artifact map based on |srcKeyDesc| which is the key descriptor for
// the corresponding row map.
func NewArtifactMap(node *tree.Node, ns tree.NodeStore, srcKeyDesc *val.TupleDesc) ArtifactMap {
	keyDesc, valDesc := mergeArtifactsDescriptorsFromSource(srcKeyDesc, ns)
	tuples := tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]{
		Root:      node,
		NodeStore: ns,
		Order:     keyDesc,
	}
	return ArtifactMap{
		tuples:     tuples,
		srcKeyDesc: srcKeyDesc,
		keyDesc:    keyDesc,
		valDesc:    valDesc,
	}
}

// NewArtifactMapFromTuples creates an artifact map based on |srcKeyDesc| which is the key descriptor for
// the corresponding row map and inserts the given |tups|. |tups| must be a key followed by a value.
func NewArtifactMapFromTuples(ctx context.Context, ns tree.NodeStore, srcKeyDesc *val.TupleDesc, tups ...val.Tuple) (ArtifactMap, error) {
	kd, vd := mergeArtifactsDescriptorsFromSource(srcKeyDesc, ns)
	serializer := message.NewMergeArtifactSerializer(kd, vd, ns.Pool())

	ch, err := tree.NewEmptyChunker(ctx, ns, serializer)
	if err != nil {
		return ArtifactMap{}, err
	}

	if len(tups)%2 != 0 {
		return ArtifactMap{}, fmt.Errorf("tuples must be key-value pairs")
	}

	for i := 0; i < len(tups); i += 2 {
		if err = ch.AddPair(ctx, tree.Item(tups[i]), tree.Item(tups[i+1])); err != nil {
			return ArtifactMap{}, err
		}
	}

	root, err := ch.Done(ctx)
	if err != nil {
		return ArtifactMap{}, err
	}

	tuples := tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]{
		Root:      root,
		NodeStore: ns,
		Order:     kd,
	}
	return ArtifactMap{
		tuples:     tuples,
		srcKeyDesc: srcKeyDesc,
		keyDesc:    kd,
		valDesc:    vd,
	}, nil
}

func (m ArtifactMap) Count() (int, error) {
	return m.tuples.Count()
}

func (m ArtifactMap) Height() int {
	return m.tuples.Height()
}

func (m ArtifactMap) HashOf() hash.Hash {
	return m.tuples.HashOf()
}

func (m ArtifactMap) Node() *tree.Node {
	return m.tuples.Root
}

func (m ArtifactMap) NodeStore() tree.NodeStore {
	return m.tuples.NodeStore
}

func (m ArtifactMap) Format() *types.NomsBinFormat {
	return m.tuples.NodeStore.Format()
}

func (m ArtifactMap) Descriptors() (key, val *val.TupleDesc) {
	return m.keyDesc, m.valDesc
}

func (m ArtifactMap) WalkAddresses(ctx context.Context, cb tree.AddressCb) error {
	return m.tuples.WalkAddresses(ctx, cb)
}

func (m ArtifactMap) WalkNodes(ctx context.Context, cb tree.NodeCb) error {
	return m.tuples.WalkNodes(ctx, cb)
}

func (m ArtifactMap) Pool() pool.BuffPool {
	return m.tuples.NodeStore.Pool()
}

func (m ArtifactMap) Editor() *ArtifactsEditor {
	artKD, artVD := m.Descriptors()
	return &ArtifactsEditor{
		srcKeyDesc: m.srcKeyDesc,
		mut: MutableMap{
			tuples:     m.tuples.Mutate(),
			keyDesc:    m.keyDesc,
			valDesc:    m.valDesc,
			maxPending: artifactMapPendingBufferSize,
			flusher:    ArtifactFlusher{},
		},
		artKB: val.NewTupleBuilder(artKD, m.NodeStore()),
		artVB: val.NewTupleBuilder(artVD, m.NodeStore()),
		pool:  m.Pool(),
	}
}

// IterAll returns a MapIter for all artifacts.
func (m ArtifactMap) IterAll(ctx context.Context) (MapIter, error) {
	return m.tuples.IterAll(ctx)
}

// IterAllArtifacts returns an iterator for all artifacts.
func (m ArtifactMap) IterAllArtifacts(ctx context.Context) (ArtifactIter, error) {
	numPks := m.srcKeyDesc.Count()
	tb := val.NewTupleBuilder(m.srcKeyDesc, m.NodeStore())
	itr, err := m.tuples.IterAll(ctx)
	if err != nil {
		return nil, err
	}
	return artifactIterImpl{
		itr:    itr,
		numPks: numPks,
		tb:     tb,
		pool:   m.Pool(),
		artKD:  m.keyDesc,
		artVD:  m.valDesc,
	}, nil
}

func (m ArtifactMap) IterAllCVs(ctx context.Context) (ArtifactIter, error) {
	return m.iterAllOfTypes(ctx,
		ArtifactTypeForeignKeyViol,
		ArtifactTypeUniqueKeyViol,
		ArtifactTypeChkConsViol,
		ArtifactTypeNullViol)
}

// IterAllConflicts returns an iterator for the conflicts.
func (m ArtifactMap) IterAllConflicts(ctx context.Context) (ConflictArtifactIter, error) {
	artIter, err := m.iterAllOfType(ctx, ArtifactTypeConflict)
	if err != nil {
		return ConflictArtifactIter{}, err
	}

	return ConflictArtifactIter{artIter}, nil
}

// HasArtifactOfType returns whether an artifact of |artType| exists in the map.
func (m ArtifactMap) HasArtifactOfType(ctx context.Context, artType ArtifactType) (bool, error) {
	artIter, err := m.iterAllOfType(ctx, artType)
	if err != nil {
		return false, err
	}

	_, err = artIter.Next(ctx)
	if err != nil && err != io.EOF {
		return false, err
	}

	// err is either nil or io.EOF
	hasType := err == nil
	return hasType, nil
}

// DiffIntroducesArtifacts reports whether |to| introduces any new or modified conflict
// or constraint violation artifacts relative to |from|. Removed artifacts are ignored.
// A zero-value |from| is treated as an empty map.
func DiffIntroducesArtifacts(ctx context.Context, from, to ArtifactMap) (hasNewConflicts, hasNewCVs bool, err error) {
	if to.Node().Count() == 0 {
		return false, false, nil
	}

	if from.Node().Count() > 0 && from.HashOf() == to.HashOf() && from.keyDesc.Equals(to.keyDesc) {
		return false, false, nil
	}

	if from.Node().Count() == 0 || !from.keyDesc.Equals(to.keyDesc) {
		return scanArtifactTypes(ctx, to)
	}

	differ, err := tree.DifferFromRoots[val.Tuple](ctx, from.NodeStore(), to.NodeStore(), from.tuples.Root, to.tuples.Root, to.keyDesc, false)
	if err != nil {
		return false, false, err
	}

	artTypeIdx := to.srcKeyDesc.Count() + 1
	for {
		d, err := differ.Next(ctx)
		if err == io.EOF {
			return hasNewConflicts, hasNewCVs, nil
		}

		if err != nil {
			return false, false, err
		}

		if d.Type == tree.RemovedDiff {
			continue
		}

		artType, _ := to.keyDesc.GetUint8(artTypeIdx, val.Tuple(d.Key))
		if ArtifactType(artType) == ArtifactTypeConflict {
			hasNewConflicts = true
		} else {
			hasNewCVs = true
		}

		if hasNewConflicts && hasNewCVs {
			return true, true, nil
		}
	}
}

func scanArtifactTypes(ctx context.Context, m ArtifactMap) (hasConflicts, hasCVs bool, err error) {
	iter, err := m.tuples.IterAll(ctx)
	if err != nil {
		return false, false, err
	}

	artTypeIdx := m.srcKeyDesc.Count() + 1
	for {
		k, _, err := iter.Next(ctx)
		if err == io.EOF {
			return hasConflicts, hasCVs, nil
		}

		if err != nil {
			return false, false, err
		}

		artType, _ := m.keyDesc.GetUint8(artTypeIdx, k)
		if ArtifactType(artType) == ArtifactTypeConflict {
			hasConflicts = true
		} else {
			hasCVs = true
		}

		if hasConflicts && hasCVs {
			return true, true, nil
		}
	}
}

// ClearArtifactsOfType deletes all artifacts of |artType|.
func (m ArtifactMap) ClearArtifactsOfType(ctx context.Context, artType ArtifactType) (ArtifactMap, error) {
	edt := m.Editor()
	itr, err := m.iterAllOfTypes(ctx, artType)
	if err != nil {
		return ArtifactMap{}, err
	}
	var art Artifact
	for {
		art, err = itr.Next(ctx)
		if err != nil && err != io.EOF {
			return ArtifactMap{}, err
		}
		if err == io.EOF {
			break
		}

		dErr := edt.Delete(ctx, art.ArtKey)
		if dErr != nil {
			return ArtifactMap{}, dErr
		}
	}

	return edt.Flush(ctx)
}

// CountOfType returns the number of artifacts of |artType|.
func (m ArtifactMap) CountOfType(ctx context.Context, artType ArtifactType) (cnt uint64, err error) {
	itr, err := m.iterAllOfType(ctx, artType)
	if err != nil {
		return 0, err
	}
	for _, err = itr.Next(ctx); err == nil; _, err = itr.Next(ctx) {
		cnt++
	}
	if err != io.EOF {
		return 0, err
	}
	return cnt, nil
}

// CountOfTypes returns the number of artifacts that match any type in |artTypes|.
func (m ArtifactMap) CountOfTypes(ctx context.Context, artTypes ...ArtifactType) (cnt uint64, err error) {
	itr, err := m.iterAllOfTypes(ctx, artTypes...)
	if err != nil {
		return 0, err
	}
	for _, err = itr.Next(ctx); err == nil; _, err = itr.Next(ctx) {
		cnt++
	}
	if err != io.EOF {
		return 0, err
	}
	return cnt, nil
}

func (m ArtifactMap) iterAllOfType(ctx context.Context, artType ArtifactType) (artifactTypeIter, error) {
	itr, err := m.IterAllArtifacts(ctx)
	if err != nil {
		return artifactTypeIter{}, err
	}
	return artifactTypeIter{itr, artType}, nil
}

func (m ArtifactMap) iterAllOfTypes(ctx context.Context, artTypes ...ArtifactType) (multiArtifactTypeItr, error) {
	itr, err := m.IterAllArtifacts(ctx)
	if err != nil {
		return multiArtifactTypeItr{}, err
	}
	return newMultiArtifactTypeItr(itr, artTypes), nil
}

func MergeArtifactMaps(ctx context.Context, left, right, base ArtifactMap, cb tree.CollisionFn) (ArtifactMap, error) {
	serializer := message.NewMergeArtifactSerializer(base.keyDesc, base.valDesc, left.tuples.NodeStore.Pool())
	// TODO: MergeArtifactMaps does not properly detect merge conflicts when one side adds a NULL to the end of its tuple.
	// To fix this, accurate values of `leftSchemaChanged` and `rightSchemaChanged` must be computed.
	// However, currently we do not expect the value of ArtifactMap.valDesc to be different across branches.
	tuples, _, err := tree.MergeOrderedTrees(ctx, left.tuples, right.tuples, base.tuples, cb, serializer)
	if err != nil {
		return ArtifactMap{}, err
	}

	return ArtifactMap{
		tuples:  tuples,
		keyDesc: base.keyDesc,
		valDesc: base.valDesc,
	}, nil
}

// ArtifactFlusher is the MutableMapFlusher for an ArtifactMap. Every node it writes, including
// those written when pending edits spill before the final Flush, is a MergeArtifacts message.
type ArtifactFlusher struct{}

var _ MutableMapFlusher[Map, tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc]] = ArtifactFlusher{}

func (f ArtifactFlusher) GetDefaultSerializer(ctx context.Context, mut *MutableMap) message.Serializer {
	return message.NewMergeArtifactSerializer(mut.keyDesc, mut.valDesc, mut.NodeStore().Pool())
}

func (f ArtifactFlusher) ApplyMutationsWithSerializer(ctx context.Context, serializer message.Serializer, mut *MutableMap) (tree.StaticMap[val.Tuple, val.Tuple, *val.TupleDesc], error) {
	return ProllyFlusher{}.ApplyMutationsWithSerializer(ctx, serializer, mut)
}

func (f ArtifactFlusher) Map(ctx context.Context, mut *MutableMap) (Map, error) {
	tuples, err := f.ApplyMutationsWithSerializer(ctx, f.GetDefaultSerializer(ctx, mut), mut)
	if err != nil {
		return Map{}, err
	}
	return Map{
		tuples:  tuples,
		keyDesc: mut.keyDesc,
		valDesc: mut.valDesc,
	}, nil
}

type ArtifactsEditor struct {
	mut        MutableMap
	pool       pool.BuffPool
	artKB      *val.TupleBuilder
	artVB      *val.TupleBuilder
	srcKeyDesc *val.TupleDesc
}

// BuildArtifactKey builds the artifact map key from |srcKey|, |srcRootish|, |artType|, and an optional
// |violationInfoHash|. For foreign key, unique index, check constraint, and not null violations pass
// [ConstraintViolationInfoHash] with |meta.VInfo| so multiple violations of the same type for the same row get distinct
// keys. For conflicts pass nil (zeros). Old keys without the violation-info hash suffix are still valid.
func (wr *ArtifactsEditor) BuildArtifactKey(ctx context.Context, srcKey val.Tuple, srcRootish hash.Hash, artType ArtifactType, violationInfoHash []byte) (val.Tuple, error) {
	for i := 0; i < srcKey.Count(); i++ {
		wr.artKB.PutRaw(i, srcKey.GetField(i))
	}
	wr.artKB.PutCommitAddr(srcKey.Count(), srcRootish)
	wr.artKB.PutUint8(srcKey.Count()+1, uint8(artType))
	if len(violationInfoHash) >= violationInfoHashSize {
		wr.artKB.PutByteString(srcKey.Count()+2, violationInfoHash[:violationInfoHashSize])
	} else {
		wr.artKB.PutByteString(srcKey.Count()+2, make([]byte, violationInfoHashSize))
	}
	return wr.artKB.Build(ctx, wr.pool)
}

// Add adds an artifact entry. The key includes |srcKey|, |srcRootish|, |artType|, and |violationInfoHash|.
// For foreign key, unique index, check constraint, and not null violations use [ConstraintViolationInfoHash] with
// |meta.VInfo|; for conflicts pass nil.
func (wr *ArtifactsEditor) Add(ctx context.Context, srcKey val.Tuple, srcRootish hash.Hash, artType ArtifactType, meta []byte, violationInfoHash []byte) error {
	key, err := wr.BuildArtifactKey(ctx, srcKey, srcRootish, artType, violationInfoHash)
	if err != nil {
		return err
	}
	return wr.putArtifact(ctx, key, meta, hash.Hash{})
}

// AddConflict adds a conflict for |srcKey| from |srcRootish| with |meta|. A non-empty |baseAddr| is stored as the
// address of the conflict's base, which keeps a base that nothing else references from being garbage collected.
func (wr *ArtifactsEditor) AddConflict(ctx context.Context, srcKey val.Tuple, srcRootish hash.Hash, meta []byte, baseAddr hash.Hash) error {
	key, err := wr.BuildArtifactKey(ctx, srcKey, srcRootish, ArtifactTypeConflict, nil)
	if err != nil {
		return err
	}
	return wr.putArtifact(ctx, key, meta, baseAddr)
}

// putArtifact puts the artifact at |key| with |meta|, and with |baseAddr| when it is not empty.
func (wr *ArtifactsEditor) putArtifact(ctx context.Context, key val.Tuple, meta []byte, baseAddr hash.Hash) error {
	wr.artVB.PutJSON(0, meta)
	if !baseAddr.IsEmpty() {
		wr.artVB.PutCommitAddr(1, baseAddr)
	}
	value, err := wr.artVB.Build(ctx, wr.pool)
	if err != nil {
		return err
	}
	return wr.mut.Put(ctx, key, value)
}

// ReplaceConstraintViolation replaces constraint violations that match the given one but have a different
// commit hash. If no existing violation exists, the given will be inserted. If an existing violation
// has the same |meta.Value| but a different |meta.VInfo|, a new artifact is added (distinct key via
// violation-info hash) instead of replacing. Same value and same |meta.VInfo| causes replace.
func (wr *ArtifactsEditor) ReplaceConstraintViolation(ctx context.Context, srcKey val.Tuple, srcRootish hash.Hash, artType ArtifactType, meta ConstraintViolationMeta) error {
	rng, err := PrefixRange(ctx, srcKey, wr.srcKeyDesc)
	if err != nil {
		return err
	}
	itr, err := wr.mut.IterRange(ctx, rng)
	if err != nil {
		return err
	}
	aItr := artifactIterImpl{
		itr:    itr,
		artKD:  wr.mut.keyDesc,
		artVD:  wr.mut.valDesc,
		pool:   wr.pool,
		tb:     val.NewTupleBuilder(wr.srcKeyDesc, wr.NodeStore()),
		numPks: wr.srcKeyDesc.Count(),
	}

	var art Artifact
	var currMeta ConstraintViolationMeta
	for art, err = aItr.Next(ctx); err == nil; art, err = aItr.Next(ctx) {
		// prefix scanning sometimes returns keys not in the range
		if !bytes.Equal(art.SourceKey, srcKey) {
			continue
		}
		if art.ArtType != artType {
			continue
		}

		err = json.Unmarshal(art.Metadata, &currMeta)
		if err != nil {
			return err
		}

		if bytes.Equal(currMeta.Value, meta.Value) {
			if !bytes.Equal(currMeta.VInfo, meta.VInfo) {
				// Different violation (e.g. different unique index) for the same row; we add another
				// artifact with a distinct key via the violation-info hash, so do not treat as collision.
				continue
			}
			// Same violation identity (same value and violation info); replace by deleting and re-adding below.
			err = wr.Delete(ctx, art.ArtKey)
			if err != nil {
				return err
			}
		}
	}
	if err != io.EOF {
		return err
	}

	d, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	violationInfoHash := ConstraintViolationInfoHash(meta.VInfo)
	err = wr.Add(ctx, srcKey, srcRootish, artType, d, violationInfoHash)
	if err != nil {
		return err
	}

	return nil
}

// ConstraintViolationInfoHash returns violationInfoHashSize bytes derived from |violationInfo| for use as the key
// suffix so multiple violations of the same type for the same row get distinct artifact keys.
func ConstraintViolationInfoHash(violationInfo []byte) []byte {
	out := make([]byte, violationInfoHashSize)
	h128 := xxh3.Hash128(violationInfo).Bytes()
	copy(out, h128[:])
	h64 := xxh3.HashSeed(violationInfo, violationInfoHashSeed)
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], h64)
	copy(out[16:], tmp[4:8])
	return out
}

// DeleteConstraintViolation deletes every constraint-violation artifact for the row |srcKey| with type |artType|
// whose metadata VInfo equals |vInfo|. It returns the number of artifacts deleted.
func (wr *ArtifactsEditor) DeleteConstraintViolation(ctx context.Context, srcKey val.Tuple, artType ArtifactType, vInfo []byte) (int, error) {
	rng, err := PrefixRange(ctx, srcKey, wr.srcKeyDesc)
	if err != nil {
		return 0, err
	}
	itr, err := wr.mut.IterRange(ctx, rng)
	if err != nil {
		return 0, err
	}
	aItr := artifactIterImpl{
		itr:    itr,
		artKD:  wr.mut.keyDesc,
		artVD:  wr.mut.valDesc,
		pool:   wr.pool,
		tb:     val.NewTupleBuilder(wr.srcKeyDesc, wr.NodeStore()),
		numPks: wr.srcKeyDesc.Count(),
	}
	var toDelete []val.Tuple
	for {
		art, err := aItr.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, err
		}
		if art.ArtType != artType {
			continue
		}
		var currMeta ConstraintViolationMeta
		if err := json.Unmarshal(art.Metadata, &currMeta); err != nil {
			return 0, err
		}
		if !bytes.Equal(currMeta.VInfo, vInfo) {
			continue
		}
		toDelete = append(toDelete, art.ArtKey)
	}
	for i, k := range toDelete {
		if err := wr.mut.Delete(ctx, k); err != nil {
			return i, err
		}
	}
	return len(toDelete), nil
}

// DeleteConstraintViolationsForRow deletes every constraint-violation artifact for the row |srcKey| with type
// |artType|. It returns the number of artifacts deleted. Used when resolving all violations for a row.
func (wr *ArtifactsEditor) DeleteConstraintViolationsForRow(ctx context.Context, srcKey val.Tuple, artType ArtifactType) (int, error) {
	rng, err := PrefixRange(ctx, srcKey, wr.srcKeyDesc)
	if err != nil {
		return 0, err
	}
	itr, err := wr.mut.IterRange(ctx, rng)
	if err != nil {
		return 0, err
	}
	aItr := artifactIterImpl{
		itr:    itr,
		artKD:  wr.mut.keyDesc,
		artVD:  wr.mut.valDesc,
		pool:   wr.pool,
		tb:     val.NewTupleBuilder(wr.srcKeyDesc, wr.NodeStore()),
		numPks: wr.srcKeyDesc.Count(),
	}
	var n int
	for {
		art, err := aItr.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return n, err
		}
		if art.ArtType != artType {
			continue
		}
		if err := wr.mut.Delete(ctx, art.ArtKey); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

func (wr *ArtifactsEditor) Delete(ctx context.Context, key val.Tuple) error {
	return wr.mut.Delete(ctx, key)
}

// Has returns true if |key| is present in the underlying map being edited, including any in-flight edits.
func (wr *ArtifactsEditor) Has(ctx context.Context, key val.Tuple) (bool, error) {
	return wr.mut.Has(ctx, key)
}

func (wr *ArtifactsEditor) Flush(ctx context.Context) (ArtifactMap, error) {
	s := message.NewMergeArtifactSerializer(wr.artKB.Desc, wr.artVB.Desc, wr.NodeStore().Pool())

	m, err := wr.mut.flushWithSerializer(ctx, s)
	if err != nil {
		return ArtifactMap{}, err
	}

	return ArtifactMap{
		tuples:     m,
		srcKeyDesc: wr.srcKeyDesc,
		keyDesc:    wr.mut.keyDesc,
		valDesc:    wr.mut.valDesc,
	}, nil
}

func (wr *ArtifactsEditor) NodeStore() tree.NodeStore {
	return wr.mut.NodeStore()
}

// ConflictArtifactIter iters all the conflicts in ArtifactMap.
type ConflictArtifactIter struct {
	itr artifactTypeIter
}

func (itr *ConflictArtifactIter) Next(ctx context.Context) (ConflictArtifact, error) {
	art, err := itr.itr.Next(ctx)
	if err != nil {
		return ConflictArtifact{}, err
	}

	var parsedMeta ConflictMetadata
	err = json.Unmarshal(art.Metadata, &parsedMeta)
	if err != nil {
		return ConflictArtifact{}, err
	}

	return ConflictArtifact{
		Key:          art.SourceKey,
		TheirRootIsh: art.SourceRootish,
		Metadata:     parsedMeta,
	}, nil
}

// ConflictArtifact is the decoded conflict from the artifacts table
type ConflictArtifact struct {
	Key          val.Tuple
	TheirRootIsh hash.Hash
	Metadata     ConflictMetadata
}

// ConflictMetadata is the json metadata associated with a conflict
type ConflictMetadata struct {
	// BaseRootIsh is the target hash of the working set holding the base value for the conflict.
	BaseRootIsh hash.Hash `json:"bc"`
	// MergeBases are set when BaseRootIsh is a virtual merge base built from several merge bases. The virtual merge
	// base is not referenced by any ref, so it can be rebuilt from these after garbage collection.
	MergeBases []hash.Hash `json:"mb,omitempty"`
	// RekeyedFrom is set when BaseRootIsh is a rekeyed merge base: the merge base, with MergeBases when it is a
	// virtual merge base, that was rekeyed to the primary key both sides of the merge changed a table to. The
	// conflict's value holds the address of BaseRootIsh, but a client that predates that address does not keep it
	// during garbage collection, so the rekeyed merge base can be rebuilt from this.
	RekeyedFrom hash.Hash `json:"rk,omitzero"`
}

// ConstraintViolationMeta is the json metadata for foreign key constraint violations
type ConstraintViolationMeta struct {
	// marshalled json information about the fk
	VInfo []byte `json:"v_info"`
	// value for the violating row
	Value []byte `json:"value"`
}

// artifactTypeIter iters all artifacts of a given |artType|.
type artifactTypeIter struct {
	itr     ArtifactIter
	artType ArtifactType
}

func (itr artifactTypeIter) Next(ctx context.Context) (art Artifact, err error) {
	for art.ArtType != itr.artType {
		art, err = itr.itr.Next(ctx)
		if err != nil {
			return Artifact{}, err
		}
	}

	return art, nil
}

// multiArtifactTypeItr iters all artifacts of its member types.
type multiArtifactTypeItr struct {
	itr     ArtifactIter
	members []bool
}

var _ ArtifactIter = multiArtifactTypeItr{}

// newMultiArtifactTypeItr creates an iter that iterates an artifact if its type exists in |types|.
func newMultiArtifactTypeItr(itr ArtifactIter, types []ArtifactType) multiArtifactTypeItr {
	members := make([]bool, 6)
	for _, t := range types {
		members[uint8(t)] = true
	}
	return multiArtifactTypeItr{itr, members}
}

func (itr multiArtifactTypeItr) Next(ctx context.Context) (art Artifact, err error) {
	for !itr.members[art.ArtType] {
		art, err = itr.itr.Next(ctx)
		if err != nil {
			return Artifact{}, err
		}
	}

	return art, nil
}

type ArtifactIter interface {
	Next(ctx context.Context) (Artifact, error)
}

// ArtifactIter iterates artifacts as a decoded artifact struct.
type artifactIterImpl struct {
	itr    MapIter
	pool   pool.BuffPool
	tb     *val.TupleBuilder
	artKD  *val.TupleDesc
	artVD  *val.TupleDesc
	numPks int
}

var _ ArtifactIter = artifactIterImpl{}

func (itr artifactIterImpl) Next(ctx context.Context) (Artifact, error) {
	artKey, v, err := itr.itr.Next(ctx)
	if err != nil {
		return Artifact{}, err
	}

	srcKey, err := itr.getSrcKeyFromArtKey(ctx, artKey)
	if err != nil {
		return Artifact{}, err
	}
	cmHash, _ := itr.artKD.GetCommitAddr(itr.numPks, artKey)
	artType, _ := itr.artKD.GetUint8(itr.numPks+1, artKey)
	metadata, _ := itr.artVD.GetJSON(0, v)

	return Artifact{
		ArtKey:        artKey,
		SourceKey:     srcKey,
		SourceRootish: cmHash,
		ArtType:       ArtifactType(artType),
		Metadata:      metadata,
	}, nil
}

func (itr artifactIterImpl) getSrcKeyFromArtKey(ctx context.Context, k val.Tuple) (val.Tuple, error) {
	for i := 0; i < itr.numPks; i++ {
		itr.tb.PutRaw(i, k.GetField(i))
	}
	return itr.tb.Build(ctx, itr.pool)
}

// Artifact is a struct representing an artifact in the artifacts table
type Artifact struct {
	// ArtKey is the key of the artifact itself
	ArtKey val.Tuple
	// SourceKey is the key of the source row that the artifact references
	SourceKey val.Tuple
	// Metadata is the encoded json metadata
	Metadata []byte
	// SourceRootish is the working set hash or commit hash of the right in the merge
	SourceRootish hash.Hash
	// ArtType is the type of the artifact
	ArtType ArtifactType
}

func mergeArtifactsDescriptorsFromSource(srcKd *val.TupleDesc, vs val.ValueStore) (kd, vd *val.TupleDesc) {
	// Artifact key is: source PK, commit hash, artifact type, then a fixed-size violation-info hash so multiple
	// violations of the same type for the same row can coexist.
	keyTypes := srcKd.Types

	// source branch commit hash
	keyTypes = append(keyTypes, val.Type{Enc: val.CommitAddrEnc, Nullable: false})

	// artifact type
	keyTypes = append(keyTypes, val.Type{Enc: val.Uint8Enc, Nullable: false})

	// violation-info hash: violationInfoHashSize bytes derived from violation info (for distinct keys per row)
	keyTypes = append(keyTypes, val.Type{Enc: val.ByteStringEnc, Nullable: false})

	// json blob data, then the address of the base of a conflict when nothing else keeps the base reachable. The
	// address is NULL otherwise, and artifacts written by older clients lack it.
	valTypes := []val.Type{{Enc: val.JSONEnc, Nullable: false}, {Enc: val.CommitAddrEnc, Nullable: true}}

	handlers := make([]val.TupleTypeHandler, len(keyTypes))
	copy(handlers, srcKd.Handlers)

	return val.NewTupleDescriptorWithArgs(val.TupleDescriptorArgs{Handlers: handlers, ValueStore: vs}, keyTypes...),
		val.NewTupleDescriptorWithArgs(val.TupleDescriptorArgs{ValueStore: vs}, valTypes...)
}

func ArtifactDebugFormat(ctx context.Context, m ArtifactMap) (string, error) {
	kd, vd := m.Descriptors()
	iter, err := m.tuples.IterAll(ctx)
	if err != nil {
		return "", err
	}
	c, err := m.Count()
	if err != nil {
		return "", err
	}

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("Artifact Map (count: %d) {\n", c))
	for {
		k, v, err := iter.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", err
		}

		sb.WriteString("\t")
		sb.WriteString(kd.Format(ctx, k))
		sb.WriteString(": ")
		sb.WriteString(vd.Format(ctx, v))
		sb.WriteString(",\n")
	}
	sb.WriteString("}")
	return sb.String(), nil
}
