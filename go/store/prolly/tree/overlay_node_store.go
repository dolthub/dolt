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
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"runtime"
	"sync"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/gen/fb/serial"
	"github.com/dolthub/dolt/go/libraries/doltcore/memlimit"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/util/tempfiles"
	"github.com/dolthub/dolt/go/store/val"
)

// OverlayNodeStore is a read-through [NodeStore] that isolates writes from
// |base| so temporary trees never write unrooted chunks to the database store.
//
// Writes stay in memory up to |maxMemBytes| (scaled from GOMEMLIMIT via
// [memlimit.MemtableSize]) and spill to a temporary file indexed by
// |spillIndex|. Callers should call [OverlayNodeStore.Close] when finished,
// with [runtime.AddCleanup] as a safety net to remove the spill file.
//
// Holding |base| as a named field keeps optional interfaces such as
// [val.PriorBytesWriter] from bypassing the overlay.
type OverlayNodeStore struct {
	base        NodeStore
	maxMemBytes int64

	mu         sync.RWMutex
	memNodes   map[hash.Hash]*Node
	memBytes   int64
	spill      *os.File
	spillPos   int64
	spillIndex map[hash.Hash]spillRecord
	cleanup    runtime.Cleanup
}

var (
	_ NodeStore = (*OverlayNodeStore)(nil)
	_ io.Closer = (*OverlayNodeStore)(nil)
)

// overlayMemDivisor keeps per-query overlays small relative to [memlimit.MemtableSize] under concurrency.
const overlayMemDivisor = 16

// NewOverlayNodeStore returns an [OverlayNodeStore] over |base| with a memory
// budget scaled from [memlimit.MemtableSize].
func NewOverlayNodeStore(base NodeStore) *OverlayNodeStore {
	return newOverlayNodeStore(base, int64(memlimit.MemtableSize()/overlayMemDivisor))
}

func newOverlayNodeStore(base NodeStore, maxMemBytes int64) *OverlayNodeStore {
	return &OverlayNodeStore{
		base:        base,
		maxMemBytes: maxMemBytes,
		memNodes:    make(map[hash.Hash]*Node),
	}
}

// Close closes and removes any spill file created by the overlay.
func (o *OverlayNodeStore) Close() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.spill == nil {
		return nil
	}
	o.cleanup.Stop()
	f := o.spill
	o.spill, o.spillIndex = nil, nil
	return errors.Join(f.Close(), os.Remove(f.Name()))
}

func (o *OverlayNodeStore) Read(ctx context.Context, ref hash.Hash) (*Node, error) {
	if nd, ok, err := o.readLocal(ref); err != nil || ok {
		return nd, err
	}
	return o.base.Read(ctx, ref)
}

func (o *OverlayNodeStore) ReadMany(ctx context.Context, refs hash.HashSlice) ([]*Node, error) {
	res := make([]*Node, len(refs))
	var misses hash.HashSlice
	var missIdx []int
	for i, ref := range refs {
		nd, ok, err := o.readLocal(ref)
		if err != nil {
			return nil, err
		}
		if ok {
			res[i] = nd
		} else {
			misses = append(misses, ref)
			missIdx = append(missIdx, i)
		}
	}
	if len(misses) == 0 {
		return res, nil
	}
	fetched, err := o.base.ReadMany(ctx, misses)
	if err != nil {
		return nil, err
	}
	for i, nd := range fetched {
		res[missIdx[i]] = nd
	}
	return res, nil
}

func (o *OverlayNodeStore) Write(_ context.Context, nd *Node) (hash.Hash, error) {
	raw := nd.bytes()
	c := chunks.NewChunk(raw)
	assertTrue(c.Size() > 0, "cannot write empty chunk to ChunkStore")
	h := c.Hash()
	nd.nodeHash.Store(h)

	o.mu.Lock()
	defer o.mu.Unlock()
	_, inMem := o.memNodes[h]
	_, inSpill := o.spillIndex[h]
	if inMem || inSpill {
		return h, nil
	}
	if o.memBytes+int64(len(raw)) <= o.maxMemBytes {
		o.memNodes[h] = nd
		o.memBytes += int64(len(raw))
		return h, nil
	}
	if o.spill == nil {
		f, err := tempfiles.MovableTempFileProvider.NewFile("", "dolt-overlay-nodes-*")
		if err != nil {
			return hash.Hash{}, err
		}
		o.spill = f
		o.spillIndex = make(map[hash.Hash]spillRecord)
		o.cleanup = runtime.AddCleanup(o, cleanupSpillFile, f)
	}
	n, err := o.spill.WriteAt(raw, o.spillPos)
	if err != nil {
		return hash.Hash{}, err
	}
	o.spillIndex[h] = spillRecord{offset: o.spillPos, size: int32(n)}
	o.spillPos += int64(n)
	return h, nil
}

func (o *OverlayNodeStore) ChunkFileID(ctx context.Context, ref hash.Hash) (string, error) {
	if nd, ok, err := o.readLocal(ref); err != nil {
		return "", err
	} else if ok {
		return serial.GetFileID(nd.bytes()), nil
	}
	return o.base.ChunkFileID(ctx, ref)
}

func (o *OverlayNodeStore) Pool() pool.BuffPool            { return o.base.Pool() }
func (o *OverlayNodeStore) Format() *types.NomsBinFormat   { return o.base.Format() }
func (o *OverlayNodeStore) PutBlobBuilder(bb *BlobBuilder) { o.base.PutBlobBuilder(bb) }

func (o *OverlayNodeStore) BlobBuilder() *BlobBuilder {
	bb := o.base.BlobBuilder()
	bb.SetNodeStore(o)
	return bb
}

// PurgeCaches is a no-op because OverlayNodeStore has no read cache; memNodes holds live writes.
func (o *OverlayNodeStore) PurgeCaches() {}

func (o *OverlayNodeStore) ReadBytes(ctx context.Context, h hash.Hash) ([]byte, error) {
	return readBytes(ctx, o, h)
}

func (o *OverlayNodeStore) WriteBytes(ctx context.Context, b []byte) (hash.Hash, error) {
	_, h, err := SerializeBytesToAddr(ctx, o, bytes.NewReader(b), len(b))
	return h, err
}

func (o *OverlayNodeStore) CompareAdaptive(ctx context.Context, l, r val.AdaptiveValue, enc val.Encoding) (int, error) {
	return compareAdaptive(ctx, o, l, r, enc)
}

func (o *OverlayNodeStore) CompareAdaptiveCollatedStrings(ctx context.Context, l, r val.AdaptiveValue, collation sql.CollationID) (int, error) {
	return compareAdaptiveCollatedStrings(ctx, o, l, r, collation)
}

func (o *OverlayNodeStore) readLocal(ref hash.Hash) (*Node, bool, error) {
	o.mu.RLock()
	if nd, ok := o.memNodes[ref]; ok {
		o.mu.RUnlock()
		return nd, true, nil
	}
	rec, spilled := o.spillIndex[ref]
	f := o.spill
	o.mu.RUnlock()
	if !spilled {
		return nil, false, nil
	}
	buf := make([]byte, rec.size)
	if _, err := f.ReadAt(buf, rec.offset); err != nil {
		return nil, false, err
	}
	c := chunks.NewChunkWithHash(ref, buf)
	nd, _, err := NodeFromChunk(&c)
	return nd, err == nil, err
}

// spillRecord locates a spilled chunk in the temporary file by byte offset and size.
type spillRecord struct {
	offset int64
	size   int32
}

func cleanupSpillFile(f *os.File) {
	_ = f.Close()
	_ = os.Remove(f.Name())
}
