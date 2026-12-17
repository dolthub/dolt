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

package nbs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime/trace"
	"sort"

	"golang.org/x/sync/errgroup"

	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
)

// journalChunkSource is a chunkSource that reads chunks
// from a ChunkJournal. Unlike other NBS chunkSources,
// it is not immutable and its set of chunks grows as
// more commits are made to the ChunkJournal.
type journalChunkSource struct {
	journal *journalWriter
}

var _ chunkSource = journalChunkSource{}

func (s journalChunkSource) has(h hash.Hash, keeper keeperF) (bool, gcBehavior, error) {
	res := s.journal.hasAddr(h)
	if res && keeper != nil && keeper(h) {
		return false, gcBehavior_Block, nil
	}
	return res, gcBehavior_Continue, nil
}

func (s journalChunkSource) hasMany(addrs []hasRecord, keeper keeperF) (bool, gcBehavior, error) {
	missing := false
	for i := range addrs {
		h := *addrs[i].a
		ok := s.journal.hasAddr(h)
		if ok {
			if keeper != nil && keeper(h) {
				return true, gcBehavior_Block, nil
			}
			addrs[i].has = true
		} else {
			missing = true
		}
	}
	return missing, gcBehavior_Continue, nil
}

func (s journalChunkSource) getCompressed(ctx context.Context, h hash.Hash, _ *Stats) (CompressedChunk, error) {
	defer trace.StartRegion(ctx, "journalChunkSource.getCompressed").End()
	return s.journal.getCompressedChunk(h)
}

func (s journalChunkSource) get(ctx context.Context, h hash.Hash, keeper keeperF, _ *Stats) ([]byte, gcBehavior, error) {
	defer trace.StartRegion(ctx, "journalChunkSource.get").End()

	cc, pooledBuf, err := s.journal.getCompressedChunkPooled(h)
	if pooledBuf != nil {
		defer putCompressedReadBuf(pooledBuf)
	}
	if err != nil {
		return nil, gcBehavior_Continue, err
	} else if cc.IsEmpty() {
		return nil, gcBehavior_Continue, nil
	}

	if keeper != nil && keeper(h) {
		return nil, gcBehavior_Block, nil
	}

	ch, err := cc.ToChunk()
	if err != nil {
		return nil, gcBehavior_Continue, err
	}
	return ch.Data(), gcBehavior_Continue, nil
}

type journalRecord struct {
	// r is the journal range for this chunk
	r Range
	// idx is the array offset into the shared |reqs|
	idx int
}

func (s journalChunkSource) getMany(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, *chunks.Chunk), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	return s.getManyCompressed(ctx, eg, reqs, func(ctx context.Context, cc ToChunker) {
		ch, err := cc.ToChunk()
		if err != nil {
			eg.Go(func() error {
				return err
			})
			return
		}
		chWHash := chunks.NewChunkWithHash(cc.Hash(), ch.Data())
		found(ctx, &chWHash)
	}, keeper, stats)
}

// getManyCompressed implements chunkReader. Under the journal read lock we
// resolve read ranges and copy out any chunks still in the writer's unflushed
// buffer. Chunks already flushed to the journal file are immutable while the
// writer is open, so they are read asynchronously without the lock, keeping
// journal writes from waiting on reads or |found| callbacks. A |readers| pin
// per read keeps the file open until its callback returns.
func (s journalChunkSource) getManyCompressed(ctx context.Context, eg *errgroup.Group, reqs []getRecord, found func(context.Context, ToChunker), keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
	defer trace.StartRegion(ctx, "journalChunkSource.getManyCompressed").End()

	var remaining bool
	var fileReqs []journalRecord
	var buffered []CompressedChunk
	f, gcb, err := func() (*os.File, gcBehavior, error) {
		s.journal.lock.RLock()
		defer s.journal.lock.RUnlock()
		if s.journal.journal == nil {
			return nil, gcBehavior_Continue, errJournalWriterClosed
		}
		var bufReqs []journalRecord
		for i, r := range reqs {
			if r.found {
				continue
			}
			h := *r.a
			rang, ok := s.journal.ranges.get(h)
			if !ok {
				remaining = true
				continue
			}
			if keeper != nil && keeper(h) {
				return nil, gcBehavior_Block, nil
			}
			rec := journalRecord{r: rang, idx: i}
			if int64(rang.Offset)+int64(rang.Length) <= s.journal.off {
				fileReqs = append(fileReqs, rec)
			} else {
				bufReqs = append(bufReqs, rec)
			}
		}
		// The caller retries with |reqs| after gcBehavior_Block, so no record
		// is marked found until every match has passed |keeper|.
		for _, rec := range fileReqs {
			reqs[rec.idx].found = true
		}
		for _, rec := range bufReqs {
			reqs[rec.idx].found = true
		}
		for _, rec := range bufReqs {
			cc, err := s.journal.getCompressedChunkAtRange(rec.r, *reqs[rec.idx].a)
			if err != nil {
				return nil, gcBehavior_Continue, err
			} else if cc.IsEmpty() {
				return nil, gcBehavior_Continue, errors.New("chunk in journal index was empty.")
			}
			buffered = append(buffered, cc)
		}
		s.journal.readers.Add(len(fileReqs))
		return s.journal.journal.f, gcBehavior_Continue, nil
	}()
	if err != nil {
		return remaining, gcBehavior_Continue, err
	} else if gcb == gcBehavior_Block {
		return true, gcBehavior_Block, nil
	}

	for _, cc := range buffered {
		eg.Go(func() error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			found(ctx, cc)
			return nil
		})
	}

	// sort chunks by journal locality
	sort.Slice(fileReqs, func(i, j int) bool {
		return fileReqs[i].r.Offset < fileReqs[j].r.Offset
	})
	for _, rec := range fileReqs {
		eg.Go(func() error {
			defer s.journal.readers.Done()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			cc, err := readCompressedChunkAt(f, rec.r, *reqs[rec.idx].a)
			if err != nil {
				return err
			} else if cc.IsEmpty() {
				return errors.New("chunk in journal index was empty.")
			}
			found(ctx, cc)
			return nil
		})
	}
	return remaining, gcBehavior_Continue, nil
}

func (s journalChunkSource) count() uint32 {
	return s.journal.recordCount()
}

func (s journalChunkSource) uncompressedLen() (uint64, error) {
	return s.journal.uncompressedSize(), nil
}

func (s journalChunkSource) hash() hash.Hash {
	return journalAddr
}

func (s journalChunkSource) suffix() string {
	return ""
}

// reader implements chunkSource.
func (s journalChunkSource) reader(ctx context.Context, behavior dherrors.FatalBehavior) (io.ReadCloser, uint64, error) {
	rdr, sz, err := s.journal.snapshot(ctx, behavior)
	return rdr, uint64(sz), err
}

func (s journalChunkSource) getRecordRanges(ctx context.Context, behavior dherrors.FatalBehavior, requests []getRecord, keeper keeperF) (map[hash.Hash]Range, gcBehavior, error) {
	ranges := make(map[hash.Hash]Range, len(requests))
	matched := make([]int, 0, len(requests))
	for i, req := range requests {
		if req.found {
			continue
		}
		h := *req.a
		rng, ok, err := s.journal.getRange(ctx, behavior, h)
		if err != nil {
			return nil, gcBehavior_Continue, err
		} else if !ok {
			continue
		}
		if keeper != nil && keeper(h) {
			return nil, gcBehavior_Block, nil
		}
		matched = append(matched, i)
		ranges[h] = rng
	}
	// The caller retries with |requests| after gcBehavior_Block, so no record
	// is marked found until every match has passed |keeper|.
	for _, i := range matched {
		requests[i].found = true
	}
	return ranges, gcBehavior_Continue, nil
}

// size implements chunkSource.
// size returns the total size of the chunkSource: chunks, index, and footer
func (s journalChunkSource) currentSize() uint64 {
	return uint64(s.journal.currentSize())
}

// index implements chunkSource.
func (s journalChunkSource) index() (tableIndex, error) {
	return nil, fmt.Errorf("journalChunkSource cannot be conjoined")
}

func (s journalChunkSource) clone() (chunkSource, error) {
	return s, nil
}

func (s journalChunkSource) close() error {
	// |s.journal| closed via ChunkJournal
	return nil
}

func (s journalChunkSource) iterateAllChunks(ctx context.Context, cb func(chunks.Chunk), _ *Stats) error {
	// TODO - a less time consuming lock is possible here. Using s.journal.snapshot and processJournalRecords()
	// would allow for no locking. Need to filter out the journal records which are actually chunks, then convert
	// those to chunks and pass them to cb. When we support online FSCK this will allow the server to keep running uninterrupted.
	s.journal.lock.RLock()
	defer s.journal.lock.RUnlock()

	for h, r := range s.journal.ranges.novel {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		cchk, err := s.journal.getCompressedChunkAtRange(r, h)
		if err != nil {
			return err
		}

		chunk, err := cchk.ToChunk()
		if err != nil {
			return err
		}
		cb(chunk)
	}

	for a16, r := range s.journal.ranges.cached {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		// We only have 16 bytes of the hash. The value returned here will have 4 0x00 bytes at the end.
		var h hash.Hash
		copy(h[:], a16[:])

		cchk, err := s.journal.getCompressedChunkAtRange(r, h)
		if err != nil {
			return err
		}

		chunk, err := cchk.ToChunk()
		if err != nil {
			return err
		}
		cb(chunk)
	}

	return nil
}

func (s journalChunkSource) tolerantIterateAllChunks(ctx context.Context, cb func(chunks.Chunk), errCb func(error), _ *Stats) {
	s.journal.lock.RLock()
	defer s.journal.lock.RUnlock()

	for h, r := range s.journal.ranges.novel {
		if ctx.Err() != nil {
			return
		}
		cchk, err := s.journal.getCompressedChunkAtRange(r, h)
		if err != nil {
			errCb(fmt.Errorf("chunk %s: %w", h.String(), err))
			continue
		}
		chunk, err := cchk.ToChunk()
		if err != nil {
			errCb(fmt.Errorf("chunk %s: decompress error: %w", h.String(), err))
			continue
		}
		cb(chunk)
	}

	for a16, r := range s.journal.ranges.cached {
		if ctx.Err() != nil {
			return
		}
		var h hash.Hash
		copy(h[:], a16[:])
		cchk, err := s.journal.getCompressedChunkAtRange(r, h)
		if err != nil {
			errCb(fmt.Errorf("chunk %s: %w", h.String(), err))
			continue
		}
		chunk, err := cchk.ToChunk()
		if err != nil {
			errCb(fmt.Errorf("chunk %s: decompress error: %w", h.String(), err))
			continue
		}
		cb(chunk)
	}
}

func equalSpecs(left, right []tableSpec) bool {
	if len(left) != len(right) {
		return false
	}
	l := make(map[hash.Hash]struct{}, len(left))
	for _, s := range left {
		l[s.name] = struct{}{}
	}
	for _, s := range right {
		if _, ok := l[s.name]; !ok {
			return false
		}
	}
	return true
}
