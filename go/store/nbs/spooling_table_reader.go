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

package nbs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dolthub/dolt/go/libraries/utils/dynassert"
	"github.com/dolthub/dolt/go/store/blobstore"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/util/spool"
)

var errNoSpoolDir = errors.New("cannot spool table file: blobstore has no spool directory")

// shouldSpool reports whether |bs| needs its table files spooled to a local file.
func shouldSpool(bs blobstore.Blobstore) bool {
	s, ok := bs.(interface{ RangeReadsWholeBlob() bool })
	return ok && s.RangeReadsWholeBlob()
}

// spoolDir returns the directory for the spool files of |bs|, or nil if it does not have one.
func spoolDir(bs blobstore.Blobstore) *spool.Dir {
	if s, ok := bs.(interface{ SpoolDir() *spool.Dir }); ok {
		return s.SpoolDir()
	}
	return nil
}

// spoolingTableReaderAt serves random ReadAt over a blob that cannot do cheap ranged reads.
// The whole blob is spooled into a local file by the first read that needs its chunks, and
// every later read is served from that file, or from a new one if the owner of the spool
// directory has evicted it. The file is evicted when the chunk source closes. Clones share
// this struct, whose fields are immutable or safe for concurrent use.
type spoolingTableReaderAt struct {
	bs  blobstore.Blobstore
	key string
	sz  int64
	// pinned reads the blob, if the blobstore can read it after |key| is removed.
	pinned func(context.Context) (io.ReadCloser, error)
	// current is the last spool made, which may have been evicted, or nil if there is none yet.
	current atomic.Pointer[spool.File]
	// spooling is a semaphore held while a file is written, so a blob is spooled only once.
	spooling chan struct{}
	cnt      atomic.Int32 // clone() increments and Close() decrements it. The spool is evicted at zero.
}

// newSpoolingTableReaderAt returns a reader of the |sz| byte blob |key| in |bs|. Nothing is
// spooled until a read needs it.
func newSpoolingTableReaderAt(bs blobstore.Blobstore, key string, sz int64) *spoolingTableReaderAt {
	s := &spoolingTableReaderAt{bs: bs, key: key, sz: sz, spooling: make(chan struct{}, 1)}
	s.cnt.Store(1)
	return s
}

// newPinnedSpoolingTableReaderAt is newSpoolingTableReaderAt for a table file being opened. With
// nothing spooled yet, a read holding an older table set can reach this table after a conjoin
// has removed |key|. The chunks are still needed, so the reader pins the blob as it is now.
func newPinnedSpoolingTableReaderAt(bs blobstore.Blobstore, key string, sz int64) (*spoolingTableReaderAt, error) {
	s := newSpoolingTableReaderAt(bs, key, sz)
	if p, ok := bs.(interface {
		PinBlob(key string) (func(context.Context) (io.ReadCloser, error), error)
	}); ok {
		pinned, err := p.PinBlob(key)
		if err != nil {
			return nil, err
		}
		s.pinned = pinned
	}
	return s, nil
}

// openBlob streams the whole blob.
func (s *spoolingTableReaderAt) openBlob(ctx context.Context) (io.ReadCloser, error) {
	if s.pinned != nil {
		return s.pinned(ctx)
	}
	rc, _, _, err := s.bs.Get(ctx, s.key, blobstore.AllRange)
	return rc, err
}

// newPersistedSpoolingTableReaderAt returns a reader of the blob |key| in |bs|, whose
// contents are |data|. They are spooled right away, avoiding a read of the blob, and the blob
// is pinned in case that spool is evicted.
func newPersistedSpoolingTableReaderAt(bs blobstore.Blobstore, key string, data []byte) (*spoolingTableReaderAt, error) {
	s, err := newPinnedSpoolingTableReaderAt(bs, key, int64(len(data)))
	if err != nil {
		return nil, err
	}
	sp, err := s.createSpool(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	s.current.Store(sp)
	if err := sp.Release(); err != nil {
		return nil, err
	}
	return s, nil
}

// createSpool copies |r|, which must hold the whole blob, into a new spool. The caller must
// Release it.
func (s *spoolingTableReaderAt) createSpool(r io.Reader) (*spool.File, error) {
	dir := spoolDir(s.bs)
	if dir == nil {
		return nil, errNoSpoolDir
	}
	sp, sz, err := dir.Create(r)
	if err != nil {
		return nil, err
	}
	if sz != s.sz {
		err = fmt.Errorf("spooling %s: expected %d bytes, got %d", s.key, s.sz, sz)
		return nil, errors.Join(err, sp.Evict(), sp.Release())
	}
	return sp, nil
}

// acquireCurrent returns the current spool, or nil if there is none or it was evicted. The
// caller must Release it.
func (s *spoolingTableReaderAt) acquireCurrent() *spool.File {
	if sp := s.current.Load(); sp != nil && sp.Acquire() {
		return sp
	}
	return nil
}

// acquireSpool returns the current spool, making it from the blob if needed. The caller must
// Release it.
func (s *spoolingTableReaderAt) acquireSpool(ctx context.Context) (*spool.File, error) {
	if sp := s.acquireCurrent(); sp != nil {
		return sp, nil
	}

	select {
	case s.spooling <- struct{}{}:
		defer func() { <-s.spooling }()
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	if sp := s.acquireCurrent(); sp != nil {
		return sp, nil
	}

	rc, err := s.openBlob(ctx)
	if err != nil {
		return nil, err
	}
	sp, err := s.createSpool(rc)
	// Closing is what reports that a git process streaming the blob failed.
	if closeErr := rc.Close(); closeErr != nil {
		err = errors.Join(err, closeErr)
		if sp != nil {
			err = errors.Join(err, sp.Evict(), sp.Release())
		}
	}
	if err != nil {
		return nil, err
	}
	s.current.Store(sp)
	if s.cnt.Load() == 0 {
		// Close may have run before this spool was current, and so not have evicted it.
		if err := sp.Evict(); err != nil {
			return nil, errors.Join(err, sp.Release())
		}
	}
	return sp, nil
}

func (s *spoolingTableReaderAt) ReadAtWithStats(ctx context.Context, p []byte, off int64, stats *Stats) (n int, err error) {
	t1 := time.Now()
	defer func() {
		stats.FileBytesPerRead.Sample(uint64(len(p)))
		stats.FileReadLatency.SampleTimeSince(t1)
	}()
	sp, err := s.acquireSpool(ctx)
	if err != nil {
		return 0, err
	}
	defer func() {
		// Joined only on failure, because callers compare |err| to io.EOF.
		if releaseErr := sp.Release(); releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
	}()
	return sp.ReadAt(p, off)
}

// Reader returns an independent reader over the whole blob. A sequential read does not need
// a spool, so with none it streams the blob. Otherwise it reads the spool and holds its own
// reference, so the reader stays valid until the caller closes it, even after the owning
// chunk source is closed or the spool is evicted. [os.File.ReadAt] does not move the file
// offset, so the reader is safe alongside concurrent ReadAt calls.
func (s *spoolingTableReaderAt) Reader(ctx context.Context) (io.ReadCloser, error) {
	sp := s.acquireCurrent()
	if sp == nil {
		return s.openBlob(ctx)
	}
	return &spoolReader{Reader: io.NewSectionReader(sp, 0, s.sz), sp: sp}, nil
}

// spoolReader streams a spool while holding a reference to it, so the file is not removed
// until the reader is closed.
type spoolReader struct {
	io.Reader
	sp        *spool.File
	closeOnce sync.Once
}

func (r *spoolReader) Close() error {
	var err error
	r.closeOnce.Do(func() {
		err = r.sp.Release()
	})
	return err
}

// ref increments the reference count and returns a handle that shares the spooled file.
func (s *spoolingTableReaderAt) ref() *spoolingTableReaderAt {
	dynassert.Assert(s.cnt.Add(1) > 1, "attempt to reference a closed spoolingTableReaderAt")
	return s
}

func (s *spoolingTableReaderAt) clone() (tableReaderAt, error) {
	return s.ref(), nil
}

func (s *spoolingTableReaderAt) Close() error {
	cnt := s.cnt.Add(-1)
	dynassert.Assert(cnt >= 0, "invalid cnt on spoolingTableReaderAt")
	if cnt != 0 {
		return nil
	}
	if sp := s.current.Load(); sp != nil {
		return sp.Evict()
	}
	return nil
}

// readBlobRangeInto fills |p| from the range |br| of the blob |key|.
func readBlobRangeInto(ctx context.Context, bs blobstore.Blobstore, key string, br blobstore.BlobRange, p []byte) error {
	rc, _, _, err := bs.Get(ctx, key, br)
	if err != nil {
		return err
	}
	_, err = io.ReadFull(rc, p)
	return errors.Join(err, rc.Close())
}

// newSpooledBSArchiveChunkSource opens an archive by reading its footer and index, and
// spools it when its chunks are first read.
func newSpooledBSArchiveChunkSource(ctx context.Context, bs blobstore.Blobstore, name hash.Hash, chunkCount uint32, q MemoryQuotaProvider, opts openOpts, stats *Stats) (chunkSource, error) {
	key := name.String() + ArchiveFileSuffix
	aRdr, err := openBSArchive(ctx, bs, key, name, chunkCount, q, opts, stats, func(sz uint64) (tableReaderAt, error) {
		return newPinnedSpoolingTableReaderAt(bs, key, int64(sz))
	})
	if err != nil {
		return nil, err
	}
	return &archiveChunkSource{aRdr: aRdr, refs: noopRefCounter{}, blockSize: fileBlockSize}, nil
}
