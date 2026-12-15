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
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dolthub/dolt/go/libraries/utils/dynassert"
	"github.com/dolthub/dolt/go/store/blobstore"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/util/tempfiles"
)

var errNoSpoolDir = errors.New("cannot spool table file: blobstore has no spool directory")

// shouldSpool reports whether |bs| needs its table files spooled to a local file.
func shouldSpool(bs blobstore.Blobstore) bool {
	s, ok := bs.(interface{ RangeReadsWholeBlob() bool })
	return ok && s.RangeReadsWholeBlob()
}

// spoolDir returns the directory for the spool files of |bs|, or nil if it does not have one.
func spoolDir(bs blobstore.Blobstore) *tempfiles.LockedDir {
	if s, ok := bs.(interface{ SpoolDir() *tempfiles.LockedDir }); ok {
		return s.SpoolDir()
	}
	return nil
}

// spoolFile holds an open local spool file and reference-counts active users
// (the owning spoolingTableReaderAt plus any in-flight reads or sequential
// readers) so the file is closed and removed only when the last user finishes.
type spoolFile struct {
	f   *os.File
	dir *tempfiles.LockedDir
	// refs starts at 1 for the owning spoolingTableReaderAt and is incremented
	// for each active read or sequential reader.
	refs atomic.Int32
}

func (sf *spoolFile) decRef() error {
	cnt := sf.refs.Add(-1)
	dynassert.Assert(cnt >= 0, "invalid refs on spoolFile")
	if cnt != 0 {
		return nil
	}
	return sf.dir.RemoveFile(sf.f)
}

// spoolingTableReaderAt serves random ReadAt over a blob that cannot do cheap ranged reads.
// The whole blob is spooled into a local file by the first read that needs its chunks, and
// every later read is served from that file. The file's lifetime is bound to the open chunk
// source, and may also be released early with releaseSpool (subsequent reads lazily re-spool).
// Clones share this struct, whose fields are immutable or safe for concurrent use.
type spoolingTableReaderAt struct {
	bs  blobstore.Blobstore
	key string
	sz  int64
	// pinned reads the blob, if the blobstore can read it after |key| is removed.
	pinned func(context.Context) (io.ReadCloser, error)
	// fileMu guards f, closed, and releaseGen. It is never held across I/O.
	fileMu sync.Mutex
	// f is the current spool file, or nil if none is open.
	f *spoolFile
	// closed is set when cnt reaches zero so concurrent spools are discarded.
	closed bool
	// releaseGen increments on each releaseSpool so an in-flight spool does not
	// re-attach itself after a concurrent releaseSpool has already returned.
	releaseGen uint64
	// spooling is a semaphore held while a file is written, so a blob is spooled only once.
	spooling chan struct{}
	// cnt is incremented by clone() and decremented by Close(). The spool file is removed at zero.
	cnt atomic.Int32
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
// contents are |data|. They are spooled right away, avoiding a read of the blob, and
// pinned so the blob can be re-spooled if its local spool is released later.
func newPersistedSpoolingTableReaderAt(bs blobstore.Blobstore, key string, data []byte) (*spoolingTableReaderAt, error) {
	s, err := newPinnedSpoolingTableReaderAt(bs, key, int64(len(data)))
	if err != nil {
		return nil, err
	}
	dir := spoolDir(bs)
	f, sz, err := createSpoolFile(dir, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	s.sz = sz
	sf := &spoolFile{f: f, dir: dir}
	sf.refs.Store(1)
	s.f = sf
	return s, nil
}

// createSpoolFile copies |r| into a file in |dir|. Spools never go to the temp directory, so
// |dir| is required.
func createSpoolFile(dir *tempfiles.LockedDir, r io.Reader) (*os.File, int64, error) {
	if dir == nil {
		return nil, 0, errNoSpoolDir
	}
	f, err := dir.NewFile("nbs-spool-")
	if err != nil {
		return nil, 0, err
	}
	sz, err := io.Copy(f, r)
	if err != nil {
		return nil, 0, errors.Join(err, dir.RemoveFile(f))
	}
	return f, sz, nil
}

// spooledFile returns the currently open spool file, or nil if none is open.
func (s *spoolingTableReaderAt) spooledFile() *os.File {
	s.fileMu.Lock()
	defer s.fileMu.Unlock()
	if s.f == nil {
		return nil
	}
	return s.f.f
}

// acquireSpool returns a referenced spoolFile, creating it from the blob if needed.
// The caller must call decRef on the returned spoolFile when done reading.
func (s *spoolingTableReaderAt) acquireSpool(ctx context.Context) (*spoolFile, error) {
	s.fileMu.Lock()
	if s.f != nil {
		sf := s.f
		sf.refs.Add(1)
		s.fileMu.Unlock()
		return sf, nil
	}
	if s.closed {
		s.fileMu.Unlock()
		return nil, tempfiles.ErrLockedDirClosed
	}
	s.fileMu.Unlock()

	select {
	case s.spooling <- struct{}{}:
		defer func() { <-s.spooling }()
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}

	s.fileMu.Lock()
	if s.f != nil {
		sf := s.f
		sf.refs.Add(1)
		s.fileMu.Unlock()
		return sf, nil
	}
	if s.closed {
		s.fileMu.Unlock()
		return nil, tempfiles.ErrLockedDirClosed
	}
	gen := s.releaseGen
	s.fileMu.Unlock()

	dir := spoolDir(s.bs)
	rc, err := s.openBlob(ctx)
	if err != nil {
		return nil, err
	}
	f, sz, err := createSpoolFile(dir, rc)
	// Closing is what reports that a git process streaming the blob failed.
	err = errors.Join(err, rc.Close())
	if err == nil && sz != s.sz {
		err = fmt.Errorf("spooling %s: expected %d bytes, got %d", s.key, s.sz, sz)
	}
	if err != nil {
		if f != nil {
			err = errors.Join(err, dir.RemoveFile(f))
		}
		return nil, err
	}

	sf := &spoolFile{f: f, dir: dir}

	s.fileMu.Lock()
	if s.closed {
		s.fileMu.Unlock()
		_ = dir.RemoveFile(f)
		return nil, tempfiles.ErrLockedDirClosed
	}
	if s.releaseGen != gen {
		// releaseSpool ran while we were streaming; hand the caller an unattached
		// spoolFile so this read finishes and removes the temp file right away.
		sf.refs.Store(1)
		s.fileMu.Unlock()
		return sf, nil
	}
	// One ref for s.f and one ref for the caller.
	sf.refs.Store(2)
	s.f = sf
	s.fileMu.Unlock()
	return sf, nil
}

// spool returns the spool file, making it from the blob if there is none.
// Used by single-threaded unit tests where no concurrent releaseSpool runs.
func (s *spoolingTableReaderAt) spool(ctx context.Context) (*os.File, error) {
	sf, err := s.acquireSpool(ctx)
	if err != nil {
		return nil, err
	}
	f := sf.f
	if err := sf.decRef(); err != nil {
		return nil, err
	}
	return f, nil
}

// releaseSpool detaches and releases the current spool file, if any. Active reads
// finish safely and remove the file when they complete; future reads re-spool on demand.
func (s *spoolingTableReaderAt) releaseSpool() error {
	s.fileMu.Lock()
	s.releaseGen++
	sf := s.f
	s.f = nil
	s.fileMu.Unlock()
	if sf == nil {
		return nil
	}
	return sf.decRef()
}

func (s *spoolingTableReaderAt) ReadAtWithStats(ctx context.Context, p []byte, off int64, stats *Stats) (n int, err error) {
	t1 := time.Now()
	defer func() {
		stats.FileBytesPerRead.Sample(uint64(len(p)))
		stats.FileReadLatency.SampleTimeSince(t1)
	}()
	sf, err := s.acquireSpool(ctx)
	if err != nil {
		return 0, err
	}
	defer func() {
		if decErr := sf.decRef(); decErr != nil {
			err = errors.Join(err, decErr)
		}
	}()
	return sf.f.ReadAt(p, off)
}

// Reader returns an independent reader over the whole blob. A sequential read does not need
// a spool, so with none it streams the blob. Otherwise it reads the spool and holds its own
// reference, so the reader stays valid until the caller closes it, even after the owning
// chunk source is closed or its spool is released. [os.File.ReadAt] does not move the file
// offset, so the reader is safe alongside concurrent ReadAt calls.
func (s *spoolingTableReaderAt) Reader(ctx context.Context) (io.ReadCloser, error) {
	s.fileMu.Lock()
	sf := s.f
	if sf != nil {
		sf.refs.Add(1)
	}
	s.fileMu.Unlock()
	if sf == nil {
		return s.openBlob(ctx)
	}
	return &spoolFileReader{Reader: io.NewSectionReader(sf.f, 0, s.sz), sf: sf}, nil
}

// spoolFileReader streams a spooled file while holding a reference to it, so the temp
// file is not removed until the reader is closed.
type spoolFileReader struct {
	io.Reader
	sf        *spoolFile
	closeOnce sync.Once
}

func (r *spoolFileReader) Close() error {
	var err error
	r.closeOnce.Do(func() {
		err = r.sf.decRef()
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
	s.fileMu.Lock()
	s.closed = true
	sf := s.f
	s.f = nil
	s.fileMu.Unlock()
	if sf != nil {
		return sf.decRef()
	}
	return nil
}

// spoolingReaderFromChunkSource returns the underlying spoolingTableReaderAt for |cs|,
// or nil if |cs| does not use one.
func spoolingReaderFromChunkSource(cs chunkSource) *spoolingTableReaderAt {
	var rdr tableReaderAt
	switch src := cs.(type) {
	case *chunkSourceAdapter:
		rdr = src.r
	case *archiveChunkSource:
		rdr = src.aRdr.reader
	default:
		return nil
	}
	s, _ := rdr.(*spoolingTableReaderAt)
	return s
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
