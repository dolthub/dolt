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

package spool

import (
	"errors"
	"io"
	"os"
	"sync"

	"github.com/dolthub/dolt/go/libraries/utils/dynassert"
	"github.com/dolthub/dolt/go/store/util/tempfiles"
)

// A Dir owns local copies, called spools, of data which is slow to read at random from
// where it is kept. A spool can always be made again from its source, so the owner of the
// directory can evict them all to get the disk space back.
type Dir struct {
	dir *tempfiles.LockedDir

	mu     sync.Mutex
	spools map[*File]struct{}
}

// NewDir makes a Dir in a new [tempfiles.LockedDir] in |parent|.
func NewDir(parent string) (*Dir, error) {
	dir, err := tempfiles.NewLockedDir(parent)
	if err != nil {
		return nil, err
	}
	return &Dir{dir: dir, spools: make(map[*File]struct{})}, nil
}

// Create copies |r| into a new spool and returns it with its size. The caller holds a
// reference to the spool and must Release it.
func (d *Dir) Create(r io.Reader) (*File, int64, error) {
	f, err := d.dir.NewFile("nbs-spool-")
	if err != nil {
		return nil, 0, err
	}
	s := &File{dir: d, f: f, refs: 1}
	// Added before the copy, so that EvictAll reaches a spool which is still being written.
	d.mu.Lock()
	d.spools[s] = struct{}{}
	d.mu.Unlock()

	sz, err := io.Copy(f, r)
	if err != nil {
		return nil, 0, errors.Join(err, s.Evict(), s.Release())
	}
	return s, sz, nil
}

// EvictAll evicts every spool in the directory. New spools can still be made.
func (d *Dir) EvictAll() error {
	d.mu.Lock()
	spools := make([]*File, 0, len(d.spools))
	for s := range d.spools {
		spools = append(spools, s)
	}
	d.mu.Unlock()

	var errs []error
	for _, s := range spools {
		errs = append(errs, s.Evict())
	}
	return errors.Join(errs...)
}

// Close closes the underlying LockedDir. It does not evict any spools.
func (d *Dir) Close() error {
	return d.dir.Close()
}

func (d *Dir) remove(s *File) error {
	d.mu.Lock()
	delete(d.spools, s)
	d.mu.Unlock()
	return d.dir.RemoveFile(s.f)
}

// A File is a spool in a Dir. It is removed once it is evicted and has no references.
type File struct {
	dir *Dir
	f   *os.File

	mu      sync.Mutex
	refs    int
	evicted bool
}

// Acquire takes a reference, which keeps the spool readable until Release. It returns false
// if the spool has been evicted.
func (s *File) Acquire() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.evicted {
		return false
	}
	s.refs++
	return true
}

// Release gives up a reference.
func (s *File) Release() error {
	s.mu.Lock()
	s.refs--
	dynassert.Assert(s.refs >= 0, "invalid refs on spool.File")
	unused := s.evicted && s.refs == 0
	s.mu.Unlock()
	if unused {
		return s.dir.remove(s)
	}
	return nil
}

// Evict stops new references from being taken. Evicting twice is harmless.
func (s *File) Evict() error {
	s.mu.Lock()
	unused := !s.evicted && s.refs == 0
	s.evicted = true
	s.mu.Unlock()
	if unused {
		return s.dir.remove(s)
	}
	return nil
}

// ReadAt implements io.ReaderAt. The caller must hold a reference.
func (s *File) ReadAt(p []byte, off int64) (int, error) {
	return s.f.ReadAt(p, off)
}

// Name returns the path of the spool's file.
func (s *File) Name() string {
	return s.f.Name()
}
