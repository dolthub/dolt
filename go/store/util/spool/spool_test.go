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
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

func newTestDir(t *testing.T) (*Dir, string) {
	t.Helper()
	parent := t.TempDir()
	d, err := NewDir(parent)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.Close()) })
	return d, parent
}

func requireSpoolFiles(t *testing.T, d *Dir, parent string, n int) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(parent, "*", "nbs-spool-*"))
	require.NoError(t, err)
	require.Len(t, files, n)
	require.Len(t, d.spools, n)
}

func TestDir_EvictAllWaitsForReferences(t *testing.T) {
	d, parent := newTestDir(t)
	held, sz, err := d.Create(strings.NewReader("held"))
	require.NoError(t, err)
	require.Equal(t, int64(4), sz)
	idle, _, err := d.Create(strings.NewReader("idle"))
	require.NoError(t, err)
	require.NoError(t, idle.Release())
	requireSpoolFiles(t, d, parent, 2)

	require.NoError(t, d.EvictAll())
	requireSpoolFiles(t, d, parent, 1)
	require.False(t, idle.Acquire())
	require.False(t, held.Acquire())

	got, err := io.ReadAll(io.NewSectionReader(held, 0, sz))
	require.NoError(t, err)
	require.Equal(t, "held", string(got))

	require.NoError(t, held.Evict())
	requireSpoolFiles(t, d, parent, 1)
	require.NoError(t, held.Release())
	requireSpoolFiles(t, d, parent, 0)
	require.NoError(t, held.Evict())
}

func TestDir_EvictAllDuringCreate(t *testing.T) {
	d, parent := newTestDir(t)
	pr, pw := io.Pipe()
	var sp *File
	var eg errgroup.Group
	eg.Go(func() (err error) {
		sp, _, err = d.Create(pr)
		return err
	})
	_, err := pw.Write([]byte("partial"))
	require.NoError(t, err)
	require.NoError(t, d.EvictAll())
	require.NoError(t, pw.Close())
	require.NoError(t, eg.Wait())

	require.False(t, sp.Acquire(), "a spool evicted while it was written must not be reused")
	p := make([]byte, 7)
	_, err = sp.ReadAt(p, 0)
	require.NoError(t, err)
	require.Equal(t, "partial", string(p))
	require.NoError(t, sp.Release())
	requireSpoolFiles(t, d, parent, 0)
}

func TestDir_CreateFailureLeavesNoSpool(t *testing.T) {
	d, parent := newTestDir(t)
	errRead := errors.New("read failed")
	_, _, err := d.Create(iotest.ErrReader(errRead))
	require.ErrorIs(t, err, errRead)
	requireSpoolFiles(t, d, parent, 0)
}
