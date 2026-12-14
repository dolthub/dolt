// Copyright 2025 Dolthub, Inc.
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
	"crypto/rand"
	"encoding/binary"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"weak"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
)

func CountFilesInDir(t *testing.T, path string) int {
	cnt := 0
	err := fs.WalkDir(os.DirFS(path), ".", func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		cnt += 1
		return nil
	})
	require.NoError(t, err)
	return cnt
}

func TestArchiveStreamWriterRemove(t *testing.T) {
	t.Run("RemoveOnFinishedWriterRemovesFile", func(t *testing.T) {
		dir := t.TempDir()
		// Empty Dir -> 1 for "." found by WalkDir.
		require.Equal(t, 1, CountFilesInDir(t, dir))
		asw, err := NewArchiveStreamWriter(dir)
		require.NoError(t, err)
		contents := make([]byte, 1024)
		_, err = io.ReadFull(rand.Reader, contents)
		require.NoError(t, err)
		_, err = asw.AddChunk(ChunkToCompressedChunk(chunks.NewChunk(contents)))
		require.NoError(t, err)
		_, _, err = asw.Finish()
		require.NoError(t, err)
		rdr, err := asw.Reader()
		require.NoError(t, err)
		require.NoError(t, rdr.Close())
		err = asw.Remove()
		require.NoError(t, err)
		require.Equal(t, 1, CountFilesInDir(t, dir))
	})
	t.Run("CancelOnWriterRemovesFile", func(t *testing.T) {
		dir := t.TempDir()
		require.Equal(t, 1, CountFilesInDir(t, dir))
		asw, err := NewArchiveStreamWriter(dir)
		require.NoError(t, err)
		contents := make([]byte, 1024)
		_, err = io.ReadFull(rand.Reader, contents)
		require.NoError(t, err)
		_, err = asw.AddChunk(ChunkToCompressedChunk(chunks.NewChunk(contents)))
		require.NoError(t, err)
		err = asw.Cancel()
		require.NoError(t, err)
		require.Equal(t, 1, CountFilesInDir(t, dir))
	})
}

func TestArchiveStreamWriter(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11240
	t.Run("queued snappy chunks do not retain read batch buffers", func(t *testing.T) {
		dir := t.TempDir()
		asw, err := NewArchiveStreamWriter(dir)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, asw.Cancel())
		}()

		const numChunks = 16
		const readBatchSize = 1 << 20
		ptrs := make([]weak.Pointer[byte], numChunks)

		for i := range numChunks {
			raw := make([]byte, 256)
			binary.LittleEndian.PutUint64(raw, uint64(i))
			cc := ChunkToCompressedChunk(chunks.NewChunk(raw))

			backing := make([]byte, readBatchSize)
			copy(backing, cc.FullCompressedChunk)
			ptrs[i] = weak.Make(&backing[0])

			subsliceChunk, err := NewCompressedChunk(cc.Hash(), backing[:len(cc.FullCompressedChunk)])
			require.NoError(t, err)

			_, err = asw.AddChunk(subsliceChunk)
			require.NoError(t, err)
		}

		runtime.GC()
		runtime.GC()

		retained := 0
		for _, p := range ptrs {
			if p.Value() != nil {
				retained++
			}
		}
		require.Zero(t, retained, "queued snappy chunks must not retain backing read batch buffers")
	})

	t.Run("snappy dictionary flush round-trips all chunks", func(t *testing.T) {
		dir := t.TempDir()
		asw, err := NewArchiveStreamWriter(dir)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, asw.Cancel())
		}()

		const numChunks = maxSamples + 5
		expected := make(map[hash.Hash][]byte, numChunks)

		for i := range numChunks {
			raw := make([]byte, 256)
			binary.LittleEndian.PutUint64(raw, uint64(i))
			for j := 8; j < len(raw); j++ {
				raw[j] = byte((i + j) % 251)
			}
			chk := chunks.NewChunk(raw)
			expected[chk.Hash()] = raw

			_, err = asw.AddChunk(ChunkToCompressedChunk(chk))
			require.NoError(t, err)
		}

		_, name, err := asw.Finish()
		require.NoError(t, err)
		require.Equal(t, numChunks, asw.ChunkCount())

		outPath := filepath.Join(dir, name)
		require.NoError(t, asw.FlushToFile(outPath))

		h, ok := fileNameToAddr(name)
		require.True(t, ok)

		acs, err := newArchiveChunkSource(
			context.Background(),
			dir,
			h,
			uint32(numChunks),
			NewUnlimitedMemQuotaProvider(),
			false,
			noopRefCounter{},
			openOpts{},
			&Stats{},
		)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, acs.close())
		}()

		for h, want := range expected {
			got, gcb, err := acs.get(context.Background(), h, nil, &Stats{})
			require.NoError(t, err)
			require.Equal(t, gcBehavior_Continue, gcb)
			require.Equal(t, want, got)
		}
	})
}
