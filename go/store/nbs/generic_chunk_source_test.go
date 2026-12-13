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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/store/hash"
)

// TestChunkSourceGetManyKeeperBlock checks that a blocked pass leaves no
// record marked found. The caller retries with the same slice, so a record marked
// found but never delivered would be skipped and its chunk lost.
func TestChunkSourceGetManyKeeperBlock(t *testing.T) {
	ctx := context.Background()
	arc := buildMixedArchive(t)

	// Each source serves |arc.chunks|. |rd| is nil when reads cannot be counted.
	sources := []struct {
		name string
		open func(t *testing.T) (cs chunkSource, rd *countingReaderAt)
	}{
		{"archive", func(t *testing.T) (chunkSource, *countingReaderAt) {
			rd := newCountingReaderAt(arc.data)
			return openMixedChunkSource(t, ctx, arc, rd), rd
		}},
		{"table", func(t *testing.T) (chunkSource, *countingReaderAt) {
			data := make([][]byte, len(arc.chunks))
			for i, c := range arc.chunks {
				data[i] = c.Data()
			}
			tableData, name, err := buildTable(data)
			require.NoError(t, err)
			ti, err := parseTableIndexByCopy(ctx, tableData, &UnlimitedQuotaProvider{})
			require.NoError(t, err)
			rd := newCountingReaderAt(tableData)
			tr, err := newTableReader(ctx, ti, rd, fileBlockSize)
			require.NoError(t, err)
			cs := &fileTableReader{tableReader: tr, h: name, refs: noopRefCounter{}}
			t.Cleanup(func() { cs.close() })
			return cs, rd
		}},
		{"journal", func(t *testing.T) (chunkSource, *countingReaderAt) {
			j := newTestJournalWriter(t, newTestFilePath(t))
			t.Cleanup(func() { j.Close() })
			for _, c := range arc.chunks {
				require.NoError(t, j.writeCompressedChunk(ctx, dherrors.FatalBehaviorError, ChunkToCompressedChunk(*c)))
			}
			require.NoError(t, j.flush(ctx, dherrors.FatalBehaviorError))
			return journalChunkSource{journal: j}, nil
		}},
	}

	reads := []struct {
		name string
		read func(ctx context.Context, eg *errgroup.Group, cs chunkSource, reqs []getRecord, got *collector, keeper keeperF) (gcBehavior, error)
	}{
		{"getMany", func(ctx context.Context, eg *errgroup.Group, cs chunkSource, reqs []getRecord, got *collector, keeper keeperF) (gcBehavior, error) {
			_, gcb, err := cs.getMany(ctx, eg, reqs, got.addChunk, keeper, &Stats{})
			return gcb, err
		}},
		{"getManyCompressed", func(ctx context.Context, eg *errgroup.Group, cs chunkSource, reqs []getRecord, got *collector, keeper keeperF) (gcBehavior, error) {
			_, gcb, err := cs.getManyCompressed(ctx, eg, reqs, got.addToChunker, keeper, &Stats{})
			return gcb, err
		}},
		{"getRecordRanges", func(ctx context.Context, _ *errgroup.Group, cs chunkSource, reqs []getRecord, _ *collector, keeper keeperF) (gcBehavior, error) {
			_, gcb, err := cs.getRecordRanges(ctx, dherrors.FatalBehaviorError, reqs, keeper)
			return gcb, err
		}},
	}

	for _, src := range sources {
		for _, r := range reads {
			t.Run(src.name+"/"+r.name, func(t *testing.T) {
				cs, rd := src.open(t)

				reqs := recordsFor(arc.chunks)
				blocked := *reqs[len(reqs)/2].a
				keeper := func(h hash.Hash) bool { return h == blocked }

				if rd != nil {
					rd.reset()
				}
				got := newCollector()
				_, gcb, err := runGetMany(t, 4, func(ctx context.Context, eg *errgroup.Group) (bool, gcBehavior, error) {
					gcb, err := r.read(ctx, eg, cs, reqs, got, keeper)
					return false, gcb, err
				})
				require.NoError(t, err)
				require.Equal(t, gcBehavior_Block, gcb)

				require.Zero(t, got.count(), "a blocked pass must not deliver chunks")
				if rd != nil {
					require.Zero(t, rd.readCount(), "a blocked pass must not read")
				}
				for _, req := range reqs {
					require.False(t, req.found, "a blocked pass must leave every record unfound")
				}
			})
		}
	}
}
