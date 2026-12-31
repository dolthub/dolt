// Copyright 2019 Dolthub, Inc.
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
//
// This file incorporates work covered by the following copyright and
// permission notice:
//
// Copyright 2017 Attic Labs, Inc. All rights reserved.
// Licensed under the Apache License, version 2.0:
// http://www.apache.org/licenses/LICENSE-2.0

package nbs

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/store/blobstore"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/constants"
	"github.com/dolthub/dolt/go/store/hash"
)

type tableSpecsByAscendingCount []tableSpec

func (ts tableSpecsByAscendingCount) Len() int { return len(ts) }
func (ts tableSpecsByAscendingCount) Less(i, j int) bool {
	tsI, tsJ := ts[i], ts[j]
	if tsI.chunkCount == tsJ.chunkCount {
		return bytes.Compare(tsI.name[:], tsJ.name[:]) < 0
	}
	return tsI.chunkCount < tsJ.chunkCount
}
func (ts tableSpecsByAscendingCount) Swap(i, j int) { ts[i], ts[j] = ts[j], ts[i] }

func makeTestSrcs(t *testing.T, tableSizes []uint32, p tableFilePersister, mode testConjoinMode) (srcs chunkSources) {
	count := uint32(0)
	nextChunk := func() (chunk []byte) {
		chunk = make([]byte, 4)
		binary.BigEndian.PutUint32(chunk, count)
		count++
		return chunk
	}

	for i, s := range tableSizes {
		if mode == testConjoinModeArchive && i%2 == 0 {
			// In Archive mode, every other file is an archive.
			// We have to use CopyTableFile to get these in, instead of Persist().
			writer, err := NewArchiveStreamWriter(t.TempDir())
			require.NoError(t, err)
			defer writer.Remove()
			for i := uint32(0); i < s; i++ {
				c := nextChunk()
				_, err = writer.AddChunk(ChunkToCompressedChunk(chunks.NewChunk(c)))
				require.NoError(t, err)
			}
			_, name, err := writer.Finish()
			require.NoError(t, err)
			reader, err := writer.Reader()
			require.NoError(t, err)
			defer reader.Close()
			splitOffset, err := writer.ChunkDataLength()
			require.NoError(t, err)
			ph, err := p.CopyTableFile(t.Context(), reader, name, writer.FullLength(), splitOffset)
			require.NoError(t, err)
			defer ph.Close()
			h := hash.Parse(strings.TrimSuffix(name, ArchiveFileSuffix))
			cs, err := p.Open(t.Context(), h, s, openOpts{}, &Stats{})
			require.NoError(t, err)
			srcs = append(srcs, cs)
		} else {
			mt := newMemTable(testMemTableSize)
			for i := uint32(0); i < s; i++ {
				c := nextChunk()
				mt.addChunk(computeAddr(c), c)
			}
			cs, _, err := p.Persist(t.Context(), dherrors.FatalBehaviorError, mt, nil, nil, &Stats{})
			require.NoError(t, err)
			c, err := cs.clone()
			require.NoError(t, err)
			srcs = append(srcs, c)
			cs.close()
		}
	}
	return
}

// Makes a tableSet with len(tableSizes) upstream tables containing tableSizes[N] unique chunks
func makeTestTableSpecs(t *testing.T, tableSizes []uint32, p tableFilePersister, mode testConjoinMode) (specs []tableSpec) {
	for _, src := range makeTestSrcs(t, tableSizes, p, mode) {
		specs = append(specs, tableSpec{src.hash(), src.count()})
		err := src.close()
		require.NoError(t, err)
	}
	return
}

func TestConjoin(t *testing.T) {
	t.Run("fake table persister", func(t *testing.T) {
		t.Parallel()
		testConjoin(t, testConjoinModeTableFile, func(*testing.T) tableFilePersister {
			return newFakeTablePersister(&UnlimitedQuotaProvider{})
		})
	})
	t.Run("in-memory blobstore persister", func(t *testing.T) {
		t.Parallel()
		t.Run("table file", func(t *testing.T) {
			t.Parallel()
			testConjoin(t, testConjoinModeTableFile, func(*testing.T) tableFilePersister {
				return &blobstorePersister{
					bs:        blobstore.NewInMemoryBlobstore(""),
					blockSize: 4096,
					q:         &UnlimitedQuotaProvider{},
				}
			})
		})
		t.Run("archive", func(t *testing.T) {
			t.Parallel()
			testConjoin(t, testConjoinModeArchive, func(*testing.T) tableFilePersister {
				return &blobstorePersister{
					bs:        blobstore.NewInMemoryBlobstore(""),
					blockSize: 4096,
					q:         &UnlimitedQuotaProvider{},
				}
			})
		})
	})
	t.Run("local fs blobstore persister", func(t *testing.T) {
		t.Parallel()
		t.Run("table file", func(t *testing.T) {
			t.Parallel()
			testConjoin(t, testConjoinModeTableFile, func(*testing.T) tableFilePersister {
				return &blobstorePersister{
					bs:        blobstore.NewLocalBlobstore(t.TempDir()),
					blockSize: 4096,
					q:         &UnlimitedQuotaProvider{},
				}
			})
		})
		t.Run("archive", func(t *testing.T) {
			t.Parallel()
			testConjoin(t, testConjoinModeArchive, func(*testing.T) tableFilePersister {
				return &blobstorePersister{
					bs:        blobstore.NewLocalBlobstore(t.TempDir()),
					blockSize: 4096,
					q:         &UnlimitedQuotaProvider{},
				}
			})
		})
	})
}

type testConjoinMode int

const (
	testConjoinModeTableFile testConjoinMode = iota
	testConjoinModeArchive
)

func testConjoin(t *testing.T, mode testConjoinMode, factory func(t *testing.T) tableFilePersister) {
	setup := func(t *testing.T, lock hash.Hash, root hash.Hash, sizes []uint32) (fm *fakeManifest, p tableFilePersister, upstream manifestContents) {
		p = factory(t)
		fm = &fakeManifest{}
		fm.set(constants.FormatDoltString, lock, root, makeTestTableSpecs(t, sizes, p, mode), nil)
		var err error
		_, upstream, err = fm.ParseIfExists(context.Background(), nil, nil)
		require.NoError(t, err)
		return
	}

	// openTableSet returns a tableSet with every spec in |upstream| open,
	// which is the state a NomsBlockStore is in when it starts a conjoin.
	openTableSet := func(t *testing.T, p tableFilePersister, upstream manifestContents) *tableSet {
		t.Helper()
		ts := newTableSet(p, &UnlimitedQuotaProvider{})
		ts.upstream = make(chunkSourceSet)
		for _, spec := range upstream.specs {
			cs, err := p.Open(context.Background(), spec.name, spec.chunkCount, openOpts{}, &Stats{})
			require.NoError(t, err)
			ts.upstream[spec.name] = cs
		}
		t.Cleanup(func() {
			require.NoError(t, ts.close())
		})
		return ts
	}

	// Returns the chunk counts of the tables in ts.compacted & ts.upstream in ascending order
	getSortedSizes := func(specs []tableSpec) (sorted []uint32) {
		all := append([]tableSpec{}, specs...)
		sort.Sort(tableSpecsByAscendingCount(all))
		for _, ts := range all {
			sorted = append(sorted, ts.chunkCount)
		}
		return
	}

	assertContainAll := func(t *testing.T, p tableFilePersister, expect, actual []tableSpec) {
		stats := &Stats{}
		open := func(specs []tableSpec) (sources chunkSources) {
			for _, sp := range specs {
				cs, err := p.Open(context.Background(), sp.name, sp.chunkCount, openOpts{}, stats)
				if err != nil {
					require.NoError(t, err)
				}
				sources = append(sources, cs)
			}
			return
		}

		expectSrcs, actualSrcs := open(expect), open(actual)
		defer func() {
			for _, s := range expectSrcs {
				s.close()
			}
			for _, s := range actualSrcs {
				s.close()
			}
		}()

		ctx := t.Context()
		for _, src := range expectSrcs {
			err := extractAllChunks(ctx, src, func(rec extractRecord) {
				var ok bool
				for _, act := range actualSrcs {
					var err error
					ok, _, err = act.has(rec.a, nil)
					require.NoError(t, err)
					var buf []byte
					if ok {
						buf, _, err = act.get(ctx, rec.a, nil, stats)
						require.NoError(t, err)
						assert.Equal(t, rec.data, buf)
						break
					}
				}
				assert.True(t, ok)
			})
			require.NoError(t, err)
		}
	}

	// Compact some tables, interloper slips in a new table
	makeExtra := func(t *testing.T, p tableFilePersister) tableSpec {
		mt := newMemTable(testMemTableSize)
		data := []byte{0xde, 0xad}
		mt.addChunk(computeAddr(data), data)
		src, _, err := p.Persist(context.Background(), dherrors.FatalBehaviorError, mt, nil, nil, &Stats{})
		require.NoError(t, err)
		defer src.close()
		return tableSpec{src.hash(), src.count()}
	}

	tc := []struct {
		name        string
		maxTables   int
		precompact  []uint32
		postcompact []uint32
	}{
		{"uniform", 3, []uint32{1, 1, 1, 1, 1}, []uint32{5}},
		{"all but last", 3, []uint32{1, 1, 1, 1, 5}, []uint32{4, 5}},
		{"all", 2, []uint32{5, 5, 5}, []uint32{15}},
		{"first four", 4, []uint32{5, 6, 10, 11, 35, 64}, []uint32{32, 35, 64}},
		{"log, until max", 3, []uint32{1, 2, 4, 8, 16, 32, 64}, []uint32{31, 32, 64}},
		{"log, all", 2, []uint32{2, 3, 4, 8, 16, 32, 64}, []uint32{129}},
	}

	startLock, startRoot := computeAddr([]byte("lock")), hash.Of([]byte("root"))
	t.Run("Success", func(t *testing.T) {
		// Compact some tables, no one interrupts
		t.Parallel()
		for _, c := range tc {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setup(t, startLock, startRoot, c.precompact)

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{c.maxTables}, upstream, fm, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, c.postcompact, getSortedSizes(newUpstream.specs))
				assertContainAll(t, p, upstream.specs, newUpstream.specs)
			})
		}
	})

	t.Run("Retry", func(t *testing.T) {
		t.Parallel()
		for _, c := range tc {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setup(t, startLock, startRoot, c.precompact)

				newTable := makeExtra(t, p)
				u := updatePreemptManifest{fm, func() {
					specs := append([]tableSpec{}, upstream.specs...)
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, append(specs, newTable), nil)
				}}
				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, append([]uint32{1}, c.postcompact...), getSortedSizes(newUpstream.specs))
				assertContainAll(t, p, append(upstream.specs, newTable), newUpstream.specs)
			})
		}
	})

	t.Run("TablesDroppedUpstream", func(t *testing.T) {
		t.Parallel()
		// Interloper drops some compactees
		for _, c := range tc {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setup(t, startLock, startRoot, c.precompact)

				u := updatePreemptManifest{fm, func() {
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, upstream.specs[1:], nil)
				}}
				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, c.precompact[1:], getSortedSizes(newUpstream.specs))
			})
		}
	})

	setupAppendix := func(t *testing.T, lock hash.Hash, root hash.Hash, specSizes, appendixSizes []uint32) (fm *fakeManifest, p tableFilePersister, upstream manifestContents) {
		p = factory(t)
		fm = &fakeManifest{}
		fm.set(constants.FormatDoltString, lock, root, makeTestTableSpecs(t, specSizes, p, mode), makeTestTableSpecs(t, appendixSizes, p, mode))

		var err error
		_, upstream, err = fm.ParseIfExists(context.Background(), nil, nil)
		require.NoError(t, err)

		return
	}

	tca := []struct {
		name        string
		maxTables   int
		appendix    []uint32
		precompact  []uint32
		postcompact []uint32
	}{
		{"uniform", 3, []uint32{1}, []uint32{1, 1, 1, 1, 1}, []uint32{1, 4}},
		{"all but last", 3, []uint32{2}, []uint32{2, 1, 1, 1, 1, 5}, []uint32{2, 4, 5}},
		{"all", 2, []uint32{1, 2, 3}, []uint32{1, 2, 3, 5, 5, 5}, []uint32{1, 2, 3, 15}},
		{"first four", 4, []uint32{8, 9, 10}, []uint32{8, 9, 10, 5, 6, 10, 11, 35, 64}, []uint32{8, 9, 10, 32, 35, 64}},
		{"log, until max", 3, nil, []uint32{1, 2, 4, 8, 16, 32, 64}, []uint32{31, 32, 64}},
		{"log, all", 2, []uint32{9, 10, 11, 12}, []uint32{9, 10, 11, 12, 2, 3, 4, 8, 16, 32, 64}, []uint32{9, 10, 11, 12, 129}},
	}

	t.Run("SuccessAppendix", func(t *testing.T) {
		t.Parallel()
		// Compact some tables, no one interrupts
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{c.maxTables}, upstream, fm, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, c.postcompact, getSortedSizes(newUpstream.specs))
				assert.Equal(t, c.appendix, getSortedSizes(newUpstream.appendix))
				assertContainAll(t, p, upstream.specs, newUpstream.specs)
				assertContainAll(t, p, upstream.appendix, newUpstream.appendix)
			})
		}
	})

	t.Run("RetryAppendixSpecsChange", func(t *testing.T) {
		t.Parallel()
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				newTable := makeExtra(t, p)
				u := updatePreemptManifest{fm, func() {
					specs := append([]tableSpec{}, upstream.specs...)
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, append(specs, newTable), upstream.appendix)
				}}

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, append([]uint32{1}, c.postcompact...), getSortedSizes(newUpstream.specs))
				assert.Equal(t, c.appendix, getSortedSizes(newUpstream.appendix))
				assertContainAll(t, p, append(upstream.specs, newTable), newUpstream.specs)
				assertContainAll(t, p, upstream.appendix, newUpstream.appendix)
			})
		}
	})

	t.Run("RetryAppendixAppendixChange", func(t *testing.T) {
		t.Parallel()
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				newTable := makeExtra(t, p)
				u := updatePreemptManifest{fm, func() {
					app := append([]tableSpec{}, upstream.appendix...)
					specs := append([]tableSpec{}, newTable)
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, append(specs, upstream.specs...), append(app, newTable))
				}}

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				if newUpstream.appendix != nil {
					assert.Equal(t, append([]uint32{1}, c.appendix...), getSortedSizes(newUpstream.appendix))
					assertContainAll(t, p, append(upstream.appendix, newTable), newUpstream.appendix)
				} else {
					assert.Equal(t, upstream.appendix, newUpstream.appendix)
				}
			})
		}
	})

	t.Run("TablesDroppedUpstreamAppendixSpecChanges", func(t *testing.T) {
		t.Parallel()
		// Interloper drops some compactees
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				u := updatePreemptManifest{fm, func() {
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, upstream.specs[len(c.appendix)+1:], upstream.appendix[:])
				}}
				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, c.precompact[len(c.appendix)+1:], getSortedSizes(newUpstream.specs))
				assert.Equal(t, c.appendix, getSortedSizes(newUpstream.appendix))
			})
		}
	})

	t.Run("TablesDroppedUpstreamAppendixAppendixChanges", func(t *testing.T) {
		t.Parallel()
		// Interloper drops some compactees
		for _, c := range tca {
			t.Run(c.name, func(t *testing.T) {
				fm, p, upstream := setupAppendix(t, startLock, startRoot, c.precompact, c.appendix)

				newTable := makeExtra(t, p)
				u := updatePreemptManifest{fm, func() {
					specs := append([]tableSpec{}, newTable)
					specs = append(specs, upstream.specs[len(c.appendix)+1:]...)
					fm.set(constants.FormatDoltString, computeAddr([]byte("lock2")), startRoot, specs, append([]tableSpec{}, newTable))
				}}

				_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{c.maxTables}, upstream, u, p, openTableSet(t, p, upstream), &Stats{})
				require.NoError(t, err)
				exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
				require.NoError(t, err)
				assert.True(t, exists)
				assert.Equal(t, append([]uint32{1}, c.precompact[len(c.appendix)+1:]...), getSortedSizes(newUpstream.specs))
				assert.Equal(t, []uint32{1}, getSortedSizes(newUpstream.appendix))
			})
		}
	})

	t.Run("ReusesOpenSources", func(t *testing.T) {
		t.Parallel()
		fm, p, upstream := setup(t, startLock, startRoot, []uint32{1, 1, 1, 1, 1})
		tables := openTableSet(t, p, upstream)
		counting := &openCountingPersister{tableFilePersister: p}

		_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{3}, upstream, fm, counting, tables, &Stats{})
		require.NoError(t, err)
		// Every conjoinee is cloned out of |tables|, so none of them is opened.
		for _, spec := range upstream.specs {
			assert.NotContains(t, counting.opened(), spec.name)
		}

		exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
		require.NoError(t, err)
		assert.True(t, exists)
		assert.Equal(t, []uint32{5}, getSortedSizes(newUpstream.specs))
		assertContainAll(t, p, upstream.specs, newUpstream.specs)
	})

	t.Run("OpensUnopenedSources", func(t *testing.T) {
		t.Parallel()
		fm, p, upstream := setup(t, startLock, startRoot, []uint32{1, 1, 1, 1, 1})
		counting := &openCountingPersister{tableFilePersister: p}

		// An empty tableSet leaves every conjoinee to be opened.
		empty := newTableSet(p, &UnlimitedQuotaProvider{})
		_, _, _, err := conjoin(context.Background(), dherrors.FatalBehaviorError, inlineConjoiner{3}, upstream, fm, counting, empty, &Stats{})
		require.NoError(t, err)
		for _, spec := range upstream.specs {
			assert.Contains(t, counting.opened(), spec.name)
		}

		exists, newUpstream, err := fm.ParseIfExists(context.Background(), &Stats{}, nil)
		require.NoError(t, err)
		assert.True(t, exists)
		assert.Equal(t, []uint32{5}, getSortedSizes(newUpstream.specs))
		assertContainAll(t, p, upstream.specs, newUpstream.specs)
	})
}

// openCountingPersister records which table files were Open'd, so tests can
// assert that conjoin reuses the chunkSources a store already has open.
type openCountingPersister struct {
	tableFilePersister
	mu    sync.Mutex
	names hash.HashSet
}

func (p *openCountingPersister) Open(ctx context.Context, name hash.Hash, chunkCount uint32, opts openOpts, stats *Stats) (chunkSource, error) {
	p.mu.Lock()
	if p.names == nil {
		p.names = hash.NewHashSet()
	}
	p.names.Insert(name)
	p.mu.Unlock()
	return p.tableFilePersister.Open(ctx, name, chunkCount, opts, stats)
}

func (p *openCountingPersister) opened() hash.HashSet {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.names.Copy()
}

type updatePreemptManifest struct {
	manifest
	preUpdate func()
}

func (u updatePreemptManifest) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	if u.preUpdate != nil {
		u.preUpdate()
	}
	return u.manifest.Update(ctx, behavior, lastLock, newContents, stats, writeHook)
}

func TestSmallestTablesConjoiner(t *testing.T) {
	t.Parallel()

	repeat := func(count uint32, n int) []uint32 {
		return slices.Repeat([]uint32{count}, n)
	}

	for _, c := range []struct {
		name      string
		maxTables int
		counts    []uint32
		expected  []uint32
	}{
		// The shape left by many small pushes to a Git remote: each adds a table of data and a
		// table for the ref update. inlineConjoiner chooses nearly all of these.
		{"small pushes", 256, append(repeat(65, 129), repeat(1, 128)...), append(repeat(1, 128), 65, 65)},
		{"uniform", 4, repeat(5, 5), repeat(5, 4)},
		{"unsorted", 4, []uint32{64, 1, 32, 2, 16}, []uint32{1, 2, 16, 32}},
		{"large table is left alone", 6, []uint32{1 << 20, 1, 1, 1, 1, 1, 1}, repeat(1, 5)},
		{"far over the limit", 4, repeat(1, 100), repeat(1, 99)},
		{"at least two", 256, []uint32{3, 2, 1}, []uint32{1, 2}},
		{"smallest limit", 2, []uint32{1, 2, 3}, []uint32{1, 2, 3}},
	} {
		t.Run(c.name, func(t *testing.T) {
			specs := make([]tableSpec, len(c.counts))
			for i, count := range c.counts {
				specs[i] = tableSpec{computeAddr(binary.BigEndian.AppendUint32(nil, uint32(i))), count}
			}
			before := slices.Clone(specs)

			conjoinees, err := smallestTablesConjoiner{inlineConjoiner{c.maxTables}}.chooseConjoinees(specs)
			require.NoError(t, err)
			require.Equal(t, before, specs)

			var actual []uint32
			for _, spec := range conjoinees {
				actual = append(actual, spec.chunkCount)
			}
			require.Equal(t, c.expected, actual)
			require.Len(t, toSpecSet(conjoinees), len(conjoinees))
		})
	}

	_, err := smallestTablesConjoiner{inlineConjoiner{1}}.chooseConjoinees(make([]tableSpec, 3))
	require.Error(t, err)
}

type failingConjoinPersister struct {
	tablePersister
	fail  atomic.Bool
	calls atomic.Int32
}

func (p *failingConjoinPersister) ConjoinAll(ctx context.Context, behavior dherrors.FatalBehavior, sources chunkSources, stats *Stats) (chunkSource, cleanupFunc, error) {
	p.calls.Add(1)
	if p.fail.Load() {
		return nil, nil, errors.New("injected conjoin failure")
	}
	return p.tablePersister.ConjoinAll(ctx, behavior, sources, stats)
}

type failingConjoinManifest struct {
	manifest
	failConjoin atomic.Bool
}

func (m *failingConjoinManifest) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	if m.failConjoin.Load() {
		_, cur, err := m.manifest.ParseIfExists(ctx, stats, nil)
		if err == nil && newContents.root == cur.root && len(newContents.specs) < len(cur.specs) {
			return manifestContents{}, errors.New("injected conjoin manifest update failure")
		}
	}
	return m.manifest.Update(ctx, behavior, lastLock, newContents, stats, writeHook)
}

type testClock struct {
	mu  sync.Mutex
	cur time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cur = c.cur.Add(d)
}

func waitForBackgroundConjoin(nbs *NomsBlockStore) {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	for nbs.conjoinOp != nil {
		nbs.conjoinOpCond.Wait()
	}
}

func commitSingleChunk(t *testing.T, store *NomsBlockStore, data string) {
	t.Helper()
	ctx := context.Background()
	c := chunks.NewChunk([]byte(data))
	require.NoError(t, store.Put(ctx, c, noopGetAddrs))
	cur, err := store.Root(ctx)
	require.NoError(t, err)
	ok, err := store.Commit(ctx, c.Hash(), cur)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestBackgroundConjoinBackoff(t *testing.T) {
	t.Parallel()

	t.Run("PersisterFailureBacksOffAndResetsOnSuccess", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		q := NewUnlimitedMemQuotaProvider()
		fm := &fakeManifest{}
		p := &failingConjoinPersister{tablePersister: newFakeTablePersister(q)}
		p.fail.Store(true)

		clock := &testClock{cur: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		store, err := newNomsBlockStore(ctx, constants.FormatDoltString, fm, p, q, inlineConjoiner{maxTables: 2}, 1<<20)
		require.NoError(t, err)
		defer func() { require.NoError(t, store.Close()) }()
		store.conjoinNow = clock.now

		// Create 3 table files (> maxTables=2) to trigger the first background conjoin.
		commitSingleChunk(t, store, "c1")
		commitSingleChunk(t, store, "c2")
		commitSingleChunk(t, store, "c3")
		waitForBackgroundConjoin(store)
		require.Equal(t, int32(1), p.calls.Load())

		// Commits during the initial 5s cooldown must not retry conjoin.
		commitSingleChunk(t, store, "c4")
		waitForBackgroundConjoin(store)
		require.Equal(t, int32(1), p.calls.Load())

		clock.advance(conjoinRetryInitialBackoff - time.Millisecond)
		commitSingleChunk(t, store, "c5")
		waitForBackgroundConjoin(store)
		require.Equal(t, int32(1), p.calls.Load())

		// Reaching the deadline retries conjoin; a second failure doubles backoff to 10s.
		clock.advance(time.Millisecond)
		commitSingleChunk(t, store, "c6")
		waitForBackgroundConjoin(store)
		require.Equal(t, int32(2), p.calls.Load())

		clock.advance(2*conjoinRetryInitialBackoff - time.Millisecond)
		commitSingleChunk(t, store, "c7")
		waitForBackgroundConjoin(store)
		require.Equal(t, int32(2), p.calls.Load())

		// Allow the next retry to succeed and verify backoff state resets.
		p.fail.Store(false)
		clock.advance(time.Millisecond)
		commitSingleChunk(t, store, "c8")
		waitForBackgroundConjoin(store)
		require.Equal(t, int32(3), p.calls.Load())

		store.mu.RLock()
		require.Equal(t, 0, store.conjoinFailures)
		require.True(t, store.nextConjoinAttempt.IsZero())
		store.mu.RUnlock()
	})

	t.Run("ManifestUpdateFailureBacksOff", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		q := NewUnlimitedMemQuotaProvider()
		fm := &failingConjoinManifest{manifest: &fakeManifest{}}
		fm.failConjoin.Store(true)
		p := &failingConjoinPersister{tablePersister: newFakeTablePersister(q)}

		clock := &testClock{cur: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		store, err := newNomsBlockStore(ctx, constants.FormatDoltString, fm, p, q, inlineConjoiner{maxTables: 2}, 1<<20)
		require.NoError(t, err)
		defer func() { require.NoError(t, store.Close()) }()
		store.conjoinNow = clock.now

		commitSingleChunk(t, store, "m1")
		commitSingleChunk(t, store, "m2")
		commitSingleChunk(t, store, "m3")
		waitForBackgroundConjoin(store)
		require.Equal(t, int32(1), p.calls.Load())

		// Immediate follow-up commit must stay in cooldown after manifest update failure.
		commitSingleChunk(t, store, "m4")
		waitForBackgroundConjoin(store)
		require.Equal(t, int32(1), p.calls.Load())

		// After cooldown expires and manifest updates succeed, conjoin completes.
		fm.failConjoin.Store(false)
		clock.advance(conjoinRetryInitialBackoff)
		commitSingleChunk(t, store, "m5")
		waitForBackgroundConjoin(store)
		require.Equal(t, int32(2), p.calls.Load())

		store.mu.RLock()
		require.Equal(t, 0, store.conjoinFailures)
		require.True(t, store.nextConjoinAttempt.IsZero())
		store.mu.RUnlock()
	})

	t.Run("BackoffCapsAtMax", func(t *testing.T) {
		t.Parallel()
		clock := &testClock{cur: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
		store := &NomsBlockStore{conjoinNow: clock.now}

		want := []time.Duration{
			5 * time.Second,
			10 * time.Second,
			20 * time.Second,
			40 * time.Second,
			80 * time.Second,
			160 * time.Second,
			conjoinRetryMaxBackoff,
			conjoinRetryMaxBackoff,
			conjoinRetryMaxBackoff,
		}
		for i, expected := range want {
			got := store.recordConjoinFailure()
			require.Equal(t, expected, got, "failure %d", i+1)
			require.Equal(t, clock.now().Add(expected), store.nextConjoinAttempt)
		}
	})
}
