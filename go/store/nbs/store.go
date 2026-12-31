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
// Copyright 2016 Attic Labs, Inc. All rights reserved.
// Licensed under the Apache License, version 2.0:
// http://www.apache.org/licenses/LICENSE-2.0

package nbs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/storage"
	"github.com/dustin/go-humanize"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/oracle/oci-go-sdk/v65/common"
	"github.com/oracle/oci-go-sdk/v65/objectstorage"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/libraries/utils/valctx"
	"github.com/dolthub/dolt/go/store/blobstore"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/constants"
	"github.com/dolthub/dolt/go/store/hash"
)

var (
	ErrFetchFailure                           = errors.New("fetch failed")
	ErrSpecWithoutChunkSource                 = errors.New("manifest referenced table file for which there is no chunkSource.")
	ErrConcurrentManifestWriteDuringOverwrite = errors.New("concurrent manifest write during manifest overwrite")
)

// The root of a Noms Chunk Store is stored in a 'manifest', along with the
// names of the tables that hold all the chunks in the store. The number of
// chunks in each table is also stored in the manifest.

const (
	// StorageVersion is the version of the on-disk Noms Chunks Store data format.
	StorageVersion = "5"

	defaultMemTableSize        uint64 = (1 << 20) * 128 // 128MB
	defaultMaxTables                  = 256
	conjoinRetryInitialBackoff        = 5 * time.Second
	conjoinRetryMaxBackoff            = 5 * time.Minute

	// defaultGitBlobstoreMaxPartSize is the default maximum size (in bytes) for a single part blob written to a
	// git-backed blobstore. Large values may be rejected by some Git remotes.
	defaultGitBlobstoreMaxPartSize uint64 = 50 * 1024 * 1024
)

var tracer = otel.Tracer("github.com/dolthub/dolt/go/store/nbs")

type NBSCompressedChunkStore interface {
	chunks.ChunkStore
	GetManyCompressed(context.Context, hash.HashSet, func(context.Context, ToChunker)) error
}

type gcDependencyMode int

const (
	gcDependencyMode_TakeDependency gcDependencyMode = iota
	gcDependencyMode_NoDependency
)

type CompressedChunkStoreForGC interface {
	getManyCompressed(context.Context, hash.HashSet, func(context.Context, ToChunker), gcDependencyMode) error
}

type NomsBlockStore struct {
	tables *tableSet
	// pendingTableSetCloses counts table sets swapped out of |tables| whose
	// sources are not yet closed, because unlocked reads still hold them.
	pendingTableSetCloses sync.WaitGroup

	manifest  manifest
	persister tablePersister

	conjoiner          conjoinStrategy
	conjoinOp          *conjoinOperation
	conjoinOpCond      *sync.Cond
	conjoinFailures    int
	nextConjoinAttempt time.Time
	conjoinNow         func() time.Time // optional clock hook for tests; nil uses time.Now

	// Incremented by DisableConjoin, decremented by
	// RestoreDefaultConjoinBeahvior. The conjoiner
	// is only consulted when this value is 0.
	conjoinBlockCnt int32

	stats    *Stats
	memtable *memTable
	// Guarded by |mu|. Notified on gcInProgress and gcOutstandingReads changes.
	// Used to implement |waitForGC|.
	gcCond   *sync.Cond
	hasCache *lru.TwoQueueCache[hash.Hash, struct{}]
	logger   *logrus.Entry

	// keeperFunc is set when |gcInProgress| and appends to the GC sweep queue
	// or blocks on GC finalize
	keeperFunc func(hash.Hash) bool
	upstream   manifestContents
	putCount   uint64
	memtableSz uint64

	// Incremented for the duration of every unlocked read: a read
	// which runs against a table set with |mu| released. BeginGC does
	// not install a keeper, and EndGC does not return, while any is in
	// progress.
	outstandingReads int

	// Set while BeginGC is waiting for |outstandingReads| to drain.
	// New reads park instead of starting, so a steady read load cannot
	// keep the drain from reaching zero.
	gcInstallPending bool

	mu sync.RWMutex // protects the current nbs state

	// |true| after BeginGC is called, and false once the corresponding EndGC call returns.
	gcInProgress bool

	// gcCycleCounter is a monotonically increasing counter incremented each
	// time a new GC cycle begins. It allows waitForGC to distinguish
	// between GC cycles and avoid getting trapped across cycle boundaries.
	gcCycleCounter uint64

	fatalBehavior dherrors.FatalBehavior

	// Held for all of Close, so a Close returns only once the store is
	// fully closed. Separate from |mu|, which Close releases while it
	// waits for a conjoin.
	closeMu sync.Mutex
	closed  bool

	staticAccessMode chunks.ExclusiveAccessMode
	staticVersion    string
	loadOnce         sync.Once

	// If loadThunk is passed |false|, it is being called as part
	// of Close(). It should clean up any retained resources,
	// instead of loading the database.
	loadThunk func(ctx context.Context, loadIt bool)
	loadErr   error
	opts      storeOptions
}

func (nbs *NomsBlockStore) PersistGhostHashes(ctx context.Context, refs hash.HashSet) error {
	return fmt.Errorf("runtime error: PersistGhostHashes should never be called on the NomsBlockStore")
}

var _ chunks.TableFileStore = (*NomsBlockStore)(nil)
var _ chunks.ChunkStoreGarbageCollector = (*NomsBlockStore)(nil)

// 20-byte keys, ~2MB of key data.
//
// Likely big enough to keep common top of DAG references in the scan resistant
// portion for most databases.
const hasCacheSize = 100000

type Range struct {
	Offset     uint64
	DictOffset uint64
	Length     uint32
	DictLength uint32
}

func (nbs *NomsBlockStore) ensureLoad(ctx context.Context) error {
	if nbs.loadThunk != nil {
		nbs.loadOnce.Do(func() {
			nbs.loadThunk(ctx, true)
		})
	}
	return nbs.loadErr
}

func (nbs *NomsBlockStore) checkNotClosed() error {
	nbs.mu.RLock()
	defer nbs.mu.RUnlock()
	if nbs.closed {
		return chunks.ErrStoreClosed
	}
	return nil
}

// IterateRoots iterates over the in-memory roots tracked by the ChunkJournal, if there is one.
func (nbs *NomsBlockStore) IterateRoots(ctx context.Context, f func(root string, timestamp *time.Time) error) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	if err := nbs.checkNotClosed(); err != nil {
		return err
	}
	cj := nbs.chunkJournal()
	if cj == nil {
		return nil
	}
	return cj.IterateRoots(f)
}

// ChunkJournal returns the ChunkJournal in use by this NomsBlockStore, or nil if no ChunkJournal is being used.
func (nbs *NomsBlockStore) chunkJournal() *ChunkJournal {
	if cj, ok := nbs.persister.(*ChunkJournal); ok {
		return cj
	}
	return nil
}

func (nbs *NomsBlockStore) ChunkJournalSize(ctx context.Context) (int64, bool, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return 0, false, err
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return 0, false, chunks.ErrStoreClosed
	}
	if cj := nbs.chunkJournal(); cj != nil {
		return cj.Size(), true, nil
	}
	return 0, false, nil
}

func (nbs *NomsBlockStore) GetChunkLocationsWithPaths(ctx context.Context, hashes hash.HashSet) (map[string]map[hash.Hash]Range, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	sourcesToRanges, err := nbs.getChunkLocations(ctx, hashes)
	if err != nil {
		return nil, err
	}

	res := make(map[string]map[hash.Hash]Range, len(sourcesToRanges))
	for csP, ranges := range sourcesToRanges {
		cs := *csP
		res[cs.hash().String()+cs.suffix()] = ranges
		for h := range ranges {
			delete(hashes, h)
		}
	}
	return res, nil
}

func (nbs *NomsBlockStore) getChunkLocations(ctx context.Context, hashes hash.HashSet) (map[*chunkSource]map[hash.Hash]Range, error) {
	fn := func(behavior dherrors.FatalBehavior, css chunkSourceSet, gr []getRecord, ranges map[*chunkSource]map[hash.Hash]Range, keeper keeperF) (gcBehavior, error) {
		for _, cs := range css {
			rng, gcb, err := cs.getRecordRanges(ctx, behavior, gr, keeper)
			if err != nil {
				return gcBehavior_Continue, err
			}
			if gcb != gcBehavior_Continue {
				return gcb, nil
			}
			if len(rng) == 0 {
				continue
			}

			if m, ok := ranges[&cs]; ok {
				for k, v := range rng {
					m[k] = v
				}
			} else {
				ranges[&cs] = rng
			}
		}
		return gcBehavior_Continue, nil
	}

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	for {
		nbs.mu.Lock()
		if err := nbs.waitForGCInstall(ctx); err != nil {
			nbs.mu.Unlock()
			return nil, err
		}
		if nbs.closed {
			nbs.mu.Unlock()
			return nil, chunks.ErrStoreClosed
		}
		keeper, endRead, cycle := nbs.beginRead()
		behavior := nbs.fatalBehavior
		tables = nbs.tables
		tables.acquire()
		nbs.mu.Unlock()

		gr := toGetRecords(hashes)
		ranges := make(map[*chunkSource]map[hash.Hash]Range)

		gcb, err := fn(behavior, tables.upstream, gr, ranges, keeper)
		if needsContinue, tables, err = nbs.handleUnlockedRead(ctx, gcb, false, endRead, tables, cycle, err); err != nil {
			return nil, err
		} else if needsContinue {
			continue
		}

		gcb, err = fn(behavior, tables.novel, gr, ranges, keeper)
		if needsContinue, tables, err = nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, err); err != nil {
			return nil, err
		} else if needsContinue {
			continue
		}

		return ranges, nil
	}

}

func (nbs *NomsBlockStore) GetChunkLocations(ctx context.Context, hashes hash.HashSet) (map[hash.Hash]map[hash.Hash]Range, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	sourcesToRanges, err := nbs.getChunkLocations(ctx, hashes)
	if err != nil {
		return nil, err
	}
	res := make(map[hash.Hash]map[hash.Hash]Range, len(hashes))
	for csP, ranges := range sourcesToRanges {
		cs := *csP
		res[cs.hash()] = ranges
		for h := range ranges {
			delete(hashes, h)
		}
	}
	return res, nil
}

func (nbs *NomsBlockStore) handleUnlockedRead(ctx context.Context, gcb gcBehavior, endReadOnSuccess bool, endRead func(), tables *tableSet, cycle uint64, err error) (bool, *tableSet, error) {
	if err != nil {
		tables.release()
		nbs.mu.Lock()
		endRead()
		nbs.mu.Unlock()
		return false, nil, err
	}
	if gcb == gcBehavior_Block {
		tables.release()
		nbs.mu.Lock()
		endRead()
		err := nbs.waitForGC(ctx, cycle)
		nbs.mu.Unlock()
		return true, nil, err
	} else {
		if endReadOnSuccess {
			tables.release()
			nbs.mu.Lock()
			endRead()
			nbs.mu.Unlock()
			return false, nil, nil
		}
		return false, tables, nil
	}
}

// retireTables drops nbs's reference to |old|, which the caller has just
// swapped out of |nbs.tables| under |nbs.mu|. |then|, if non-nil, runs once the
// sources of |old| are closed, which can be after unlocked reads of it finish.
func (nbs *NomsBlockStore) retireTables(old *tableSet, then func(error)) {
	nbs.pendingTableSetCloses.Add(1)
	old.retire(func(err error) {
		defer nbs.pendingTableSetCloses.Done()
		if then != nil {
			then(err)
		}
	})
}

func (nbs *NomsBlockStore) now() time.Time {
	if nbs.conjoinNow != nil {
		return nbs.conjoinNow()
	}
	return time.Now()
}

func (nbs *NomsBlockStore) recordConjoinFailure() time.Duration {
	delay := conjoinRetryInitialBackoff
	for i := 0; i < nbs.conjoinFailures && delay < conjoinRetryMaxBackoff; i++ {
		delay *= 2
	}
	if delay > conjoinRetryMaxBackoff {
		delay = conjoinRetryMaxBackoff
	}
	nbs.conjoinFailures++
	nbs.nextConjoinAttempt = nbs.now().Add(delay)
	return delay
}

func (nbs *NomsBlockStore) resetConjoinBackoff() {
	nbs.conjoinFailures = 0
	nbs.nextConjoinAttempt = time.Time{}
}

func (nbs *NomsBlockStore) startConjoinIfRequired(ctx context.Context) error {
	if nbs.conjoinOp != nil {
		return nil
	}
	if !nbs.nextConjoinAttempt.IsZero() && nbs.now().Before(nbs.nextConjoinAttempt) {
		return nil
	}
	if nbs.conjoiner.conjoinRequired(nbs.tables) {
		if nbs.conjoinDynamicallyDisabled() {
			nbs.logger.Info("conjoin dynamically disabled. not conjoining.")
			return nil
		}
		nbs.logger.WithField("upstream_len", len(nbs.tables.upstream)).Info("beginning conjoin of database")
		var op = &conjoinOperation{}
		err := op.prepareConjoin(ctx, nbs.conjoiner, nbs.upstream, nbs.tables)
		if err != nil {
			return err
		}
		nbs.conjoinOp = op
		fatalBehavior := nbs.fatalBehavior
		go func(ctx context.Context) {
			// We use context.Background(), since this context will outlive the caller
			// and it does not access NomsBlockStore storage directly, instead operating
			// only on tablePersister and manifestUpdater.
			err := op.conjoin(ctx, fatalBehavior, nbs.persister, nbs.stats)
			nbs.finalizeConjoin(ctx, err)
		}(context.Background())
	}
	return nil
}

// Called in an asynchronous context from the goroutine that |startConjoinIfRequired| kicks off.
//
// Responsible for calling conjoinOp.updateManifest under lock and dealing with its results.
func (nbs *NomsBlockStore) finalizeConjoin(ctx context.Context, err error) {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()

	defer func() {
		nbs.conjoinOp = nil
		nbs.conjoinOpCond.Broadcast()
	}()

	if err != nil {
		delay := nbs.recordConjoinFailure()
		nbs.logger.WithError(err).WithFields(logrus.Fields{
			"deferred": true,
			"backoff":  delay,
		}).Warn("background conjoin (compaction) deferred")
		return
	}

	conjoinedSrc := nbs.conjoinOp.conjoinedSrc
	// On successful rebase, this will be cloned. We own closing this copy of it, regardless of the outcome.
	defer conjoinedSrc.close()
	srcs := chunkSourceSet{conjoinedSrc.hash(): conjoinedSrc}

	newUpstream, cleanup, err := nbs.conjoinOp.updateManifest(ctx, nbs.fatalBehavior, nbs.upstream, nbs.manifest, nbs.stats)
	if err != nil {
		delay := nbs.recordConjoinFailure()
		nbs.logger.WithError(err).WithField("backoff", delay).Warn("during conjoin, updating database manifest with new table files failed")
		return
	}

	newTables, err := nbs.tables.rebase(ctx, newUpstream.specs, srcs, nbs.stats)
	if err != nil {
		delay := nbs.recordConjoinFailure()
		nbs.logger.WithError(err).WithField("backoff", delay).Warn("during conjoin, updating database with new table files failed")
		return
	}

	nbs.upstream = newUpstream
	oldTables := nbs.tables
	nbs.tables = newTables
	nbs.resetConjoinBackoff()
	nbs.logger.WithField("new_upstream_len", len(nbs.tables.upstream)).Info("conjoin completed successfully")
	// The conjoined files can be deleted once nothing reads them.
	nbs.retireTables(oldTables, func(err error) {
		if err != nil {
			nbs.logger.WithError(err).Warn("during conjoin, closing old table files failed with error")
			return
		}
		cleanup()
	})
}

func (nbs *NomsBlockStore) UpdateManifest(ctx context.Context, updates map[hash.Hash]uint32) (ManifestInfo, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	sources, err := nbs.openChunkSourcesForManifestUpdateAndRebase(ctx, updates, nil)
	if err != nil {
		return manifestContents{}, err
	}
	// If these sources get added to the store, they will get cloned.
	// Either way, we want to close these instances when we are done.
	defer sources.sources.close()
	mi, _, err := nbs.updateManifestAddFiles(ctx, updates, nil, nil, sources.sources)
	return mi, err
}

func (nbs *NomsBlockStore) updateManifestAddFiles(ctx context.Context, updates map[hash.Hash]uint32, appendixOption *ManifestAppendixOption, gcGen *hash.Hash, sources chunkSourceSet) (mi ManifestInfo, gcGenDifferent bool, err error) {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return manifestContents{}, false, chunks.ErrStoreClosed
	}

	err = nbs.startConjoinIfRequired(ctx)
	if err != nil {
		return manifestContents{}, false, err
	}
	commit, err := nbs.checkAddedFiles(sources)
	if err != nil {
		return manifestContents{}, false, err
	}
	defer commit(&err, &gcGenDifferent)

	var updatedContents manifestContents
	for {
		ok, contents, ferr := nbs.manifest.ParseIfExists(ctx, nbs.stats, nil)
		if ferr != nil {
			return manifestContents{}, false, ferr
		} else if !ok {
			contents = manifestContents{nbfVers: nbs.upstream.nbfVers}
		}

		if gcGen != nil && *gcGen != contents.gcGen {
			return manifestContents{}, true, nil
		}

		originalLock := contents.lock

		// Behavior:
		// If appendix == nil, we are appending to currSpecs and keeping the current appendix.
		// If *appendix == ManifestAppendixOption_Set, we are setting appendix to updates.
		// If *appendix == ManifestAppendixOption_Append, we are appending updates to appendix.

		currSpecs := contents.getSpecSet()
		currAppendixSpecs := contents.getAppendixSet()
		appendixSpecs := make([]tableSpec, 0)

		hasWork := (appendixOption != nil && *appendixOption == ManifestAppendixOption_Set)
		for h, count := range updates {
			if appendixOption == nil {
				if _, ok := currSpecs[h]; !ok {
					hasWork = true
					contents.specs = append(contents.specs, tableSpec{h, count})
				}
			} else if *appendixOption == ManifestAppendixOption_Set {
				hasWork = true
				appendixSpecs = append(appendixSpecs, tableSpec{h, count})
			} else if *appendixOption == ManifestAppendixOption_Append {
				if _, ok := currAppendixSpecs[h]; !ok {
					hasWork = true
					appendixSpecs = append(appendixSpecs, tableSpec{h, count})
				}
			} else {
				return manifestContents{}, false, ErrUnsupportedManifestAppendixOption
			}
		}

		if !hasWork {
			// Even though our specs are already in the manifest, our
			// in-memory table set may not include them (e.g. if the NBS
			// was initialized before the manifest was populated by a
			// concurrent writer). Rebase to bring tables in sync.
			if contents.lock != nbs.upstream.lock {
				newTables, rebErr := nbs.tables.rebase(ctx, contents.specs, sources, nbs.stats)
				if rebErr != nil {
					if isTableFileNotFound(rebErr) {
						// A concurrent conjoin deleted files
						// between our manifest read and open.
						// Retry from the manifest read.
						continue
					}
					return manifestContents{}, false, rebErr
				}
				nbs.upstream = contents
				oldTables := nbs.tables
				nbs.tables = newTables
				nbs.retireTables(oldTables, nil)
			}
			return contents, false, nil
		}

		if appendixOption == nil {
			// ensure we don't drop existing appendices
			if contents.appendix != nil && len(contents.appendix) > 0 {
				contents, err = fromManifestAppendixOptionNewContents(contents, contents.appendix, ManifestAppendixOption_Set)
				if err != nil {
					return manifestContents{}, false, err
				}
			}
		} else {
			contents, err = fromManifestAppendixOptionNewContents(contents, appendixSpecs, *appendixOption)
			if err != nil {
				return manifestContents{}, false, err
			}
		}

		contents.lock = generateLockHash(contents.root, contents.specs, contents.appendix, nil)

		updatedContents, err = nbs.manifest.Update(ctx, nbs.fatalBehavior, originalLock, contents, nbs.stats, nil)
		if err != nil {
			return manifestContents{}, false, err
		}

		if updatedContents.lock == contents.lock {
			break
		}
	}

	// Rebase to the updated manifest contents. If a concurrent
	// conjoin in another process deleted files between our manifest
	// update and this rebase, re-read the manifest and retry.
	rebaseContents := updatedContents
	const maxRetries = 5
	for i := 0; ; i++ {
		var newTables *tableSet
		newTables, err = nbs.tables.rebase(ctx, rebaseContents.specs, sources, nbs.stats)
		if err != nil {
			if isTableFileNotFound(err) && i < maxRetries {
				ok, latest, ferr := nbs.manifest.ParseIfExists(ctx, nbs.stats, nil)
				if ferr != nil {
					return manifestContents{}, false, ferr
				}
				if ok {
					rebaseContents = latest
				}
				continue
			}
			return manifestContents{}, false, err
		}
		nbs.upstream = rebaseContents
		oldTables := nbs.tables
		nbs.tables = newTables
		nbs.retireTables(oldTables, nil)
		return rebaseContents, false, nil
	}
}

func (nbs *NomsBlockStore) UpdateManifestWithAppendix(ctx context.Context, updates map[hash.Hash]uint32, option ManifestAppendixOption) (ManifestInfo, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	sources, err := nbs.openChunkSourcesForManifestUpdateAndRebase(ctx, updates, nil)
	if err != nil {
		return manifestContents{}, err
	}
	// If these sources get added to the store, they will get cloned.
	// Either way, we want to close these instances when we are done.
	defer sources.sources.close()
	mi, _, err := nbs.updateManifestAddFiles(ctx, updates, &option, nil, sources.sources)
	return mi, err
}

func fromManifestAppendixOptionNewContents(upstream manifestContents, appendixSpecs []tableSpec, option ManifestAppendixOption) (manifestContents, error) {
	contents, upstreamAppendixSpecs := upstream.removeAppendixSpecs()
	switch option {
	case ManifestAppendixOption_Append:
		// append all appendix specs to contents.specs
		specs := append([]tableSpec{}, appendixSpecs...)
		specs = append(specs, upstreamAppendixSpecs...)
		contents.specs = append(specs, contents.specs...)

		// append all appendix specs to contents.appendix
		newAppendixSpecs := append([]tableSpec{}, upstreamAppendixSpecs...)
		contents.appendix = append(newAppendixSpecs, appendixSpecs...)

		contents.lock = generateLockHash(contents.root, contents.specs, contents.appendix, nil)
		return contents, nil
	case ManifestAppendixOption_Set:
		if len(appendixSpecs) < 1 {
			return contents, nil
		}

		// append new appendix specs to contents.specs
		// dropping all upstream appendix specs
		specs := append([]tableSpec{}, appendixSpecs...)
		contents.specs = append(specs, contents.specs...)

		// append new appendix specs to contents.appendix
		contents.appendix = append([]tableSpec{}, appendixSpecs...)

		contents.lock = generateLockHash(contents.root, contents.specs, contents.appendix, nil)
		return contents, nil
	default:
		return manifestContents{}, ErrUnsupportedManifestAppendixOption
	}
}

// OverwriteStoreManifest is a low level interface to completely replace the manifest contents
// of |store| with the supplied |root|, |tableFiles| and |appendixTableFiles|. It performs concurrency
// control on the existing |store| manifest, and can fail with |ErrConcurrentManifestWriteDuringOverwrite|
// if the |store|'s view is stale. If contents should be unconditionally replaced without regard for the existing
// contents, run this in a loop, rebasing |store| after each failure.
//
// Regardless of success or failure, |OverwriteStoreManifest| does *not* Rebase the |store|. The persisted
// manifest contents will have been updated, but nothing about the in-memory view of the |store| will reflect
// those updates. If |store| is Rebase'd, then the new upstream contents will be picked up.
//
// Extreme care should be taken when updating manifest contents through this interface. Logic typically
// assumes that stores grow monotonically unless the |gcGen| of a manifest changes. Since this interface
// cannot set |gcGen|, callers must ensure that calls to this function grow the store monotonically.
func OverwriteStoreManifest(ctx context.Context, store *NomsBlockStore, root hash.Hash, tableFiles map[hash.Hash]uint32, appendixTableFiles map[hash.Hash]uint32) (err error) {
	if err := store.ensureLoad(ctx); err != nil {
		return err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	contents := manifestContents{
		root:    root,
		nbfVers: store.upstream.nbfVers,
	}
	// Appendix table files should come first in specs
	for h, c := range appendixTableFiles {
		s := tableSpec{name: h, chunkCount: c}
		contents.appendix = append(contents.appendix, s)
		contents.specs = append(contents.specs, s)
	}
	for h, c := range tableFiles {
		s := tableSpec{name: h, chunkCount: c}
		contents.specs = append(contents.specs, s)
	}
	contents.lock = generateLockHash(contents.root, contents.specs, contents.appendix, nil)

	updatedContents, err := store.manifest.Update(ctx, store.fatalBehavior, store.upstream.lock, contents, store.stats, nil)
	if err != nil {
		return err
	}
	if updatedContents.lock != contents.lock {
		return ErrConcurrentManifestWriteDuringOverwrite
	}
	// We don't update |nbs.upstream| here since the tables have not been rebased
	return nil
}

func NewAWSStore(ctx context.Context, nbfVerStr string, table, ns, bucket string, s3 S3APIV2, ddb DynamoDBAPIV2, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	readRateLimiter := make(chan struct{}, 32)
	p := &awsTablePersister{
		s3:     s3,
		q:      q,
		rl:     readRateLimiter,
		bucket: bucket,
		ns:     ns,
		limits: awsLimits{defaultS3PartSize, minS3PartSize, maxS3PartSize},
	}
	mm := manifest(newDynamoManifest(table, ns, ddb))
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, inlineConjoiner{defaultMaxTables}, memTableSize, storeOpts...)
}

// NewGCSStore returns an nbs implementation backed by a GCSBlobstore
func NewGCSStore(ctx context.Context, nbfVerStr string, bucketName, path string, gcs *storage.Client, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	bs := blobstore.NewGCSBlobstore(gcs, bucketName, path)
	return NewBSStore(ctx, nbfVerStr, bs, memTableSize, q, storeOpts...)
}

// NewGCSStore returns an nbs implementation backed by a GCSBlobstore
func NewOCISStore(ctx context.Context, nbfVerStr string, bucketName, path string, provider common.ConfigurationProvider, client objectstorage.ObjectStorageClient, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	bs, err := blobstore.NewOCIBlobstore(ctx, provider, client, bucketName, path)
	if err != nil {
		return nil, err
	}

	return NewNoConjoinBSStore(ctx, nbfVerStr, bs, memTableSize, q, storeOpts...)
}

// NewGitStore returns an nbs implementation backed by a GitBlobstore.
func NewGitStore(ctx context.Context, nbfVerStr string, gitDir string, ref string, opts blobstore.GitBlobstoreOptions, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	// A Git remote may reject large blobs. To keep git-backed remotes broadly usable by default, enable
	// chunked-object writes with a conservative max part size unless the caller explicitly overrides it.
	if opts.MaxPartSize == 0 {
		opts.MaxPartSize = defaultGitBlobstoreMaxPartSize
	}

	bs, err := blobstore.NewGitBlobstoreWithOptions(gitDir, ref, opts)
	if err != nil {
		return nil, err
	}

	mm := manifest(blobstoreManifest{bs})
	p := &singleBlobBSPersister{bs: bs, q: q, blockSize: s3BlockSize}
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, inlineConjoiner{defaultMaxTables}, memTableSize, storeOpts...)
}

// NewNoConjoinGitStore returns an nbs implementation backed by a GitBlobstore, but disables conjoin.
// This can be useful for deployments where conjoin's table rewrite cost is undesirable.
func NewNoConjoinGitStore(ctx context.Context, nbfVerStr string, gitDir string, ref string, opts blobstore.GitBlobstoreOptions, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	if opts.MaxPartSize == 0 {
		opts.MaxPartSize = defaultGitBlobstoreMaxPartSize
	}

	bs, err := blobstore.NewGitBlobstoreWithOptions(gitDir, ref, opts)
	if err != nil {
		return nil, err
	}

	mm := manifest(blobstoreManifest{bs})
	p := &noConjoinBlobstorePersister{bs: bs, q: q, blockSize: s3BlockSize}
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, noopConjoiner{}, memTableSize, storeOpts...)
}

// NewBSStore returns an nbs implementation backed by a Blobstore
func NewBSStore(ctx context.Context, nbfVerStr string, bs blobstore.Blobstore, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	mm := manifest(blobstoreManifest{bs})

	p := &blobstorePersister{bs: bs, q: q, blockSize: s3BlockSize}
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, inlineConjoiner{defaultMaxTables}, memTableSize, storeOpts...)
}

// NewNoConjoinBSStore returns a nbs implementation backed by a Blobstore
func NewNoConjoinBSStore(ctx context.Context, nbfVerStr string, bs blobstore.Blobstore, memTableSize uint64, q MemoryQuotaProvider, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	mm := manifest(blobstoreManifest{bs})

	p := &noConjoinBlobstorePersister{bs: bs, q: q, blockSize: s3BlockSize}
	return newNomsBlockStore(ctx, nbfVerStr, mm, p, q, noopConjoiner{}, memTableSize, storeOpts...)
}

func NewLocalStore(ctx context.Context, nbfVerStr string, dir string, memTableSize uint64, q MemoryQuotaProvider, mmapArchiveIndexes bool, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	return newLocalStore(ctx, nbfVerStr, dir, memTableSize, defaultMaxTables, q, mmapArchiveIndexes, storeOpts...)
}

func newLocalStore(ctx context.Context, nbfVerStr string, dir string, memTableSize uint64, maxTables int, q MemoryQuotaProvider, mmapArchiveIndexes bool, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	if err := checkDir(dir); err != nil {
		return nil, err
	}
	ok, err := fileExists(filepath.Join(dir, chunkJournalAddr))
	if err != nil {
		return nil, err
	} else if ok {
		return nil, fmt.Errorf("cannot create NBS store for directory containing chunk journal: %s", dir)
	}

	m, err := getFileManifest(ctx, dir)
	if err != nil {
		return nil, err
	}
	p := newFSTablePersister(dir, q, mmapArchiveIndexes)
	if fm, ok := m.(fileManifest); ok {
		p.(*fsTablePersister).checkWritable = fm.checkLockFile
	}
	c := conjoinStrategy(inlineConjoiner{maxTables})

	return newNomsBlockStore(ctx, nbfVerStr, m, p, q, c, memTableSize, storeOpts...)
}

func NewLocalJournalingStore(ctx context.Context, nbfVers, dir string, q MemoryQuotaProvider, mmapArchiveIndexes bool, warningsCb func(error), storeOpts ...StoreOption) (*NomsBlockStore, error) {
	return NewLocalJournalingStoreWithOptions(ctx, nbfVers, dir, q, mmapArchiveIndexes, warningsCb, JournalingStoreOptions{}, storeOpts...)
}

// JournalingStoreOptions controls behavior of local journaling store creation.
type JournalingStoreOptions struct {
	// FailOnLockTimeout returns an error if the exclusive journal manifest lock cannot be acquired
	// within Dolt's internal lock timeout, instead of falling back to opening in read-only mode.
	FailOnLockTimeout bool

	// If true, instead of waiting a short time to try to acquire the lock, proceed immediately
	// as soon as the lock acquire has failed. This is useful to Dolt if some databases have
	// already been loaded in ExclusiveAccessMode_ReadOnly and there is no real reason to wait
	// around trying to get Exclusive mode if you fail on the first non-blocking flock call.
	SkipLockFileTimeout bool
}

func NewLocalJournalingStoreWithOptions(ctx context.Context, nbfVers, dir string, q MemoryQuotaProvider, mmapArchiveIndexes bool, warningsCb func(error), opts JournalingStoreOptions, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	if err := checkDir(dir); err != nil {
		return nil, err
	}

	timeout := lockFileTimeout
	if opts.SkipLockFileTimeout {
		timeout = 0
	}
	lock, staticAccessMode, err := newJournalLock(dir, timeout, opts.FailOnLockTimeout)
	if err != nil {
		return nil, err
	}

	nbs, err := newEmptyNomsBlockStore(defaultMemTableSize)
	if err != nil {
		if lock != nil {
			lock.Unlock()
			lock.Close()
		}
		return nil, err
	}
	nbs.staticAccessMode = staticAccessMode
	nbs.staticVersion = constants.FormatDoltString
	nbs.applyOptions(storeOpts)
	if nbfVers, err = nbs.journalFormat(dir, nbfVers); err != nil {
		if lock != nil {
			lock.Unlock()
			lock.Close()
		}
		return nil, err
	}
	nbs.loadThunk = func(ctx context.Context, loadIt bool) {
		if loadIt == false {
			if lock != nil {
				lock.Unlock()
				lock.Close()
			}
			return
		}
		m, err := newJournalManifest(ctx, dir, lock)
		if err != nil {
			nbs.loadErr = err
			if lock != nil {
				lock.Unlock()
				lock.Close()
			}
			return
		}
		p := newFSTablePersister(dir, q, mmapArchiveIndexes).(*fsTablePersister)
		nbs.configurePersister(p)

		// The NomsBlockStore is not constructed yet, so bootstrapping errors should fail store
		// creation rather than crash the process. Callers configure crash behavior afterwards
		// via SetFatalBehavior.
		journal, err := newChunkJournal(ctx, nbfVers, dir, m, p, dherrors.FatalBehaviorError, warningsCb)
		if err != nil {
			// *journalManifest exclusively owns the lock, if any, at this point.
			m.Close()
			nbs.loadErr = err
			return
		}

		// |journal| serves as both the tablePersister and (wrapped) the manifest.
		// The wrapper keeps the two roles' Close paths distinct: the persister path
		// closes the journal writer, while the manifest path releases the backing
		// manifest's file lock.
		mm := manifest(journalManifestWrapper{journal: journal})
		c := journalConjoiner{child: inlineConjoiner{defaultMaxTables}}

		nbs.manifest = mm
		nbs.persister = journal
		nbs.conjoiner = c
		nbs.tables = newTableSet(journal, q)
		nbs.upstream = manifestContents{nbfVers: nbfVers}

		if err = nbs.rebase(ctx); err != nil {
			journal.Close()
			mm.Close()
			nbs.loadErr = err
			return
		}
	}

	return nbs, nil
}

func checkDir(dir string) error {
	stat, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if !stat.IsDir() {
		return fmt.Errorf("path is not a directory: %s", dir)
	}
	return nil
}

func newEmptyNomsBlockStore(memTableSize uint64) (*NomsBlockStore, error) {
	if memTableSize == 0 {
		memTableSize = defaultMemTableSize
	}
	hasCache, err := lru.New2Q[hash.Hash, struct{}](hasCacheSize)
	if err != nil {
		return nil, err
	}
	nbs := &NomsBlockStore{
		memtableSz: memTableSize,
		hasCache:   hasCache,
		stats:      NewStats(),
		logger:     logrus.StandardLogger().WithField("pkg", "store.noms"),
	}
	nbs.gcCond = sync.NewCond(&nbs.mu)
	nbs.conjoinOpCond = sync.NewCond(&nbs.mu)
	return nbs, nil
}

func newNomsBlockStore(ctx context.Context, nbfVerStr string, m manifest, p tablePersister, q MemoryQuotaProvider, c conjoinStrategy, memTableSize uint64, storeOpts ...StoreOption) (*NomsBlockStore, error) {
	nbs, err := newEmptyNomsBlockStore(memTableSize)
	if err != nil {
		return nil, err
	}

	nbs.manifest = m
	nbs.persister = p
	nbs.conjoiner = c
	nbs.tables = newTableSet(p, q)
	nbs.upstream = manifestContents{nbfVers: nbfVerStr}
	nbs.applyOptions(storeOpts)

	t1 := time.Now()
	defer nbs.stats.OpenLatency.SampleTimeSince(t1)

	if err = nbs.rebase(ctx); err != nil {
		return nil, err
	}

	return nbs, nil
}

// isTableFileNotFound returns true if the error indicates a table file
// could not be opened because it no longer exists on disk. This can
// happen when a concurrent process (e.g. a push to a file remote)
// conjoins and cleans up table files between our manifest read and
// our attempt to open them.
func isTableFileNotFound(err error) bool {
	return errors.Is(err, ErrTableFileNotFound) || os.IsNotExist(err)
}

// Sets logging fields for the logger used by this store.
func (nbs *NomsBlockStore) AppendLoggerFields(fields logrus.Fields) {
	nbs.logger = nbs.logger.WithFields(fields)
}

func (nbs *NomsBlockStore) SetFatalBehavior(behavior dherrors.FatalBehavior) {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	nbs.fatalBehavior = behavior
}

// waitForGC blocks until the GC cycle identified by |cycle| completes or
// a new cycle begins. Called with nbs.mu held. The caller must pass the
// value of nbs.gcCycleCounter that was current when the keeper rejected
// the operation. This prevents a goroutine from being trapped across GC
// cycle boundaries: if a new cycle starts before the goroutine
// reacquires nbs.mu, it will observe gcCycleCounter != cycle and return
// immediately, allowing the caller to re-evaluate the new cycle's
// keeper.
func (nbs *NomsBlockStore) waitForGC(ctx context.Context, cycle uint64) error {
	if !nbs.gcInProgress || nbs.gcCycleCounter != cycle {
		return ctx.Err()
	}
	defer nbs.broadcastOnCancel(ctx)()
	for nbs.gcInProgress && nbs.gcCycleCounter == cycle && ctx.Err() == nil {
		nbs.gcCond.Wait()
	}
	return ctx.Err()
}

// broadcastOnCancel broadcasts |nbs.gcCond| when |ctx| is cancelled. A
// sync.Cond wait cannot select on a context, so without this a wait
// whose predicate includes |ctx.Err()| sleeps until something else
// broadcasts.
//
// The broadcast takes |nbs.mu| so that it cannot land between a waiter
// checking its predicate and its call to Wait, where it would find
// nobody parked and be lost.
//
// The returned func ends the watch. It does not wait for a broadcast
// already in progress, so it is safe to call with |nbs.mu| held.
func (nbs *NomsBlockStore) broadcastOnCancel(ctx context.Context) func() bool {
	return context.AfterFunc(ctx, func() {
		nbs.mu.Lock()
		defer nbs.mu.Unlock()
		nbs.gcCond.Broadcast()
	})
}

func (nbs *NomsBlockStore) Put(ctx context.Context, c chunks.Chunk, getAddrs chunks.InsertAddrsCurry) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	return nbs.putChunk(ctx, c, getAddrs, nbs.refCheck)
}

func (nbs *NomsBlockStore) putChunk(ctx context.Context, c chunks.Chunk, getAddrs chunks.InsertAddrsCurry, checker refCheck) error {
	t1 := time.Now()

	success, err := nbs.addChunk(ctx, c, getAddrs, checker)
	if err != nil {
		return err
	} else if !success {
		return errors.New("failed to add chunk")
	}
	atomic.AddUint64(&nbs.putCount, 1)

	nbs.stats.PutLatency.SampleTimeSince(t1)

	return nil
}

// When we have chunks with dangling references in our memtable, we have to
// throw away the entire memtable.
func (nbs *NomsBlockStore) handlePossibleDanglingRefError(err error) {
	if errors.Is(err, ErrDanglingRef) {
		nbs.memtable = nil
	}
}

// Writes to a Dolt database typically involve mutating some tuple maps and
// then mutating the top-level address map which points to all the branch heads
// and working sets. Each internal node of the address map can have many
// references and many of them typically change quite slowly. We keep a cache
// of recently written references which we know are in the database so that we
// don't have to check the table file indexes for these  chunks when we write
// references to them again in the near future.
//
// This cache needs to be treated in a principled manner. The integrity checks
// that we run against the a set of chunks we are attempting to write consider
// the to-be-written chunks themselves as also being in the database. This is
// correct, assuming that all the chunks are written at the same time. However,
// we should not add the results of those presence checks to the cache until
// those chunks actually land in the database.
func (nbs *NomsBlockStore) addPendingRefsToHasCache() {
	for _, e := range nbs.memtable.pendingRefs {
		if e.has {
			nbs.hasCache.Add(*e.a, struct{}{})
		}
	}
}

func (nbs *NomsBlockStore) addChunk(ctx context.Context, ch chunks.Chunk, getAddrs chunks.InsertAddrsCurry, checker refCheck) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := nbs.checkWrite(); err != nil {
		return false, err
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()

	retry := true
	var addChunkRes addChunkResult
	for retry {
		retry = false
		if nbs.memtable == nil {
			nbs.memtable = newMemTable(nbs.memtableSz)
		}

		addChunkRes = nbs.memtable.addChunk(ch.Hash(), ch.Data())
		if addChunkRes == chunkNotAdded {
			ts, gcb, err := nbs.tables.append(ctx, nbs.fatalBehavior, nbs.memtable, checker, nbs.keeperFunc, nbs.hasCache, nbs.stats)
			if err != nil {
				nbs.handlePossibleDanglingRefError(err)
				return false, err
			}
			if gcb == gcBehavior_Block {
				retry = true
				if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
					return false, err
				}
				continue
			}
			nbs.addPendingRefsToHasCache()
			nbs.tables = ts
			nbs.memtable = newMemTable(nbs.memtableSz)
			addChunkRes = nbs.memtable.addChunk(ch.Hash(), ch.Data())
		}
		if addChunkRes == chunkAdded || addChunkRes == chunkExists {
			if nbs.keeperFunc != nil && nbs.keeperFunc(ch.Hash()) {
				retry = true
				if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
					return false, err
				}
				continue
			}
		}
		if addChunkRes == chunkAdded {
			nbs.memtable.addGetChildRefs(getAddrs(ch))
		}
	}

	return addChunkRes == chunkAdded || addChunkRes == chunkExists, nil
}

// refCheck checks that no dangling references are being committed.
type refCheck func(reqs []hasRecord) (hash.HashSet, error)

func (nbs *NomsBlockStore) errorIfDangling(root hash.Hash, checker refCheck) error {
	if !root.IsEmpty() {
		if _, ok := nbs.hasCache.Get(root); !ok {
			var hr [1]hasRecord
			hr[0].a = &root
			hr[0].prefix = root.Prefix()
			absent, err := checker(hr[:])
			if err != nil {
				return err
			} else if absent.Size() > 0 {
				return fmt.Errorf("%w: found dangling references to %s", ErrDanglingRef, absent.String())
			}
			nbs.hasCache.Add(root, struct{}{})
		}
	}
	return nil
}

func (nbs *NomsBlockStore) Get(ctx context.Context, h hash.Hash) (chunks.Chunk, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return chunks.Chunk{}, err
	}
	valctx.ValidateContext(ctx)
	ctx, span := tracer.Start(ctx, "nbs.Get")
	defer span.End()

	t1 := time.Now()
	defer func() {
		nbs.stats.GetLatency.SampleTimeSince(t1)
		nbs.stats.ChunksPerGet.Sample(1)
	}()

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	for {
		nbs.mu.Lock()
		if err := nbs.waitForGCInstall(ctx); err != nil {
			nbs.mu.Unlock()
			return chunks.EmptyChunk, err
		}
		if nbs.closed {
			nbs.mu.Unlock()
			return chunks.EmptyChunk, chunks.ErrStoreClosed
		}
		if nbs.memtable != nil {
			data, gcb, err := nbs.memtable.get(ctx, h, nbs.keeperFunc, nbs.stats)
			if err != nil {
				nbs.mu.Unlock()
				return chunks.EmptyChunk, err
			}
			if gcb == gcBehavior_Block {
				err = nbs.waitForGC(ctx, nbs.gcCycleCounter)
				nbs.mu.Unlock()
				if err != nil {
					return chunks.EmptyChunk, err
				}
				continue
			}
			if data != nil {
				nbs.mu.Unlock()
				return chunks.NewChunkWithHash(h, data), nil
			}
		}
		keeper, endRead, cycle := nbs.beginRead()
		tables = nbs.tables
		tables.acquire()
		nbs.mu.Unlock()

		data, gcb, err := tables.get(ctx, h, keeper, nbs.stats)
		needsContinue, tables, err = nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, err)
		if err != nil {
			return chunks.EmptyChunk, err
		}
		if needsContinue {
			continue
		}

		if data != nil {
			return chunks.NewChunkWithHash(h, data), nil
		}
		return chunks.EmptyChunk, nil
	}
}

func (nbs *NomsBlockStore) GetMany(ctx context.Context, hashes hash.HashSet, found func(context.Context, *chunks.Chunk)) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	ctx, span := tracer.Start(ctx, "nbs.GetMany", trace.WithAttributes(attribute.Int("num_hashes", len(hashes))))
	defer span.End()
	return nbs.getManyWithFunc(ctx, hashes, gcDependencyMode_TakeDependency,
		func(ctx context.Context, cr chunkReader, eg *errgroup.Group, reqs []getRecord, keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
			return cr.getMany(ctx, eg, reqs, found, keeper, nbs.stats)
		},
	)
}

func (nbs *NomsBlockStore) GetManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker)) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	return nbs.getManyCompressed(ctx, hashes, found, gcDependencyMode_TakeDependency)
}

func (nbs *NomsBlockStore) getManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker), gcDepMode gcDependencyMode) error {
	ctx, span := tracer.Start(ctx, "nbs.GetManyCompressed", trace.WithAttributes(attribute.Int("num_hashes", len(hashes))))
	defer span.End()
	return nbs.getManyWithFunc(ctx, hashes, gcDepMode,
		func(ctx context.Context, cr chunkReader, eg *errgroup.Group, reqs []getRecord, keeper keeperF, stats *Stats) (bool, gcBehavior, error) {
			return cr.getManyCompressed(ctx, eg, reqs, found, keeper, nbs.stats)
		},
	)
}

func (nbs *NomsBlockStore) getManyWithFunc(
	ctx context.Context,
	hashes hash.HashSet,
	gcDepMode gcDependencyMode,
	getManyFunc func(ctx context.Context, cr chunkReader, eg *errgroup.Group, reqs []getRecord, keeper keeperF, stats *Stats) (bool, gcBehavior, error),
) error {
	if len(hashes) == 0 {
		return nil
	}

	t1 := time.Now()
	defer func() {
		nbs.stats.GetLatency.SampleTimeSince(t1)
		nbs.stats.ChunksPerGet.Sample(uint64(len(hashes)))
	}()

	reqs := toGetRecords(hashes)

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	const ioParallelism = 16
	for {
		nbs.mu.Lock()
		if err := nbs.waitForGCInstall(ctx); err != nil {
			nbs.mu.Unlock()
			return err
		}
		if nbs.closed {
			nbs.mu.Unlock()
			return chunks.ErrStoreClosed
		}
		if nbs.memtable != nil {
			// Read with |nbs.mu| held, so there is no unlocked read
			// to register.
			keeper := nbs.keeperFunc
			cycle := nbs.gcCycleCounter
			if gcDepMode == gcDependencyMode_NoDependency {
				keeper = nil
			}
			// nbs.mt does not use the errgroup parameter, which we pass at |nil| here.
			remaining, gcb, err := getManyFunc(ctx, nbs.memtable, nil, reqs, keeper, nbs.stats)
			if err != nil {
				nbs.mu.Unlock()
				return err
			}
			if gcb == gcBehavior_Block {
				err = nbs.waitForGC(ctx, cycle)
				nbs.mu.Unlock()
				if err != nil {
					return err
				}
				continue
			}
			if !remaining {
				nbs.mu.Unlock()
				return nil
			}
		}
		keeper, endRead, cycle := nbs.beginRead()
		if gcDepMode == gcDependencyMode_NoDependency {
			keeper = nil
		}
		tables = nbs.tables
		tables.acquire()
		nbs.mu.Unlock()

		gcb, err := func() (gcBehavior, error) {
			eg, ctx := errgroup.WithContext(ctx)
			eg.SetLimit(ioParallelism)
			_, gcb, err := getManyFunc(ctx, tables, eg, reqs, keeper, nbs.stats)
			return gcb, errors.Join(err, eg.Wait())
		}()
		needsContinue, tables, err = nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, err)
		if err != nil {
			return err
		}
		if needsContinue {
			continue
		}

		return nil
	}
}

func toGetRecords(hashes hash.HashSet) []getRecord {
	reqs := make([]getRecord, len(hashes))
	idx := 0
	for h := range hashes {
		reqs[idx] = getRecord{
			a:      &h,
			prefix: h.Prefix(),
		}
		idx++
	}

	sort.Sort(getRecordByPrefix(reqs))
	return reqs
}

func (nbs *NomsBlockStore) Count(ctx context.Context) (uint32, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return 0, err
	}
	count, tables, err := func() (count uint32, tables chunkReader, err error) {
		nbs.mu.RLock()
		defer nbs.mu.RUnlock()
		if nbs.closed {
			return 0, nil, chunks.ErrStoreClosed
		}
		if nbs.memtable != nil {
			count = nbs.memtable.count()
		}

		return count, nbs.tables, nil
	}()
	if err != nil {
		return 0, err
	}

	return count + tables.count(), nil
}

func (nbs *NomsBlockStore) Has(ctx context.Context, h hash.Hash) (bool, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return false, err
	}
	valctx.ValidateContext(ctx)
	t1 := time.Now()
	defer func() {
		nbs.stats.HasLatency.SampleTimeSince(t1)
		nbs.stats.AddressesPerHas.Sample(1)
	}()

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	for {
		nbs.mu.Lock()
		if err := nbs.waitForGCInstall(ctx); err != nil {
			nbs.mu.Unlock()
			return false, err
		}
		if nbs.closed {
			nbs.mu.Unlock()
			return false, chunks.ErrStoreClosed
		}
		if nbs.memtable != nil {
			has, gcb, err := nbs.memtable.has(h, nbs.keeperFunc)
			if err != nil {
				nbs.mu.Unlock()
				return false, err
			}
			if gcb == gcBehavior_Block {
				err = nbs.waitForGC(ctx, nbs.gcCycleCounter)
				nbs.mu.Unlock()
				if err != nil {
					return false, err
				}
				continue
			}
			if has {
				nbs.mu.Unlock()
				return true, nil
			}
		}
		keeper, endRead, cycle := nbs.beginRead()
		tables = nbs.tables
		tables.acquire()
		nbs.mu.Unlock()

		has, gcb, err := tables.has(h, keeper)
		needsContinue, tables, err = nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, err)
		if err != nil {
			return false, err
		}
		if needsContinue {
			continue
		}

		return has, nil
	}
}

func (nbs *NomsBlockStore) HasMany(ctx context.Context, hashes hash.HashSet) (hash.HashSet, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	return nbs.hasManyDep(ctx, hashes, gcDependencyMode_TakeDependency)
}

func (nbs *NomsBlockStore) hasManyDep(ctx context.Context, hashes hash.HashSet, gcDepMode gcDependencyMode) (hash.HashSet, error) {
	if hashes.Size() == 0 {
		return nil, nil
	}

	t1 := time.Now()
	defer func() {
		nbs.stats.HasLatency.SampleTimeSince(t1)
		nbs.stats.AddressesPerHas.SampleLen(hashes.Size())
	}()

	var tables *tableSet
	defer func() {
		if tables != nil {
			tables.release()
		}
	}()
	var needsContinue bool
	for {
		reqs := toHasRecords(hashes)

		nbs.mu.Lock()
		if err := nbs.waitForGCInstall(ctx); err != nil {
			nbs.mu.Unlock()
			return nil, err
		}
		if nbs.closed {
			nbs.mu.Unlock()
			return nil, chunks.ErrStoreClosed
		}
		if nbs.memtable != nil {
			// Read with |nbs.mu| held, so there is no unlocked read
			// to register.
			keeper := nbs.keeperFunc
			cycle := nbs.gcCycleCounter
			if gcDepMode == gcDependencyMode_NoDependency {
				keeper = nil
			}
			remaining, gcb, err := nbs.memtable.hasMany(reqs, keeper)
			if err != nil {
				nbs.mu.Unlock()
				return nil, err
			}
			if gcb == gcBehavior_Block {
				err = nbs.waitForGC(ctx, cycle)
				nbs.mu.Unlock()
				if err != nil {
					return nil, err
				}
				continue
			}
			if !remaining {
				nbs.mu.Unlock()
				return hash.HashSet{}, nil
			}
		}
		keeper, endRead, cycle := nbs.beginRead()
		if gcDepMode == gcDependencyMode_NoDependency {
			keeper = nil
		}
		tables = nbs.tables
		tables.acquire()
		nbs.mu.Unlock()

		remaining, gcb, err := tables.hasMany(reqs, keeper)
		needsContinue, tables, err = nbs.handleUnlockedRead(ctx, gcb, true, endRead, tables, cycle, err)
		if err != nil {
			return nil, err
		}
		if needsContinue {
			continue
		}

		if !remaining {
			return hash.HashSet{}, nil
		}

		absent := hash.HashSet{}
		for _, r := range reqs {
			if !r.has {
				absent.Insert(*r.a)
			}
		}
		return absent, nil
	}
}

// Operates a lot like |hasMany|, but without locking and without
// taking read dependencies on the checked references. Should only be
// used for the sanity checking on references for written chunks.
func (nbs *NomsBlockStore) refCheck(reqs []hasRecord) (hash.HashSet, error) {
	if nbs.memtable != nil {
		remaining, _, err := nbs.memtable.hasMany(reqs, nil)
		if err != nil {
			return nil, err
		}
		if !remaining {
			return hash.HashSet{}, nil
		}
	}

	remaining, _, err := nbs.tables.hasMany(reqs, nil)
	if err != nil {
		return nil, err
	}
	if !remaining {
		return hash.HashSet{}, nil
	}

	absent := hash.HashSet{}
	for _, r := range reqs {
		if !r.has {
			absent.Insert(*r.a)
		}
	}
	return absent, nil
}

func toHasRecords(hashes hash.HashSet) []hasRecord {
	reqs := make([]hasRecord, len(hashes))
	idx := 0
	for h := range hashes {
		reqs[idx] = hasRecord{
			a:      &h,
			prefix: h.Prefix(),
			order:  idx,
		}
		idx++
	}

	sort.Sort(hasRecordByPrefix(reqs))
	return reqs
}

func (nbs *NomsBlockStore) Rebase(ctx context.Context) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return chunks.ErrStoreClosed
	}
	return nbs.rebase(ctx)
}

func (nbs *NomsBlockStore) rebase(ctx context.Context) error {
	const maxRetries = 5
	for i := 0; ; i++ {
		exists, contents, err := nbs.manifest.ParseIfExists(ctx, nbs.stats, nil)
		if err != nil {
			return err
		}
		if err = nbs.checkManifest(exists, contents); err != nil {
			return err
		}
		if !exists {
			return nil
		}
		if contents.lock == nbs.upstream.lock {
			// short-circuit if manifest is unchanged
			return nil
		}
		newTables, err := nbs.tables.rebase(ctx, contents.specs, nil, nbs.stats)
		if err != nil {
			if isTableFileNotFound(err) && i < maxRetries {
				continue
			}
			return err
		}
		nbs.upstream = contents
		oldTables := nbs.tables
		nbs.tables = newTables
		nbs.retireTables(oldTables, nil)
		return nil
	}
}

func (nbs *NomsBlockStore) Root(ctx context.Context) (hash.Hash, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return hash.Hash{}, err
	}
	valctx.ValidateContext(ctx)
	nbs.mu.RLock()
	defer nbs.mu.RUnlock()
	if nbs.closed {
		return hash.Hash{}, chunks.ErrStoreClosed
	}
	return nbs.upstream.root, nil
}

func (nbs *NomsBlockStore) Commit(ctx context.Context, current, last hash.Hash) (success bool, err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return false, err
	}
	valctx.ValidateContext(ctx)
	return nbs.commit(ctx, current, last, nbs.refCheck)
}

func (nbs *NomsBlockStore) commit(ctx context.Context, current, last hash.Hash, checker refCheck) (success bool, err error) {
	t1 := time.Now()
	defer nbs.stats.CommitLatency.SampleTimeSince(t1)

	nbs.mu.Lock()
	defer nbs.mu.Unlock()

	anyPossiblyNovelChunks := nbs.memtable != nil || len(nbs.tables.novel) > 0

	if !anyPossiblyNovelChunks && current == last {
		err := nbs.rebase(ctx)
		if err != nil {
			return false, err
		}
		return true, nil
	}

	for {
		if err := nbs.updateManifest(ctx, current, last, checker); err == nil {
			return true, nil
		} else if err == errOptimisticLockFailedRoot || err == errLastRootMismatch {
			return false, nil
		} else if err != errOptimisticLockFailedTables && err != errWaitedForGC {
			return false, err
		}
	}
}

var (
	errLastRootMismatch           = fmt.Errorf("last does not match nbs.Root()")
	errOptimisticLockFailedRoot   = fmt.Errorf("root moved")
	errOptimisticLockFailedTables = fmt.Errorf("tables changed")
	errReadOnlyManifest           = fmt.Errorf("cannot update manifest: database is read only")
	errWaitedForGC                = fmt.Errorf("released lock to wait for gc")
)

// callers must acquire lock |nbs.mu|
func (nbs *NomsBlockStore) updateManifest(ctx context.Context, current, last hash.Hash, checker refCheck) error {
	if nbs.upstream.root != last {
		return errLastRootMismatch
	}

	// The GC in progress must see |current| before it is published. Waiting
	// for a GC releases |nbs.mu|, after which the root can have moved and a
	// new GC can have started, so every wait below returns errWaitedForGC and
	// the caller retries from the top.
	if nbs.keeperFunc != nil && nbs.keeperFunc(current) {
		if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
			return err
		}
		return errWaitedForGC
	}

	handleOptimisticLockFailure := func(upstream manifestContents) error {
		if err := nbs.checkManifest(true, upstream); err != nil {
			return err
		}
		newTables, err := nbs.tables.rebase(ctx, upstream.specs, nil, nbs.stats)
		if err != nil {
			return err
		}

		nbs.upstream = upstream
		oldTables := nbs.tables
		nbs.tables = newTables
		nbs.retireTables(oldTables, nil)

		if last != upstream.root {
			return errOptimisticLockFailedRoot
		}
		return errOptimisticLockFailedTables
	}

	if nbs.memtable != nil && nbs.memtable.count() > 0 {
		ts, gcb, err := nbs.tables.append(ctx, nbs.fatalBehavior, nbs.memtable, checker, nbs.keeperFunc, nbs.hasCache, nbs.stats)
		if err != nil {
			nbs.handlePossibleDanglingRefError(err)
			return err
		}
		if gcb == gcBehavior_Block {
			if err := nbs.waitForGC(ctx, nbs.gcCycleCounter); err != nil {
				return err
			}
			return errWaitedForGC
		}
		nbs.addPendingRefsToHasCache()
		nbs.tables, nbs.memtable = ts, nil
	}

	err := nbs.startConjoinIfRequired(ctx)
	if err != nil {
		return err
	}

	// check for dangling reference to the new root
	if err = nbs.errorIfDangling(current, checker); err != nil {
		nbs.handlePossibleDanglingRefError(err)
		return err
	}

	specs, err := nbs.tables.toSpecs()
	if err != nil {
		return err
	}

	// ensure we don't drop appendices on commit
	var appendixSpecs []tableSpec
	if nbs.upstream.appendix != nil && len(nbs.upstream.appendix) > 0 {
		appendixSet := nbs.upstream.getAppendixSet()

		filtered := make([]tableSpec, 0, len(specs))
		for _, s := range specs {
			if _, present := appendixSet[s.name]; !present {
				filtered = append(filtered, s)
			}
		}

		_, appendixSpecs = nbs.upstream.removeAppendixSpecs()
		prepended := append([]tableSpec{}, appendixSpecs...)
		specs = append(prepended, filtered...)
	}

	newContents := manifestContents{
		nbfVers:  nbs.upstream.nbfVers,
		root:     current,
		lock:     generateLockHash(current, specs, appendixSpecs, nil),
		gcGen:    nbs.upstream.gcGen,
		specs:    specs,
		appendix: appendixSpecs,
	}

	upstream, err := nbs.manifest.Update(ctx, nbs.fatalBehavior, nbs.upstream.lock, newContents, nbs.stats, nil)
	if err != nil {
		return err
	}

	if newContents.lock != upstream.lock {
		// Optimistic lock failure. Someone else moved to the root, the set of tables, or both out from under us.
		return handleOptimisticLockFailure(upstream)
	}

	newTables, err := nbs.tables.flatten(ctx)
	if err != nil {
		return err
	}

	nbs.upstream = newContents
	nbs.tables = newTables

	return nil
}

func (nbs *NomsBlockStore) Version() string {
	if nbs.staticVersion != "" {
		return nbs.staticVersion
	}
	nbs.mu.RLock()
	defer nbs.mu.RUnlock()
	return nbs.upstream.nbfVers
}

func (nbs *NomsBlockStore) AccessMode() chunks.ExclusiveAccessMode {
	if nbs.loadThunk != nil {
		return nbs.staticAccessMode
	}
	return nbs.persister.AccessMode()
}

// Close releases the store's resources. Later calls wait for the first
// to finish, then return nil.
func (nbs *NomsBlockStore) Close() error {
	nbs.closeMu.Lock()
	defer nbs.closeMu.Unlock()
	if nbs.loadThunk != nil {
		loaded := true
		nbs.loadOnce.Do(func() {
			nbs.loadThunk(context.Background(), false)
			loaded = false
			// An unloaded store has no persister to close.
			nbs.mu.Lock()
			nbs.closed = true
			nbs.mu.Unlock()
		})
		if !loaded || nbs.loadErr != nil {
			return nil
		}
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return nil
	}
	nbs.closed = true
	for nbs.conjoinOp != nil {
		nbs.conjoinOpCond.Wait()
	}
	err := nbs.persister.Close()
	if err != nil {
		err = dherrors.Fatalf(nbs.fatalBehavior, "%w: fatal error closing table persister", err)
	}
	// Close the manifest after the persister. For a journaling store the
	// persister (the journal) flushes the latest root to the backing manifest
	// during its Close, and the manifest Close then releases the backing
	// manifest's file lock.
	if merr := nbs.manifest.Close(); merr != nil {
		err = errors.Join(err, dherrors.Fatalf(nbs.fatalBehavior, "%w: fatal error closing manifest", merr))
	}
	err = errors.Join(err, nbs.tables.close())
	// So that Close returns with every source closed, wait for retired
	// table sets as well, as their last unlocked reads finish.
	nbs.pendingTableSetCloses.Wait()
	return err
}

func (nbs *NomsBlockStore) Teardown(ctx context.Context) error {
	return nbs.persister.Teardown(ctx)
}

func (nbs *NomsBlockStore) Stats() interface{} {
	return nbs.stats.Clone()
}

func (nbs *NomsBlockStore) StatsSummary() string {
	if err := nbs.ensureLoad(context.TODO()); err != nil {
		return "failed to load"
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	cnt := nbs.tables.count()
	physLen, _ := nbs.tables.physicalLen()
	return fmt.Sprintf("Root: %s; Chunk Count %d; Physical Bytes %s", nbs.upstream.root, cnt, humanize.Bytes(physLen))
}

// tableFile is our implementation of TableFile.
type tableFile struct {
	info        TableSpecInfo
	open        func(ctx context.Context) (io.ReadCloser, uint64, error)
	suffix      string
	splitOffset uint64
}

// LocationPrefix
func (tf tableFile) LocationPrefix() string {
	return ""
}

func (tf tableFile) LocationSuffix() string {
	return tf.suffix
}

// FileID gets the id of the file
func (tf tableFile) FileID() string {
	return tf.info.GetName()
}

// NumChunks returns the number of chunks in a table file
func (tf tableFile) NumChunks() int {
	return int(tf.info.GetChunkCount())
}

func (tf tableFile) SplitOffset() uint64 { return tf.splitOffset }

// Open returns an io.ReadCloser which can be used to read the bytes of a table file and the content length in bytes.
func (tf tableFile) Open(ctx context.Context) (io.ReadCloser, uint64, error) {
	return tf.open(ctx)
}

// Sources retrieves the current root hash, a list of all table files (which may include appendix tablefiles),
// and a second list of only the appendix table files
func (nbs *NomsBlockStore) Sources(ctx context.Context) (chunks.TableFileSources, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return chunks.TableFileSources{}, err
	}
	valctx.ValidateContext(ctx)
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return chunks.TableFileSources{}, chunks.ErrStoreClosed
	}

	// This is our local view. Callers are responsible for Rebase() if they need it.
	contents := nbs.upstream

	css, err := nbs.chunkSourcesByAddr()
	if err != nil {
		return chunks.TableFileSources{}, err
	}

	appendixTableFiles, err := getTableFiles(css, nbs.fatalBehavior, contents, contents.NumAppendixSpecs(), func(mc manifestContents, idx int) tableSpec {
		return mc.getAppendixSpec(idx)
	})
	if err != nil {
		return chunks.TableFileSources{}, err
	}

	allTableFiles, err := getTableFiles(css, nbs.fatalBehavior, contents, contents.NumTableSpecs(), func(mc manifestContents, idx int) tableSpec {
		return mc.getSpec(idx)
	})
	if err != nil {
		return chunks.TableFileSources{}, err
	}

	return chunks.TableFileSources{
		Root:               contents.GetRoot(),
		TableFiles:         allTableFiles,
		AppendixTableFiles: appendixTableFiles,
	}, nil
}

func getTableFiles(css map[hash.Hash]chunkSource, behavior dherrors.FatalBehavior, contents manifestContents, numSpecs int, specFunc func(mc manifestContents, idx int) tableSpec) ([]chunks.TableFile, error) {
	tableFiles := make([]chunks.TableFile, 0)
	if numSpecs == 0 {
		return tableFiles, nil
	}
	for i := 0; i < numSpecs; i++ {
		info := specFunc(contents, i)
		cs, ok := css[info.name]
		if !ok {
			return nil, ErrSpecWithoutChunkSource
		}

		tableFiles = append(tableFiles, newTableFile(cs, info, behavior))
	}
	return tableFiles, nil
}

func newTableFile(cs chunkSource, info tableSpec, behavior dherrors.FatalBehavior) tableFile {
	sfx := ""
	dataOffset := uint64(0)
	if a, ok := cs.(*archiveChunkSource); ok {
		sfx = ArchiveFileSuffix
		dataSpan := a.aRdr.footer.dataSpan()
		dataOffset = dataSpan.length
	}
	dataOffset = tableFileSplitOffset(cs, dataOffset)

	return tableFile{
		info: info,
		open: func(ctx context.Context) (io.ReadCloser, uint64, error) {
			r, s, err := cs.reader(ctx, behavior)
			if err != nil {
				return nil, 0, err
			}
			return r, s, nil
		},
		suffix:      sfx,
		splitOffset: dataOffset,
	}
}

func (nbs *NomsBlockStore) Size(ctx context.Context) (uint64, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return 0, err
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return 0, chunks.ErrStoreClosed
	}

	size := uint64(0)
	for _, cs := range nbs.tables.upstream {
		size += cs.currentSize()
	}
	for _, cs := range nbs.tables.novel {
		size += cs.currentSize()
	}

	return size, nil
}

func (nbs *NomsBlockStore) chunkSourcesByAddr() (map[hash.Hash]chunkSource, error) {
	css := make(map[hash.Hash]chunkSource, len(nbs.tables.upstream)+len(nbs.tables.novel))
	for _, cs := range nbs.tables.upstream {
		css[cs.hash()] = cs
	}
	for _, cs := range nbs.tables.novel {
		css[cs.hash()] = cs
	}
	return css, nil

}

func (nbs *NomsBlockStore) SupportedOperations(ctx context.Context) (chunks.TableFileStoreOps, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return chunks.TableFileStoreOps{}, err
	}
	var ok bool
	_, ok = nbs.persister.(tableFilePersister)

	return chunks.TableFileStoreOps{
		CanRead:  true,
		CanWrite: ok,
		CanPrune: ok,
		CanGC:    ok,
	}, nil
}

func (nbs *NomsBlockStore) Path(ctx context.Context) (string, bool, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return "", false, err
	}
	if tfp, ok := nbs.persister.(tableFilePersister); ok {
		switch p := tfp.(type) {
		case *fsTablePersister, *ChunkJournal:
			return p.Path(), true, nil
		default:
			return "", false, nil
		}
	}
	return "", false, nil
}

// WriteTableFile will read a table file from the provided reader and write it to the TableFileStore
func (nbs *NomsBlockStore) WriteTableFile(ctx context.Context, fileName string, splitOffset uint64, numChunks int, _ []byte, getRd func() (io.ReadCloser, uint64, error)) (io.Closer, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	tfp, ok := nbs.persister.(tableFilePersister)
	if !ok {
		return nil, errors.New("runtime error: table file persister required for WriteTableFile")
	}

	r, sz, err := getRd()
	if err != nil {
		return nil, err
	}
	defer r.Close()

	if splitOffset == 0 && !strings.HasSuffix(fileName, ArchiveFileSuffix) && !nbs.encrypted() {
		splitOffset = tableTailOffset(sz, uint32(numChunks))
	}

	// CopyTableFile can cope with a 0 splitOffset.
	pending, err := tfp.CopyTableFile(ctx, r, fileName, sz, splitOffset)
	if err != nil {
		return nil, err
	}
	return pending, nil
}

// AddTableFilesToManifest adds table files to the manifest
func (nbs *NomsBlockStore) AddTableFilesToManifest(ctx context.Context, fileIdToNumChunks map[string]int, getAddrs chunks.InsertAddrsCurry) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	return nbs.addTableFilesToManifest(ctx, fileIdToNumChunks, getAddrs, nbs.refCheck, nil)
}

// A small helper which returns a composite refCheck function combining |base| and a |hasMany| call against each source in |css|.
func getRefCheck(nbs *NomsBlockStore, base func([]hasRecord) (hash.HashSet, error), css chunkSourceSet) func([]hasRecord) (hash.HashSet, error) {
	if base == nil {
		return nil
	}
	return func(recs []hasRecord) (hash.HashSet, error) {
		nbs.mu.Lock()
		absent, err := base(recs)
		nbs.mu.Unlock()
		if err != nil {
			return nil, err
		}
		if len(absent) == 0 {
			return nil, nil
		}

		// Still some missing. Check the chunkSourceSet.
		for _, cs := range css {
			remaining, _, err := cs.hasMany(recs, nil)
			if err != nil {
				return nil, err
			}
			if !remaining {
				return nil, nil
			}
		}

		ret := hash.HashSet{}
		for _, r := range recs {
			if !r.has {
				ret.Insert(*r.a)
			}
		}
		return ret, nil
	}
}

var ErrChunkHashMismatch = errors.New("chunk data does not hash to its address")

// For each chunk in sources, check that its data hashes to its address, then
// walk all its addresses with |getAddrs| and ensure that none are missing from
// a call to |refCheck|.
func refCheckAllSources(ctx context.Context, getAddrs chunks.InsertAddrsCurry, refCheck func([]hasRecord) (hash.HashSet, error), sources chunkSourceSet, stats *Stats) error {
	if refCheck == nil {
		return nil
	}
	var checkErr error
	// TODO: Bigger batching.
	checkDeps := func(c chunks.Chunk) {
		if checkErr != nil {
			return
		}
		if actual := hash.Of(c.Data()); actual != c.Hash() {
			checkErr = fmt.Errorf("cannot add table files: %w: chunk %s hashes to %s", ErrChunkHashMismatch, c.Hash(), actual)
			return
		}
		addrs := make(hash.HashSet)
		getAddrs(c)(ctx, addrs, func(hash.Hash) bool { return false })
		remaining, err := refCheck(toHasRecords(addrs))
		if err != nil {
			checkErr = err
		}
		if len(remaining) > 0 {
			checkErr = fmt.Errorf("cannot add table files: %w, missing: %v", ErrTableFileNotFound, remaining)
		}
	}
	for _, source := range sources {
		err := source.iterateAllChunks(ctx, func(c chunks.Chunk) {
			if checkErr != nil {
				return
			}
			checkDeps(c)
		}, stats)
		if err != nil {
			checkErr = errors.Join(err, checkErr)
		}
		if checkErr != nil {
			break
		}
	}
	return checkErr
}

func (nbs *NomsBlockStore) addTableFilesToManifest(ctx context.Context, fileIdToNumChunks map[string]int, getAddrs chunks.InsertAddrsCurry, genRefCheck func([]hasRecord) (hash.HashSet, error), srcs chunkSourceSet) error {
	fileIdHashToNumChunks := make(map[hash.Hash]uint32)
	for fileId, numChunks := range fileIdToNumChunks {
		fileIdHash, ok := hash.MaybeParse(fileId)
		if !ok {
			return errors.New("invalid base32 encoded hash: " + fileId)
		}
		if numChunks > 0 {
			fileIdHashToNumChunks[fileIdHash] = uint32(numChunks)
		}
	}

	if len(fileIdHashToNumChunks) == 0 {
		return nil
	}

	for {
		// Open chunk sources for each of the fileIdHashToNumChunks files.
		// This is done with the lock held. We also inspect |gcGen| at this
		// time so that we can ensure our view of the store is still
		// accurate when we add these files to the store if all the sanity
		// checks pass.
		sources, err := nbs.openChunkSourcesForManifestUpdateAndRebase(ctx, fileIdHashToNumChunks, srcs)
		if err != nil {
			return fmt.Errorf("addTableFiles, openChunkSources: %w", err)
		}
		// If these sources get added to the store, they will get cloned.
		// Either way, we want to close these instances when we are done.
		defer sources.sources.close()

		// If we are an uninitialized store, we do not perform
		// this ref check.  This is a hascky solve for the
		// case where there is a push or clone into a remote
		// newly initialized store with no existing contents.
		//
		// For example, call dolt_backup(sync-url, aws://.../new_backup_path_here
		// needs to be efficient.
		//
		// We should make these ref checks more efficient and
		// more performant as well, so that incremental
		// backups are more credible for example.
		if !sources.root.IsEmpty() && nbs.canReadChunks() {
			refCheck := getRefCheck(nbs, genRefCheck, sources.sources)
			err = refCheckAllSources(ctx, getAddrs, refCheck, sources.sources, nbs.stats)
			if err != nil {
				// There was an error checking all references.
				return fmt.Errorf("addTableFiles, refCheckAllSources: %w", err)
			}
		}

		// At this point, the added files are consistent with our view of the store.
		// We add them to the set of table files in the store.
		_, gcGenMismatch, err := nbs.updateManifestAddFiles(ctx, fileIdHashToNumChunks, nil, &sources.gcGen, sources.sources)
		if err != nil {
			return fmt.Errorf("addTableFiles, updateManifestAddFiles: %w", err)
		} else if gcGenMismatch {
			// A gcGenMismatch means that the store has changed out from under
			// us as we were running these checks. We want to retry.
			continue
		}

		// At this point, the files have been added to the
		// store and the store was in a consistent state when
		// we added them.
		//
		// We currently do not take any chunk dependencies
		// for a GC process on the chunks that are added in
		// these files. In practice, that means that all the
		// dependencies are taken at once, in the |Commit|
		// call setting the new root.
		return nil
	}
}

type openChunkSourcesResult struct {
	sources chunkSourceSet
	gcGen   hash.Hash
	root    hash.Hash
}

func (nbs *NomsBlockStore) openChunkSourcesForManifestUpdateAndRebase(ctx context.Context, files map[hash.Hash]uint32, existing chunkSourceSet) (openChunkSourcesResult, error) {
	return nbs.openAddedChunkSources(ctx, files, existing)
}

func (nbs *NomsBlockStore) openChunkSourcesForManifestUpdate(ctx context.Context, files map[hash.Hash]uint32, existing chunkSourceSet) (openChunkSourcesResult, error) {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return openChunkSourcesResult{}, chunks.ErrStoreClosed
	}
	// These files are being admitted into the store from outside it --- a
	// push, a pull, a manual AddTableFiles. We run the more expensive deep
	// validation here, before we add them to the store and take a dependency
	// on them.
	sources, err := nbs.tables.openForAdd(ctx, files, existing, addedFileOpts(openOpts{deepValidate: true}), nbs.stats)
	if err != nil {
		return openChunkSourcesResult{}, err
	}
	return openChunkSourcesResult{
		sources: sources,
		gcGen:   nbs.upstream.gcGen,
		root:    nbs.upstream.root,
	}, nil
}

// PruneTableFiles deletes old table files that are no longer referenced in the manifest.
func (nbs *NomsBlockStore) PruneTableFiles(ctx context.Context) (err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	valctx.ValidateContext(ctx)
	return nbs.pruneTableFiles(ctx)
}

func (nbs *NomsBlockStore) pruneTableFiles(ctx context.Context) (err error) {
	return nbs.persister.PruneTableFiles(ctx)
}

// PruneUnreferencedWithGrace implements [GracePruner]. Only local-file stores
// support it; anything else returns ErrGracePruneUnsupported.
func (nbs *NomsBlockStore) PruneUnreferencedWithGrace(ctx context.Context, grace time.Duration) (PruneStats, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return PruneStats{}, err
	}
	valctx.ValidateContext(ctx)

	ftp, ok := nbs.persister.(*fsTablePersister)
	if !ok {
		return PruneStats{}, ErrGracePruneUnsupported
	}
	// A prune deletes files a manifest update is about to depend on unless the
	// two are serialized, so a manifest that cannot be locked cannot be pruned.
	locker, ok := nbs.manifest.(manifestLocker)
	if !ok {
		return PruneStats{}, ErrGracePruneUnsupported
	}

	// Snapshot what this store has rebased to before the persister's prune
	// lock is taken, not under it: readers hold nbs.mu while taking that
	// lock's read side, so acquiring nbs.mu underneath it would invert the
	// order and deadlock.
	upstream := nbs.upstreamReferences()

	lock := func(ctx context.Context) (hash.HashSet, func() error, error) {
		lm, err := locker.LockManifest(ctx)
		if err != nil {
			return nil, nil, err
		}
		referenced := make(hash.HashSet, len(upstream)+len(lm.contents.specs))
		maps.Copy(referenced, upstream)
		if lm.exists {
			addSpecsAndAppendix(referenced, lm.contents)
		}
		return referenced, lm.unlock, nil
	}
	return ftp.pruneUnreferencedWithGrace(ctx, grace, lock)
}

// upstreamReferences returns the table files currently referenced by |nbs.upstream|.
func (nbs *NomsBlockStore) upstreamReferences() hash.HashSet {
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	referenced := make(hash.HashSet, len(nbs.upstream.specs)+len(nbs.upstream.appendix))
	addSpecsAndAppendix(referenced, nbs.upstream)
	return referenced
}

func addSpecsAndAppendix(referenced map[hash.Hash]struct{}, contents manifestContents) {
	for _, s := range contents.specs {
		referenced[s.name] = struct{}{}
	}
	for _, s := range contents.appendix {
		referenced[s.name] = struct{}{}
	}
}

func (nbs *NomsBlockStore) BeginGC(ctx context.Context, keeper func(hash.Hash) bool, _ chunks.GCMode) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	return nbs.lockedBeginGC(ctx, keeper)
}

// lockedBeginGC performs the work of BeginGC with nbs.mu already held.
func (nbs *NomsBlockStore) lockedBeginGC(ctx context.Context, keeper func(hash.Hash) bool) error {
	// Block until there is no ongoing conjoin...
	for nbs.conjoinOp != nil {
		nbs.conjoinOpCond.Wait()
	}
	if nbs.gcInProgress {
		return errors.New("gc already in progress")
	}

	// Disable conjoin during GC. The GC process can land new
	// table files in the store, can continue to reference them by
	// their file id, and can later ask the store to swap
	// exclusively to them. In order for all of that to work
	// without too much complication, it is simplest to prevent
	// conjoin while GC is ongoing.
	//
	// Doing this here does _not_ prevent conjoin from running
	// against the OldGen during a normal generation collection,
	// because the OldGen is not in |gcInProgress| during that
	// operation. That's because nothing is actually being
	// collected from the old gen - things are only being added.
	// In that case, we don't need to refer to any specific files
	// that have been added to the store later in the process,
	// either in HasMany filters or in SwapTables.
	//
	// The end result is that BeginGC/EndGC gets called on
	// NomsBlockStore only when we are getting ready to build a
	// table file and swap to it. In such a case, conjoin is
	// likely to be wasted work anyway. Most table files are about
	// to be deleted.
	//
	// This must happen before we drop |nbs.mu| to drain readers below,
	// or a new conjoin could start while we are waiting.
	nbs.DisableConjoin()

	// Installing the keeper has to be a barrier. A read which sampled
	// the previous keeper can still be running against a table set
	// with |nbs.mu| released, and installing over it would let it
	// return chunks with no read dependency taken on them.
	nbs.gcInstallPending = true
	if err := nbs.drainOutstandingReads(ctx); err != nil {
		nbs.gcInstallPending = false
		nbs.RestoreDefaultConjoinBehavior()
		nbs.gcCond.Broadcast()
		return err
	}

	nbs.gcInProgress = true
	nbs.gcCycleCounter++
	nbs.keeperFunc = keeper
	nbs.gcInstallPending = false
	nbs.gcCond.Broadcast()
	return nil
}

func (nbs *NomsBlockStore) EndGC(_ chunks.GCMode) {
	nbs.gcCond.L.Lock()
	defer nbs.gcCond.L.Unlock()
	nbs.lockedEndGC()
}

// lockedEndGC performs the work of EndGC with nbs.mu already held.
func (nbs *NomsBlockStore) lockedEndGC() {
	if !nbs.gcInProgress {
		panic("EndGC called when gc was not in progress")
	}
	for nbs.outstandingReads > 0 {
		nbs.gcCond.Wait()
	}
	nbs.RestoreDefaultConjoinBehavior()
	nbs.gcInProgress = false
	nbs.keeperFunc = nil
	nbs.gcCond.Broadcast()
}

// beginRead is called with |nbs.mu| held, immediately before the caller
// releases the lock and reads against a table set it took from the
// store. It registers the read and returns the |keeper| and GC |cycle|
// the read must use; the caller must not release |nbs.mu| in between,
// or they can be replaced before the read is registered.
//
// The read must be bracketed by a call to the returned |endRead|, with
// |nbs.mu| held. A GC in progress when this returns cannot finish until
// then.
func (nbs *NomsBlockStore) beginRead() (keeper keeperF, endRead func(), cycle uint64) {
	nbs.outstandingReads += 1
	return nbs.keeperFunc, func() {
		nbs.outstandingReads -= 1
		if nbs.outstandingReads < 0 {
			panic("impossible")
		}
		nbs.gcCond.Broadcast()
	}, nbs.gcCycleCounter
}

// waitForGCInstall blocks while a GC is waiting to install its keeper.
// Called with |nbs.mu| held, which it releases while it blocks.
//
// Read paths call this at the top of their locked section, before the
// memtable is consulted and before |beginRead|. Parking in |beginRead|
// instead would miss the memtable, which is served with |nbs.mu| held,
// and a read spanning both would return half its chunks under the old
// keeper and half under the new one.
//
// A read parked here has registered no read, so it cannot hold up the
// drain it is waiting for.
func (nbs *NomsBlockStore) waitForGCInstall(ctx context.Context) error {
	if !nbs.gcInstallPending {
		return nil
	}
	defer nbs.broadcastOnCancel(ctx)()
	for nbs.gcInstallPending && ctx.Err() == nil {
		nbs.gcCond.Wait()
	}
	return ctx.Err()
}

// drainOutstandingReads blocks until no unlocked reads are running
// against a table set they took from this store. Called with |nbs.mu|
// held, which it releases while it blocks. |nbs.gcInstallPending| must
// already be set, or a steady read load can keep the count from ever
// reaching zero.
func (nbs *NomsBlockStore) drainOutstandingReads(ctx context.Context) error {
	if nbs.outstandingReads == 0 {
		return nil
	}
	defer nbs.broadcastOnCancel(ctx)()
	for nbs.outstandingReads > 0 && ctx.Err() == nil {
		nbs.gcCond.Wait()
	}
	return ctx.Err()
}

func (nbs *NomsBlockStore) MarkAndSweepChunks(ctx context.Context, getAddrs chunks.GetAddrs, filter chunks.HasManyFunc, dest chunks.ChunkStore, gcConfig chunks.GCConfig, incrementalUpdateManifest bool) (chunks.MarkAndSweeper, error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return nil, err
	}
	valctx.ValidateContext(ctx)
	return markAndSweepChunks(ctx, nbs, nbs, dest, getAddrs, filter, gcConfig, incrementalUpdateManifest)
}

// Returns true if this NomsBlockStore instance is carrying local
// changes which wouldn't be reflected in a GCGen.
func (nbs *NomsBlockStore) hasLocalGCNovelty() bool {
	if nbs.memtable != nil {
		return true
	}
	if len(nbs.tables.novel) != 0 {
		return true
	}
	if cj := nbs.chunkJournal(); cj != nil && cj.wr != nil {
		return true
	}
	return false
}

func markAndSweepChunks(ctx context.Context, nbs *NomsBlockStore, src CompressedChunkStoreForGC, dest chunks.ChunkStore, getAddrs chunks.GetAddrs, filter chunks.HasManyFunc, gcConfig chunks.GCConfig, incrementalUpdateManifest bool) (chunks.MarkAndSweeper, error) {
	ops, err := nbs.SupportedOperations(ctx)
	if err != nil {
		return nil, err
	}
	if !ops.CanGC || !ops.CanPrune {
		return nil, chunks.ErrUnsupportedOperation
	}

	precheck := func() error {
		nbs.mu.RLock()
		defer nbs.mu.RUnlock()

		sameSpecs := func(upstreamSrcs chunkSourceSet, contents manifestContents) bool {
			upstreams := make(map[hash.Hash]struct{})
			for k := range upstreamSrcs {
				upstreams[k] = struct{}{}
			}
			for _, spec := range contents.specs {
				delete(upstreams, spec.name)
			}
			return len(upstreams) == 0
		}

		if nbs.hasLocalGCNovelty() || !sameSpecs(nbs.tables.upstream, nbs.upstream) {
			// If we have any novelty or if we have different table files than
			// upstream, the precheck always succeeds and we go ahead and run
			// a GC.
			return nil
		}

		// Check to see if the specs have changed since last gc. If they haven't bail early.
		gcGenCheck := generateLockHash(nbs.upstream.root, nbs.upstream.specs, nbs.upstream.appendix, []byte("full"))
		if nbs.upstream.gcGen == gcGenCheck {
			return chunks.ErrNothingToCollect
		}
		if gcConfig.Mode != chunks.GCMode_Full {
			// Allow a non-full GC to match the no-op work check as well.
			gcGenCheck := generateLockHash(nbs.upstream.root, nbs.upstream.specs, nbs.upstream.appendix, nil)
			if nbs.upstream.gcGen == gcGenCheck {
				return chunks.ErrNothingToCollect
			}
		}
		return nil
	}
	err = precheck()
	if err != nil {
		return nil, err
	}

	var destNBS *NomsBlockStore
	if dest != nil {
		switch typed := dest.(type) {
		case *NomsBlockStore:
			destNBS = typed
		case NBSMetricWrapper:
			destNBS = typed.nbs
		default:
			return nil, fmt.Errorf("cannot MarkAndSweep into a non-NomsBlockStore ChunkStore: %w", chunks.ErrUnsupportedOperation)
		}
	} else {
		destNBS = nbs
	}

	if err := nbs.checkGC(destNBS); err != nil {
		return nil, err
	}

	tfp, ok := destNBS.persister.(tableFilePersister)
	if !ok {
		return nil, fmt.Errorf("NBS does not support copying garbage collection")
	}

	gcc, err := destNBS.newGCCopier(gcConfig.ArchiveLevel, tfp)
	if err != nil {
		return nil, err
	}

	// If incremental garbage collection is enabled (IncrementalFileSize > 0),
	// we will write leaf chunks to a different chunk file which is periodically finalized and replaced
	// with a new writer.
	incrementalGcc, err := newRotatingGCCopier(gcConfig.ArchiveLevel, tfp, destNBS, gcConfig.IncrementalFileSize, incrementalUpdateManifest)
	if err != nil {
		cErr := gcc.cancel(ctx)
		return nil, errors.Join(err, cErr)
	}

	return &markAndSweeper{
		src:            src,
		dest:           destNBS,
		getAddrs:       getAddrs,
		filter:         filter,
		visited:        make(hash.HashSet),
		tfp:            tfp,
		gcc:            gcc,
		gcConfig:       gcConfig,
		incrementalGcc: incrementalGcc,
	}, nil
}

type markAndSweeper struct {
	src      CompressedChunkStoreForGC
	dest     *NomsBlockStore
	getAddrs chunks.GetAddrs
	filter   chunks.HasManyFunc

	visited hash.HashSet

	tfp      tableFilePersister
	gcc      *gcCopier
	gcConfig chunks.GCConfig

	incrementalGcc *rotatingGCCopier
	specs          []tableSpec
}

func (i *markAndSweeper) SaveHashes(ctx context.Context, toVisit hash.HashSet) error {
	valctx.ValidateContext(ctx)

	var err error
	var mu sync.Mutex
	writeIncrementalChunkFiles := i.gcConfig.IncrementalFileSize != chunks.IncrementalGCTablesDisabled

	for {
		// We manually check context here, because in some cases
		// the work we are doing here does not result in a timely
		// error once the context is canceled.
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}

		// We must wait here for all pending incremental chunk files to be written
		// and the tableSet updated. Otherwise, we might not filter out
		// chunks that have already been written during this walk.
		err = i.incrementalGcc.waitForPendingChunkFiles()
		if err != nil {
			return err
		}

		copy := toVisit.Copy()
		for h := range toVisit {
			if _, ok := i.visited[h]; ok {
				delete(copy, h)
			}
			if i.incrementalGcc.containsChunk(h) {
				delete(copy, h)
			}
		}
		toVisit = copy

		toVisit, err = i.incrementalGcc.specs.hasMany(ctx, toVisit)
		if err != nil {
			return err
		}
		toVisit, err = i.filter(ctx, toVisit)
		if err != nil {
			return err
		}
		if len(toVisit) == 0 {
			break
		}

		nextToVisit := make(hash.HashSet)

		found := 0
		var addErr error
		// The callback ignores its per-read context, which is canceled when
		// this read returns. incrementalGcc.addChunk can start a table file
		// write that outlives the read, so it gets SaveHashes's |ctx|.
		err = i.src.getManyCompressed(ctx, toVisit, func(_ context.Context, tc ToChunker) {
			mu.Lock()
			defer mu.Unlock()
			if addErr != nil {
				return
			}
			found += 1
			if tc.IsGhost() {
				// Ghost chunks encountered on the walk can be left alone --- they
				// do not bring their dependencies, and because of how generational
				// store works, they will still be ghost chunks
				// in the store after the GC is finished.
				return
			}
			c, err := tc.ToChunk()
			if err != nil {
				addErr = err
				return
			}
			isLeaf := true
			addErr = i.getAddrs(c, func(h hash.Hash) error {
				isLeaf = false
				nextToVisit.Insert(h)
				return nil
			})
			if addErr != nil {
				// Keeping |c| without its children would drop them.
				return
			}

			// To maintain the invariant that the destination only contains references to other chunks in
			// the destination, we can only safely write leaf chunks into incremental chunk files.
			if writeIncrementalChunkFiles && isLeaf {
				addErr = i.incrementalGcc.addChunk(ctx, tc)
			} else {
				addErr = i.gcc.addChunk(ctx, tc)
				i.visited.Insert(tc.Hash())
			}
		}, gcDependencyMode_NoDependency)
		if err != nil {
			return fmt.Errorf("SaveHashes, error calling getManyCompressed: %w", err)
		}
		if addErr != nil {
			return fmt.Errorf("SaveHashes, error visiting chunk: %w", addErr)
		}
		if found != len(toVisit) {
			return fmt.Errorf("dangling references requested during GC. GC not successful. %v", toVisit)
		}

		toVisit = nextToVisit

	}

	return nil
}

func (i *markAndSweeper) Finalize(ctx context.Context) (chunks.GCFinalizer, error) {
	valctx.ValidateContext(ctx)

	// we don't need to acquire the mutex on the specs because all other tasks that reference it have completed.
	incrementalSpecs, err := i.incrementalGcc.finalize(ctx)
	if err != nil {
		return nil, err
	}

	i.specs = append(i.specs, incrementalSpecs.specs...)

	specs, pendingHandle, err := i.gcc.copyTablesToDir(ctx)
	if err != nil {
		return nil, err
	}
	i.specs = append(i.specs, specs...)
	defer pendingHandle.Close()
	i.gcc = nil

	files := make(map[hash.Hash]uint32, len(specs))
	for _, s := range specs {
		files[s.name] = s.chunkCount
	}
	result, err := i.dest.openChunkSourcesForManifestUpdateAndRebase(ctx, files, incrementalSpecs.sourceSet)
	if err != nil {
		return nil, err
	}

	return gcFinalizer{
		nbs:   i.dest,
		specs: i.specs,
		mode:  i.gcConfig.Mode,
		srcs:  result.sources,
	}, nil
}

func (i *markAndSweeper) Close(ctx context.Context) error {
	var err error
	if i.gcc != nil {
		err = errors.Join(err, i.gcc.cancel(ctx))
		i.gcc = nil
	}
	if i.incrementalGcc != nil {
		err = errors.Join(err, i.incrementalGcc.cancel(ctx))
		i.incrementalGcc = nil
	}
	return err
}

type gcFinalizer struct {
	nbs   *NomsBlockStore
	specs []tableSpec
	mode  chunks.GCMode
	srcs  chunkSourceSet
}

func (gcf gcFinalizer) AddChunksToStore(ctx context.Context) (chunks.HasManyFunc, error) {
	var addrs []hash.Hash
	for _, spec := range gcf.specs {
		addrs = append(addrs, spec.name)
	}

	return gcf.srcs.hasMany, addTableFilesToManifest(ctx, gcf.nbs, gcf.specs, gcf.srcs)
}

func addTableFilesToManifest(ctx context.Context, nbs *NomsBlockStore, specs []tableSpec, srcs chunkSourceSet) error {
	fileIdToNumChunks := tableSpecsToMap(specs)
	return nbs.addTableFilesToManifest(ctx, fileIdToNumChunks, nil, nil, srcs)
}

func (gcf gcFinalizer) SwapChunksInStore(ctx context.Context) error {
	return gcf.nbs.swapTables(ctx, gcf.specs, gcf.mode, gcf.srcs)
}

func (gcf gcFinalizer) Close() error {
	gcf.srcs.close()
	return nil
}

func (nbs *NomsBlockStore) IterateAllChunks(ctx context.Context, cb func(chunk chunks.Chunk)) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	if err := nbs.checkNotClosed(); err != nil {
		return err
	}
	for _, v := range nbs.tables.novel {
		err := v.iterateAllChunks(ctx, cb, nbs.stats)
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	for _, v := range nbs.tables.upstream {
		err := v.iterateAllChunks(ctx, cb, nbs.stats)
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

func (nbs *NomsBlockStore) TolerantIterateAllChunks(ctx context.Context, cb func(chunks.Chunk), errCb func(sourceFile string, err error)) error {
	if err := nbs.ensureLoad(ctx); err != nil {
		return err
	}
	if err := nbs.checkNotClosed(); err != nil {
		return err
	}
	for _, v := range nbs.tables.novel {
		fileName := v.hash().String() + v.suffix()
		v.tolerantIterateAllChunks(ctx, cb, func(err error) { errCb(fileName, err) }, nbs.stats)
		if ctx.Err() != nil {
			return nil
		}
	}
	for _, v := range nbs.tables.upstream {
		fileName := v.hash().String() + v.suffix()
		v.tolerantIterateAllChunks(ctx, cb, func(err error) { errCb(fileName, err) }, nbs.stats)
		if ctx.Err() != nil {
			return nil
		}
	}
	return nil
}

func (nbs *NomsBlockStore) swapTables(ctx context.Context, specs []tableSpec, mode chunks.GCMode, srcs chunkSourceSet) (err error) {
	// Wait for the collected files to be closed, so the prune after GC can
	// delete them. Done after releasing nbs.mu, which runs deferred below.
	var oldTables *tableSet
	defer func() {
		if oldTables != nil {
			if werr := oldTables.wait(); werr != nil {
				err = errors.Join(err, fmt.Errorf("swapTables, closing old tables: %w", werr))
			}
		}
	}()
	nbs.mu.Lock()
	defer nbs.mu.Unlock()
	if nbs.closed {
		return chunks.ErrStoreClosed
	}

	// Pre-open chunk sources for the new specs before updating the
	// manifest. This validates that the table files are on disk and
	// readable, and provides sources for rebase to clone from.
	files := make(map[hash.Hash]uint32, len(specs))
	for _, s := range specs {
		files[s.name] = s.chunkCount
	}
	// These are the table files GC just wrote, and they are about to become
	// the whole store, so deep-validate them before the manifest points at
	// them and the files they were copied from become collectable.
	opened, err := nbs.tables.openForAdd(ctx, files, srcs, openOpts{deepValidate: true}, nbs.stats)
	if err != nil {
		return fmt.Errorf("swapTables, openForAdd: %w", err)
	}
	defer opened.close()

	newLock := generateLockHash(nbs.upstream.root, specs, []tableSpec{}, nil)
	var extra []byte
	if mode == chunks.GCMode_Full {
		extra = []byte("full")
	}
	newGCGen := generateLockHash(nbs.upstream.root, specs, []tableSpec{}, extra)

	newContents := manifestContents{
		nbfVers: nbs.upstream.nbfVers,
		root:    nbs.upstream.root,
		lock:    newLock,
		gcGen:   newGCGen,
		specs:   specs,
	}

	upstream, err := nbs.manifest.UpdateGCGen(ctx, nbs.fatalBehavior, nbs.upstream.lock, newContents, nbs.stats, nil)
	if err != nil {
		return err
	}

	if upstream.lock != newContents.lock {
		return errors.New("concurrent manifest edit during GC, before swapTables. GC failed.")
	}

	// We purge the hasCache here, since |swapTables| is the only place where
	// chunks can actually be removed from the block store. Other times when
	// we update the table set, we are appending new table files to it, or
	// replacing table files in it with a file into which they were conjoined.
	nbs.hasCache.Purge()

	// replace nbs.tables.upstream with gc compacted tables
	ts, err := nbs.tables.rebase(ctx, upstream.specs, opened, nbs.stats)
	if err != nil {
		return fmt.Errorf("swapTables, rebase: %w", err)
	}
	oldTables = nbs.tables
	nbs.tables, nbs.upstream = ts, upstream
	nbs.retireTables(oldTables, nil)

	// When this is called, we are at a safepoint in the GC process.
	// We clear novel and the memtable, which are not coming with us
	// into the new store.
	oldNovel := nbs.tables.novel
	nbs.tables.novel = make(chunkSourceSet)
	for _, css := range oldNovel {
		err = css.close()
		if err != nil {
			return fmt.Errorf("swapTables, oldNovel css.close(), err: %w", err)
		}
	}
	nbs.memtable = nil
	return nil
}

// CalcReads computes the number of IO operations necessary to fetch |hashes|.
func CalcReads(nbs *NomsBlockStore, hashes hash.HashSet, blockSize uint64, keeper keeperF) (int, bool, gcBehavior, error) {
	reqs := toGetRecords(hashes)
	tables := func() *tableSet {
		nbs.mu.RLock()
		defer nbs.mu.RUnlock()
		return nbs.tables
	}()

	reads, split, remaining, gcb, err := tableSetCalcReads(tables, reqs, blockSize, keeper)
	if err != nil {
		return 0, false, gcb, err
	}
	if gcb != gcBehavior_Continue {
		return 0, false, gcb, nil
	}

	if remaining {
		return 0, false, gcBehavior_Continue, errors.New("failed to find all chunks")
	}

	return reads, split, gcb, err
}

// ConjoinTableFiles conjoins the specified table files into a single new table file.
// The storageIds slice contains the hash IDs of the table files to conjoin. If the slice is empty, then all
// files in oldgen are conjoined together.
// Returns the hash of the newly created conjoined table file.
func (nbs *NomsBlockStore) ConjoinTableFiles(ctx context.Context, storageIds []hash.Hash) (conjoined hash.Hash, err error) {
	if err := nbs.ensureLoad(ctx); err != nil {
		return hash.Hash{}, err
	}
	// Wait for the original files to be closed and deleted before returning.
	// Done after releasing nbs.mu, which runs deferred below.
	var oldTables *tableSet
	defer func() {
		if oldTables != nil {
			if werr := oldTables.wait(); werr != nil {
				conjoined, err = hash.Hash{}, errors.Join(err, werr)
			}
		}
	}()
	nbs.mu.Lock()
	defer nbs.mu.Unlock()

	// If no storageIds provided, collect all table files from the current table set
	if len(storageIds) == 0 {
		for _, tf := range nbs.tables.upstream {
			storageIds = append(storageIds, tf.hash())
		}

		if len(storageIds) == 0 {
			return hash.Hash{}, errors.New("no table files to conjoin")
		}
	} else {
		// Validate user input
		for _, storageId := range storageIds {
			_, found := nbs.findTableSpec(storageId)
			if !found {
				return hash.Hash{}, errors.New("storage file not found: " + storageId.String())
			}
		}
	}

	nbs.logger.Info("ConjoinTableFiles was called")
	strategy := &specificFilesConjoiner{targetStorageIds: storageIds}
	newUpstream, conjoinedSrc, finalCleanup, err := conjoin(ctx, nbs.fatalBehavior, strategy, nbs.upstream, nbs.manifest, nbs.persister, nbs.tables, nbs.stats)
	if err != nil {
		return hash.Hash{}, err
	}

	// Pass the conjoinedSrc as an available chunk source to rebase so it
	// can clone it rather than re-opening the file.
	defer conjoinedSrc.close()
	srcs := chunkSourceSet{conjoinedSrc.hash(): conjoinedSrc}

	// Update the in-memory state
	newTables, err := nbs.tables.rebase(ctx, newUpstream.specs, srcs, nbs.stats)
	if err != nil {
		return hash.Hash{}, err
	}
	oldTables = nbs.tables
	nbs.upstream = newUpstream
	nbs.tables = newTables

	// Delete the original files once nothing reads them.
	nbs.retireTables(oldTables, func(err error) {
		if err == nil {
			finalCleanup()
		}
	})

	return conjoinedSrc.hash(), nil
}

// findTableSpec finds a table spec by hash in the current manifest. This will ignore novel tables, as it's not
// needed currently.
func (nbs *NomsBlockStore) findTableSpec(storageId hash.Hash) (tableSpec, bool) {
	for _, spec := range nbs.upstream.specs {
		if spec.name == storageId {
			return spec, true
		}
	}
	for _, tf := range nbs.tables.upstream {
		if tf.hash() == storageId {
			return tableSpec{name: storageId, chunkCount: tf.count()}, true
		}
	}
	return tableSpec{name: storageId, chunkCount: 0}, false
}

func (nbs *NomsBlockStore) DisableConjoin() {
	atomic.AddInt32(&nbs.conjoinBlockCnt, 1)
}

func (nbs *NomsBlockStore) RestoreDefaultConjoinBehavior() {
	atomic.AddInt32(&nbs.conjoinBlockCnt, -1)
}

func (nbs *NomsBlockStore) conjoinDynamicallyDisabled() bool {
	return atomic.LoadInt32(&nbs.conjoinBlockCnt) != 0
}

type DynamicConjoin interface {
	DisableConjoin()
	RestoreDefaultConjoinBehavior()
}

var _ DynamicConjoin = (*NomsBlockStore)(nil)
var _ DynamicConjoin = NBSMetricWrapper{}
var _ DynamicConjoin = (*GenerationalNBS)(nil)
