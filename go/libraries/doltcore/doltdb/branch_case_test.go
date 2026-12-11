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

package doltdb

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/types"
)

// newMemDoltDBWithDefaultBranch returns an in-memory database holding only |defaultBranch|, and that branch's commit.
func newMemDoltDBWithDefaultBranch(t *testing.T, defaultBranch string) (*DoltDB, context.Context, *Commit) {
	t.Helper()

	ctx := context.Background()
	ddb, err := LoadDoltDB(ctx, types.Format_DOLT, InMemDoltDB, filesys.LocalFS)
	require.NoError(t, err)
	t.Cleanup(func() { ddb.Close() })

	require.NoError(t, ddb.WriteEmptyRepo(ctx, defaultBranch, "Bill Billerson", "bigbillieb@fake.horse"))

	return ddb, ctx, resolveCommitSpecStr(ctx, t, ddb, defaultBranch)
}

// resolveCommitSpecStr returns the commit that |spec| names in |ddb|.
func resolveCommitSpecStr(ctx context.Context, t *testing.T, ddb *DoltDB, spec string) *Commit {
	t.Helper()

	cs, err := NewCommitSpec(spec)
	require.NoError(t, err)
	optCmt, err := ddb.Resolve(ctx, cs, nil)
	require.NoError(t, err)
	commit, ok := optCmt.ToCommit()
	require.True(t, ok)

	return commit
}

// sortedBranchNames returns the lexically sorted paths of every branch in |ddb|.
func sortedBranchNames(ctx context.Context, t *testing.T, ddb *DoltDB) []string {
	t.Helper()
	branches, err := ddb.GetBranches(ctx)
	require.NoError(t, err)
	names := make([]string, len(branches))
	for i, b := range branches {
		names[i] = b.GetPath()
	}
	sort.Strings(names)
	return names
}

func TestCaseVariantBranchRejectedInDeterministicRace(t *testing.T) {
	// See https://github.com/dolthub/dolt/issues/11270
	ddb, ctx, base := newMemDoltDBWithDefaultBranch(t, "main")

	committedBr := false
	// SetHead runs this hook mid-creation of "BR". Committing "br" here moves the database root, so "BR"'s
	// compare-and-swap fails and retries, reproducing the race deterministically.
	commitBrMidUpdate := datas.Precondition(func(ctx context.Context, _ prolly.AddressMap, _ string) error {
		if !committedBr {
			committedBr = true
			require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("br"), base, nil))
		}
		return nil
	})

	db := ExposeDatabaseFromDoltDB(ddb)
	ds, err := db.GetDataset(ctx, ref.NewBranchRef("BR").String())
	require.NoError(t, err)
	addr, err := base.HashOf()
	require.NoError(t, err)

	// On the retry, failOnCaseConflict scans the now-committed branches finding "br" folds onto "BR".
	_, err = db.SetHead(ctx, ds, addr, "", commitBrMidUpdate, ddb.failOnCaseConflict())
	var existing *ExistingRefError
	require.ErrorAs(t, err, &existing)
	require.Equal(t, "br", existing.Ref.GetPath())
	require.EqualError(t, existing, "ref 'refs/heads/br' already exists")
	require.Equal(t, []string{"br", "main"}, sortedBranchNames(ctx, t, ddb))
}

func TestConcurrentCaseVariantBranchCreation(t *testing.T) {
	// See https://github.com/dolthub/dolt/issues/11270
	ddb, ctx, base := newMemDoltDBWithDefaultBranch(t, "main")

	// Drive creation path from goroutines, not a custom SetHead, so -race observes concurrency through
	// public func. Scheduler handles execution of "br" and "BR" creation, so focus on invariants instead.
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i, name := range []string{"br", "BR"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = ddb.NewBranchAtCommit(ctx, ref.NewBranchRef(name), base, nil)
		}()
	}
	wg.Wait()

	require.Len(t, sortedBranchNames(ctx, t, ddb), 2)

	rejected := 0
	for _, e := range errs {
		if e != nil {
			var existing *ExistingRefError
			require.ErrorAs(t, e, &existing)
			rejected++
		}
	}
	require.Equal(t, 1, rejected)
}

func TestAmbiguousRefNameReadFailsLoud(t *testing.T) {
	// See https://github.com/dolthub/dolt/issues/11270
	ddb, ctx, base := newMemDoltDBWithDefaultBranch(t, "main")

	for _, name := range []string{"br", "BR", "Br"} {
		require.NoError(t, ddb.NewBranchAtCommitAllowCaseConflict(ctx, ref.NewBranchRef(name), base, nil))
	}

	// The fourth casing matches no branch but folds onto all three.
	for _, name := range []string{"br", "BR", "Br", "bR"} {
		match, err := ddb.GetRefByNameInsensitive(ctx, name)
		require.Nil(t, match)
		require.ErrorIs(t, err, ErrAmbiguousRefName)
		require.ErrorContains(t, err, fmt.Sprintf("%q could be BR, Br, br", name))
	}
}

func TestFoldKeyEquivalence(t *testing.T) {
	pairs := [][2]string{
		{"refs/heads/main", "refs/heads/MAIN"},
		{"refs/heads/Feature/AbC", "refs/heads/feature/abc"},
		{"refs/heads/k", "refs/heads/\u212a"},
		{"refs/heads/K", "refs/heads/\u212a"},
		{"refs/heads/s", "refs/heads/\u017f"},
		{"refs/heads/S", "refs/heads/\u017f"},
		{"refs/heads/\u03a3", "refs/heads/\u03c3"},
		{"refs/heads/\u03a3", "refs/heads/\u03c2"},
		{"refs/heads/\u03c3", "refs/heads/\u03c2"},
	}

	for _, p := range pairs {
		require.Equal(t, foldKey(p[0]), foldKey(p[1]), "expected %q and %q to fold identically", p[0], p[1])
	}

	require.NotEqual(t, foldKey("refs/heads/foo"), foldKey("refs/tags/foo"))
}

func TestNewBranchAtCommitCaseConflictAndIndex(t *testing.T) {
	ddb, ctx, base := newMemDoltDBWithDefaultBranch(t, "main")

	// Creating a branch succeeds, and exact-name overwrite succeeds.
	require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("feature"), base, nil))
	require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("feature"), base, nil))

	// Case-only conflict is rejected with ExistingRefError.
	err := ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("FEATURE"), base, nil)
	var existing *ExistingRefError
	require.ErrorAs(t, err, &existing)
	require.Equal(t, "feature", existing.Ref.GetPath())

	// Same name as a tag does not conflict with a branch.
	require.NoError(t, ddb.NewTagAtCommit(ctx, ref.NewTagRef("release"), base, &datas.TagMeta{Name: "Bill", Email: "bill@example.com"}))
	require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("RELEASE"), base, nil))

	// Passing |except| allows creating a case variant (used during rename).
	require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("Feature"), base, nil, ref.NewBranchRef("feature")))
	require.NoError(t, ddb.DeleteBranch(ctx, ref.NewBranchRef("feature"), nil))

	// Now "Feature" exists; "feature" must conflict with "Feature".
	err = ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("feature"), base, nil)
	require.ErrorAs(t, err, &existing)
	require.Equal(t, "Feature", existing.Ref.GetPath())

	// Deleting "Feature" allows recreating "feature" with a different casing.
	require.NoError(t, ddb.DeleteBranch(ctx, ref.NewBranchRef("Feature"), nil))
	require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("feature"), base, nil))

	// Exact-name overwrite still rejects if another case variant exists (from AllowCaseConflict).
	require.NoError(t, ddb.NewBranchAtCommitAllowCaseConflict(ctx, ref.NewBranchRef("ALPHA"), base, nil))
	require.NoError(t, ddb.NewBranchAtCommitAllowCaseConflict(ctx, ref.NewBranchRef("alpha"), base, nil))
	err = ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("alpha"), base, nil)
	require.ErrorAs(t, err, &existing)
	require.Equal(t, "ALPHA", existing.Ref.GetPath())
}

func TestNewBranchAtCommitCacheDiffScaling(t *testing.T) {
	ddb, ctx, base := newMemDoltDBWithDefaultBranch(t, "main")

	const total = 250
	for i := 0; i < total; i++ {
		name := fmt.Sprintf("branch_%04d", i)
		require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef(name), base, nil))
	}

	// Only the initial cold-cache call should have performed a rebuild; all
	// subsequent branch creations should have updated the index via O(Δ log R) diffs.
	ddb.refCaseIdx.mu.Lock()
	rebuildsAfterCreate := ddb.refCaseIdx.rebuilds
	diffsAfterCreate := ddb.refCaseIdx.diffs
	ddb.refCaseIdx.mu.Unlock()
	require.Equal(t, uint64(1), rebuildsAfterCreate)
	require.Equal(t, uint64(total-1), diffsAfterCreate)

	// Repeating a conflicting check against an unchanged root should hit the
	// cache in O(1) without triggering a diff or rebuild.
	err := ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("BRANCH_0100"), base, nil)
	var existing *ExistingRefError
	require.ErrorAs(t, err, &existing)
	require.Equal(t, "branch_0100", existing.Ref.GetPath())

	ddb.refCaseIdx.mu.Lock()
	diffsAfterFirstConflict := ddb.refCaseIdx.diffs
	ddb.refCaseIdx.mu.Unlock()

	err = ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("BRANCH_0200"), base, nil)
	require.ErrorAs(t, err, &existing)
	require.Equal(t, "branch_0200", existing.Ref.GetPath())

	ddb.refCaseIdx.mu.Lock()
	require.Equal(t, uint64(1), ddb.refCaseIdx.rebuilds)
	require.Equal(t, diffsAfterFirstConflict, ddb.refCaseIdx.diffs)
	ddb.refCaseIdx.mu.Unlock()

	// Deleting half the branches and recreating them with upper-case names should
	// stay on the incremental diff path with zero rebuilds.
	for i := 0; i < total/2; i++ {
		require.NoError(t, ddb.DeleteBranch(ctx, ref.NewBranchRef(fmt.Sprintf("branch_%04d", i)), nil))
	}

	for i := 0; i < total/2; i++ {
		require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef(fmt.Sprintf("BRANCH_%04d", i)), base, nil))
	}

	ddb.refCaseIdx.mu.Lock()
	require.Equal(t, uint64(1), ddb.refCaseIdx.rebuilds)
	ddb.refCaseIdx.mu.Unlock()
}

func TestConcurrentBranchCreationAndCaseConflicts(t *testing.T) {
	ddb, ctx, base := newMemDoltDBWithDefaultBranch(t, "main")

	const workers = 16
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			name := fmt.Sprintf("worker_branch_%02d", idx)
			errs[idx] = ddb.NewBranchAtCommit(ctx, ref.NewBranchRef(name), base, nil)
		}(i)
	}
	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	require.Len(t, sortedBranchNames(ctx, t, ddb), workers+1)
}

type noopGCSafepointController struct{}

func (noopGCSafepointController) BeginGC(context.Context, func(hash.Hash) bool) error  { return nil }
func (noopGCSafepointController) EstablishPreFinalizeSafepoint(context.Context) error  { return nil }
func (noopGCSafepointController) EstablishPostFinalizeSafepoint(context.Context) error { return nil }
func (noopGCSafepointController) CancelSafepoint()                                     {}

func TestNewBranchAtCommitAfterGC(t *testing.T) {
	ctx := context.Background()

	newFileBackedDB := func(t *testing.T) (*DoltDB, *Commit) {
		t.Helper()
		fs, err := filesys.LocalFS.WithWorkingDir(t.TempDir())
		require.NoError(t, err)
		require.NoError(t, fs.MkDirs(dbfactory.DoltDataDir))

		params := map[string]any{dbfactory.DisableSingletonCacheParam: struct{}{}}
		ddb, err := LoadDoltDBWithParams(ctx, types.Format_DOLT, LocalDirDoltDB, fs, params)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ddb.Close() })

		require.NoError(t, ddb.WriteEmptyRepo(ctx, "main", "Bill Billerson", "bigbillieb@fake.horse"))
		return ddb, resolveCommitSpecStr(ctx, t, ddb, "main")
	}

	gcCfg := chunks.GCConfig{
		Mode:                chunks.GCMode_Full,
		ArchiveLevel:        chunks.NoArchive,
		IncrementalFileSize: chunks.IncrementalGCTablesDisabled,
	}

	t.Run("PurgeCaches resets index during GC", func(t *testing.T) {
		ddb, base := newFileBackedDB(t)
		for i := 0; i < 20; i++ {
			require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef(fmt.Sprintf("br_%02d", i)), base, nil))
		}

		ddb.PurgeCaches()
		require.NoError(t, ddb.GC(ctx, gcCfg, noopGCSafepointController{}))

		err := ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("BR_05"), base, nil)
		var existing *ExistingRefError
		require.ErrorAs(t, err, &existing)
		require.Equal(t, "br_05", existing.Ref.GetPath())

		require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("after_gc"), base, nil))
	})

	t.Run("unpurged stale lastMap falls back to rebuild after GC collects old chunks", func(t *testing.T) {
		ddb, base := newFileBackedDB(t)

		// Create enough branches so the StoreRoot AddressMap spans multiple levels
		// and stores child chunks in the ChunkStore.
		const total = 300
		for i := 0; i < total; i++ {
			require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef(fmt.Sprintf("b%04d", i)), base, nil))
		}

		ddb.refCaseIdx.mu.Lock()
		require.Greater(t, ddb.refCaseIdx.lastMap.Height(), 1, "expected multi-level AddressMap")
		rebuildsBefore := ddb.refCaseIdx.rebuilds
		ddb.refCaseIdx.mu.Unlock()

		// Delete most branches without updating refCaseIdx, so lastMap still
		// references the pre-deletion internal/leaf chunks.
		for i := 0; i < total-10; i++ {
			require.NoError(t, ddb.DeleteBranch(ctx, ref.NewBranchRef(fmt.Sprintf("b%04d", i)), nil))
		}

		// Run full GC and purge only the NodeStore chunk cache (leaving refCaseIdx
		// pointing at the stale lastMap whose child chunks have been collected).
		require.NoError(t, ddb.GC(ctx, gcCfg, noopGCSafepointController{}))
		ddb.ns.PurgeCaches()

		// Case conflict against a surviving branch must fall back to rebuild without panicking.
		err := ddb.NewBranchAtCommit(ctx, ref.NewBranchRef(fmt.Sprintf("B%04d", total-1)), base, nil)
		var existing *ExistingRefError
		require.ErrorAs(t, err, &existing)
		require.Equal(t, fmt.Sprintf("b%04d", total-1), existing.Ref.GetPath())

		ddb.refCaseIdx.mu.Lock()
		rebuildsAfter := ddb.refCaseIdx.rebuilds
		ddb.refCaseIdx.mu.Unlock()
		require.Equal(t, rebuildsBefore+1, rebuildsAfter, "expected fallback rebuild after GC collected stale chunks")

		// A branch that was deleted before GC can now be recreated with a different casing.
		require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("B0000"), base, nil))
	})
}

func TestDeleteBranchLastBranchCheck(t *testing.T) {
	ddb, ctx, base := newMemDoltDBWithDefaultBranch(t, "main")

	// Deleting the only branch must fail with ErrCannotDeleteLastBranch.
	require.ErrorIs(t, ddb.DeleteBranch(ctx, ref.NewBranchRef("main"), nil), ErrCannotDeleteLastBranch)

	// Non-branch refs (tags, remotes, working sets) must not count as branches.
	require.NoError(t, ddb.NewTagAtCommit(ctx, ref.NewTagRef("v1"), base, &datas.TagMeta{Name: "Bill", Email: "bill@example.com"}))
	require.NoError(t, ddb.SetHeadToCommit(ctx, ref.NewRemoteRef("origin", "main"), base))
	require.ErrorIs(t, ddb.DeleteBranch(ctx, ref.NewBranchRef("main"), nil), ErrCannotDeleteLastBranch)

	// Adding a second branch allows deleting the first, and then the remaining one cannot be deleted.
	require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("other"), base, nil))
	require.NoError(t, ddb.DeleteBranch(ctx, ref.NewBranchRef("main"), nil))
	require.ErrorIs(t, ddb.DeleteBranch(ctx, ref.NewBranchRef("other"), nil), ErrCannotDeleteLastBranch)
}

func TestVisitRefsOfTypePrefixFiltering(t *testing.T) {
	ddb, ctx, base := newMemDoltDBWithDefaultBranch(t, "main")

	require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("alpha"), base, nil))
	require.NoError(t, ddb.NewBranchAtCommit(ctx, ref.NewBranchRef("zeta"), base, nil))
	require.NoError(t, ddb.NewTagAtCommit(ctx, ref.NewTagRef("v1"), base, &datas.TagMeta{Name: "Bill", Email: "bill@example.com"}))
	require.NoError(t, ddb.NewTagAtCommit(ctx, ref.NewTagRef("v2"), base, &datas.TagMeta{Name: "Bill", Email: "bill@example.com"}))
	require.NoError(t, ddb.SetHeadToCommit(ctx, ref.NewRemoteRef("origin", "main"), base))

	collect := func(filter map[ref.RefType]struct{}) []string {
		var got []string
		err := ddb.VisitRefsOfType(ctx, filter, func(r ref.DoltRef, _ hash.Hash) error {
			got = append(got, r.String())
			return nil
		})
		require.NoError(t, err)
		return got
	}

	require.Empty(t, collect(nil))
	require.Equal(t, []string{
		"refs/heads/alpha",
		"refs/heads/main",
		"refs/heads/zeta",
	}, collect(branchRefFilter))
	require.Equal(t, []string{
		"refs/tags/v1",
		"refs/tags/v2",
	}, collect(tagsRefFilter))
	require.Equal(t, []string{
		"refs/remotes/origin/main",
	}, collect(remotesRefFilter))
	require.Equal(t, []string{
		"refs/heads/alpha",
		"refs/heads/main",
		"refs/heads/zeta",
		"refs/internal/create",
		"refs/remotes/origin/main",
		"refs/tags/v1",
		"refs/tags/v2",
	}, collect(ref.HeadRefTypes))
}
