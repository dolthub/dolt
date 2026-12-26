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

package dbfactory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	filelocks "github.com/dolthub/file-locks"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/libraries/utils/earl"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/testutils/gitrepo"
	"github.com/dolthub/dolt/go/store/types"
)

// t.TempDir() includes the test name on disk, which can create very long paths on Windows.
// These tests create deep `refs/...` paths inside bare git repos and can hit MAX_PATH without
// long path support enabled. Use a short temp prefix on Windows to keep paths under the limit.
func shortTempDir(t *testing.T) string {
	t.Helper()
	if runtime.GOOS != "windows" {
		return t.TempDir()
	}

	dir, err := os.MkdirTemp("", "dolt")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestGitRemoteCacheKey(t *testing.T) {
	root := t.TempDir()
	key := func(root, rawURL string, ref interface{}) string {
		t.Helper()
		u, err := url.Parse(rawURL)
		require.NoError(t, err)
		params := map[string]interface{}{GitCacheRootParam: root}
		if ref != nil {
			params[GitRefParam] = ref
		}
		got, err := GitRemoteCacheKey(u, params)
		require.NoError(t, err)
		return got
	}
	const remoteURL = "git+https://example.com/repo.git"
	base := key(root, remoteURL, nil)
	for _, ref := range []interface{}{"", "  ", "refs/dolt/data", " refs/dolt/data "} {
		require.Equal(t, base, key(root, remoteURL, ref))
	}
	require.NotEqual(t, base, key(filepath.Join(root, "other-db"), remoteURL, nil))
	require.NotEqual(t, base, key(root, "git+https://example.com/other.git", nil))
	require.NotEqual(t, base, key(root, "git+https://example.com/Repo.git", nil))
	require.NotEqual(t, base, key(root, remoteURL, "refs/dolt/other"))
	require.NotEqual(t, base, key(root, remoteURL, "refs/dolt/Data"))
	// Query and fragment handling must match the factory's URL parsing.
	require.Equal(t, base, key(root, remoteURL+"?ref=ignored#ignored", nil))

	u, err := url.Parse(remoteURL)
	require.NoError(t, err)
	for _, params := range []map[string]interface{}{
		nil,
		{GitCacheRootParam: ""},
		{GitCacheRootParam: 42},
	} {
		_, err := GitRemoteCacheKey(u, params)
		require.ErrorContains(t, err, GitCacheRootParam)
	}
}

func TestGitRemoteURLString(t *testing.T) {
	tests := []struct {
		name     string
		rawURL   string
		expected string
	}{
		{
			name:     "ssh relative path reconstructs SCP-style",
			rawURL:   "ssh://git@myhost/./relative/repo.git",
			expected: "git@myhost:relative/repo.git",
		},
		{
			name:     "ssh absolute path unchanged",
			rawURL:   "ssh://git@myhost/abs/repo.git",
			expected: "ssh://git@myhost/abs/repo.git",
		},
		{
			name:     "https unchanged",
			rawURL:   "https://example.com/org/repo.git",
			expected: "https://example.com/org/repo.git",
		},
		{
			name:     "ssh no user relative path",
			rawURL:   "ssh://myhost/./relative/repo.git",
			expected: "myhost:relative/repo.git",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u, err := url.Parse(tt.rawURL)
			require.NoError(t, err)
			got := gitRemoteURLString(u)
			require.Equal(t, tt.expected, got)
		})
	}
}

func TestGitRemoteURLStringDriveLetter(t *testing.T) {
	for raw, expected := range map[string]string{
		"git+file:///C:/q/plain/r.git":     "file://C:/q/plain/r.git",
		"git+file:///C:/q/sp%20ace/r.git":  "file://C:/q/sp%20ace/r.git",
		"git+file://C:/q/sp%20ace/r.git":   "file://C:/q/sp%20ace/r.git",
		"git+file:///C:/q/sp ace/r.git":    "file://C:/q/sp%20ace/r.git",
		"git+file:///C:/q/pc%2541x/r.git":  "file://C:/q/pc%2541x/r.git",
		"git+file:///C:/q/ha%23sh/r.git":   "file://C:/q/ha%23sh/r.git",
		"git+file:///C:/q/z%C3%B6e/r.git":  "file://C:/q/z%C3%B6e/r.git",
		"git+file:///C:/q/100%/r.git":      "file://C:/q/100%25/r.git",
		"git+file:///C$/q/sp%20ace/r.git":  "file://C:/q/sp%20ace/r.git",
		"git+file:///C$/q/pc%2541x/r.git":  "file://C:/q/pc%2541x/r.git",
		"git+file:///tmp/q/sp%20ace/r.git": "file:///tmp/q/sp%20ace/r.git",
	} {
		t.Run(raw, func(t *testing.T) {
			u, err := earl.Parse(raw)
			require.NoError(t, err)
			remoteURL, _, err := parseGitRemoteFactoryURL(u, nil)
			require.NoError(t, err)
			require.Equal(t, expected, gitRemoteURLString(remoteURL))
		})
	}
}

func TestGitRemoteFactory_GitFile_RequiresGitCacheRootParam(t *testing.T) {
	ctx := context.Background()
	_, _, _, err := CreateDB(ctx, types.Format_DOLT, "git+file:///tmp/remote.git", map[string]interface{}{})
	require.Error(t, err)
	require.Contains(t, err.Error(), GitCacheRootParam)
}

func TestGitRemoteFactory_GitFile_CachesUnderRepoDoltDirAndCanWrite(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	localRepoRoot := shortTempDir(t)

	remotePath := filepath.ToSlash(remoteRepo.GitDir)
	remoteURL := "file://" + remotePath
	urlStr := "git+file://" + remotePath
	// The Dolt CLI stores caches under <repoRoot>/.dolt/git-remote-cache; the
	// factory uses git_cache_root verbatim, so the caller composes that path.
	cacheBase := filepath.Join(localRepoRoot, DoltDir, GitRemoteCacheDirName)
	params := map[string]interface{}{
		GitCacheRootParam: cacheBase,
	}

	db, vrw, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, params)
	require.NoError(t, err)
	require.NotNil(t, db)
	require.NotNil(t, vrw)

	sum := sha256.Sum256([]byte(remoteURL + "|" + "refs/dolt/data"))
	h := hex.EncodeToString(sum[:])
	cacheRepo := filepath.Join(cacheBase, h, "repo.git")
	_, err = os.Stat(filepath.Join(cacheRepo, "HEAD"))
	require.NoError(t, err)

	vs, ok := vrw.(*types.ValueStore)
	require.True(t, ok, "expected ValueReadWriter to be *types.ValueStore, got %T", vrw)
	cs := vs.ChunkStore()

	commitOneChunk(t, ctx, cs)

	// The table just written is spooled under the cache root.
	spools, err := filepath.Glob(filepath.Join(cacheBase, GitRemoteSpoolDirName, "*", "nbs-spool-*"))
	require.NoError(t, err)
	require.Len(t, spools, 1)

	require.NoError(t, db.Close())

	// Closing the only active lease releases the spool files right away.
	spools, err = filepath.Glob(filepath.Join(cacheBase, GitRemoteSpoolDirName, "*", "nbs-spool-*"))
	require.NoError(t, err)
	require.Empty(t, spools)

	// Remote should now have refs/dolt/data.
	cmd := exec.CommandContext(ctx, "git", "--git-dir", remoteRepo.GitDir, "rev-parse", "--verify", "--quiet", "refs/dolt/data^{commit}")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git rev-parse failed: %s", strings.TrimSpace(string(out)))
}

func TestGitRemoteFactory_GitFile_SHA256RemoteCanWrite(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12060
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	remoteRepo := newSHA256Remote(t, ctx, filepath.Join(shortTempDir(t), "remote.git"))

	remotePath := filepath.ToSlash(remoteRepo.GitDir)
	urlStr := "git+file://" + remotePath
	params := map[string]interface{}{
		GitCacheRootParam: filepath.Join(shortTempDir(t), DoltDir, GitRemoteCacheDirName),
	}

	db, vrw, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, params)
	require.NoError(t, err)
	commitOneChunk(t, ctx, vrw.(*types.ValueStore).ChunkStore())
	require.NoError(t, db.Close())

	out, err := exec.CommandContext(ctx, "git", "--git-dir", remoteRepo.GitDir, "rev-parse", "--verify", "--quiet", "refs/dolt/data^{commit}").CombinedOutput()
	require.NoError(t, err, "git rev-parse failed: %s", strings.TrimSpace(string(out)))
}

func TestGitRemoteFactory_RemoteInitFlagsIgnoresStderr(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12060
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	dir := shortTempDir(t)
	remoteURL := "file://" + filepath.ToSlash(newSHA256Remote(t, ctx, filepath.Join(dir, "remote.git")).GitDir)
	t.Setenv("GIT_TRACE", "1")
	flags, err := remoteInitFlags(ctx, filepath.Join(dir, "cache.git"), remoteURL)
	require.NoError(t, err)
	require.Equal(t, []string{"--object-format=sha256"}, flags)
}

func TestGitRemoteFactory_TwoClientsDistinctCacheDirsRoundtrip(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	// Extend the default 1s syncForRead TTL to 5s to account for slow CI machines.
	prevTTL := gitBlobstoreSyncForReadTTLOverride
	gitBlobstoreSyncForReadTTLOverride = 5 * time.Second
	t.Cleanup(func() { gitBlobstoreSyncForReadTTLOverride = prevTTL })

	ctx := context.Background()
	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	remotePath := filepath.ToSlash(remoteRepo.GitDir)
	urlStr := "git+file://" + remotePath

	noopGetAddrs := func(chunks.Chunk) chunks.InsertAddrsCb {
		return func(context.Context, hash.HashSet, chunks.PendingRefExists) error { return nil }
	}

	open := func(cacheRoot string) (db datas.Database, cs chunks.ChunkStore) {
		params := map[string]interface{}{
			GitCacheRootParam: cacheRoot,
		}
		d, vrw, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, params)
		require.NoError(t, err)
		require.NotNil(t, d)
		require.NotNil(t, vrw)

		vs, ok := vrw.(*types.ValueStore)
		require.True(t, ok, "expected ValueReadWriter to be *types.ValueStore, got %T", vrw)
		return d, vs.ChunkStore()
	}

	cacheA := shortTempDir(t)
	cacheB := shortTempDir(t)

	// Client A writes a root pointing at chunk A.
	dbA, csA := open(cacheA)
	cA := chunks.NewChunk([]byte("clientA\n"))
	require.NoError(t, csA.Put(ctx, cA, noopGetAddrs))
	lastA, err := csA.Root(ctx)
	require.NoError(t, err)
	okCommitA, err := csA.Commit(ctx, cA.Hash(), lastA)
	require.NoError(t, err)
	require.True(t, okCommitA)
	require.NoError(t, dbA.Close())

	// Client B reads chunk A, then writes chunk B and updates the root.
	dbB, csB := open(cacheB)
	require.NoError(t, csB.Rebase(ctx))
	rootB, err := csB.Root(ctx)
	require.NoError(t, err)
	require.Equal(t, cA.Hash(), rootB)
	gotA, err := csB.Get(ctx, cA.Hash())
	require.NoError(t, err)
	require.Equal(t, "clientA\n", string(gotA.Data()))

	cB := chunks.NewChunk([]byte("clientB\n"))
	require.NoError(t, csB.Put(ctx, cB, noopGetAddrs))
	okCommitB, err := csB.Commit(ctx, cB.Hash(), rootB)
	require.NoError(t, err)
	require.True(t, okCommitB)
	require.NoError(t, dbB.Close())

	// Cached blobstore: Rebase within syncForRead TTL skips upstream fetch.
	dbA2, csA2 := open(cacheA)
	require.NoError(t, csA2.Rebase(ctx))
	rootA2, err := csA2.Root(ctx)
	require.NoError(t, err)
	require.Equal(t, cA.Hash(), rootA2)

	time.Sleep(10 * time.Second)
	require.NoError(t, csA2.Rebase(ctx))
	rootA2After, err := csA2.Root(ctx)
	require.NoError(t, err)
	require.Equal(t, cB.Hash(), rootA2After)
	gotB, err := csA2.Get(ctx, cB.Hash())
	require.NoError(t, err)
	require.Equal(t, "clientB\n", string(gotB.Data()))
	require.NoError(t, dbA2.Close())
}

func TestGitRemoteFactory_GitFile_RemoteWithNoBranchesFails(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)

	localRepoRoot := shortTempDir(t)
	remotePath := filepath.ToSlash(remoteRepo.GitDir)
	urlStr := "git+file://" + remotePath
	params := map[string]interface{}{
		GitCacheRootParam: localRepoRoot,
	}

	_, _, _, err = CreateDB(ctx, types.Format_DOLT, urlStr, params)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrGitRemoteHasNoBranches)
}

func TestEnsureGitRemoteURL_IdempotentRemoteAlreadyExists(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	gitDir := filepath.Join(shortTempDir(t), "repo.git")

	// Create a real bare git repo.
	out, err := exec.CommandContext(ctx, "git", "init", "--bare", gitDir).CombinedOutput()
	require.NoError(t, err, "git init --bare failed: %s", string(out))

	remoteName := "origin"
	remoteURL := "https://example.com/repo.git"

	// First call: adds the remote.
	require.NoError(t, ensureGitRemoteURL(ctx, gitDir, remoteName, remoteURL))

	// Second call: remote already exists, falls back to set-url.
	require.NoError(t, ensureGitRemoteURL(ctx, gitDir, remoteName, remoteURL))

	// Verify the remote URL is correct.
	got, err := exec.CommandContext(ctx, "git", "--git-dir", gitDir, "remote", "get-url", remoteName).CombinedOutput()
	require.NoError(t, err, "git remote get-url failed: %s", string(got))
	require.Equal(t, remoteURL, strings.TrimSpace(string(got)))
}

func TestGitRemoteStores_GiveUpSpoolDirOnClose(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	root := shortTempDir(t)
	cacheBase := filepath.Join(root, DoltDir, GitRemoteCacheDirName)
	spoolDir := filepath.Join(cacheBase, GitRemoteSpoolDirName)
	urlStr := "git+file://" + filepath.ToSlash(remoteRepo.GitDir)
	params := map[string]interface{}{GitCacheRootParam: cacheBase}

	// Callers racing to open the remote end up sharing a store, and the rest are closed.
	var eg errgroup.Group
	for i := 0; i < 4; i++ {
		eg.Go(func() error {
			_, _, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, params)
			return err
		})
	}
	require.NoError(t, eg.Wait())
	lockFiles, err := filepath.Glob(filepath.Join(spoolDir, "*.lock"))
	require.NoError(t, err)
	require.Len(t, lockFiles, 1, "only the store in use holds a spool directory")

	_, vrw, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, params)
	require.NoError(t, err)
	commitOneChunk(t, ctx, vrw.(*types.ValueStore).ChunkStore())

	lock, err := filelocks.New(lockFiles[0])
	require.NoError(t, err)
	require.ErrorIs(t, lock.TryLock(), filelocks.ErrLocked, "a store with spools holds its lock")
	require.NoError(t, lock.Close())

	// The blobstore closes before the store's tables do, so its spools are still open then.
	require.NoError(t, CloseGitRemotesUnderRoot(root))
	entries, err := os.ReadDir(spoolDir)
	require.NoError(t, err)
	require.Empty(t, entries, "closing the root's stores gives up the spool directory")
}

func TestGitRemoteFactory_ReleasesSpoolsWhenLastLeaseCloses(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	t.Cleanup(func() { TeardownGitRemotes(ctx) })

	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	root := shortTempDir(t)
	cacheBase := filepath.Join(root, DoltDir, GitRemoteCacheDirName)
	urlStr := "git+file://" + filepath.ToSlash(remoteRepo.GitDir)
	params := map[string]interface{}{GitCacheRootParam: cacheBase}

	spools := func() []string {
		matches, err := filepath.Glob(filepath.Join(cacheBase, GitRemoteSpoolDirName, "*", "nbs-spool-*"))
		require.NoError(t, err)
		return matches
	}

	// Open two concurrent leases sharing the same cached store.
	db1, vrw1, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, params)
	require.NoError(t, err)
	db2, vrw2, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, params)
	require.NoError(t, err)
	require.True(t, datas.ChunkStoreFromDatabase(db1) == datas.ChunkStoreFromDatabase(db2))

	cs1 := vrw1.(*types.ValueStore).ChunkStore()
	c := chunks.NewChunk([]byte("leased spool chunk\n"))
	require.NoError(t, cs1.Put(ctx, c, func(chunks.Chunk) chunks.InsertAddrsCb {
		return func(context.Context, hash.HashSet, chunks.PendingRefExists) error { return nil }
	}))
	last, err := cs1.Root(ctx)
	require.NoError(t, err)
	ok, err := cs1.Commit(ctx, c.Hash(), last)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, spools(), 1)

	// Closing lease 1 (even twice) must keep spools alive while lease 2 is open.
	require.NoError(t, db1.Close())
	require.NoError(t, db1.Close())
	require.Len(t, spools(), 1)

	// Closing lease 2 drops active leases to zero and deletes the spool files.
	require.NoError(t, db2.Close())
	require.Empty(t, spools())

	// Reopening still reuses the cached store and lazily re-spools on read, then cleans up on close.
	db3, vrw3, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, params)
	require.NoError(t, err)
	require.True(t, datas.ChunkStoreFromDatabase(db3) == datas.ChunkStoreFromDatabase(db2))
	got, err := vrw3.(*types.ValueStore).ChunkStore().Get(ctx, c.Hash())
	require.NoError(t, err)
	require.Equal(t, c.Data(), got.Data())
	require.Len(t, spools(), 1)

	require.NoError(t, db3.Close())
	require.Empty(t, spools())
	_ = vrw2
}

func TestGitRemoteFactory_LongLivedHandleHoldsSpoolsOnlyDuringUse(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	t.Cleanup(func() { TeardownGitRemotes(ctx) })

	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	cacheBase := filepath.Join(shortTempDir(t), DoltDir, GitRemoteCacheDirName)
	urlStr := "git+file://" + filepath.ToSlash(remoteRepo.GitDir)
	requireSpools := func(n int) {
		t.Helper()
		matches, err := filepath.Glob(filepath.Join(cacheBase, GitRemoteSpoolDirName, "*", "nbs-spool-*"))
		require.NoError(t, err)
		require.Len(t, matches, n)
	}

	longLived, _, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, map[string]interface{}{GitCacheRootParam: cacheBase, LongLivedHandleParam: "true"})
	require.NoError(t, err)
	op, vrw, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, map[string]interface{}{GitCacheRootParam: cacheBase})
	require.NoError(t, err)

	cs := vrw.(*types.ValueStore).ChunkStore()
	c := chunks.NewChunk([]byte("long lived handle chunk\n"))
	require.NoError(t, cs.Put(ctx, c, func(chunks.Chunk) chunks.InsertAddrsCb {
		return func(context.Context, hash.HashSet, chunks.PendingRefExists) error { return nil }
	}))
	last, err := cs.Root(ctx)
	require.NoError(t, err)
	ok, err := cs.Commit(ctx, c.Hash(), last)
	require.NoError(t, err)
	require.True(t, ok)
	requireSpools(1)

	end := longLived.(LongLivedHandle).BeginUse()
	require.NoError(t, op.Close())
	requireSpools(1)
	require.NoError(t, end())
	require.NoError(t, end())
	requireSpools(0)

	// The handle still works outside of a use.
	got, err := datas.ChunkStoreFromDatabase(longLived).Get(ctx, c.Hash())
	require.NoError(t, err)
	require.Equal(t, c.Data(), got.Data())
	require.NoError(t, longLived.(LongLivedHandle).BeginUse()())
	requireSpools(0)
	require.NoError(t, longLived.Close())
}

// sql-server does not load its databases in runMain, so opening a git remote is what must
// clean up the spools of a server that was killed.
func TestGitRemoteFactory_CleansDeadSpoolDirs(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	root := shortTempDir(t)
	cacheBase := filepath.Join(root, DoltDir, GitRemoteCacheDirName)
	spoolDir := filepath.Join(cacheBase, GitRemoteSpoolDirName)
	t.Cleanup(func() { _ = CloseGitRemotesUnderRoot(root) })

	// A spool directory left by a killed process: nobody holds its lock.
	deadDir := filepath.Join(spoolDir, "locked-dead")
	require.NoError(t, os.MkdirAll(deadDir, 0o755))
	require.NoError(t, os.WriteFile(deadDir+".lock", nil, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(deadDir, "nbs-spool-dead"), []byte("dead"), 0o644))

	// A spool directory of another live process. The lock stands in for that process.
	liveDir := filepath.Join(spoolDir, "locked-live")
	require.NoError(t, os.MkdirAll(liveDir, 0o755))
	liveSpool := filepath.Join(liveDir, "nbs-spool-live")
	require.NoError(t, os.WriteFile(liveSpool, []byte("live"), 0o644))
	liveLock, err := filelocks.New(liveDir + ".lock")
	require.NoError(t, err)
	t.Cleanup(func() { _ = liveLock.Close() })
	require.NoError(t, liveLock.TryLock())

	urlStr := "git+file://" + filepath.ToSlash(remoteRepo.GitDir)
	_, _, _, err = CreateDB(ctx, types.Format_DOLT, urlStr, map[string]interface{}{GitCacheRootParam: cacheBase})
	require.NoError(t, err)

	_, err = os.Stat(deadDir)
	require.True(t, os.IsNotExist(err), "the dead process's spool directory must be removed")
	_, err = os.Stat(deadDir + ".lock")
	require.True(t, os.IsNotExist(err), "the dead process's lock file must be removed")
	_, err = os.Stat(liveSpool)
	require.NoError(t, err, "a live process's spools must be kept")
}

func TestCloseGitRemotesUnderRoot(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	ctx := context.Background()
	t.Cleanup(func() { TeardownGitRemotes(ctx) })

	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	urlStr := "git+file://" + filepath.ToSlash(remoteRepo.GitDir)
	open := func(root string) datas.Database {
		db, _, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, map[string]interface{}{GitCacheRootParam: filepath.Join(root, DoltDir, GitRemoteCacheDirName)})
		require.NoError(t, err)
		return db
	}

	rootA, rootB := shortTempDir(t), shortTempDir(t)
	dbA, dbB := open(rootA), open(rootB)
	require.True(t, datas.ChunkStoreFromDatabase(open(rootA)) == datas.ChunkStoreFromDatabase(dbA), "opens under the same root share one cached store")

	require.NoError(t, CloseGitRemotesUnderRoot(rootA))

	require.True(t, datas.ChunkStoreFromDatabase(open(rootB)) == datas.ChunkStoreFromDatabase(dbB), "closing one root's remotes must leave the others cached")

	// Deleting the cache repository is what eviction is for: an entry left behind would hand the next open
	// of this remote a store backed by files that are no longer there.
	require.NoError(t, os.RemoveAll(rootA))
	require.True(t, datas.ChunkStoreFromDatabase(open(rootA)) != datas.ChunkStoreFromDatabase(dbA), "the open after eviction must build a new store")
}

func TestGitRemoteFactory_ReopenSeesOtherCacheRootsPush(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	// Reopening returns the process-wide cached store, so it must fetch from the remote to see a push
	// made through a different cache root. A tiny TTL keeps the read-side fetch dedup from hiding that.
	prevTTL := gitBlobstoreSyncForReadTTLOverride
	gitBlobstoreSyncForReadTTLOverride = time.Nanosecond
	t.Cleanup(func() { gitBlobstoreSyncForReadTTLOverride = prevTTL })

	ctx := context.Background()
	t.Cleanup(func() { TeardownGitRemotes(ctx) })

	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	urlStr := "git+file://" + filepath.ToSlash(remoteRepo.GitDir)
	open := func(root string) (datas.Database, chunks.ChunkStore) {
		db, vrw, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, map[string]interface{}{GitCacheRootParam: filepath.Join(root, DoltDir, GitRemoteCacheDirName)})
		require.NoError(t, err)
		vs, ok := vrw.(*types.ValueStore)
		require.True(t, ok, "expected ValueReadWriter to be *types.ValueStore, got %T", vrw)
		return db, vs.ChunkStore()
	}
	noopGetAddrs := func(chunks.Chunk) chunks.InsertAddrsCb {
		return func(context.Context, hash.HashSet, chunks.PendingRefExists) error { return nil }
	}

	rootA, rootB := shortTempDir(t), shortTempDir(t)

	dbA, csA := open(rootA)
	cA := chunks.NewChunk([]byte("cacheRootA\n"))
	require.NoError(t, csA.Put(ctx, cA, noopGetAddrs))
	lastA, err := csA.Root(ctx)
	require.NoError(t, err)
	okCommit, err := csA.Commit(ctx, cA.Hash(), lastA)
	require.NoError(t, err)
	require.True(t, okCommit)

	// Cache root B pushes a new root on top of A's.
	_, csB := open(rootB)
	rootHash, err := csB.Root(ctx)
	require.NoError(t, err)
	require.Equal(t, cA.Hash(), rootHash)
	cB := chunks.NewChunk([]byte("cacheRootB\n"))
	require.NoError(t, csB.Put(ctx, cB, noopGetAddrs))
	okCommit, err = csB.Commit(ctx, cB.Hash(), rootHash)
	require.NoError(t, err)
	require.True(t, okCommit)

	dbA2, csA2 := open(rootA)
	require.True(t, datas.ChunkStoreFromDatabase(dbA2) == datas.ChunkStoreFromDatabase(dbA), "reopen under the same root returns the cached store")
	rootA2, err := csA2.Root(ctx)
	require.NoError(t, err)
	require.Equal(t, cB.Hash(), rootA2, "reopen must see the root pushed through cache root B")
	got, err := csA2.Get(ctx, cB.Hash())
	require.NoError(t, err)
	require.Equal(t, "cacheRootB\n", string(got.Data()))
}

func TestGitRemoteFactory_GitCacheRootParamUsedVerbatim(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}
	ctx := context.Background()
	t.Cleanup(func() { TeardownGitRemotes(ctx) })

	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)
	urlStr := "git+file://" + filepath.ToSlash(remoteRepo.GitDir)

	// GitCacheRootParam is used as the cache base verbatim: no .dolt/git-remote-cache
	// is appended, so a non-Dolt embedder gets a clean cache location.
	cacheDir := shortTempDir(t)
	db, _, _, err := CreateDB(ctx, types.Format_DOLT, urlStr, map[string]interface{}{GitCacheRootParam: cacheDir})
	require.NoError(t, err)
	require.NotNil(t, db)

	_, statErr := os.Stat(filepath.Join(cacheDir, DoltDir))
	require.True(t, os.IsNotExist(statErr), "cache dir must not contain a .dolt directory")

	entries, err := os.ReadDir(cacheDir)
	require.NoError(t, err)
	found := false
	for _, e := range entries {
		if e.IsDir() {
			if _, err := os.Stat(filepath.Join(cacheDir, e.Name(), "repo.git")); err == nil {
				found = true
			}
		}
	}
	require.True(t, found, "expected the cache repo directly under <git_cache_root>/<hash>/repo.git")
}

// commitOneChunk puts one chunk into |cs| and commits its hash as the root,
// which pushes it to the git remote behind |cs|.
func commitOneChunk(t *testing.T, ctx context.Context, cs chunks.ChunkStore) {
	t.Helper()
	c := chunks.NewChunk([]byte("hello\n"))
	err := cs.Put(ctx, c, func(chunks.Chunk) chunks.InsertAddrsCb {
		return func(context.Context, hash.HashSet, chunks.PendingRefExists) error { return nil }
	})
	require.NoError(t, err)
	last, err := cs.Root(ctx)
	require.NoError(t, err)
	ok, err := cs.Commit(ctx, c.Hash(), last)
	require.NoError(t, err)
	require.True(t, ok)
}

// newSHA256Remote creates a bare SHA-256 repository at |dir| with one commit
// on refs/heads/main. It skips the test when git cannot create one.
func newSHA256Remote(t *testing.T, ctx context.Context, dir string) *gitrepo.Repo {
	t.Helper()
	out, err := exec.CommandContext(ctx, "git", "init", "--bare", "--object-format=sha256", dir).CombinedOutput()
	if err != nil {
		t.Skipf("git cannot create a SHA-256 repository: %s", strings.TrimSpace(string(out)))
	}
	repo := &gitrepo.Repo{GitDir: dir}
	_, err = repo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)
	return repo
}
