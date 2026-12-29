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

package git

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dolthub/dolt/go/store/testutils/gitrepo"
)

// TestMain allows the test binary to impersonate deterministic helper commands
// in place of git for the cmdReadCloser tests.
func TestMain(m *testing.M) {
	// See https://abhinavg.net/2022/05/15/hijack-testmain/
	if os.Getenv(gitWithoutNoWriteFetchHeadEnv) != "" {
		os.Exit(runGitWithoutNoWriteFetchHead(os.Args[1:]))
	}
	if os.Getenv(warnSizeEnv) != "" {
		os.Args = []string{os.Args[0], "warnsize"}
	}
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "warnsize":
			// Stands in for a git that warns on stderr and still succeeds.
			_, _ = os.Stderr.WriteString("error: packfile objects/pack/pack-abc.pack index unavailable\n")
			_, _ = os.Stdout.WriteString("321\n")
			os.Exit(0)
		case "warnfail":
			_, _ = os.Stdout.WriteString("out\n")
			_, _ = os.Stderr.WriteString("fatal: boom\n")
			os.Exit(3)
		case "stdoutfail":
			_, _ = os.Stdout.WriteString("abc")
			os.Exit(3)
		case "yes":
			// Dies of SIGPIPE on Unix once the pipe closes. Windows has no signals,
			// so exit nonzero by hand when the write fails.
			for {
				if _, err := os.Stdout.WriteString("y\n"); err != nil {
					os.Exit(3)
				}
			}
		case "holdpipe":
			// Stands in for git's transport: records its pid, then holds the pipes it
			// inherited for a minute. It never writes to them, so nothing about the
			// read end being closed can end it early.
			if err := os.WriteFile(os.Args[2], []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
				os.Exit(1)
			}
			time.Sleep(time.Minute)
			os.Exit(0)
		case "orphanexit", "orphanwait":
			// Stands in for git: spawns a "transport" holding our pipes, then either
			// exits and orphans it, or stays alive to be cancelled.
			exe, err := os.Executable()
			if err != nil {
				os.Exit(1)
			}
			child := exec.Command(exe, "holdpipe", os.Args[2])
			child.Stdout = os.Stdout
			child.Stderr = os.Stderr
			if err := child.Start(); err != nil {
				os.Exit(1)
			}
			if os.Args[1] == "orphanwait" {
				time.Sleep(time.Minute)
			}
			os.Exit(0)
		}
	}
	os.Exit(m.Run())
}

// helperCommandRunner returns a Runner that re-executes this test binary, so the
// helper commands in TestMain can act as the child process.
func helperCommandRunner(t *testing.T) *Runner {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return NewRunnerWithGitPath(t.TempDir(), exe)
}

func testAuthor() *Identity {
	return &Identity{Name: "gitapi test", Email: "gitapi@test.invalid"}
}

func tempIndexFile(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "index")
}

func newTestRepo(t *testing.T, ctx context.Context) (*gitrepo.Repo, *Runner, GitAPI) {
	t.Helper()

	repoDir := filepath.Join(t.TempDir(), "repo.git")
	repo, err := gitrepo.InitBare(ctx, repoDir)
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewRunner(repo.GitDir)
	if err != nil {
		t.Fatal(err)
	}
	return repo, r, NewGitAPIImpl(r)
}

func TestGitAPIImpl_HashObject_RoundTrip(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	want := []byte("hello dolt\n")
	oid, err := api.HashObject(ctx, bytes.NewReader(want))
	if err != nil {
		t.Fatal(err)
	}
	if oid == "" {
		t.Fatalf("expected non-empty oid")
	}

	typ, err := api.CatFileType(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}
	if typ != "blob" {
		t.Fatalf("expected type blob, got %q", typ)
	}

	rc, err := api.BlobReader(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("blob mismatch: got %q, want %q", string(got), string(want))
	}
}

func TestGitAPIImpl_HashObject_Empty(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	oid, err := api.HashObject(ctx, bytes.NewReader(nil))
	if err != nil {
		t.Fatal(err)
	}
	if oid == "" {
		t.Fatalf("expected non-empty oid")
	}

	sz, err := api.BlobSize(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}
	if sz != 0 {
		t.Fatalf("expected size 0, got %d", sz)
	}
}

func TestGitAPIImpl_ResolveRefCommit_Missing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	_, err := api.ResolveRefCommit(ctx, "refs/does/not/exist")
	if err == nil {
		t.Fatalf("expected error")
	}
	var rnf *RefNotFoundError
	if !errors.As(err, &rnf) {
		t.Fatalf("expected RefNotFoundError, got %T: %v", err, err)
	}
}

func TestGitAPIImpl_ResolveRefCommit_Exists(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	indexFile := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}
	treeOID, err := api.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "c1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	ref := "refs/test/resolve-ref"
	if err := api.UpdateRef(ctx, ref, commitOID, "set"); err != nil {
		t.Fatal(err)
	}
	got, err := api.ResolveRefCommit(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if got != commitOID {
		t.Fatalf("ref mismatch: got %q, want %q", got, commitOID)
	}
}

func TestGitAPIImpl_WriteTree_FromEmptyIndex(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	indexFile := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}

	want := []byte("file contents\n")
	blobOID, err := api.HashObject(ctx, bytes.NewReader(want))
	if err != nil {
		t.Fatal(err)
	}

	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", blobOID, "a/b.txt"); err != nil {
		t.Fatal(err)
	}

	treeOID, err := api.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "test commit", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	gotBlobOID, err := api.ResolvePathBlob(ctx, commitOID, "a/b.txt")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := api.BlobReader(ctx, gotBlobOID)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("blob mismatch: got %q, want %q", string(got), string(want))
	}
}

func TestGitAPIImpl_UpdateIndexCacheInfo_ReplacesExistingEntry(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	indexFile := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}

	path := "same.txt"

	oid1, err := api.HashObject(ctx, bytes.NewReader([]byte("one\n")))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oid1, path); err != nil {
		t.Fatal(err)
	}

	// Update the same path again; this should succeed and replace the index entry.
	oid2, err := api.HashObject(ctx, bytes.NewReader([]byte("two\n")))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oid2, path); err != nil {
		t.Fatal(err)
	}

	treeOID, err := api.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "replace entry", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	gotBlobOID, err := api.ResolvePathBlob(ctx, commitOID, path)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := api.BlobReader(ctx, gotBlobOID)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, []byte("two\n")) {
		t.Fatalf("expected replacement contents %q, got %q", "two\n", string(got))
	}
}

func TestGitAPIImpl_UpdateIndexCacheInfo_FileDirectoryConflictErrors(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	indexFile := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}

	oidDirChild, err := api.HashObject(ctx, bytes.NewReader([]byte("child\n")))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oidDirChild, "a/b.txt"); err != nil {
		t.Fatal(err)
	}

	// Now try to stage "a" as a file; git should reject this (file vs directory conflict).
	oidA, err := api.HashObject(ctx, bytes.NewReader([]byte("a\n")))
	if err != nil {
		t.Fatal(err)
	}
	err = api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oidA, "a")
	if err == nil {
		t.Fatalf("expected conflict error staging %q when %q exists", "a", "a/b.txt")
	}

	// Inverse conflict: stage "x" as a file, then try to stage "x/y".
	indexFile2 := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile2); err != nil {
		t.Fatal(err)
	}

	oidX, err := api.HashObject(ctx, bytes.NewReader([]byte("x\n")))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile2, "100644", oidX, "x"); err != nil {
		t.Fatal(err)
	}

	oidXY, err := api.HashObject(ctx, bytes.NewReader([]byte("xy\n")))
	if err != nil {
		t.Fatal(err)
	}
	err = api.UpdateIndexCacheInfo(ctx, indexFile2, "100644", oidXY, "x/y.txt")
	if err == nil {
		t.Fatalf("expected conflict error staging %q when %q exists", "x/y.txt", "x")
	}
}

func TestGitAPIImpl_ResolvePathObject_BlobAndTree(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	indexFile := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}

	blobOID, err := api.HashObject(ctx, bytes.NewReader([]byte("hi\n")))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", blobOID, "dir/file.txt"); err != nil {
		t.Fatal(err)
	}
	treeOID, err := api.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "seed", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	gotOID, gotTyp, err := api.ResolvePathObject(ctx, commitOID, "dir/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if gotTyp != ObjectTypeBlob {
		t.Fatalf("expected type blob, got %q", gotTyp)
	}
	if gotOID != blobOID {
		t.Fatalf("expected oid %q, got %q", blobOID, gotOID)
	}

	_, gotTyp, err = api.ResolvePathObject(ctx, commitOID, "dir")
	if err != nil {
		t.Fatal(err)
	}
	if gotTyp != ObjectTypeTree {
		t.Fatalf("expected type tree, got %q", gotTyp)
	}
}

func TestGitAPIImpl_ListTree_NonRecursive(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	indexFile := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}

	oidA, err := api.HashObject(ctx, bytes.NewReader([]byte("a\n")))
	if err != nil {
		t.Fatal(err)
	}
	oidB, err := api.HashObject(ctx, bytes.NewReader([]byte("b\n")))
	if err != nil {
		t.Fatal(err)
	}
	oidX, err := api.HashObject(ctx, bytes.NewReader([]byte("x\n")))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oidA, "dir/a.txt"); err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oidB, "dir/b.txt"); err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oidX, "dir/sub/x.txt"); err != nil {
		t.Fatal(err)
	}

	treeOID, err := api.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "seed", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	entries, err := api.ListTree(ctx, commitOID, "dir")
	if err != nil {
		t.Fatal(err)
	}
	// Expect: a.txt (blob), b.txt (blob), sub (tree)
	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d: %+v", len(entries), entries)
	}

	var gotA, gotB, gotSub bool
	for _, e := range entries {
		switch e.Name {
		case "a.txt":
			gotA = true
			if e.Type != ObjectTypeBlob || e.OID != oidA {
				t.Fatalf("unexpected a.txt entry: %+v", e)
			}
		case "b.txt":
			gotB = true
			if e.Type != ObjectTypeBlob || e.OID != oidB {
				t.Fatalf("unexpected b.txt entry: %+v", e)
			}
		case "sub":
			gotSub = true
			if e.Type != ObjectTypeTree || e.OID == "" {
				t.Fatalf("unexpected sub entry: %+v", e)
			}
		default:
			t.Fatalf("unexpected entry: %+v", e)
		}
	}
	if !gotA || !gotB || !gotSub {
		t.Fatalf("missing expected entries: gotA=%v gotB=%v gotSub=%v", gotA, gotB, gotSub)
	}
}

func TestGitAPIImpl_ListTreeRecursive_IncludesTreesAndFullPaths(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	indexFile := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}

	oidA, err := api.HashObject(ctx, bytes.NewReader([]byte("a\n")))
	if err != nil {
		t.Fatal(err)
	}
	oidX, err := api.HashObject(ctx, bytes.NewReader([]byte("x\n")))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oidA, "dir/a.txt"); err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oidX, "dir/sub/x.txt"); err != nil {
		t.Fatal(err)
	}

	treeOID, err := api.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "seed", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	entries, err := api.ListTreeRecursive(ctx, commitOID)
	if err != nil {
		t.Fatal(err)
	}

	// Expect full paths for blobs and explicit tree entries for directories.
	// With `git ls-tree -r -t`, we should see at least:
	// - dir (tree)
	// - dir/sub (tree)
	// - dir/a.txt (blob)
	// - dir/sub/x.txt (blob)
	if len(entries) < 4 {
		t.Fatalf("expected >= 4 entries, got %d: %+v", len(entries), entries)
	}

	got := map[string]TreeEntry{}
	for _, e := range entries {
		got[e.Name] = e
	}

	if e, ok := got["dir/a.txt"]; !ok {
		t.Fatalf("missing entry dir/a.txt")
	} else if e.Type != ObjectTypeBlob || e.OID != oidA {
		t.Fatalf("unexpected dir/a.txt entry: %+v", e)
	}
	if e, ok := got["dir/sub/x.txt"]; !ok {
		t.Fatalf("missing entry dir/sub/x.txt")
	} else if e.Type != ObjectTypeBlob || e.OID != oidX {
		t.Fatalf("unexpected dir/sub/x.txt entry: %+v", e)
	}
	if e, ok := got["dir"]; !ok {
		t.Fatalf("missing entry dir (tree)")
	} else if e.Type != ObjectTypeTree || e.OID == "" {
		t.Fatalf("unexpected dir entry: %+v", e)
	}
	if e, ok := got["dir/sub"]; !ok {
		t.Fatalf("missing entry dir/sub (tree)")
	} else if e.Type != ObjectTypeTree || e.OID == "" {
		t.Fatalf("unexpected dir/sub entry: %+v", e)
	}
}

func TestGitAPIImpl_RemoveIndexPaths_RemovesFromIndex(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	indexFile := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}

	oidA, err := api.HashObject(ctx, bytes.NewReader([]byte("a\n")))
	if err != nil {
		t.Fatal(err)
	}
	oidB, err := api.HashObject(ctx, bytes.NewReader([]byte("b\n")))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oidA, "a.txt"); err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", oidB, "b.txt"); err != nil {
		t.Fatal(err)
	}

	if err := api.RemoveIndexPaths(ctx, indexFile, []string{"a.txt"}); err != nil {
		t.Fatal(err)
	}

	treeOID, err := api.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "seed", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	// a.txt removed, b.txt still present
	_, err = api.ResolvePathBlob(ctx, commitOID, "a.txt")
	if err == nil {
		t.Fatalf("expected a.txt missing")
	}
	var pnf *PathNotFoundError
	if !errors.As(err, &pnf) {
		t.Fatalf("expected PathNotFoundError, got %T: %v", err, err)
	}

	gotB, err := api.ResolvePathBlob(ctx, commitOID, "b.txt")
	if err != nil {
		t.Fatal(err)
	}
	if gotB != oidB {
		t.Fatalf("expected b.txt oid %q, got %q", oidB, gotB)
	}
}

func TestGitAPIImpl_ReadTree_PreservesExistingPaths(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, r, api := newTestRepo(t, ctx)

	// Base commit with one file.
	baseIndex := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, baseIndex); err != nil {
		t.Fatal(err)
	}
	baseContent := []byte("base\n")
	baseBlob, err := api.HashObject(ctx, bytes.NewReader(baseContent))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, baseIndex, "100644", baseBlob, "base.txt"); err != nil {
		t.Fatal(err)
	}
	baseTree, err := api.WriteTree(ctx, baseIndex)
	if err != nil {
		t.Fatal(err)
	}
	baseCommit, err := api.CommitTree(ctx, baseTree, nil, "base", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	// New index starts from base commit's tree, then adds a new path.
	indexFile := tempIndexFile(t)
	if err := api.ReadTree(ctx, baseCommit, indexFile); err != nil {
		t.Fatal(err)
	}

	newContent := []byte("new\n")
	newBlob, err := api.HashObject(ctx, bytes.NewReader(newContent))
	if err != nil {
		t.Fatal(err)
	}
	if err := api.UpdateIndexCacheInfo(ctx, indexFile, "100644", newBlob, "new.txt"); err != nil {
		t.Fatal(err)
	}

	treeOID, err := api.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	parent := baseCommit
	childCommit, err := api.CommitTree(ctx, treeOID, &parent, "child", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	// Verify base path still exists in child commit.
	gotBase, err := api.ResolvePathBlob(ctx, childCommit, "base.txt")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := api.BlobReader(ctx, gotBase)
	if err != nil {
		t.Fatal(err)
	}
	baseGotBytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(baseGotBytes, baseContent) {
		t.Fatalf("base blob mismatch: got %q, want %q", string(baseGotBytes), string(baseContent))
	}

	// Verify new path exists in child commit.
	gotNew, err := api.ResolvePathBlob(ctx, childCommit, "new.txt")
	if err != nil {
		t.Fatal(err)
	}
	rc, err = api.BlobReader(ctx, gotNew)
	if err != nil {
		t.Fatal(err)
	}
	newGotBytes, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(newGotBytes, newContent) {
		t.Fatalf("new blob mismatch: got %q, want %q", string(newGotBytes), string(newContent))
	}

	// Verify parent relationship using git rev-parse.
	out, err := r.Run(ctx, RunOptions{}, "rev-parse", childCommit.String()+"^")
	if err != nil {
		t.Fatal(err)
	}
	out = bytes.TrimSpace(out)
	if len(out) == 0 {
		t.Fatalf("rev-parse returned empty output")
	}
	if gotParent := string(out); gotParent != baseCommit.String() {
		t.Fatalf("parent mismatch: got %q, want %q", gotParent, baseCommit.String())
	}
}

func TestGitAPIImpl_UpdateRef_And_CAS(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	// Create two commits on the same tree.
	indexFile := tempIndexFile(t)
	if err := api.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}
	treeOID, err := api.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	c1, err := api.CommitTree(ctx, treeOID, nil, "c1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	c2, err := api.CommitTree(ctx, treeOID, nil, "c2", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	if c1 == c2 {
		// Extremely unlikely, but avoid flaky tests if git ends up producing identical commits.
		// In that case, ensure c2 differs by changing the message again.
		c2, err = api.CommitTree(ctx, treeOID, nil, "c2b", testAuthor())
		if err != nil {
			t.Fatal(err)
		}
		if c1 == c2 {
			t.Fatalf("expected distinct commit oids")
		}
	}

	ref := "refs/test/gitapi"
	if err := api.UpdateRef(ctx, ref, c1, "set c1"); err != nil {
		t.Fatal(err)
	}
	got, ok, err := api.TryResolveRefCommit(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("expected ref to exist")
	}
	if got != c1 {
		t.Fatalf("ref mismatch: got %q, want %q", got, c1)
	}

	// CAS update from c1 -> c2 succeeds.
	if err := api.UpdateRefCAS(ctx, ref, c2, c1, "cas to c2"); err != nil {
		t.Fatal(err)
	}
	got, ok, err = api.TryResolveRefCommit(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != c2 {
		t.Fatalf("ref mismatch after cas: ok=%v got=%q want=%q", ok, got, c2)
	}

	// CAS update with stale old oid fails.
	err = api.UpdateRefCAS(ctx, ref, c1, c1, "stale cas") // old oid should be c2 now, not c1.
	if err == nil {
		t.Fatalf("expected cas mismatch error")
	}
	// Ensure ref still points to c2 after failure.
	got, ok, err = api.TryResolveRefCommit(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != c2 {
		t.Fatalf("ref changed unexpectedly: ok=%v got=%q want=%q", ok, got, c2)
	}
}

func TestGitAPIImpl_FetchRef_ForcedUpdatesTrackingRef(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	remoteRepo, _, remoteAPI := newTestRepo(t, ctx)

	// Create two commits on the same tree in the remote.
	indexFile := tempIndexFile(t)
	if err := remoteAPI.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}
	treeOID, err := remoteAPI.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	c1, err := remoteAPI.CommitTree(ctx, treeOID, nil, "c1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	c2, err := remoteAPI.CommitTree(ctx, treeOID, nil, "c2", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	if c1 == c2 {
		c2, err = remoteAPI.CommitTree(ctx, treeOID, nil, "c2b", testAuthor())
		if err != nil {
			t.Fatal(err)
		}
		if c1 == c2 {
			t.Fatalf("expected distinct commit oids")
		}
	}

	remoteDataRef := "refs/dolt/data"
	if err := remoteAPI.UpdateRef(ctx, remoteDataRef, c2, "seed remote"); err != nil {
		t.Fatal(err)
	}

	_, localRunner, localAPI := newTestRepo(t, ctx)
	_, err = localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir)
	if err != nil {
		t.Fatal(err)
	}

	dstRef := "refs/dolt/remotes/origin/data"
	if err := localAPI.FetchRef(ctx, "origin", remoteDataRef, dstRef); err != nil {
		t.Fatal(err)
	}
	got, err := localAPI.ResolveRefCommit(ctx, dstRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != c2 {
		t.Fatalf("tracking ref mismatch: got %q, want %q", got, c2)
	}

	// Rewind the remote ref to c1 and ensure a subsequent fetch forces the tracking ref backwards.
	if err := remoteAPI.UpdateRef(ctx, remoteDataRef, c1, "rewind remote"); err != nil {
		t.Fatal(err)
	}
	if err := localAPI.FetchRef(ctx, "origin", remoteDataRef, dstRef); err != nil {
		t.Fatal(err)
	}
	got, err = localAPI.ResolveRefCommit(ctx, dstRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != c1 {
		t.Fatalf("tracking ref mismatch after rewind: got %q, want %q", got, c1)
	}
}

func TestGitAPIImpl_FetchRef_MissingRemoteRefReturnsRefNotFound(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	remoteRepo, _, _ := newTestRepo(t, ctx)

	_, localRunner, localAPI := newTestRepo(t, ctx)
	_, err := localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir)
	if err != nil {
		t.Fatal(err)
	}

	remoteDataRef := "refs/dolt/data"
	dstRef := "refs/dolt/remotes/origin/data"
	err = localAPI.FetchRef(ctx, "origin", remoteDataRef, dstRef)
	if err == nil {
		t.Fatalf("expected error")
	}
	var rnf *RefNotFoundError
	if !errors.As(err, &rnf) {
		t.Fatalf("expected RefNotFoundError, got %T: %v", err, err)
	}
	if rnf.Ref != remoteDataRef {
		t.Fatalf("expected missing ref %q, got %q", remoteDataRef, rnf.Ref)
	}
}

func TestGitAPIImpl_PushRefWithLease_SucceedsThenRejectsStaleLease(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	remoteRepo, _, remoteAPI := newTestRepo(t, ctx)

	// Seed remote ref with r1, then later advance to r2.
	indexFile := tempIndexFile(t)
	if err := remoteAPI.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}
	treeOID, err := remoteAPI.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	r1, err := remoteAPI.CommitTree(ctx, treeOID, nil, "r1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	r2, err := remoteAPI.CommitTree(ctx, treeOID, nil, "r2", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	if r1 == r2 {
		r2, err = remoteAPI.CommitTree(ctx, treeOID, nil, "r2b", testAuthor())
		if err != nil {
			t.Fatal(err)
		}
		if r1 == r2 {
			t.Fatalf("expected distinct commit oids")
		}
	}

	remoteDataRef := "refs/dolt/data"
	if err := remoteAPI.UpdateRef(ctx, remoteDataRef, r1, "seed remote"); err != nil {
		t.Fatal(err)
	}

	_, localRunner, localAPI := newTestRepo(t, ctx)
	_, err = localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir)
	if err != nil {
		t.Fatal(err)
	}

	// Create a local commit l1 and set local refs/dolt/data to it (src ref for push).
	localIndex := tempIndexFile(t)
	if err := localAPI.ReadTreeEmpty(ctx, localIndex); err != nil {
		t.Fatal(err)
	}
	localTree, err := localAPI.WriteTree(ctx, localIndex)
	if err != nil {
		t.Fatal(err)
	}
	l1, err := localAPI.CommitTree(ctx, localTree, nil, "l1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	if err := localAPI.UpdateRef(ctx, remoteDataRef, l1, "set local src"); err != nil {
		t.Fatal(err)
	}

	// Lease matches remote (r1) -> push should succeed and overwrite remoteDataRef to l1.
	if err := localAPI.PushRefWithLease(ctx, "origin", remoteDataRef, remoteDataRef, r1); err != nil {
		t.Fatal(err)
	}
	got, err := remoteAPI.ResolveRefCommit(ctx, remoteDataRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != l1 {
		t.Fatalf("remote ref mismatch after push: got %q, want %q", got, l1)
	}

	// Advance remote to r2, then attempt a stale-lease push expecting r1 -> should fail and not clobber r2.
	if err := remoteAPI.UpdateRef(ctx, remoteDataRef, r2, "advance remote"); err != nil {
		t.Fatal(err)
	}
	err = localAPI.PushRefWithLease(ctx, "origin", remoteDataRef, remoteDataRef, r1)
	if err == nil {
		t.Fatalf("expected stale lease push to fail")
	}
	if !IsPushLeaseError(err) {
		t.Fatalf("expected PushLeaseError on stale lease, got %T: %v", err, err)
	}
	got, err = remoteAPI.ResolveRefCommit(ctx, remoteDataRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != r2 {
		t.Fatalf("remote ref changed unexpectedly on stale lease: got %q, want %q", got, r2)
	}
}

func TestGitAPIImpl_PushRefWithLease_CreatesWhenMissing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	remoteRepo, _, remoteAPI := newTestRepo(t, ctx)

	_, localRunner, localAPI := newTestRepo(t, ctx)
	_, err := localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir)
	if err != nil {
		t.Fatal(err)
	}

	// Create a local commit l1 and set local refs/dolt/data to it (src ref for push).
	indexFile := tempIndexFile(t)
	if err := localAPI.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}
	treeOID, err := localAPI.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	l1, err := localAPI.CommitTree(ctx, treeOID, nil, "l1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	srcRef := "refs/dolt/data"
	if err := localAPI.UpdateRef(ctx, srcRef, l1, "set local src"); err != nil {
		t.Fatal(err)
	}

	// Remote ref is missing. Push with an empty expected OID should create it.
	if err := localAPI.PushRefWithLease(ctx, "origin", srcRef, srcRef, ""); err != nil {
		t.Fatal(err)
	}

	got, err := remoteAPI.ResolveRefCommit(ctx, srcRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != l1 {
		t.Fatalf("remote ref mismatch after bootstrap push: got %q, want %q", got, l1)
	}

	// Pushing a new commit with empty expected OID now that the remote ref exists should fail with PushLeaseError.
	l2, err := localAPI.CommitTree(ctx, treeOID, nil, "l2", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	if err := localAPI.UpdateRef(ctx, srcRef, l2, "advance local src"); err != nil {
		t.Fatal(err)
	}
	err = localAPI.PushRefWithLease(ctx, "origin", srcRef, srcRef, "")
	if err == nil {
		t.Fatalf("expected create-if-missing push to fail once ref exists")
	}
	if !IsPushLeaseError(err) {
		t.Fatalf("expected PushLeaseError when remote ref already exists, got %T: %v", err, err)
	}
}

func TestGitAPIImpl_PushRefWithLease_NonLeaseErrorIsNotPushLeaseError(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, localRunner, localAPI := newTestRepo(t, ctx)

	missingRemote := filepath.Join(t.TempDir(), "missing.git")
	_, err := localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", missingRemote)
	if err != nil {
		t.Fatal(err)
	}

	indexFile := tempIndexFile(t)
	if err := localAPI.ReadTreeEmpty(ctx, indexFile); err != nil {
		t.Fatal(err)
	}
	treeOID, err := localAPI.WriteTree(ctx, indexFile)
	if err != nil {
		t.Fatal(err)
	}
	l1, err := localAPI.CommitTree(ctx, treeOID, nil, "l1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	srcRef := "refs/dolt/data"
	if err := localAPI.UpdateRef(ctx, srcRef, l1, "set local src"); err != nil {
		t.Fatal(err)
	}

	err = localAPI.PushRefWithLease(ctx, "origin", srcRef, srcRef, "")
	if err == nil {
		t.Fatalf("expected push to missing remote to fail")
	}
	if IsPushLeaseError(err) {
		t.Fatalf("expected non-lease push failure not to be PushLeaseError, got %T: %v", err, err)
	}
}

func TestIsPushLeaseRejectionErr(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "client stale info",
			err: &CmdError{
				ExitCode: 1,
				Output:   []byte("To /tmp/remote.git\n!\trefs/dolt/data:refs/dolt/data\t[rejected] (stale info)\nDone\nerror: failed to push some refs\n"),
			},
			want: true,
		},
		{
			name: "server incorrect old value",
			err: &CmdError{
				ExitCode: 1,
				Output:   []byte("remote: error: cannot lock ref 'refs/dolt/data': is at aaa but expected bbb\nTo /tmp/remote.git\n!\trefs/dolt/data:refs/dolt/data\t[remote rejected] (incorrect old value provided)\nDone\n"),
			},
			want: true,
		},
		{
			name: "server failed to lock",
			err: &CmdError{
				ExitCode: 1,
				Output:   []byte("To /tmp/remote.git\n!\trefs/dolt/data:refs/dolt/data\t[remote rejected] (failed to lock)\nDone\n"),
			},
			want: true,
		},
		{
			name: "fetch first and CRLF",
			err: &CmdError{
				ExitCode: 1,
				Output:   []byte("To /tmp/remote.git\r\n!\trefs/dolt/data:refs/dolt/data\t[rejected] (fetch first)\r\nDone\r\n"),
			},
			want: true,
		},
		{
			name: "non-fast-forward",
			err: &CmdError{
				ExitCode: 1,
				Output:   []byte("To /tmp/remote.git\n!\trefs/dolt/data:refs/dolt/data\t[rejected] (non-fast-forward)\nDone\n"),
			},
			want: true,
		},
		{
			name: "reference already exists",
			err: &CmdError{
				ExitCode: 1,
				Output:   []byte("To /tmp/remote.git\n!\trefs/dolt/data:refs/dolt/data\t[remote rejected] (reference already exists)\nDone\n"),
			},
			want: true,
		},
		{
			name: "pre-receive hook declined even with misleading remote text",
			err: &CmdError{
				ExitCode: 1,
				Output:   []byte("remote: stale info mentioned by hook\nTo /tmp/remote.git\n!\trefs/dolt/data:refs/dolt/data\t[remote rejected] (pre-receive hook declined)\nDone\n"),
			},
			want: false,
		},
		{
			name: "large file rejection",
			err: &CmdError{
				ExitCode: 1,
				Output:   []byte("To https://example.com/repo.git\n!\trefs/dolt/data:refs/dolt/data\t[remote rejected] (GH001: Large files detected)\nDone\n"),
			},
			want: false,
		},
		{
			name: "transport disconnect",
			err: &CmdError{
				ExitCode: 128,
				Output:   []byte("fatal: the remote end hung up unexpectedly\n"),
			},
			want: false,
		},
		{
			name: "non-cmd error",
			err:  errors.New("stale info"),
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isPushLeaseRejectionErr(tc.err); got != tc.want {
				t.Fatalf("isPushLeaseRejectionErr() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestGitAPIImpl_BlobSizes(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	blobs := [][]byte{
		[]byte("one"),
		[]byte("two two"),
		bytes.Repeat([]byte("x"), 1234),
	}
	oids := make([]OID, len(blobs))
	for i, b := range blobs {
		oid, err := api.HashObject(ctx, bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		oids[i] = oid
	}

	sizes, err := api.BlobSizes(ctx, oids)
	if err != nil {
		t.Fatal(err)
	}
	if len(sizes) != len(blobs) {
		t.Fatalf("expected %d sizes, got %d", len(blobs), len(sizes))
	}
	for i, b := range blobs {
		if sizes[i] != int64(len(b)) {
			t.Errorf("size[%d]: got %d, want %d", i, sizes[i], len(b))
		}
	}

	got, err := api.BlobSizes(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Fatalf("expected nil for empty input, got %v", got)
	}
}

func TestGitAPIImpl_BlobSizes_MissingOID(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	present, err := api.HashObject(ctx, bytes.NewReader([]byte("present")))
	if err != nil {
		t.Fatal(err)
	}
	missing := OID("2222222222222222222222222222222222222222")

	_, err = api.BlobSizes(ctx, []OID{present, missing})
	if err == nil {
		t.Fatal("expected an error for a missing oid, got nil")
	}
	if !strings.Contains(err.Error(), "missing") {
		t.Fatalf("error %q does not mention the missing object", err)
	}
}

func TestParseBatchHeaderSize(t *testing.T) {
	t.Parallel()

	oid := OID("1111111111111111111111111111111111111111")
	other := "2222222222222222222222222222222222222222"
	cases := []struct {
		name            string
		header          string
		want            int64
		wantErrContains string // "" means expect success
	}{
		{"valid", oid.String() + " blob 5\n", 5, ""},
		{"missing", oid.String() + " missing\n", 0, "missing"},
		{"ambiguous", oid.String() + " ambiguous\n", 0, "ambiguous"},
		{"desync", other + " blob 5\n", 0, "does not match"},
		{"unparseable", oid.String() + " blob notanumber\n", 0, "parse size"},
		{"empty", "\n", 0, "unexpected header"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseBatchHeaderSize(tc.header, oid)
			if tc.wantErrContains == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got != tc.want {
					t.Fatalf("size: got %d, want %d", got, tc.want)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected an error containing %q, got nil", tc.wantErrContains)
			}
			if !strings.Contains(err.Error(), tc.wantErrContains) {
				t.Fatalf("error %q does not contain %q", err, tc.wantErrContains)
			}
		})
	}
}

func TestCmdReadCloser_EarlyCloseSwallowsWaitError(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	r := helperCommandRunner(t)

	// A writer that never exits is still writing whenever we close, regardless of pipe buffer sizes.
	rc, cmd, err := r.Start(ctx, RunOptions{}, "yes")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(rc, make([]byte, 16)); err != nil {
		t.Fatal(err)
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("early Close must swallow the broken-pipe exit, got: %v", err)
	}
	if cmd.ProcessState == nil {
		t.Fatal("Close must reap the child process (no zombie)")
	}
}

func TestCmdReadCloser_DrainedNonZeroExitSurfaces(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	r := helperCommandRunner(t)

	rc, _, err := r.Start(ctx, RunOptions{}, "stdoutfail")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "abc" {
		t.Fatalf("stdout: got %q, want %q", got, "abc")
	}

	err = rc.Close()
	if err == nil {
		t.Fatal("a non-zero exit after a full drain must surface, got nil")
	}
	var ce *CmdError
	if !errors.As(err, &ce) {
		t.Fatalf("expected a *CmdError in the chain, got %T: %v", err, err)
	}
	if ce.ExitCode != 3 {
		t.Fatalf("exit code: got %d, want 3", ce.ExitCode)
	}
}

func TestGitAPIImpl_FetchRef_SucceedsWithUnopenableFetchHead(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11904
	t.Parallel()

	ctx := context.Background()
	localRepo, _, localAPI, remoteHead := newFetchableRepos(t, ctx)
	if err := os.Mkdir(filepath.Join(localRepo.GitDir, "FETCH_HEAD"), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := localAPI.FetchRef(ctx, "origin", "refs/dolt/data", "refs/dolt/remotes/origin/data"); err != nil {
		t.Fatalf("FetchRef failed on an unopenable FETCH_HEAD it does not need: %v", err)
	}
	requireTrackingRef(t, ctx, localAPI, remoteHead)
}

func newFetchableRepos(t *testing.T, ctx context.Context) (localRepo *gitrepo.Repo, localRunner *Runner, localAPI GitAPI, remoteHead OID) {
	t.Helper()

	remoteRepo, _, _ := newTestRepo(t, ctx)
	c1, err := remoteRepo.SetRefToTree(ctx, "refs/dolt/data", nil, "seed remote")
	if err != nil {
		t.Fatal(err)
	}

	localRepo, localRunner, localAPI = newTestRepo(t, ctx)
	if _, err := localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir); err != nil {
		t.Fatal(err)
	}
	return localRepo, localRunner, localAPI, OID(c1)
}

func requireTrackingRef(t *testing.T, ctx context.Context, api GitAPI, want OID) {
	t.Helper()

	got, ok, err := api.TryResolveRefCommit(ctx, "refs/dolt/remotes/origin/data")
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != want {
		t.Fatalf("tracking ref: got %q (found %v), want %q", got, ok, want)
	}
}

func TestGitAPIImpl_FetchRef_FallsBackOnGitWithoutNoWriteFetchHead(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11904
	t.Parallel()

	ctx := context.Background()
	localRepo, _, _, remoteHead := newFetchableRepos(t, ctx)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunnerWithGitPath(localRepo.GitDir, exe)
	r.extraEnv = []string{gitWithoutNoWriteFetchHeadEnv + "=1"}
	api := NewGitAPIImpl(r)

	for i := 0; i < 2; i++ {
		if err := api.FetchRef(ctx, "origin", "refs/dolt/data", "refs/dolt/remotes/origin/data"); err != nil {
			t.Fatalf("FetchRef %d with git lacking --no-write-fetch-head: %v", i+1, err)
		}
	}
	requireTrackingRef(t, ctx, api, remoteHead)
}

// warnSizeEnv makes the test act as a git that warns on stderr, prints a size on
// stdout and succeeds, whatever its arguments.
const warnSizeEnv = "DOLT_TEST_GIT_WARN_SIZE"

// gitWithoutNoWriteFetchHeadEnv makes the test act as git without the flag.
const gitWithoutNoWriteFetchHeadEnv = "DOLT_TEST_GIT_WITHOUT_NO_WRITE_FETCH_HEAD"

// runGitWithoutNoWriteFetchHead acts as git without the flag. It rejects
// --no-write-fetch-head and runs real git for other arguments.
func runGitWithoutNoWriteFetchHead(args []string) int {
	for _, a := range args {
		if a == "--no-write-fetch-head" {
			if _, err := os.Stderr.WriteString("error: unknown option `no-write-fetch-head'\n"); err != nil {
				return 1
			}
			return gitUsageExitCode
		}
	}
	gitPath, err := exec.LookPath("git")
	if err != nil {
		return 1
	}
	cmd := exec.Command(gitPath, args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return ee.ExitCode()
		}
		return 1
	}
	return 0
}

// BlobSize against a git that warns on stderr and then prints the size.
func TestGitAPIImpl_BlobSize_IgnoresStderrWarning(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12488
	t.Parallel()

	r := helperCommandRunner(t).WithExtraEnv(warnSizeEnv + "=1")
	n, err := NewGitAPIImpl(r).BlobSize(context.Background(), OID(strings.Repeat("a", 40)))
	if err != nil {
		t.Fatal(err)
	}
	if n != 321 {
		t.Fatalf("got size %d, want 321", n)
	}
}

// Fetch must not let git's automatic maintenance repack the repository: it detaches
// and can delete packs while the fetched objects are being read.
func TestGitAPIImpl_FetchRef_DoesNotAutoRepack(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12488
	t.Parallel()

	ctx := context.Background()
	localRepo, localRunner, _, remoteHead := newFetchableRepos(t, ctx)

	// Leave the repository due for a repack once the fetch lands: one pack already
	// present, the fetch kept as a second, and a limit of one. Maintenance runs in
	// the foreground so that its trace is complete when the fetch returns.
	if _, err := localRepo.SetRefToTree(ctx, "refs/heads/local", nil, "seed local"); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"repack"},
		{"config", "gc.autoPackLimit", "1"},
		{"config", "fetch.unpackLimit", "1"},
		{"config", "gc.autoDetach", "false"},
		{"config", "maintenance.autoDetach", "false"},
	} {
		if _, err := localRunner.Run(ctx, RunOptions{}, args...); err != nil {
			t.Fatal(err)
		}
	}

	trace := filepath.Join(t.TempDir(), "trace")
	api := NewGitAPIImpl(localRunner.WithExtraEnv("GIT_TRACE2_EVENT=" + trace))
	if err := api.FetchRef(ctx, "origin", "refs/dolt/data", "refs/dolt/remotes/origin/data"); err != nil {
		t.Fatal(err)
	}
	requireTrackingRef(t, ctx, api, remoteHead)

	b, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"fetch"`) {
		t.Fatalf("trace does not record the fetch:\n%s", b)
	}
	// Older gits still launch "gc --auto" here, which gc.auto=0 makes a no-op, so
	// look for the repack rather than for the launch.
	if strings.Contains(string(b), `"repack"`) {
		t.Fatalf("fetch repacked the repository:\n%s", b)
	}
}
