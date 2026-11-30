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

package env

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/concurrentmap"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

const (
	testHomeDir = "/user/bheni"
	workingDir  = "/user/bheni/datasets/addresses"
)

func TestCanCreateDatabaseAtPathAllowsGitRemoteCache(t *testing.T) {
	dir := "/user/bheni/datasets/allow_git_remote_cache"
	doltDir := filepath.Join(dir, dbfactory.DoltDir)
	cacheDir := filepath.Join(doltDir, dbfactory.GitRemoteCacheDirName)

	// Any contents under .dolt/git-remote-cache should be ignored by CanCreateDatabaseAtPath.
	fs := filesys.NewInMemFS(
		[]string{
			testHomeDir,
			dir,
			doltDir,
			cacheDir,
			filepath.Join(cacheDir, "somecache"),
		},
		map[string][]byte{},
		dir,
	)

	ok, err := CanCreateDatabaseAtPath(fs, dir)
	require.NoError(t, err)
	require.True(t, ok)
}

func testHomeDirFunc() (string, error) {
	return testHomeDir, nil
}

func createTestEnv(isInitialized bool, hasLocalConfig bool) (*DoltEnv, *filesys.InMemFS) {
	initialDirs := []string{testHomeDir, workingDir}
	initialFiles := map[string][]byte{}

	if isInitialized {
		doltDir := filepath.Join(workingDir, dbfactory.DoltDir)
		doltDataDir := filepath.Join(workingDir, dbfactory.DoltDataDir)
		initialDirs = append(initialDirs, doltDir)
		initialDirs = append(initialDirs, doltDataDir)

		mainRef := ref.NewBranchRef(DefaultInitBranch)
		repoState := &RepoState{Head: ref.MarshalableRef{Ref: mainRef}, Remotes: concurrentmap.New[string, Remote](), Backups: concurrentmap.New[string, Remote](), Branches: concurrentmap.New[string, BranchConfig]()}
		repoStateData, err := json.Marshal(repoState)

		if err != nil {
			panic("Could not setup test.  Could not marshall repostate struct")
		}

		initialFiles[getRepoStateFile()] = []byte(repoStateData)

		if hasLocalConfig {
			initialFiles[getLocalConfigPath()] = []byte(`{"user.name":"bheni"}`)
		}
	} else if hasLocalConfig {
		panic("Bad test.  Cant have a local config in a non initialized directory.")
	}

	fs := filesys.NewInMemFS(initialDirs, initialFiles, workingDir)
	dEnv := LoadWithoutDB(context.Background(), testHomeDirFunc, fs, doltdb.InMemDoltDB, "test")

	return dEnv, fs
}

func createFileTestEnv(t *testing.T, workingDir, homeDir string) *DoltEnv {
	fs, err := filesys.LocalFilesysWithWorkingDir(filepath.ToSlash(workingDir))
	require.NoError(t, err)

	return LoadWithoutDB(context.Background(), func() (string, error) {
		return homeDir, nil
	}, fs, doltdb.LocalDirDoltDB, "test")
}

func TestNonRepoDir(t *testing.T) {
	dEnv, _ := createTestEnv(false, false)

	if !isCWDEmpty(dEnv) {
		t.Error("Should start with a clean wd")
	}

	if dEnv.HasDoltDir() || dEnv.HasLocalConfig() {
		t.Fatal("These should not exist in the environment for a non repo dir.")
	}

	if dEnv.CfgLoadErr != nil {
		t.Error("Only global config load / create error should result in an error")
	}

	if dEnv.RSLoadErr == nil {
		t.Error("File doesn't exist.  There should be an error if the directory doesn't exist.")
	}
}

func TestRepoDir(t *testing.T) {
	dEnv, _ := createTestEnv(true, true)
	assert.True(t, dEnv.HasDoltDir())
	assert.True(t, dEnv.HasLocalConfig())

	userName, err := dEnv.Config.GetString("user.name")
	require.NoError(t, err)
	assert.Equal(t, "bheni", userName)

	assert.NoError(t, dEnv.CfgLoadErr)
	// RSLoadErr will be set because the above method of creating the repo doesn't initialize a valid working or staged
}

func TestRepoDirNoLocal(t *testing.T) {
	dEnv, _ := createTestEnv(true, false)

	if !dEnv.HasDoltDir() {
		t.Fatal(".dolt dir should exist.")
	} else if dEnv.HasLocalConfig() {
		t.Fatal("This should not be here before creation")
	}

	require.NoError(t, dEnv.CfgLoadErr)
	// RSLoadErr will be set because the above method of creating the repo doesn't initialize a valid working or staged

	configDir, err := dEnv.FS.Abs(".")
	require.NoError(t, err)

	err = dEnv.Config.CreateLocalConfig(configDir, map[string]string{"user.name": "bheni"})
	require.NoError(t, err)

	if !dEnv.HasLocalConfig() {
		t.Error("Failed to create local config file")
	}

	if un, err := dEnv.Config.GetString("user.name"); err != nil || un != "bheni" {
		t.Error("Bad local config value.")
	}
}

func TestInitRepo(t *testing.T) {
	dEnv, _ := createTestEnv(false, false)
	err := dEnv.InitRepo(context.Background(), types.Format_DOLT, "aoeu aoeu", "aoeu@aoeu.org", DefaultInitBranch)
	require.NoError(t, err)
	defer dEnv.Close()

	_, err = dEnv.WorkingRoot(context.Background())
	require.NoError(t, err)

	_, err = dEnv.StagedRoot(context.Background())
	require.NoError(t, err)
}

// TestFailedInitCleanup checks that failed initialization preserves the original directory and can be retried.
func TestFailedInitCleanup(t *testing.T) {
	for _, existing := range []bool{false, true} {
		name := "fresh directory"
		if existing {
			name = "existing configuration and cache"
		}
		t.Run(name, func(t *testing.T) {
			dir, home := t.TempDir(), t.TempDir()
			doltDir := filepath.Join(dir, dbfactory.DoltDir)
			configPath := filepath.Join(doltDir, configFile)
			cachePath := filepath.Join(doltDir, dbfactory.GitRemoteCacheDirName, "cached")
			const configData = `{"user.name":"original"}`
			if existing {
				require.NoError(t, os.MkdirAll(filepath.Dir(cachePath), 0755))
				require.NoError(t, os.Mkdir(filepath.Join(doltDir, TmpDirName), 0755))
				require.NoError(t, os.WriteFile(configPath, []byte(configData), 0600))
				require.NoError(t, os.WriteFile(cachePath, []byte("cache"), 0600))
			}

			dEnv := createFileTestEnv(t, dir, home)
			defer dEnv.Close()
			err := dEnv.InitRepo(context.Background(), types.Format_DOLT, "", "user@example.com", DefaultInitBranch)
			require.ErrorContains(t, err, "empty author name")
			if existing {
				data, err := os.ReadFile(configPath)
				require.NoError(t, err)
				assert.Equal(t, configData, string(data))
				data, err = os.ReadFile(cachePath)
				require.NoError(t, err)
				assert.Equal(t, "cache", string(data))
				assert.DirExists(t, filepath.Join(doltDir, TmpDirName))
			} else {
				require.NoDirExists(t, doltDir)
			}

			retry := createFileTestEnv(t, dir, home)
			defer retry.Close()
			require.NoError(t, retry.InitRepo(context.Background(), types.Format_DOLT, "user", "user@example.com", DefaultInitBranch))
		})
	}
}

// TestInitRejectsInvalidDestination verifies a failed preflight leaves the destination alone.
func TestInitRejectsInvalidDestination(t *testing.T) {
	t.Run("existing repository and local configuration", func(t *testing.T) {
		dEnv, fs := createTestEnv(true, true)
		state, err := fs.ReadFile(getRepoStateFile())
		require.NoError(t, err)
		err = dEnv.InitRepo(context.Background(), types.Format_DOLT, "user", "user@example.com", DefaultInitBranch)
		require.ErrorIs(t, err, ErrCannotCreateDoltDirAlreadyExists)
		after, err := fs.ReadFile(getRepoStateFile())
		require.NoError(t, err)
		require.Equal(t, state, after)
		require.True(t, dEnv.HasDoltDataDir())
	})

	t.Run("missing working directory", func(t *testing.T) {
		dEnv, fs := createTestEnv(false, false)
		require.NoError(t, fs.Delete(workingDir, false))
		err := dEnv.InitRepo(context.Background(), types.Format_DOLT, "user", "user@example.com", DefaultInitBranch)
		require.ErrorIs(t, err, ErrCannotCreateDirDoesNotExist)
		exists, _ := fs.Exists(workingDir)
		require.False(t, exists)
	})
}

// TestInitPreservesDoltDirSymlink checks both occupied and dangling .dolt links.
func TestInitPreservesDoltDirSymlink(t *testing.T) {
	for _, targetExists := range []bool{true, false} {
		name := "dangling"
		if targetExists {
			name = "occupied"
		}
		t.Run(name, func(t *testing.T) {
			dir, home := t.TempDir(), t.TempDir()
			target := filepath.Join(t.TempDir(), "target")
			dataDir := filepath.Join(target, dbfactory.DataDir)
			marker := filepath.Join(dataDir, "existing")
			if targetExists {
				require.NoError(t, os.MkdirAll(dataDir, 0755))
				require.NoError(t, os.WriteFile(marker, []byte("preserve me"), 0600))
			}

			link := filepath.Join(dir, dbfactory.DoltDir)
			if err := os.Symlink(target, link); err != nil {
				t.Skipf("creating a directory symlink requires filesystem support: %v", err)
			}
			dEnv := createFileTestEnv(t, dir, home)
			defer dEnv.Close()
			err := dEnv.InitRepo(context.Background(), types.Format_DOLT, "", "user@example.com", DefaultInitBranch)
			require.Error(t, err)
			if targetExists {
				require.ErrorIs(t, err, ErrCannotCreateDoltDirAlreadyExists)
			}
			gotTarget, err := os.Readlink(link)
			require.NoError(t, err)
			require.Equal(t, target, gotTarget)
			if targetExists {
				data, err := os.ReadFile(marker)
				require.NoError(t, err)
				assert.Equal(t, "preserve me", string(data))
			}
		})
	}
}

// TestInitPreservesDanglingConfig verifies a config symlink survives even when its target is missing.
func TestInitPreservesDanglingConfig(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, dbfactory.DoltDir), 0755))
	link, target := filepath.Join(dir, getLocalConfigPath()), filepath.Join(dir, "missing")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("creating a symlink requires filesystem support: %v", err)
	}

	dEnv := createFileTestEnv(t, dir, t.TempDir())
	defer dEnv.Close()
	err := dEnv.InitRepo(context.Background(), types.Format_DOLT, "user", "user@example.com", DefaultInitBranch)
	require.ErrorIs(t, err, ErrCannotCreateDoltDirAlreadyExists)
	gotTarget, err := os.Readlink(link)
	require.NoError(t, err)
	assert.Equal(t, target, gotTarget)
}

// TestMigrateWorkingSet tests migrating a repo with the old RepoState fields to a new one
func TestMigrateWorkingSet(t *testing.T) {
	t.Skip("This fails under race on ubuntu / mac")

	// TODO: t.TempDir breaks on windows because of automatic cleanup (files still in use)
	working, err := os.MkdirTemp("", "TestMigrateWorkingSet*")
	require.NoError(t, err)

	homeDir, err := os.MkdirTemp("", "TestMigrateWorkingSet*")
	require.NoError(t, err)

	ctx := context.Background()
	dEnv := createFileTestEnv(t, working, homeDir)
	assert.NoError(t, dEnv.CfgLoadErr)

	err = dEnv.InitRepo(context.Background(), types.Format_DOLT, "aoeu aoeu", "aoeu@aoeu.org", DefaultInitBranch)
	require.NoError(t, err)
	defer dEnv.Close()

	ws, err := dEnv.WorkingSet(context.Background())
	require.NoError(t, err)

	// Make a new repo with the contents of this one, but with the working set cleared out and the repo state filled in
	// with the legacy values

	// We don't have a merge in progress, so we'll just fake one. We're only interested in seeing the fields loaded and
	// persisted to the working set
	commit, err := dEnv.DoltDB(ctx).ResolveCommitRef(context.Background(), dEnv.RepoState.CWBHeadRef())
	require.NoError(t, err)
	ws.StartMerge(nil, commit, "HEAD")

	workingRoot := ws.WorkingRoot()
	stagedRoot := ws.StagedRoot()

	workingHash, err := workingRoot.HashOf()
	require.NoError(t, err)
	stagedHash, err := stagedRoot.HashOf()
	require.NoError(t, err)

	rs := repoStateLegacyFromRepoState(dEnv.RepoState)
	rs.Working = workingHash.String()
	rs.Staged = stagedHash.String()

	commitHash, err := commit.HashOf()
	require.NoError(t, err)
	rs.Merge = &mergeState{
		Commit:          commitHash.String(),
		PreMergeWorking: workingHash.String(),
	}

	// Clear the working set
	require.NoError(t, dEnv.DoltDB(ctx).DeleteWorkingSet(context.Background(), ws.Ref()))

	// Make sure it's gone
	_, err = dEnv.WorkingSet(context.Background())
	require.Equal(t, doltdb.ErrWorkingSetNotFound, err)

	// Now write the repo state file to disk and re-load the repo
	require.NoError(t, rs.save(dEnv.FS))
	require.NoError(t, dEnv.Close())

	dEnv = Load(context.Background(), testHomeDirFunc, dEnv.FS, doltdb.LocalDirDoltDB, "test")
	defer dEnv.Close()
	assert.NoError(t, dEnv.RSLoadErr)
	assert.NoError(t, dEnv.CfgLoadErr)

	ws, err = dEnv.WorkingSet(context.Background())
	require.NoError(t, err)

	assert.Equal(t, mustHash(workingRoot.HashOf()), mustHash(ws.WorkingRoot().HashOf()))
	assert.Equal(t, mustHash(stagedRoot.HashOf()), mustHash(ws.StagedRoot().HashOf()))
	assert.Equal(t, mustHash(commit.HashOf()), mustHash(ws.MergeState().Commit().HashOf()))
	assert.Equal(t, mustHash(workingRoot.HashOf()), mustHash(ws.MergeState().PreMergeWorkingRoot().HashOf()))
}

func isCWDEmpty(dEnv *DoltEnv) bool {
	isEmpty := true
	dEnv.FS.Iter("./", true, func(_ string, _ int64, _ bool) bool {
		isEmpty = false
		return true
	})

	return isEmpty
}

func mustHash(hash hash.Hash, err error) hash.Hash {
	if err != nil {
		panic(err)
	}
	return hash
}

func TestBestEffortDelete(t *testing.T) {
	dEnv, _ := createTestEnv(true, true)

	if isCWDEmpty(dEnv) {
		t.Error("Dir should not be empty before delete.")
	}

	dEnv.bestEffortDeleteAll(workingDir)

	if !isCWDEmpty(dEnv) {
		t.Error("Dir should be empty after delete.")
	}
}
