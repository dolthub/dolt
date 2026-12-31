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

package env

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/types"
)

type failingWriteFS struct {
	filesys.ReadWriteFS
	failErr error
}

func (f failingWriteFS) WriteFile(fp string, data []byte, perm os.FileMode) error {
	if f.failErr != nil {
		return f.failErr
	}
	return f.ReadWriteFS.WriteFile(fp, data, perm)
}

func TestRepoStateWriteRequiresStorageLock(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	homeDir := t.TempDir()

	openEnv := func(noCache bool) *DoltEnv {
		fs, err := filesys.LocalFilesysWithWorkingDir(filepath.ToSlash(repoDir))
		require.NoError(t, err)
		dEnv := LoadWithoutDB(ctx, func() (string, error) { return homeDir, nil }, fs, doltdb.LocalDirDoltDB, "test")
		if noCache {
			dEnv.DBLoadParams = map[string]interface{}{
				dbfactory.DisableSingletonCacheParam:  true,
				dbfactory.SkipJournalLockTimeoutParam: true,
			}
		}
		return dEnv
	}

	holder := openEnv(true)
	require.NoError(t, holder.InitRepo(ctx, types.Format_DOLT, "tester", "tester@example.com", DefaultInitBranch))
	require.Equal(t, chunks.ExclusiveAccessMode(chunks.ExclusiveAccessMode_Exclusive), holder.DoltDB(ctx).AccessMode())
	require.NoError(t, holder.AddRemote(NewRemote("origin", "http://localhost/origin", nil)))
	require.NoError(t, holder.AddBackup(NewRemote("bak1", "http://localhost/bak1", nil)))

	// A second opener on the same repo (bypassing the singleton cache, like another process)
	// falls back to ReadOnly access mode because |holder| owns .dolt/noms/LOCK.
	contender := openEnv(true)
	t.Cleanup(func() { _ = contender.Close() })
	require.Equal(t, chunks.ExclusiveAccessMode(chunks.ExclusiveAccessMode_ReadOnly), contender.DoltDB(ctx).AccessMode())

	beforeBytes, err := holder.FS.ReadFile(getRepoStateFile())
	require.NoError(t, err)

	require.ErrorIs(t, contender.AddRemote(NewRemote("r2", "http://localhost/r2", nil)), ErrDatabaseIsLocked)
	require.ErrorIs(t, contender.AddBackup(NewRemote("bak2", "http://localhost/bak2", nil)), ErrDatabaseIsLocked)
	_, err = contender.RemoveRemoteFromState(ctx, "origin")
	require.ErrorIs(t, err, ErrDatabaseIsLocked)
	require.ErrorIs(t, contender.RemoveBackup(ctx, "bak1"), ErrDatabaseIsLocked)
	require.ErrorIs(t, contender.UpdateBranch("main", BranchConfig{Remote: "origin", Merge: ref.MarshalableRef{Ref: ref.NewBranchRef("main")}}), ErrDatabaseIsLocked)
	require.ErrorIs(t, contender.RepoStateWriter().SetCWBHeadRef(ctx, ref.MarshalableRef{Ref: ref.NewBranchRef("other")}), ErrDatabaseIsLocked)
	require.ErrorIs(t, contender.RenameBranchState(ctx, "main", "trunk", true), ErrDatabaseIsLocked)
	require.ErrorIs(t, contender.DeleteBranchState(ctx, "main"), ErrDatabaseIsLocked)

	afterBytes, err := holder.FS.ReadFile(getRepoStateFile())
	require.NoError(t, err)
	require.Equal(t, beforeBytes, afterBytes, "locked contender must not modify repo_state.json")

	// Closing |holder| closes its RepoState before releasing .dolt/noms/LOCK.
	require.NoError(t, holder.Close())
	require.ErrorIs(t, holder.RepoState.AddRemoteAndSave(holder.FS, NewRemote("r3", "http://localhost/r3", nil)), ErrRepoStateClosed)

	// Once the lock is released, a fresh opener acquires it and can write.
	require.NoError(t, contender.Close())
	nextHolder := openEnv(true)
	t.Cleanup(func() { _ = nextHolder.Close() })
	require.Equal(t, chunks.ExclusiveAccessMode(chunks.ExclusiveAccessMode_Exclusive), nextHolder.DoltDB(ctx).AccessMode())
	require.NoError(t, nextHolder.AddRemote(NewRemote("r2", "http://localhost/r2", nil)))
	_, ok := nextHolder.RepoState.Remotes.Get("r2")
	require.True(t, ok)
}

func TestRepoStateSaveFailureLeavesMemoryUnchanged(t *testing.T) {
	dir := "/repo"
	fs := filesys.NewInMemFS([]string{dir, filepath.Join(dir, dbfactory.DoltDir)}, nil, dir)
	rs, err := CreateRepoState(fs, DefaultInitBranch)
	require.NoError(t, err)

	origin := NewRemote("origin", "http://localhost/origin", nil)
	bak := NewRemote("bak", "http://localhost/bak", nil)
	branchCfg := BranchConfig{Remote: "origin", Merge: ref.MarshalableRef{Ref: ref.NewBranchRef("main")}}
	require.NoError(t, rs.AddRemoteAndSave(fs, origin))
	require.NoError(t, rs.AddBackupAndSave(fs, bak))
	require.NoError(t, rs.UpdateBranchAndSave(fs, "main", branchCfg))

	writeErr := errors.New("disk full")
	badFS := failingWriteFS{ReadWriteFS: fs, failErr: writeErr}

	require.ErrorIs(t, rs.SetHeadAndSave(badFS, ref.MarshalableRef{Ref: ref.NewBranchRef("other")}), writeErr)
	require.Equal(t, DefaultInitBranch, rs.CWBHeadRef().GetPath())

	require.ErrorIs(t, rs.AddRemoteAndSave(badFS, NewRemote("r2", "http://localhost/r2", nil)), writeErr)
	_, ok := rs.Remotes.Get("r2")
	require.False(t, ok)

	_, err = rs.RemoveRemoteAndSave(badFS, "origin")
	require.ErrorIs(t, err, writeErr)
	_, ok = rs.Remotes.Get("origin")
	require.True(t, ok)
	_, ok = rs.Branches.Get("main")
	require.True(t, ok)

	require.ErrorIs(t, rs.AddBackupAndSave(badFS, NewRemote("bak2", "http://localhost/bak2", nil)), writeErr)
	_, ok = rs.Backups.Get("bak2")
	require.False(t, ok)

	require.ErrorIs(t, rs.RemoveBackupAndSave(badFS, "bak"), writeErr)
	_, ok = rs.Backups.Get("bak")
	require.True(t, ok)

	require.ErrorIs(t, rs.UpdateBranchAndSave(badFS, "feat", branchCfg), writeErr)
	_, ok = rs.Branches.Get("feat")
	require.False(t, ok)

	require.ErrorIs(t, rs.RenameBranchAndSave(badFS, "main", "trunk", true), writeErr)
	require.Equal(t, DefaultInitBranch, rs.CWBHeadRef().GetPath())
	_, ok = rs.Branches.Get("main")
	require.True(t, ok)
	_, ok = rs.Branches.Get("trunk")
	require.False(t, ok)

	require.ErrorIs(t, rs.DeleteBranchAndSave(badFS, "main"), writeErr)
	_, ok = rs.Branches.Get("main")
	require.True(t, ok)
}

func TestRepoStateRenameAndDeleteBranch(t *testing.T) {
	dir := "/repo"
	fs := filesys.NewInMemFS([]string{dir, filepath.Join(dir, dbfactory.DoltDir)}, nil, dir)
	rs, err := CreateRepoState(fs, "main")
	require.NoError(t, err)

	cfg := BranchConfig{Remote: "origin", Merge: ref.MarshalableRef{Ref: ref.NewBranchRef("main")}}
	require.NoError(t, rs.UpdateBranchAndSave(fs, "main", cfg))
	require.NoError(t, rs.UpdateBranchAndSave(fs, "target", BranchConfig{Remote: "origin", Merge: ref.MarshalableRef{Ref: ref.NewBranchRef("target")}}))

	// Case-insensitive rename of Head and upstream config.
	require.NoError(t, rs.RenameBranchAndSave(fs, "MAIN", "trunk", false))
	require.Equal(t, "trunk", rs.CWBHeadRef().GetPath())
	_, hasOld := rs.Branches.Get("main")
	require.False(t, hasOld)
	gotCfg, hasNew := rs.Branches.Get("trunk")
	require.True(t, hasNew)
	require.Equal(t, cfg.Remote, gotCfg.Remote)
	require.Equal(t, cfg.Merge.Ref.GetPath(), gotCfg.Merge.Ref.GetPath())

	// Forced rename from a branch without upstream onto a branch with upstream clears the stale upstream.
	require.NoError(t, rs.RenameBranchAndSave(fs, "no_upstream", "target", true))
	_, hasTarget := rs.Branches.Get("target")
	require.False(t, hasTarget)

	// Deleting a branch removes its upstream config (case-insensitively).
	require.NoError(t, rs.DeleteBranchAndSave(fs, "TRUNK"))
	_, hasTrunk := rs.Branches.Get("trunk")
	require.False(t, hasTrunk)

	reloaded, err := LoadRepoState(fs)
	require.NoError(t, err)
	require.Equal(t, "trunk", reloaded.CWBHeadRef().GetPath())
	require.Equal(t, 0, reloaded.Branches.Len())
}

func TestRepoStateConcurrentAccess(t *testing.T) {
	dir := "/repo"
	fs := filesys.NewInMemFS([]string{dir, filepath.Join(dir, dbfactory.DoltDir)}, nil, dir)
	rs, err := CreateRepoState(fs, "main")
	require.NoError(t, err)

	const workers = 8
	const perWorker = 15

	var wg sync.WaitGroup
	start := make(chan struct{})

	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := range perWorker {
				rName := fmt.Sprintf("r_%d_%d", id, i)
				require.NoError(t, rs.AddRemoteAndSave(fs, NewRemote(rName, fmt.Sprintf("http://localhost/r/%d/%d", id, i), nil)))
				bName := fmt.Sprintf("b_%d_%d", id, i)
				require.NoError(t, rs.AddBackupAndSave(fs, NewRemote(bName, fmt.Sprintf("http://localhost/b/%d/%d", id, i), nil)))
				brName := fmt.Sprintf("br_%d_%d", id, i)
				require.NoError(t, rs.UpdateBranchAndSave(fs, brName, BranchConfig{
					Remote: rName,
					Merge:  ref.MarshalableRef{Ref: ref.NewBranchRef(brName)},
				}))
				_ = rs.CWBHeadRef()
			}
		}(w)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		cur := "main"
		for i := range 20 {
			next := fmt.Sprintf("main_%d", i)
			require.NoError(t, rs.RenameBranchAndSave(fs, cur, next, true))
			cur = next
		}
	}()

	close(start)
	wg.Wait()

	reloaded, err := LoadRepoState(fs)
	require.NoError(t, err)
	require.Equal(t, "main_19", rs.CWBHeadRef().GetPath())
	require.Equal(t, "main_19", reloaded.CWBHeadRef().GetPath())
	require.Equal(t, workers*perWorker, reloaded.Remotes.Len())
	require.Equal(t, workers*perWorker, reloaded.Backups.Len())
	require.Equal(t, workers*perWorker, reloaded.Branches.Len())
}

func TestMarshalableRefNilJSON(t *testing.T) {
	data, err := json.Marshal(ref.MarshalableRef{})
	require.NoError(t, err)
	require.Equal(t, "null", string(data))

	var decoded ref.MarshalableRef
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Nil(t, decoded.Ref)
}
