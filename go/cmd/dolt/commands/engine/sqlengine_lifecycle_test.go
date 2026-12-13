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

package engine

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	filelocks "github.com/dolthub/file-locks"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/statspro"
	"github.com/dolthub/dolt/go/libraries/utils/config"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/types"
)

// TestSqlEngineCloseStopsWorkers checks engine-owned cleanup with a real database and live caller context.
func TestSqlEngineCloseStopsWorkers(t *testing.T) {
	root, home := t.TempDir(), t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		mrEnv, cfg, _ := lifecycleEngineEnvironment(t, ctx, root, home)
		cfg.BranchActivityTracking = true
		se, err := NewSqlEngine(ctx, mrEnv, cfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, se.Close()) }()

		sqlCtx, err := se.NewLocalContext(ctx)
		require.NoError(t, err)
		defer sql.SessionEnd(sqlCtx.Session)
		lifecycleQuery(t, se, sqlCtx, "CREATE DATABASE lifecycle")
		lifecycleQuery(t, se, sqlCtx, "USE lifecycle")
		require.Equal(t, []sql.Row{{"lifecycle"}}, lifecycleQuery(t, se, sqlCtx, "SELECT DATABASE()"))
		// synctest detects any engine workers left running after Close.
	})
}

func TestIndependentSqlEngineBootstrap(t *testing.T) {
	ctx := context.Background()
	engines := make([]*SqlEngine, 2)
	for i, maxConnections := range []string{"71", "83"} {
		_, cfg, dEnv := lifecycleEngineEnvironment(t, ctx, t.TempDir(), t.TempDir())
		require.NoError(t, dEnv.InitRepo(ctx, types.Format_DOLT, "test", "test@example.com", env.DefaultInitBranch))
		mrEnv, err := env.MultiEnvForDirectory(ctx, dEnv.FS, dEnv)
		require.NoError(t, err)
		cfg.EngineVariables = sqle.NewEngineVariables()
		require.NoError(t, dEnv.Config.WriteableConfig().SetStrings(map[string]string{
			env.SqlServerGlobalsPrefix + ".max_connections": maxConnections,
		}))
		if i == 0 {
			dsess.DefineSystemVariablesForDBInRegistry(cfg.EngineVariables.System, "private_db")
		}
		require.NoError(t, dsess.PersistSystemVarDefaultsWithRegistry(cfg.EngineVariables.System, dEnv))
		require.NoError(t, dsess.InitPersistedSystemVarsWithRegistry(cfg.EngineVariables.System, dEnv))
		engines[i], err = NewSqlEngine(ctx, mrEnv, cfg)
		require.NoError(t, err)
		defer engines[i].Close()
		require.Same(t, cfg.EngineVariables, engines[i].GetUnderlyingEngine().Variables())
		localCtx, err := engines[i].NewLocalContext(ctx)
		require.NoError(t, err)
		require.Same(t, cfg.EngineVariables, localCtx.EngineVariables())
		require.Equal(t, maxConnections, fmt.Sprint(lifecycleQuery(t, engines[i], localCtx, "SELECT @@global.max_connections")[0][0]))
	}

	varsA := engines[0].GetUnderlyingEngine().Variables().System
	varsB := engines[1].GetUnderlyingEngine().Variables().System
	_, uuidA, _ := varsA.GetGlobal("server_uuid")
	_, uuidB, _ := varsB.GetGlobal("server_uuid")
	require.NotEqual(t, uuidA, uuidB)
	_, _, ok := varsB.GetGlobal(dsess.HeadKey("private_db"))
	require.False(t, ok)
	_, maxB, _ := varsB.GetGlobal("max_connections")
	require.EqualValues(t, 83, maxB)
}

func TestNewSqlEngineForEnvLoadsPersistedDefaults(t *testing.T) {
	ctx := context.Background()
	_, cfg, dEnv := lifecycleEngineEnvironment(t, ctx, t.TempDir(), t.TempDir())
	require.NoError(t, dEnv.InitRepo(ctx, types.Format_DOLT, "test", "test@example.com", env.DefaultInitBranch))
	require.NoError(t, dEnv.Config.WriteableConfig().SetStrings(map[string]string{
		env.SqlServerGlobalsPrefix + ".max_connections": "91",
	}))
	se, _, err := NewSqlEngineForEnv(ctx, dEnv, func(c *SqlEngineConfig) {
		c.DBLoadParams = cfg.DBLoadParams
	})
	require.NoError(t, err)
	_, value, ok := se.GetUnderlyingEngine().Variables().System.GetGlobal("max_connections")
	require.True(t, ok)
	require.EqualValues(t, 91, value)
	stats := se.GetUnderlyingEngine().Analyzer.Catalog.StatsProvider.(*statspro.StatsController)
	sqlCtx, err := se.NewDefaultContext(ctx)
	require.NoError(t, err)
	defer sql.SessionEnd(sqlCtx.Session)
	require.Same(t, se.GetUnderlyingEngine().Variables(), sqlCtx.EngineVariables())
	require.NoError(t, se.Close())
	require.ErrorContains(t, stats.Restart(sqlCtx), "StatsController is closed")
}

// TestNewSqlEngineForEnvCloseClosesSubDatabases checks that closing an engine from NewSqlEngineForEnv closes the
// databases it found under the caller's env, and leaves the caller's env open.
func TestNewSqlEngineForEnvCloseClosesSubDatabases(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("skipping on windows due to differing file locking semantics")
	}
	ctx := context.Background()
	root, home := t.TempDir(), t.TempDir()
	hdp := func() (string, error) { return home, nil }
	initEnv := func(path string) *env.DoltEnv {
		fs, err := filesys.LocalFS.WithWorkingDir(path)
		require.NoError(t, err)
		dEnv := env.LoadWithoutDB(ctx, hdp, fs, doltdb.LocalDirDoltDB, "test")
		require.NoError(t, dEnv.InitRepo(ctx, types.Format_DOLT, "test", "test@example.com", env.DefaultInitBranch))
		return dEnv
	}
	rootEnv := initEnv(root)
	defer func() { require.NoError(t, rootEnv.Close()) }()
	subPath := filepath.Join(root, "sub_db")
	require.NoError(t, os.Mkdir(subPath, os.ModePerm))
	require.NoError(t, initEnv(subPath).Close())

	se, _, err := NewSqlEngineForEnv(ctx, rootEnv)
	require.NoError(t, err)
	sqlCtx, err := se.NewDefaultContext(ctx)
	require.NoError(t, err)
	lifecycleQuery(t, se, sqlCtx, "SELECT COUNT(*) FROM sub_db.dolt_log")
	sql.SessionEnd(sqlCtx.Session)
	require.NoError(t, se.Close())

	lck, err := filelocks.New(filepath.Join(subPath, ".dolt", "noms", "LOCK"))
	require.NoError(t, err)
	require.NoError(t, lck.LockWithTimeout(25*time.Millisecond), "expected sub_db's lock to be free after engine close")
	require.NoError(t, lck.Unlock())
	require.NoError(t, lck.Close())

	_, err = rootEnv.WorkingRoot(ctx)
	require.NoError(t, err)
}

func TestSqlEngineCapturesBundleFromReusableConfig(t *testing.T) {
	ctx := context.Background()
	mrA, cfg, _ := lifecycleEngineEnvironment(t, ctx, t.TempDir(), t.TempDir())
	varsA := sqle.NewEngineVariables()
	cfg.EngineVariables = varsA
	engineA, err := NewSqlEngine(ctx, mrA, cfg)
	require.NoError(t, err)
	defer engineA.Close()

	mrB, _, _ := lifecycleEngineEnvironment(t, ctx, t.TempDir(), t.TempDir())
	varsB := sqle.NewEngineVariables()
	cfg.EngineVariables = varsB
	engineB, err := NewSqlEngine(ctx, mrB, cfg)
	require.NoError(t, err)
	defer engineB.Close()

	ctxA, err := engineA.NewDefaultContext(ctx)
	require.NoError(t, err)
	require.Same(t, varsA, ctxA.EngineVariables())
	ctxB, err := engineB.NewDefaultContext(ctx)
	require.NoError(t, err)
	require.Same(t, varsB, ctxB.EngineVariables())
}

// TestSqlEngineFailedConstructionStopsWorkers checks cleanup on errors before and after tracker creation.
func TestSqlEngineFailedConstructionStopsWorkers(t *testing.T) {
	for _, malformed := range []bool{false, true} {
		name := "privilege_read_error"
		if malformed {
			name = "privilege_parse_error"
		}
		t.Run(name, func(t *testing.T) {
			root, home := t.TempDir(), t.TempDir()
			privs := root
			if malformed {
				privs = filepath.Join(root, "privileges.db")
				require.NoError(t, os.WriteFile(privs, []byte{0}, 0600))
			}
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				mrEnv, cfg, _ := lifecycleEngineEnvironment(t, ctx, root, home)
				cfg.PrivFilePath = privs
				cfg.BranchActivityTracking = true
				se, err := NewSqlEngine(ctx, mrEnv, cfg)
				require.Error(t, err)
				require.Nil(t, se)
				if malformed {
					require.ErrorContains(t, err, "ill formatted privileges file")
				}
				require.NoError(t, ctx.Err())
				// No engine is returned to close; construction must join its own workers.
			})
		})
	}
}

// TestSqlEngineCloseLeavesBootstrapDatabases checks that an engine closes the databases it created and leaves the
// databases it was given open, using the default load params.
func TestSqlEngineCloseLeavesBootstrapDatabases(t *testing.T) {
	ctx := context.Background()
	root, home := t.TempDir(), t.TempDir()
	fs, err := filesys.LocalFS.WithWorkingDir(root)
	require.NoError(t, err)
	params := map[string]interface{}{dbfactory.FailOnJournalLockTimeoutParam: struct{}{}}
	rootEnv := env.LoadWithoutDB(ctx, func() (string, error) { return home, nil }, fs, doltdb.LocalDirDoltDB, "test")
	rootEnv.DBLoadParams = maps.Clone(params)
	require.NoError(t, rootEnv.Config.WriteableConfig().SetStrings(map[string]string{
		config.UserNameKey:  "test",
		config.UserEmailKey: "test@example.com",
	}))
	require.NoError(t, rootEnv.InitRepo(ctx, types.Format_DOLT, "test", "test@example.com", env.DefaultInitBranch))
	defer rootEnv.Close()
	cfg := &SqlEngineConfig{ServerUser: "root", ServerHost: "localhost", Autocommit: true, DBLoadParams: params}

	runEngine := func(queries ...string) []sql.Row {
		mrEnv, err := env.MultiEnvForDirectory(ctx, fs, rootEnv)
		require.NoError(t, err)
		defer func() { require.NoError(t, mrEnv.Close(ctx)) }()
		cfg.EngineVariables = sqle.NewEngineVariables()
		se, err := NewSqlEngine(ctx, mrEnv, cfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, se.Close()) }()
		sqlCtx, err := se.NewLocalContext(ctx)
		require.NoError(t, err)
		defer sql.SessionEnd(sqlCtx.Session)
		var rows []sql.Row
		for _, q := range queries {
			rows = lifecycleQuery(t, se, sqlCtx, q)
		}
		return rows
	}

	runEngine(
		"CREATE DATABASE created",
		"CREATE TABLE created.t (pk int PRIMARY KEY)",
		"INSERT INTO created.t VALUES (1)",
	)

	// The bootstrap database stays open after the engine closes.
	_, err = rootEnv.WorkingRoot(ctx)
	require.NoError(t, err)

	// The created database was closed, so a later engine can open it, drop it, and create it again.
	require.Equal(t, []sql.Row{{int32(1)}}, runEngine("SELECT pk FROM created.t"))
	require.Equal(t, []sql.Row{{int64(0)}}, runEngine(
		"DROP DATABASE created",
		"CREATE DATABASE created",
		"CREATE TABLE created.t (pk int PRIMARY KEY)",
		"SELECT count(*) FROM created.t",
	))
}

// lifecycleEngineEnvironment configures a disk-backed engine that owns its storage lifetime.
func lifecycleEngineEnvironment(t *testing.T, ctx context.Context, root, home string) (*env.MultiRepoEnv, *SqlEngineConfig, *env.DoltEnv) {
	t.Helper()
	fs, err := filesys.LocalFS.WithWorkingDir(root)
	require.NoError(t, err)
	params := map[string]interface{}{
		dbfactory.DisableSingletonCacheParam:    struct{}{},
		dbfactory.FailOnJournalLockTimeoutParam: struct{}{},
	}
	rootEnv := env.LoadWithoutDB(ctx, func() (string, error) { return home, nil }, fs, doltdb.LocalDirDoltDB, "test")
	rootEnv.DBLoadParams = params
	require.NoError(t, rootEnv.Config.WriteableConfig().SetStrings(map[string]string{
		config.UserNameKey:  "test",
		config.UserEmailKey: "test@example.com",
	}))
	mrEnv, err := env.MultiEnvForDirectory(ctx, fs, rootEnv)
	require.NoError(t, err)
	return mrEnv, &SqlEngineConfig{
		ServerUser:      "root",
		ServerHost:      "localhost",
		Autocommit:      true,
		DBLoadParams:    params,
		EngineVariables: sqle.NewEngineVariables(),
	}, rootEnv
}

// lifecycleQuery executes a statement completely, including its commit and iterator cleanup.
func lifecycleQuery(t *testing.T, se *SqlEngine, ctx *sql.Context, query string) []sql.Row {
	t.Helper()
	sql.SessionCommandBegin(ctx.Session)
	defer sql.SessionCommandEnd(ctx.Session)
	_, iter, _, err := se.Query(ctx, query)
	require.NoError(t, err, query)
	rows, err := sql.RowIterToRows(ctx, iter)
	require.NoError(t, err, query)
	return rows
}

// Real database resources are not independently safe to close twice. All callers
// must join one engine-owned shutdown without cancelling the caller context.
func TestSqlEngineRepeatedAndConcurrentCloseStopsWorkers(t *testing.T) {
	root, home := t.TempDir(), t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		mrEnv, cfg, _ := lifecycleEngineEnvironment(t, ctx, root, home)
		defer func() { require.NoError(t, mrEnv.Close(ctx)) }()
		cfg.BranchActivityTracking = true
		se, err := NewSqlEngine(ctx, mrEnv, cfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, se.Close()) }()
		sqlCtx, err := se.NewLocalContext(ctx)
		require.NoError(t, err)
		lifecycleQuery(t, se, sqlCtx, "CREATE DATABASE concurrent_close")
		sql.SessionEnd(sqlCtx.Session)

		start, errs := make(chan struct{}), make(chan error, 2)
		for range 2 {
			go func() { <-start; errs <- se.Close() }()
		}
		synctest.Wait()
		close(start)
		for range 2 {
			require.NoError(t, <-errs)
		}
		require.NoError(t, se.Close())
	})
}
