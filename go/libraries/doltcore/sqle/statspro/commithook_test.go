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

package statspro

import (
	"context"
	"testing"

	gms "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/gcctx"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/writer"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
)

// TestCommitToAnyStartupDatabaseWakesWorker covers databases that already exist when the
// controller is initialized, as on sql-server startup with several databases in the data dir.
// A write to any of them must wake a quiesced stats worker, not only a write to the first.
func TestCommitToAnyStartupDatabaseWakesWorker(t *testing.T) {
	for _, memOnly := range []bool{false, true} {
		name := "persisted"
		if memOnly {
			name = "memOnly"
		}
		t.Run(name, func(t *testing.T) {
			dbNames := []string{"adb", "bdb", "cdb"}
			ctx, sqlEng, sc := multiDbSetup(t, memOnly, dbNames)

			for _, dbName := range dbNames {
				t.Run(dbName, func(t *testing.T) {
					wake := quiesceForTest(sc)
					require.NoError(t, runQueries(ctx, sqlEng,
						"use "+dbName,
						"insert into t values (1, 1)",
						"call dolt_commit('-Am', 'write')",
						"delete from t",
						"call dolt_commit('-Am', 'clear')",
					))
					select {
					case <-wake:
					default:
						t.Fatalf("commit to %s did not wake the stats worker", dbName)
					}
				})
			}
		})
	}
}

// quiesceForTest puts |sc| in the state the worker leaves it in when a stats cycle finds
// nothing new, and returns the channel a write must close to wake it.
func quiesceForTest(sc *StatsController) chan struct{} {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	wake := make(chan struct{})
	sc.quiescedAwake = wake
	return wake
}

func multiDbSetup(t *testing.T, memOnly bool, dbNames []string) (*sql.Context, *gms.Engine, *StatsController) {
	ctx := context.Background()
	threads := sql.NewBackgroundThreads()
	t.Cleanup(func() { threads.Shutdown() })

	rootEnv := dtestutils.CreateTestEnv()
	var dbs []dsess.SqlDatabase
	var locations []filesys.Filesys
	for _, dbName := range dbNames {
		dEnv := dtestutils.CreateTestEnvWithName(dbName)
		db, err := sqle.NewDatabase(ctx, dbName, dEnv.DbData(ctx), editor.Options{})
		require.NoError(t, err)
		dbs = append(dbs, db)
		locations = append(locations, dEnv.FS)
	}

	pro, err := sqle.NewDoltDatabaseProviderWithDatabases("main", rootEnv.FS, dbs, locations, sql.EngineOverrides{})
	require.NoError(t, err)

	sc := NewStatsController(logrus.StandardLogger(), threads, rootEnv)
	t.Cleanup(sc.Close)
	sc.SetMemOnly(memOnly)

	vars := sqle.NewEngineVariables()
	gcSafepointController := gcctx.NewGCSafepointController()
	ctxGen := func(ctx context.Context) (*sql.Context, error) {
		doltSession, err := dsess.NewDoltSession(sql.NewBaseSessionWithVariables(vars), pro, rootEnv.Config.WriteableConfig(), branch_control.CreateDefaultController(ctx), sc, writer.NewWriteSession, gcSafepointController, nil, nil)
		if err != nil {
			return nil, err
		}
		return sql.NewContext(ctx, sql.WithSession(doltSession)), nil
	}

	sqlCtx, err := ctxGen(ctx)
	require.NoError(t, err)
	sqlCtx.SetCurrentDatabase(dbNames[0])

	sqlEng := gms.New(analyzer.NewBuilder(pro).Build(), &gms.Config{EngineVariables: vars})
	require.NoError(t, sc.Init(sqlCtx, pro, ctxGen, pro.AllDatabases(sqlCtx)))
	sqlEng.Analyzer.Catalog.StatsProvider = sc

	for _, dbName := range dbNames {
		require.NoError(t, runQueries(sqlCtx, sqlEng,
			"use "+dbName,
			"create table t (id int primary key, v int, key (v))",
			"call dolt_commit('-Am', 'create t')",
		))
	}
	return sqlCtx, sqlEng, sc
}
