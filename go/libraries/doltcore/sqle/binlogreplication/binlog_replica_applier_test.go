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

package binlogreplication

import (
	"context"
	"testing"

	gms "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
)

// TestGetTableWriterReusesDatabaseAutoIncrementTracker verifies that the binlog replica applier's
// getTableWriter reuses the database's GlobalState AutoIncrementTracker instead of constructing a
// fresh unclosed AutoIncrementTracker on every replicated row event.
func TestGetTableWriterReusesDatabaseAutoIncrementTracker(t *testing.T) {
	ctx := context.Background()
	dEnv := dtestutils.CreateTestEnv()
	defer dEnv.Close()

	db, err := sqle.NewDatabase(ctx, "dolt", dEnv.DbData(ctx), editor.Options{})
	require.NoError(t, err)
	defer db.Close()

	pro, err := sqle.NewDoltDatabaseProviderWithDatabase(
		env.GetDefaultInitBranch(dEnv.Config),
		dEnv.FS,
		db,
		dEnv.FS,
		sql.EngineOverrides{},
	)
	require.NoError(t, err)

	vars := sqle.NewEngineVariables()
	engine := gms.New(analyzer.NewDefault(pro), &gms.Config{EngineVariables: vars})

	config, _ := dEnv.Config.GetConfig(env.GlobalConfig)
	sqlCtx := sqle.NewTestSQLCtxWithProvider(ctx, pro, config, nil, nil, vars)
	sqlCtx.SetCurrentDatabase(db.Name())

	_, iter, _, err := engine.Query(sqlCtx, "CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, v VARCHAR(20))")
	require.NoError(t, err)
	_, err = sql.RowIterToRows(sqlCtx, iter)
	require.NoError(t, err)

	type nextAutoIncGetter interface {
		GetNextAutoIncrementValue(ctx *sql.Context, insertVal interface{}) (uint64, error)
	}

	// Calling getTableWriter twice must share the database's existing AutoIncrementTracker, so
	// advancing the sequence through the first writer is observed by the second writer and by
	// the database's GlobalState tracker directly.
	_, writer1, err := getTableWriter(sqlCtx, engine, "t", db.Name(), false)
	require.NoError(t, err)

	aiWriter1, ok := writer1.(nextAutoIncGetter)
	require.True(t, ok)

	v1, err := aiWriter1.GetNextAutoIncrementValue(sqlCtx, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(1), v1)

	_, writer2, err := getTableWriter(sqlCtx, engine, "t", db.Name(), false)
	require.NoError(t, err)

	aiWriter2, ok := writer2.(nextAutoIncGetter)
	require.True(t, ok)

	v2, err := aiWriter2.GetNextAutoIncrementValue(sqlCtx, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(2), v2)

	dbTracker, err := dsess.GetAutoIncrementTracker(sqlCtx, db.GetGlobalState())
	require.NoError(t, err)

	cur, err := dbTracker.Current(sqlCtx, doltdb.TableName{Name: "t"})
	require.NoError(t, err)
	require.Equal(t, doltdb.AutoIncrementState(3), cur)
}
