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
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/store/types"
)

// TestReadOnlySystemVariableTracksEngine checks that @@read_only always reports engine.ReadOnly, even when
// read_only is persisted or configured, and that it cannot be set.
func TestReadOnlySystemVariableTracksEngine(t *testing.T) {
	for _, isReadOnly := range []bool{false, true} {
		t.Run(map[bool]string{false: "writable", true: "read only"}[isReadOnly], func(t *testing.T) {
			ctx := context.Background()
			_, cfg, dEnv := lifecycleEngineEnvironment(t, ctx, t.TempDir(), t.TempDir())
			require.NoError(t, dEnv.InitRepo(ctx, types.Format_DOLT, "test", "test@example.com", env.DefaultInitBranch))
			mrEnv, err := env.MultiEnvForDirectory(ctx, dEnv.FS, dEnv)
			require.NoError(t, err)
			require.NoError(t, dEnv.Config.WriteableConfig().SetStrings(map[string]string{
				env.SqlServerGlobalsPrefix + ".read_only": "1",
			}))
			require.NoError(t, dsess.InitPersistedSystemVarsWithRegistry(cfg.EngineVariables.System, dEnv))
			cfg.SystemVariables = SystemVariables{"READ_ONLY": int8(1), "max_connections": int64(77)}
			cfg.IsReadOnly = isReadOnly

			se, err := NewSqlEngine(ctx, mrEnv, cfg)
			require.NoError(t, err)
			defer func() { require.NoError(t, se.Close()) }()
			sqlCtx, err := se.NewLocalContext(ctx)
			require.NoError(t, err)
			defer sql.SessionEnd(sqlCtx.Session)

			// Other configured system variables still apply.
			require.Equal(t, []sql.Row{{int64(77)}}, lifecycleQuery(t, se, sqlCtx, "SELECT @@global.max_connections"))

			gmsEngine := se.GetUnderlyingEngine()
			requireReadOnly := func(want bool) {
				t.Helper()
				val, show := int8(0), "OFF"
				if want {
					val, show = int8(1), "ON"
				}
				require.Equal(t, want, gmsEngine.ReadOnly.Load())
				require.Equal(t, []sql.Row{{val, val}}, lifecycleQuery(t, se, sqlCtx, "SELECT @@read_only, @@global.read_only"))
				require.Equal(t, []sql.Row{{"read_only", show}}, lifecycleQuery(t, se, sqlCtx, "SHOW VARIABLES LIKE 'read_only'"))
				require.Equal(t, []sql.Row{{"read_only", show}}, lifecycleQuery(t, se, sqlCtx, "SHOW GLOBAL VARIABLES LIKE 'read_only'"))
			}
			requireReadOnly(isReadOnly)

			for _, stmt := range []string{"SET GLOBAL read_only = 0", "SET GLOBAL read_only = 1", "SET PERSIST read_only = 1"} {
				err := readOnlyTestExec(se, sqlCtx, stmt)
				require.True(t, sql.ErrSystemVariableReadOnly.Is(err), "%s: %v", stmt, err)
				requireReadOnly(isReadOnly)
			}

			gmsEngine.ReadOnly.Store(!isReadOnly)
			requireReadOnly(!isReadOnly)
		})
	}
}

func readOnlyTestExec(se *SqlEngine, ctx *sql.Context, query string) error {
	sql.SessionCommandBegin(ctx.Session)
	defer sql.SessionCommandEnd(ctx.Session)
	_, iter, _, err := se.Query(ctx, query)
	if err != nil {
		return err
	}
	_, err = sql.RowIterToRows(ctx, iter)
	return err
}
