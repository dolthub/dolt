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

package cherry_pick_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/cmd/dolt/commands/engine"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
)

func execSQL(t *testing.T, sqlEngine *engine.SqlEngine, ctx *sql.Context, query string) []sql.Row {
	t.Helper()
	_, iter, _, err := sqlEngine.Query(ctx, query)
	require.NoError(t, err, "query failed: %s", query)

	rows, err := sql.RowIterToRows(ctx, iter)
	require.NoError(t, err, "iter failed: %s", query)

	return rows
}

func TestCherryPickAndRebaseWithManyUnmodifiedTables(t *testing.T) {
	ctx := context.Background()
	dEnv := dtestutils.CreateTestEnv()
	defer dEnv.Close()

	sqlEngine, dbName, err := engine.NewSqlEngineForEnv(ctx, dEnv)
	require.NoError(t, err)
	defer sqlEngine.Close()

	sqlCtx, err := sqlEngine.NewLocalContext(ctx)
	require.NoError(t, err)
	defer sql.SessionEnd(sqlCtx.Session)
	sqlCtx.SetCurrentDatabase(dbName)
	sql.SessionCommandBegin(sqlCtx.Session)
	defer sql.SessionCommandEnd(sqlCtx.Session)

	// Seed 40 unrelated tables, plus parent/child tables for FK tests and a FULLTEXT table.
	for i := 0; i < 40; i++ {
		execSQL(t, sqlEngine, sqlCtx, fmt.Sprintf("CREATE TABLE t_%02d (id INT PRIMARY KEY, v INT)", i))
		execSQL(t, sqlEngine, sqlCtx, fmt.Sprintf("INSERT INTO t_%02d VALUES (1, %d)", i, i))
	}

	execSQL(t, sqlEngine, sqlCtx, "CREATE TABLE fk_parent (id INT PRIMARY KEY, v INT)")
	execSQL(t, sqlEngine, sqlCtx, "INSERT INTO fk_parent VALUES (1, 10), (2, 20)")
	execSQL(t, sqlEngine, sqlCtx, "CREATE TABLE fk_child (id INT PRIMARY KEY, pid INT, INDEX pid_idx (pid), CONSTRAINT fk_existing FOREIGN KEY (pid) REFERENCES fk_parent(id))")
	execSQL(t, sqlEngine, sqlCtx, "INSERT INTO fk_child VALUES (100, 1)")

	execSQL(t, sqlEngine, sqlCtx, "CREATE TABLE fk_extra_parent (id INT PRIMARY KEY)")
	execSQL(t, sqlEngine, sqlCtx, "INSERT INTO fk_extra_parent VALUES (1), (2)")
	execSQL(t, sqlEngine, sqlCtx, "CREATE TABLE fk_extra_child (id INT PRIMARY KEY, pid INT, INDEX extra_pid_idx (pid))")
	execSQL(t, sqlEngine, sqlCtx, "INSERT INTO fk_extra_child VALUES (1, 1)")

	execSQL(t, sqlEngine, sqlCtx, "CREATE TABLE docs (id BIGINT UNSIGNED PRIMARY KEY, body VARCHAR(200), FULLTEXT INDEX ft_idx (body))")
	execSQL(t, sqlEngine, sqlCtx, "INSERT INTO docs VALUES (1, 'alpha beta')")

	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_commit('-Am', 'initial seed')")

	// Create feature branch with 3 distinct commits:
	// 1. Single-table row insert on t_00
	// 2. FK-only DDL commit on pre-indexed column (table chunk hash unchanged)
	// 3. Delete parent row referenced by unmodified fk_child (introduces FK violation on cherry-pick)
	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_checkout('-b', 'feat')")

	execSQL(t, sqlEngine, sqlCtx, "INSERT INTO t_00 VALUES (2, 200)")
	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_commit('-am', 'insert into t_00')")
	c1Hash := execSQL(t, sqlEngine, sqlCtx, "SELECT dolt_hashof('HEAD')")[0][0].(string)

	execSQL(t, sqlEngine, sqlCtx, "ALTER TABLE fk_extra_child ADD CONSTRAINT fk_added FOREIGN KEY (pid) REFERENCES fk_extra_parent(id)")
	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_commit('-am', 'add fk only')")
	c2Hash := execSQL(t, sqlEngine, sqlCtx, "SELECT dolt_hashof('HEAD')")[0][0].(string)

	execSQL(t, sqlEngine, sqlCtx, "SET foreign_key_checks = 0")
	execSQL(t, sqlEngine, sqlCtx, "DELETE FROM fk_parent WHERE id = 1")
	execSQL(t, sqlEngine, sqlCtx, "SET foreign_key_checks = 1")
	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_commit('-am', 'delete referenced parent row')")
	c3Hash := execSQL(t, sqlEngine, sqlCtx, "SELECT dolt_hashof('HEAD')")[0][0].(string)

	// Advance main on 10 unrelated tables so main diverges from feat's base.
	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_checkout('main')")
	for i := 10; i < 20; i++ {
		execSQL(t, sqlEngine, sqlCtx, fmt.Sprintf("INSERT INTO t_%02d VALUES (2, %d)", i, i*10))
	}
	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_commit('-am', 'advance main on 10 tables')")

	// 1. Cherry-pick single-table commit c1 onto diverged main.
	res := execSQL(t, sqlEngine, sqlCtx, fmt.Sprintf("CALL dolt_cherry_pick('%s')", c1Hash))
	require.Len(t, res, 1)
	assert.NotEmpty(t, res[0][0])
	assert.Equal(t, int64(0), res[0][1])
	assert.Equal(t, int64(0), res[0][2])
	assert.Equal(t, int64(0), res[0][3])

	rows := execSQL(t, sqlEngine, sqlCtx, "SELECT id, v FROM t_00 ORDER BY id")
	assert.Equal(t, []sql.Row{{int32(1), int32(0)}, {int32(2), int32(200)}}, rows)

	status := execSQL(t, sqlEngine, sqlCtx, "SELECT * FROM dolt_status")
	assert.Empty(t, status)

	// 2. Cherry-pick FK-only commit c2 onto main; must stage and commit the FK change cleanly.
	res = execSQL(t, sqlEngine, sqlCtx, fmt.Sprintf("CALL dolt_cherry_pick('%s')", c2Hash))
	require.Len(t, res, 1)
	assert.NotEmpty(t, res[0][0])
	assert.Equal(t, int64(0), res[0][1])
	assert.Equal(t, int64(0), res[0][2])
	assert.Equal(t, int64(0), res[0][3])

	createRows := execSQL(t, sqlEngine, sqlCtx, "SHOW CREATE TABLE fk_extra_child")
	require.Len(t, createRows, 1)
	assert.Contains(t, createRows[0][1].(string), "fk_added")

	status = execSQL(t, sqlEngine, sqlCtx, "SELECT * FROM dolt_status")
	assert.Empty(t, status)

	// 3. Cherry-pick commit c3 which introduces an FK violation on unmodified table fk_child.
	execSQL(t, sqlEngine, sqlCtx, "SET @@dolt_allow_commit_conflicts = 1")
	res = execSQL(t, sqlEngine, sqlCtx, fmt.Sprintf("CALL dolt_cherry_pick('%s')", c3Hash))
	require.Len(t, res, 1)
	assert.Equal(t, "", res[0][0])
	assert.Equal(t, int64(1), res[0][3], "expected 1 table with constraint violations")

	cvRows := execSQL(t, sqlEngine, sqlCtx, "SELECT `table`, num_violations FROM dolt_constraint_violations")
	assert.Equal(t, []sql.Row{{"fk_child", uint64(1)}}, cvRows)

	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_cherry_pick('--abort')")
	status = execSQL(t, sqlEngine, sqlCtx, "SELECT * FROM dolt_status")
	assert.Empty(t, status)

	// 4. Rebase a multi-commit branch onto diverged main (including a FULLTEXT table edit).
	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_checkout('-b', 'rebase_branch', 'HEAD~3')")
	execSQL(t, sqlEngine, sqlCtx, "INSERT INTO t_01 VALUES (2, 101)")
	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_commit('-am', 'edit t_01')")
	execSQL(t, sqlEngine, sqlCtx, "INSERT INTO docs VALUES (2, 'gamma delta')")
	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_commit('-am', 'insert fulltext doc')")

	execSQL(t, sqlEngine, sqlCtx, "CALL dolt_rebase('main')")

	rows = execSQL(t, sqlEngine, sqlCtx, "SELECT id, v FROM t_01 ORDER BY id")
	assert.Equal(t, []sql.Row{{int32(1), int32(1)}, {int32(2), int32(101)}}, rows)

	ftRows := execSQL(t, sqlEngine, sqlCtx, "SELECT id FROM docs WHERE MATCH(body) AGAINST ('gamma') ORDER BY id")
	assert.Equal(t, []sql.Row{{uint64(2)}}, ftRows)
}
