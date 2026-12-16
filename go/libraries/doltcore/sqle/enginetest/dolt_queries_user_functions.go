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

package enginetest

import (
	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var DoltUserFunctionTests = []queries.ScriptTest{
	{
		Name: "dolt_user_functions storage, commit, checkout, diff, history, and protection",
		SetUpScript: []string{
			`CREATE TABLE items (id INT PRIMARY KEY, price INT)`,
			`INSERT INTO items VALUES (1, 10), (2, 25)`,
			`CREATE FUNCTION with_tax(p INT) RETURNS INT DETERMINISTIC RETURN p * 2`,
			`CREATE VIEW priced_items AS SELECT id, with_tax(price) AS taxed FROM items`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'add with_tax function and view')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT name, create_stmt FROM dolt_user_functions`,
				Expected: []sql.Row{{
					"with_tax",
					"CREATE DEFINER=`root`@`localhost` FUNCTION with_tax(p INT) RETURNS INT DETERMINISTIC RETURN p * 2",
				}},
			},
			{
				Query: `SELECT * FROM priced_items ORDER BY id`,
				Expected: []sql.Row{
					{int32(1), int32(20)},
					{int32(2), int32(50)},
				},
			},
			{
				Query:          `UPDATE dolt_user_functions SET create_stmt = 'bad' WHERE name = 'with_tax'`,
				ExpectedErrStr: "the dolt_user_functions table cannot be modified directly",
			},
			{
				Query:          `DROP TABLE dolt_user_functions`,
				ExpectedErrStr: "Cannot alter table dolt_user_functions: system tables cannot be dropped or altered",
			},
			{
				Query:          `RENAME TABLE dolt_user_functions TO other_name`,
				ExpectedErrStr: "Cannot alter table dolt_user_functions: system tables cannot be dropped or altered",
			},
			{
				Query:    `SELECT COUNT(*) FROM dolt_history_dolt_user_functions WHERE name = 'with_tax'`,
				Expected: []sql.Row{{int64(1)}},
			},
			{
				Query:    `SELECT to_name, diff_type FROM dolt_diff_dolt_user_functions WHERE to_name = 'with_tax'`,
				Expected: []sql.Row{{"with_tax", "added"}},
			},
			{
				Query:            `CALL DOLT_CHECKOUT('-b', 'feat')`,
				SkipResultsCheck: true,
			},
			{
				Query:    `DROP FUNCTION with_tax`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    `CREATE FUNCTION with_tax(p INT) RETURNS INT DETERMINISTIC RETURN p * 3`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: `SELECT * FROM priced_items ORDER BY id`,
				Expected: []sql.Row{
					{int32(1), int32(30)},
					{int32(2), int32(75)},
				},
			},
			{
				Query:            `CALL DOLT_COMMIT('-am', 'update with_tax on feat')`,
				SkipResultsCheck: true,
			},
			{
				Query:            `CALL DOLT_CHECKOUT('main')`,
				SkipResultsCheck: true,
			},
			{
				Query: `SELECT * FROM priced_items ORDER BY id`,
				Expected: []sql.Row{
					{int32(1), int32(20)},
					{int32(2), int32(50)},
				},
			},
		},
	},
	{
		Name: "Clean 3-way merge of disjoint user-defined functions and same-name procedure coexistence",
		SetUpScript: []string{
			`CREATE FUNCTION base_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 1`,
			`CREATE PROCEDURE dual_routine(x INT) SELECT x * 10`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'base commit')`,
			`CALL DOLT_CHECKOUT('-b', 'branch_a')`,
			`CREATE FUNCTION fn_a(x INT) RETURNS INT DETERMINISTIC RETURN x * 2`,
			`CREATE FUNCTION dual_routine(x INT) RETURNS INT DETERMINISTIC RETURN x * 5`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'add fn_a and dual_routine function on branch_a')`,
			`CALL DOLT_CHECKOUT('main')`,
			`CREATE FUNCTION fn_b(x INT) RETURNS INT DETERMINISTIC RETURN x + 100`,
			`CREATE VIEW v_main AS SELECT base_fn(10) AS v`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'add fn_b and view on main')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            `CALL DOLT_MERGE('branch_a')`,
				SkipResultsCheck: true,
			},
			{
				Query:    `SELECT COUNT(*) FROM dolt_conflicts`,
				Expected: []sql.Row{{int64(0)}},
			},
			{
				Query:    `SELECT base_fn(1), fn_a(4), fn_b(5), dual_routine(3)`,
				Expected: []sql.Row{{int32(2), int32(8), int32(105), int32(15)}},
			},
			{
				Query:    `CALL dual_routine(3)`,
				Expected: []sql.Row{{int64(30)}},
			},
			{
				Query:    `SELECT * FROM v_main`,
				Expected: []sql.Row{{int32(11)}},
			},
		},
	},
	{
		Name: "Conflicting definitions of same UDF name refuse auto-merge and allow conflict resolution",
		SetUpScript: []string{
			`CREATE FUNCTION shared_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 1`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'base shared_fn')`,
			`CALL DOLT_CHECKOUT('-b', 'other')`,
			`DROP FUNCTION shared_fn`,
			`CREATE FUNCTION shared_fn(x INT) RETURNS INT DETERMINISTIC RETURN x * 10`,
			`CALL DOLT_COMMIT('-am', 'other defines shared_fn * 10')`,
			`CALL DOLT_CHECKOUT('main')`,
			`DROP FUNCTION shared_fn`,
			`CREATE FUNCTION shared_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 10`,
			`CALL DOLT_COMMIT('-am', 'main defines shared_fn + 10')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `SET @@dolt_allow_commit_conflicts = 1`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:            `CALL DOLT_MERGE('other')`,
				SkipResultsCheck: true,
			},
			{
				Query:    `SELECT ` + "`table`" + `, num_conflicts FROM dolt_conflicts`,
				Expected: []sql.Row{{"dolt_user_functions", uint64(1)}},
			},
			{
				Query:    `SELECT base_name, our_name, their_name FROM dolt_conflicts_dolt_user_functions`,
				Expected: []sql.Row{{"shared_fn", "shared_fn", "shared_fn"}},
			},
			{
				Query:            `CALL DOLT_CONFLICTS_RESOLVE('--theirs', 'dolt_user_functions')`,
				SkipResultsCheck: true,
			},
			{
				Query:    `SELECT shared_fn(5)`,
				Expected: []sql.Row{{int32(50)}},
			},
			{
				Query:            `CALL DOLT_COMMIT('-am', 'resolve shared_fn taking theirs')`,
				SkipResultsCheck: true,
			},
			{
				Query:    `SELECT shared_fn(5)`,
				Expected: []sql.Row{{int32(50)}},
			},
		},
	},
	{
		Name: "Independently added UDFs of same name conflict when definitions differ",
		SetUpScript: []string{
			`CREATE TABLE t_seed (id INT PRIMARY KEY)`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'seed')`,
			`CALL DOLT_CHECKOUT('-b', 'left_br')`,
			`CREATE FUNCTION collide_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 1`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'add collide_fn on left_br')`,
			`CALL DOLT_CHECKOUT('main')`,
			`CREATE FUNCTION collide_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 2`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'add collide_fn on main')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `SET @@dolt_allow_commit_conflicts = 1`,
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:            `CALL DOLT_MERGE('left_br')`,
				SkipResultsCheck: true,
			},
			{
				Query:    `SELECT ` + "`table`" + `, num_conflicts FROM dolt_conflicts`,
				Expected: []sql.Row{{"dolt_user_functions", uint64(1)}},
			},
			{
				Query:            `CALL DOLT_CONFLICTS_RESOLVE('--ours', 'dolt_user_functions')`,
				SkipResultsCheck: true,
			},
			{
				Query:    `SELECT collide_fn(10)`,
				Expected: []sql.Row{{int32(12)}},
			},
		},
	},
	{
		Name: "Default merge refuses to commit conflicting UDF definitions",
		SetUpScript: []string{
			`CREATE FUNCTION ref_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 1`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'base ref_fn')`,
			`CALL DOLT_CHECKOUT('-b', 'conflict_br')`,
			`DROP FUNCTION ref_fn`,
			`CREATE FUNCTION ref_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 20`,
			`CALL DOLT_COMMIT('-am', 'conflict_br updates ref_fn')`,
			`CALL DOLT_CHECKOUT('main')`,
			`DROP FUNCTION ref_fn`,
			`CREATE FUNCTION ref_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 30`,
			`CALL DOLT_COMMIT('-am', 'main updates ref_fn')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          `CALL DOLT_MERGE('conflict_br')`,
				ExpectedErrStr: "Merge conflict detected, @autocommit transaction rolled back. @autocommit must be disabled so that merge conflicts can be resolved using the dolt_conflicts and dolt_schema_conflicts tables before manually committing the transaction. Alternatively, to commit transactions with merge conflicts, set @@dolt_allow_commit_conflicts = 1",
			},
			{
				Query:    `SELECT ref_fn(5)`,
				Expected: []sql.Row{{int32(35)}},
			},
		},
	},
	{
		Name: "Branch-qualified view resolves unqualified UDF against the view's branch",
		SetUpScript: []string{
			`CREATE FUNCTION price() RETURNS INT DETERMINISTIC RETURN 1`,
			`CREATE VIEW v_price AS SELECT price() AS p`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'add price=1 and view on main')`,
			`CALL DOLT_CHECKOUT('-b', 'feature')`,
			`DROP FUNCTION price`,
			`CREATE FUNCTION price() RETURNS INT DETERMINISTIC RETURN 2`,
			`CALL DOLT_COMMIT('-am', 'update price=2 on feature')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `SELECT price()`,
				Expected: []sql.Row{{int32(2)}},
			},
			{
				Query:    "SELECT `mydb/main`.price()",
				Expected: []sql.Row{{int32(1)}},
			},
			{
				Query:    "SELECT * FROM `mydb/main`.v_price",
				Expected: []sql.Row{{int32(1)}},
			},
			{
				Query:    `SELECT * FROM v_price`,
				Expected: []sql.Row{{int32(2)}},
			},
		},
	},
	{
		Name: "Explicit transaction rolls back failed stored function writes while keeping prior work",
		SetUpScript: []string{
			`CREATE TABLE tx_items (id INT PRIMARY KEY)`,
			`CREATE TABLE tx_seeds (id INT PRIMARY KEY)`,
			`INSERT INTO tx_seeds VALUES (1), (2)`,
			`CREATE FUNCTION insert_then_fail(v INT) RETURNS INT MODIFIES SQL DATA
BEGIN
	INSERT INTO tx_items VALUES (v);
	SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fn_fail';
	RETURN v;
END`,
			`CREATE FUNCTION insert_or_fail_on_two(v INT) RETURNS INT MODIFIES SQL DATA
BEGIN
	INSERT INTO tx_items VALUES (v + 100);
	IF v = 2 THEN
		SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'second_row_fail';
	END IF;
	RETURN v;
END`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'setup tx rollback test')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `START TRANSACTION`,
				Expected: []sql.Row{},
			},
			{
				Query:    `INSERT INTO tx_items VALUES (7)`,
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:          `SELECT insert_then_fail(1)`,
				ExpectedErrStr: "fn_fail (errno 1644) (sqlstate 45000)",
			},
			{
				Query:          `SELECT insert_or_fail_on_two(id) FROM tx_seeds ORDER BY id`,
				ExpectedErrStr: "second_row_fail (errno 1644) (sqlstate 45000)",
			},
			{
				Query:    `COMMIT`,
				Expected: []sql.Row{},
			},
			{
				Query:    `SELECT id FROM tx_items ORDER BY id`,
				Expected: []sql.Row{{7}},
			},
		},
	},
	{
		Name: "dolt_patch emits replayable CREATE FUNCTION and DROP FUNCTION DDL",
		SetUpScript: []string{
			`CREATE TABLE t_base (id INT PRIMARY KEY)`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'base')`,
			`CREATE FUNCTION patch_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 1`,
			`CALL DOLT_ADD('-A')`,
			`CALL DOLT_COMMIT('-m', 'add patch_fn')`,
			`DROP FUNCTION patch_fn`,
			`CREATE FUNCTION patch_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 2`,
			`CALL DOLT_COMMIT('-am', 'modify patch_fn')`,
			`DROP FUNCTION patch_fn`,
			`CALL DOLT_COMMIT('-am', 'drop patch_fn')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT table_name, diff_type, statement FROM dolt_patch('HEAD~3', 'HEAD~2')`,
				Expected: []sql.Row{
					{"dolt_user_functions", "schema", "CREATE DEFINER=`root`@`localhost` FUNCTION patch_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 1;"},
				},
			},
			{
				Query: `SELECT table_name, diff_type, statement FROM dolt_patch('HEAD~2', 'HEAD~1')`,
				Expected: []sql.Row{
					{"dolt_user_functions", "schema", "DROP FUNCTION `patch_fn`;"},
					{"dolt_user_functions", "schema", "CREATE DEFINER=`root`@`localhost` FUNCTION patch_fn(x INT) RETURNS INT DETERMINISTIC RETURN x + 2;"},
				},
			},
			{
				Query: `SELECT table_name, diff_type, statement FROM dolt_patch('HEAD~1', 'HEAD')`,
				Expected: []sql.Row{
					{"dolt_user_functions", "schema", "DROP FUNCTION `patch_fn`;"},
				},
			},
		},
	},
}
