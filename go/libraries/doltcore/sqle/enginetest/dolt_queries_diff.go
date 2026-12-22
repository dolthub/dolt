// Copyright 2022-2024 Dolthub, Inc.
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
	"fmt"
	"strings"

	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dtablefunctions"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dtables"
)

// dropAndRecreateScript returns a script that drops and recreates
// t1 in one commit with a primary key of type |keyType|.
func dropAndRecreateScript(keyType string) []string {
	return []string{
		fmt.Sprintf("create table t1 (id %s primary key, name varchar(10));", keyType),
		"insert into t1 values (1, 'dolt');",
		"set @Commit1 = '';",
		"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-Am', 'create_table');",

		"update t1 set name = 'doltgres' where id = 1;",
		"set @Commit2 = '';",
		"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-Am', 'update_value');",

		fmt.Sprintf("create table temp__t1 (id %s primary key, name varchar(10));", keyType),
		"insert into temp__t1 values (1, 'dolt');",
		"drop table t1;",
		"rename table temp__t1 to t1;",
		"set @Commit3 = '';",
		"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-Am', 'drop and recreate');",
	}
}

var DiffSystemTableScriptTests = []queries.ScriptTest{
	{
		// See https://github.com/dolthub/dolt/issues/11159
		Name: "dolt_diff_ table indexes",
		SetUpScript: []string{
			"create table foo (id int primary key, v int);",
			"insert into foo values (1,1),(2,1),(3,1),(4,1);",
			"call dolt_commit('-Am', 'seed');",
			"update foo set v = 2 where id = 1;",
			"call dolt_commit('-am', 'update id 1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_foo;",
				Expected: []sql.Row{{5}},
			},
			{
				// A primary key appears once for every commit that changed its row. The to_pks and from_pks indexes are
				// still declared unique, so that joins on the primary key use lookup joins.
				Query:    "SELECT to_v FROM dolt_diff_foo WHERE to_id = 1 ORDER BY to_v;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "SELECT COUNT(DISTINCT to_id) FROM dolt_diff_foo WHERE to_id = 1;",
				Expected: []sql.Row{{1}},
			},
			{
				// The harness skips assertions containing "show indexes from", so this uses the singular synonym.
				Query: "SHOW INDEX FROM dolt_diff_foo;",
				Expected: []sql.Row{
					{"dolt_diff_foo", 0, "to_pks", 1, "to_id", "A", int64(0), nil, nil, "YES", "BTREE", "", "", "YES", nil},
					{"dolt_diff_foo", 1, "to_commit_pks", 1, "to_commit", "A", int64(0), nil, nil, "YES", "BTREE", "", "", "YES", nil},
					{"dolt_diff_foo", 1, "to_commit_pks", 2, "to_id", "A", int64(0), nil, nil, "YES", "BTREE", "", "", "YES", nil},
					{"dolt_diff_foo", 0, "from_pks", 1, "from_id", "A", int64(0), nil, nil, "YES", "BTREE", "", "", "YES", nil},
					{"dolt_diff_foo", 1, "from_commit_pks", 1, "from_commit", "A", int64(0), nil, nil, "YES", "BTREE", "", "", "YES", nil},
					{"dolt_diff_foo", 1, "from_commit_pks", 2, "from_id", "A", int64(0), nil, nil, "YES", "BTREE", "", "", "YES", nil},
					{"dolt_diff_foo", 1, "to_commit", 1, "to_commit", "A", int64(0), nil, nil, "YES", "BTREE", "", "", "YES", nil},
					{"dolt_diff_foo", 1, "from_commit", 1, "from_commit", "A", int64(0), nil, nil, "YES", "BTREE", "", "", "YES", nil},
				},
			},
		},
	},
	{
		Name: "dolt_diff_ table commit and primary key lookup with keys out of the key type's range",
		SetUpScript: []string{
			"create table small (id tinyint primary key, v int);",
			"create table uns (id bigint unsigned primary key, v int);",
			"insert into small values (1, 0), (127, 0);",
			"insert into uns values (1, 0);",
			"call dolt_commit('-Am', 'seed');",
			"update small set v = 1;",
			"update uns set v = 1;",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'update');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select to_id from dolt_diff_small where to_commit = @Commit1 and to_id = 128;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select from_id from dolt_diff_small where from_commit = @Commit1 and from_id = 128;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select to_id from dolt_diff_small where to_commit = @Commit1 and to_id in (127, 128);",
				Expected: []sql.Row{{int8(127)}},
			},
			{
				Query:    "select to_id from dolt_diff_small where to_commit = @Commit1 and to_id = 1.5;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select to_id from dolt_diff_uns where to_commit = @Commit1 and to_id in (-1, -2);",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "dolt_diff_ table OR IS NULL and mixed-width IN lookups",
		SetUpScript: []string{
			"create table t_or (id int primary key, v int);",
			"insert into t_or values (1, 10), (2, 20), (1000, 1000);",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-Am', 'seed');",
			"update t_or set v = 11 where id = 1;",
			"delete from t_or where id = 2;",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'update and delete');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select to_id, from_id, diff_type from dolt_diff_t_or where to_commit = @Commit2 and (to_id = 1 or to_id is null) order by 1, 2;",
				Expected: []sql.Row{{nil, 2, "removed"}, {1, 1, "modified"}},
			},
			{
				Query:    "select to_id, from_id, diff_type from dolt_diff_t_or where to_id = 1 or to_id is null order by 1, 2, 3;",
				Expected: []sql.Row{{nil, 2, "removed"}, {1, nil, "added"}, {1, 1, "modified"}},
			},
			{
				Query:    "select to_id, to_v from dolt_diff_t_or where to_commit = @Commit1 and to_id in (1, 1000) order by 1;",
				Expected: []sql.Row{{1, 10}, {1000, 1000}},
			},
		},
	},
	{
		Name: "base case: added rows",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{2}},
			},
			{
				// Test case-insensitive table name
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_T;",
				Expected: []sql.Row{{2}},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit1 ORDER BY to_pk, to_c2, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
					{4, 5, 6, nil, nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "base case: modified rows",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"update t set c2=0 where pk=1",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'modifying row');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{3}},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit2 ORDER BY to_pk, to_c2, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{1, 2, 0, 1, 2, 3, "modified"},
				},
			},
		},
	},
	{
		Name: "base case: deleted row",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"delete from t where pk=1",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'modifying row');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{3}},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{nil, nil, nil, 1, 2, 3, "removed"},
				},
			},
		},
	},
	{
		// In this case, we do not expect to see the old/dropped table included in the dolt_diff_table output
		Name: "table drop and recreate with overlapping schema",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"drop table t;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping table t');",

			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (100, 200), (300, 400);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'recreating table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t",
				Expected: []sql.Row{{2}},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit3 ORDER BY to_pk;",
				Expected: []sql.Row{
					{100, 200, nil, nil, "added"},
					{300, 400, nil, nil, "added"},
				},
			},
		},
	},
	{
		// When a column is dropped we should see the column's value set to null in that commit
		Name: "column drop",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c1;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{4}},
			},
			{
				Query: "SELECT to_pk, to_c2, from_pk, from_c2 FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 3, nil, nil},
					{4, 6, nil, nil},
				},
			},
			{
				Query: "SELECT to_pk, to_c2, from_pk, from_c2 FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 3, 1, 3},
					{4, 6, 4, 6},
				},
			},
		},
	},
	{
		// When a column is dropped and recreated with the same type, we expect it to be included in dolt_diff output
		Name: "column drop and recreate with same type",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",

			"alter table t add column c int;",
			"insert into t values (100, 101);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 2, nil, nil, "added"},
					{3, 4, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, 1, 2, "modified"},
					{3, nil, 3, 4, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit3 ORDER BY to_pk;",
				Expected: []sql.Row{
					{100, 101, nil, nil, "added"},
				},
			},
		},
	},
	{
		// When a column is dropped and then another column with the same type is renamed to that name, we expect it to be included in dolt_diff output
		Name: "column drop, then rename column with same type to same name",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c1;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c1');",

			"alter table t rename column c2 to c1;",
			"insert into t values (100, 101);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 2, nil, nil, "added"},
					{4, 5, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, 1, 2, "modified"},
					{4, nil, 4, 5, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit3 ORDER BY to_pk;",
				Expected: []sql.Row{
					{100, 101, nil, nil, "added"},
					// TODO: It's more correct to also return the following rows.
					//{1, 3, 1, nil, "modified"},
					//{4, 6, 4, nil, "modified"}

					// To explain why, let's inspect table t at each of the commits:
					//
					//     @Commit1          @Commit2         @Commit3
					// +----+----+----+     +----+----+     +-----+-----+
					// | pk | c1 | c2 |     | pk | c2 |     | pk  | c1  |
					// +----+----+----+     +----+----+     +-----+-----+
					// | 1  | 2  | 3  |     | 1  | 3  |     | 1   | 3   |
					// | 4  | 5  | 6  |     | 4  | 6  |     | 4   | 6   |
					// +----+----+----+     +----+----+     | 100 | 101 |
					//                                      +-----+-----+
					//
					// If you were to interpret each table using the schema at
					// @Commit3, (pk, c1), you would see the following:
					//
					//   @Commit1            @Commit2         @Commit3
					// +----+----+         +----+------+     +-----+-----+
					// | pk | c1 |         | pk | c1   |     | pk  | c1  |
					// +----+----+         +----+------+     +-----+-----+
					// | 1  | 2  |         | 1  | NULL |     | 1   | 3   |
					// | 4  | 5  |         | 4  | NULL |     | 4   | 6   |
					// +----+----+         +----+------+     | 100 | 101 |
					//                                       +-----+-----+
					//
					// The corresponding diffs for the interpreted tables:
					//
					// Diff between init and @Commit1:
					// + (1, 2)
					// + (4, 5)
					//
					// Diff between @Commit1 and @Commit2:
					// ~ (1, NULL)
					// ~ (4, NULL)
					//
					// Diff between @Commit2 and @Commit3:
					// ~ (1, 3) <- currently not outputted
					// ~ (4, 6) <- currently not outputted
					// + (100, 101)
					//
					// The missing rows are not produced by diff since the
					// underlying value of the prolly trees are not modified during a column rename.
				},
			},
		},
	},
	{
		// When a column is dropped and recreated with a different type, we expect only the new column
		// to be included in dolt_diff output, with previous values coerced (with any warnings reported) to the new type
		Name: "column drop and recreate with different type that can be coerced (int -> string)",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",

			"alter table t add column c varchar(20);",
			"insert into t values (100, '101');",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 're-adding column c');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, "2", nil, nil, "added"},
					{3, "4", nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, 1, "2", "modified"},
					{3, nil, 3, "4", "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit3 ORDER BY to_pk;",
				Expected: []sql.Row{
					{100, "101", nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "column drop and recreate with different type that can NOT be coerced (string -> int)",
		SetUpScript: []string{
			"create table t (pk int primary key, c varchar(20));",
			"call dolt_add('.')",
			"insert into t values (1, 'two'), (3, 'four');",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",

			"alter table t add column c int;",
			"insert into t values (100, 101);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 're-adding column c');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, nil, nil, "added"},
					{3, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, 1, nil, "modified"},
					{3, nil, 3, nil, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit3 ORDER BY to_pk;",
				Expected: []sql.Row{
					{100, 101, nil, nil, "added"},
				},
			},
			{
				Query:                           "select * from dolt_diff_t;",
				ExpectedWarning:                 1105,
				ExpectedWarningsCount:           4,
				ExpectedWarningMessageSubstring: "unable to coerce value from field",
				SkipResultsCheck:                true,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/6391
		Name: "columns modified to narrower types",
		SetUpScript: []string{
			"create table t (pk int primary key, col1 varchar(20), col2 int);",
			"call dolt_commit('-Am', 'new table t');",
			"insert into t values (1, '123456789012345', 420);",
			"call dolt_commit('-am', 'inserting data');",
			"update t set col1='1234567890', col2=13;",
			"alter table t modify column col1 varchar(10);",
			"alter table t modify column col2 tinyint;",
			"call dolt_commit('-am', 'narrowing types');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select to_pk, to_col1, to_col2, to_commit, from_pk, from_col1, from_col2, from_commit, diff_type from dolt_diff_t order by diff_type ASC;",
				Expected: []sql.Row{
					{1, nil, nil, doltCommit, nil, nil, nil, doltCommit, "added"},
					{1, "1234567890", 13, doltCommit, 1, nil, nil, doltCommit, "modified"},
				},
				ExpectedWarningsCount: 4,
			},
			{
				Query: "SHOW WARNINGS;",
				Expected: []sql.Row{
					{"Warning", 1292, "Truncated tinyint value: 420"},
					{"Warning", 1292, "Truncated tinyint value: 420"},
					{"Warning", 1292, "Truncated varchar(10) value: 123456789012345"},
					{"Warning", 1292, "Truncated varchar(10) value: 123456789012345"},
				},
			},
		},
	},
	{
		Name: "multiple column renames",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t rename column c1 to c2;",
			"insert into t values (3, 4);",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'renaming c1 to c2');",

			"alter table t drop column c2;",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'dropping column c2');",

			"alter table t add column c2 int;",
			"insert into t values (100, '101');",
			"set @Commit4 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit4, '-am', 'recreating column c2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT to_pk, to_c2, from_pk, from_c2, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c2, from_pk, from_c2, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{3, 4, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c2, from_pk, from_c2, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit3 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, 1, 2, "modified"},
					{3, nil, 3, 4, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c2, from_pk, from_c2, diff_type FROM DOLT_DIFF_t WHERE TO_COMMIT=@Commit4 ORDER BY to_pk;",
				Expected: []sql.Row{
					{100, 101, nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "primary key change",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop primary key;",
			"insert into t values (5, 6);",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping primary key');",

			"alter table t add primary key (c1);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'adding primary key');",

			"insert into t values (7, 8);",
			"set @Commit4 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit4, '-am', 'adding more data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "select * from dolt_diff_t;",
				ExpectedWarning:                 1105,
				ExpectedWarningsCount:           2,
				ExpectedWarningMessageSubstring: "no common key column exists",
				SkipResultsCheck:                true,
			},
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{14}},
			},
			{
				Query:    "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_DIFF_t where to_commit=@Commit4;",
				Expected: []sql.Row{{7, 8, nil, nil, "added"}},
			},
		},
	},
	{
		// Similar to previous test, but with one row to avoid ordering issues.
		Name: "altered keyless table add pk", // https://github.com/dolthub/dolt/issues/8625
		SetUpScript: []string{
			"create table tbl (i int, j int);",
			"insert into tbl values (42, 23);",
			"call dolt_commit('-Am', 'commit1');",
			"alter table tbl add primary key(i);",
			"call dolt_commit('-am', 'commit2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_i,to_j,from_i,from_j,diff_type  FROM dolt_diff_tbl;",
				Expected: []sql.Row{
					{42, 23, nil, nil, "added"},
					{nil, nil, 42, 23, "removed"},
					{42, 23, nil, nil, "added"},
				},
				ExpectedWarningsCount:           1,
				ExpectedWarning:                 1105,
				ExpectedWarningMessageSubstring: "no common key column exists",
			},
		},
	},
	{
		Name: "table with commit column should maintain its data in diff",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY KEY, commit_msg varchar(20));",
			"CALL DOLT_ADD('.')",
			"CALL dolt_commit('-am', 'creating table t');",
			"INSERT INTO t VALUES (1, 'hi');",
			"CALL dolt_commit('-am', 'insert data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT to_pk, char_length(to_commit), from_pk, char_length(from_commit), diff_type from dolt_diff_t;",
				Expected: []sql.Row{{1, 32, nil, 32, "added"}},
			},
		},
	},
	{
		Name: "selecting to_pk columns",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'first commit');",
			"insert into t values (7, 8, 9);",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'second commit');",
			"update t set c1 = 0 where pk > 5;",
			"delete from t where pk = 1;",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'third commit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE to_pk = 1 ORDER BY to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE to_pk IS NULL ORDER BY to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{nil, nil, nil, 1, 2, 3, "removed"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE to_pk IS NOT NULL ORDER BY to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
					{4, 5, 6, nil, nil, nil, "added"},
					{7, 0, 9, 7, 8, 9, "modified"},
					{7, 8, 9, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE to_pk > 1 ORDER BY to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{4, 5, 6, nil, nil, nil, "added"},
					{7, 0, 9, 7, 8, 9, "modified"},
					{7, 8, 9, nil, nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "selecting from_pk columns",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'first commit');",
			"insert into t values (7, 8, 9);",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'second commit');",
			"update t set c1 = 0 where pk > 5;",
			"delete from t where pk = 1;",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'third commit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE from_pk = 1 ORDER BY to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{nil, nil, nil, 1, 2, 3, "removed"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE from_pk IS NULL ORDER BY to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
					{4, 5, 6, nil, nil, nil, "added"},
					{7, 8, 9, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE from_pk IS NOT NULL ORDER BY to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{nil, nil, nil, 1, 2, 3, "removed"},
					{7, 0, 9, 7, 8, 9, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_DIFF_t WHERE from_pk > 1 ORDER BY to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type;",
				Expected: []sql.Row{
					{7, 0, 9, 7, 8, 9, "modified"},
				},
			},
		},
	},
	{
		Name: "selecting to_pk1 and to_pk2 columns",
		SetUpScript: []string{
			"create table t (pk1 int, pk2 int, c1 int, primary key (pk1, pk2));",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'first commit');",
			"insert into t values (7, 8, 9);",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'second commit');",
			"update t set c1 = 0 where pk1 > 5;",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'third commit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF_t;",
				Expected: []sql.Row{{4}},
			},
			{
				Query: "SELECT to_pk1, to_pk2, to_c1, from_pk1, from_pk2, from_c1, diff_type FROM DOLT_DIFF_t WHERE to_pk1 = 1 ORDER BY to_pk1, to_pk2, to_c1, from_pk1, from_pk2, from_c1, diff_type;",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk1, to_pk2, to_c1, from_pk1, from_pk2, from_c1, diff_type FROM DOLT_DIFF_t WHERE to_pk1 = 1 and to_pk2 = 2 ORDER BY to_pk1, to_pk2, to_c1, from_pk1, from_pk2, from_c1, diff_type;",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk1, to_pk2, to_c1, from_pk1, from_pk2, from_c1, diff_type FROM DOLT_DIFF_t WHERE to_pk1 > 1 and to_pk2 < 10 ORDER BY to_pk1, to_pk2, to_c1, from_pk1, from_pk2, from_c1, diff_type;",
				Expected: []sql.Row{
					{4, 5, 6, nil, nil, nil, "added"},
					{7, 8, 0, 7, 8, 9, "modified"},
					{7, 8, 9, nil, nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "Diff table shows diffs across primary key renames",
		SetUpScript: []string{
			"CREATE TABLE t (pk1 int PRIMARY KEY);",
			"INSERT INTO t values (1);",
			"CREATE table t2 (pk1a int, pk1b int, PRIMARY KEY (pk1a, pk1b));",
			"CALL DOLT_ADD('.')",
			"INSERT INTO t2 values (2, 2);",
			"CALL DOLT_COMMIT('-am', 'initial');",

			"ALTER TABLE t RENAME COLUMN pk1 to pk2",
			"ALTER TABLE t2 RENAME COLUMN pk1a to pk2a",
			"ALTER TABLE t2 RENAME COLUMN pk1b to pk2b",
			"CALL DOLT_COMMIT('-am', 'rename primary key')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT from_pk2, to_pk2, diff_type from dolt_diff_t;",
				Expected: []sql.Row{{nil, 1, "added"}},
			},
			{
				Query:    "SELECT from_pk2a, from_pk2b, to_pk2a, to_pk2b, diff_type from dolt_diff_t2;",
				Expected: []sql.Row{{nil, nil, 2, 2, "added"}},
			},
		},
	},
	{
		Name: "add multiple columns, then set and unset a value. Should not show a diff",
		SetUpScript: []string{
			"CREATE table t (pk int primary key);",
			"Insert into t values (1);",
			"alter table t add column col1 int;",
			"alter table t add column col2 int;",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-am', 'setup');",
			"UPDATE t set col1 = 1 where pk = 1;",
			"UPDATE t set col1 = null where pk = 1;",
			"CALL DOLT_COMMIT('--allow-empty', '-am', 'fix short tuple');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT to_pk, to_col1, from_pk, from_col1, diff_type from dolt_diff_t;",
				Expected: []sql.Row{{1, nil, nil, nil, "added"}},
			},
		},
	},
	{
		Name: "duplicate commit_hash",
		SetUpScript: []string{
			"create table t1 (x int primary key)",
			"create table t2 (x int primary key)",
			"call dolt_add('.');",
			"call dolt_commit_hash_out(@commit1, '-Am', 'commit1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select table_name from dolt_diff where commit_hash = @commit1",
				Expected: []sql.Row{
					{"t1"},
					{"t2"},
				},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/12067
	{
		Name:        "table drop and recreate with identical primary key keeps per-commit diff history",
		SetUpScript: dropAndRecreateScript("int"),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_t1;",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT to_id, to_name, from_id, from_name, diff_type FROM dolt_diff_t1 WHERE to_commit=@Commit3;",
				Expected: []sql.Row{{1, "dolt", 1, "doltgres", "modified"}},
			},
			{
				Query:    "SELECT to_id, to_name, from_id, from_name, diff_type FROM dolt_diff_t1 WHERE to_commit=@Commit2;",
				Expected: []sql.Row{{1, "doltgres", 1, "dolt", "modified"}},
			},
			{
				Query:    "SELECT to_id, to_name, from_id, from_name, diff_type FROM dolt_diff_t1 WHERE to_commit=@Commit1;",
				Expected: []sql.Row{{1, "dolt", nil, nil, "added"}},
			},
		},
	},
	{
		Name:        "table drop and recreate with identical decimal primary key keeps per-commit diff history",
		SetUpScript: dropAndRecreateScript("decimal(10,2)"),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_t1;",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT to_name, from_name, diff_type FROM dolt_diff_t1 WHERE to_commit=@Commit3;",
				Expected: []sql.Row{{"dolt", "doltgres", "modified"}},
			},
		},
	},
	{
		Name:        "table drop and recreate with identical enum primary key keeps per-commit diff history",
		SetUpScript: dropAndRecreateScript("enum('a','b')"),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_t1;",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT to_name, from_name, diff_type FROM dolt_diff_t1 WHERE to_commit=@Commit3;",
				Expected: []sql.Row{{"dolt", "doltgres", "modified"}},
			},
		},
	},
	{
		Name: "crossed primary key tags rekey on the shared tag in dolt_diff_t1",
		SetUpScript: []string{
			"create table t1 (a int, b int, primary key (a, b));",
			"CALL dolt_update_column_tag('t1', 'a', '9001');",
			"CALL dolt_update_column_tag('t1', 'b', '9002');",
			"insert into t1 values (1, 2);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-Am', 'create_table');",
			"CALL dolt_update_column_tag('t1', 'b', '9003');",
			"CALL dolt_update_column_tag('t1', 'a', '9002');",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-Am', 'cross tags');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_t1;",
				Expected: []sql.Row{{3}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12139
		Name: "dolt_diff_<table> to_commit and from_commit lookups for commits sharing a parent",
		SetUpScript: []string{
			"create table t (pk int primary key, v varchar(10));",
			"insert into t values (1, 'a'), (2, 'b');",
			"call dolt_commit('-Am', 'c1');",
			"call dolt_branch('feat');",
			"call dolt_checkout('feat');",
			"update t set v = 'b2' where pk = 2;",
			"call dolt_commit('-am', 'c2');",
			"call dolt_checkout('main');",
			"update t set v = 'a2' where pk = 1;",
			"call dolt_commit('-am', 'c3');",
			"call dolt_merge('--no-ff', 'feat', '-m', 'merge');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
						to_pk, to_v
					FROM dolt_diff_t
					WHERE to_commit IN (hashof('feat'), hashof('main~1'))
					ORDER BY to_c, to_pk;`,
				Expected: []sql.Row{
					{"c2", "c1", 2, "b2"},
					{"c3", "c1", 1, "a2"},
				},
			},
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
						to_pk, to_v
					FROM dolt_diff_t
					WHERE to_commit IN (hashof('main'), hashof('feat'), hashof('main~1'))
					ORDER BY to_c, from_c, to_pk;`,
				Expected: []sql.Row{
					{"c2", "c1", 2, "b2"},
					{"c3", "c1", 1, "a2"},
					{"merge", "c2", 1, "a2"},
					{"merge", "c3", 2, "b2"},
				},
			},
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
						to_pk, to_v
					FROM dolt_diff_t
					WHERE from_commit = hashof('main~2')
					ORDER BY to_c, to_pk;`,
				Expected: []sql.Row{
					{"c2", "c1", 2, "b2"},
					{"c3", "c1", 1, "a2"},
				},
			},
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
						to_pk, to_v
					FROM dolt_diff_t
					WHERE from_commit = hashof('feat~1')
					ORDER BY to_c, to_pk;`,
				Expected: []sql.Row{
					{"c2", "c1", 2, "b2"},
					{"c3", "c1", 1, "a2"},
				},
			},
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
						to_pk, to_v
					FROM dolt_diff_t
					WHERE from_commit IN (hashof('main~2'), hashof('feat'), hashof('main~1'))
					ORDER BY to_c, from_c, to_pk;`,
				Expected: []sql.Row{
					{"c2", "c1", 2, "b2"},
					{"c3", "c1", 1, "a2"},
					{"merge", "c2", 1, "a2"},
					{"merge", "c3", 2, "b2"},
				},
			},
			{
				Query: `SELECT to_pk, to_v
					FROM dolt_diff_t
					WHERE from_commit = hashof('main');`,
				Expected: []sql.Row{},
			},
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
						to_pk, to_v, diff_type
					FROM dolt_diff_t
					ORDER BY to_c, from_c, to_pk;`,
				Expected: []sql.Row{
					{"c1", "checkpoint enginetest database mydb", 1, "a", "added"},
					{"c1", "checkpoint enginetest database mydb", 2, "b", "added"},
					{"c2", "c1", 2, "b2", "modified"},
					{"c3", "c1", 1, "a2", "modified"},
					{"merge", "c2", 1, "a2", "modified"},
					{"merge", "c3", 2, "b2", "modified"},
				},
			},
			{
				Query:    "INSERT INTO t VALUES (3, 'c');",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
			{
				Query: `SELECT CASE WHEN to_commit = 'WORKING' THEN 'WORKING'
						ELSE (SELECT message FROM dolt_log WHERE commit_hash = to_commit) END AS to_c,
						(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
						to_pk, to_v, diff_type
					FROM dolt_diff_t
					WHERE to_commit IN ('WORKING', 'WORKING', hashof('feat'), hashof('feat'))
					ORDER BY to_c, to_pk;`,
				Expected: []sql.Row{
					{"WORKING", "merge", 3, "c", "added"},
					{"c2", "c1", 2, "b2", "modified"},
				},
			},
			{
				Query: `SELECT to_commit,
						(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
						to_pk, to_v, diff_type
					FROM dolt_diff_t
					WHERE from_commit = hashof('main');`,
				Expected: []sql.Row{
					{"WORKING", "merge", 3, "c", "added"},
				},
			},
			{
				Query: `SELECT CASE WHEN to_commit = 'WORKING' THEN 'WORKING'
						ELSE (SELECT message FROM dolt_log WHERE commit_hash = to_commit) END AS to_c,
						(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
						to_pk, to_v, diff_type
					FROM dolt_diff_t
					WHERE from_commit IN (hashof('main'), hashof('main~1'))
					ORDER BY to_c, from_c, to_pk;`,
				Expected: []sql.Row{
					{"WORKING", "merge", 3, "c", "added"},
					{"merge", "c3", 2, "b2", "modified"},
				},
			},
		},
	},
	{
		Name:        "prepending an existing column to the primary key reports no rows for the key change commit",
		SetUpScript: compositePrimaryKeyScript(),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, from_b, from_v, to_a, to_b, to_v FROM dolt_diff_t WHERE to_commit = @keyChanged;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT diff_type, from_a, from_b, from_v, to_a, to_b, to_v FROM dolt_diff_t WHERE to_commit = @editAfterKeyChange ORDER BY COALESCE(to_a, from_a);",
				Expected: []sql.Row{{"modified", 1, 9, 10, 1, 9, 11}, {"removed", 3, 7, 30, nil, nil, nil}, {"added", nil, nil, nil, 4, 6, 40}},
			},
		},
	},
	{
		Name:        "filtering on a new key column returns all rows",
		SetUpScript: addedPrimaryKeyColumnScript(),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, from_v, to_a, to_v, to_c FROM dolt_diff_t WHERE to_commit = @keyChanged ORDER BY to_a;",
				Expected: []sql.Row{{"modified", 1, 10, 1, 11, 0}, {"modified", 2, 20, 2, 20, 0}},
			},
			{
				Query:    "SELECT diff_type, from_a, from_v, to_a, to_v, to_c FROM dolt_diff_t WHERE to_commit = @keyChanged AND to_c = 0 ORDER BY to_a;",
				Expected: []sql.Row{{"modified", 1, 10, 1, 11, 0}, {"modified", 2, 20, 2, 20, 0}},
			},
		},
	},
	{
		Name: "filtering unpaired duplicate and NULL key rows by key range returns matching rows",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT);",
			"INSERT INTO t VALUES (1, 10), (2, 10), (3, NULL), (4, 20);",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"DELETE FROM t WHERE a IN (2, 3);",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b);",
			"CALL DOLT_COMMIT_HASH_OUT(@keyChanged, '-am', 'key (b)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "SELECT diff_type, from_a, from_b, to_a, to_b FROM dolt_diff_t WHERE to_commit = @keyChanged AND to_b = 10 ORDER BY diff_type, from_a;",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "rows with NULL or duplicate key values are reported as removed and added",
				Expected:                        []sql.Row{{"added", nil, nil, 1, 10}},
			},
		},
	},
	{
		Name: "adding a primary key to a keyless table reports removed and added rows in dolt_diff_t and dolt_commit_diff_t",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, v INT);",
			"INSERT INTO t VALUES (1, 10), (2, 20);",
			"CALL DOLT_COMMIT_HASH_OUT(@keyless, '-Am', 'keyless');",
			"ALTER TABLE t ADD PRIMARY KEY (a);",
			"CALL DOLT_COMMIT_HASH_OUT(@keyed, '-am', 'keyed');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "SELECT diff_type, from_a, from_v, to_a, to_v FROM dolt_diff_t WHERE to_commit = @keyed ORDER BY diff_type, COALESCE(to_a, from_a);",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "no common key column exists",
				Expected:                        []sql.Row{{"added", nil, nil, 1, 10}, {"added", nil, nil, 2, 20}, {"removed", 1, 10, nil, nil}, {"removed", 2, 20, nil, nil}},
			},
			{
				Query:                           "SELECT diff_type, from_a, from_v, to_a, to_v FROM dolt_commit_diff_t WHERE from_commit = @keyless AND to_commit = @keyed ORDER BY diff_type, COALESCE(to_a, from_a);",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "no common key column exists",
				Expected:                        []sql.Row{{"added", nil, nil, 1, 10}, {"added", nil, nil, 2, 20}, {"removed", 1, 10, nil, nil}, {"removed", 2, 20, nil, nil}},
			},
		},
	},
	{
		Name: "renaming a demoted primary key column keeps its from value in dolt_diff_t",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT NOT NULL, v INT);",
			"INSERT INTO t VALUES (1, 10, 100), (2, 20, 200);",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"ALTER TABLE t RENAME COLUMN a TO a2, DROP PRIMARY KEY, ADD PRIMARY KEY (b);",
			"UPDATE t SET v = 101 WHERE b = 10;",
			"CALL DOLT_COMMIT_HASH_OUT(@keyChanged, '-am', 'rename a and move pk to b');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a2, from_b, from_v, to_a2, to_b, to_v FROM dolt_diff_t WHERE to_commit = @keyChanged;",
				Expected: []sql.Row{{"modified", 1, 10, 100, 1, 10, 101}},
			},
		},
	},
	{
		Name: "retagging and widening a VARCHAR primary key column works in dolt_diff_t",
		SetUpScript: []string{
			"CREATE TABLE t (pk VARCHAR(10) PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES ('alpha', 10);",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"CALL dolt_update_column_tag('t', 'pk', '9001');",
			"ALTER TABLE t MODIFY COLUMN pk VARCHAR(20);",
			"UPDATE t SET v = 11 WHERE pk = 'alpha';",
			"CALL DOLT_COMMIT_HASH_OUT(@keyChanged, '-am', 'retag and widen');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_pk, from_v, to_pk, to_v FROM dolt_diff_t WHERE to_commit = @keyChanged;",
				Expected: []sql.Row{{"modified", "alpha", 10, "alpha", 11}},
			},
		},
	},
	{
		Name: "dropping the primary key from a keyed table reports removed and added rows in dolt_diff_t and dolt_commit_diff_t",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1, 10), (2, 20);",
			"CALL DOLT_COMMIT_HASH_OUT(@keyed, '-Am', 'keyed');",
			"ALTER TABLE t DROP PRIMARY KEY;",
			"CALL DOLT_COMMIT_HASH_OUT(@keyless, '-am', 'keyless');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "SELECT diff_type, from_a, from_v, to_a, to_v FROM dolt_diff_t WHERE to_commit = @keyless ORDER BY diff_type, COALESCE(to_a, from_a);",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "no common key column exists",
				Expected:                        []sql.Row{{"added", nil, nil, 1, 10}, {"added", nil, nil, 2, 20}, {"removed", 1, 10, nil, nil}, {"removed", 2, 20, nil, nil}},
			},
			{
				Query:                           "SELECT diff_type, from_a, from_v, to_a, to_v FROM dolt_commit_diff_t WHERE from_commit = @keyed AND to_commit = @keyless ORDER BY diff_type, COALESCE(to_a, from_a);",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "no common key column exists",
				Expected:                        []sql.Row{{"added", nil, nil, 1, 10}, {"added", nil, nil, 2, 20}, {"removed", 1, 10, nil, nil}, {"removed", 2, 20, nil, nil}},
			},
		},
	},
	{
		Name: "changing a primary key column from INT to BIGINT stops dolt_diff_t traversal with a warning",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1, 10);",
			"CALL DOLT_COMMIT('-Am', 'key a INT');",
			"ALTER TABLE t MODIFY COLUMN a BIGINT;",
			"CALL DOLT_COMMIT('-am', 'key a BIGINT');",
			"INSERT INTO t VALUES (2, 20);",
			"CALL DOLT_COMMIT('-am', 'after bigint');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "SELECT diff_type, to_a, to_v FROM dolt_diff_t;",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "cannot render full diff",
				Expected:                        []sql.Row{{"added", int64(2), 20}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12139
		Name: "dolt_diff_<table> lookups skip commits where table was dropped",
		SetUpScript: []string{
			"create table t (pk int primary key, v varchar(10));",
			"insert into t values (1, 'a');",
			"call dolt_commit('-Am', 'c1');",
			"insert into t values (2, 'b');",
			"call dolt_commit('-am', 'c2');",
			"drop table t;",
			"call dolt_commit('-am', 'drop');",
			"create table t (pk int primary key, v varchar(10));",
			"insert into t values (3, 'c');",
			"call dolt_commit('-Am', 'c4');",
			"insert into t values (4, 'd');",
			"call dolt_commit('-am', 'c5');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						to_pk, to_v
					FROM dolt_diff_t
					WHERE to_commit IN (hashof('HEAD~3'), hashof('HEAD~2'))
					ORDER BY to_c, to_pk;`,
				Expected: []sql.Row{
					{"c2", 2, "b"},
				},
			},
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						to_pk, to_v
					FROM dolt_diff_t
					WHERE to_commit IN (hashof('HEAD~2'), hashof('HEAD'))
					ORDER BY to_c, to_pk;`,
				Expected: []sql.Row{
					{"c5", 4, "d"},
				},
			},
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						to_pk, to_v
					FROM dolt_diff_t
					ORDER BY to_c, to_pk;`,
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "due to primary key set change",
				Expected: []sql.Row{
					{"c4", 3, "c"},
					{"c5", 4, "d"},
				},
			},
			{
				Query: `SELECT to_pk, to_v
					FROM dolt_diff_t
					WHERE from_commit = hashof('HEAD~3');`,
				Expected: []sql.Row{},
			},
			{
				Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
						to_pk, to_v
					FROM dolt_diff_t
					WHERE from_commit IN (hashof('HEAD~4'), hashof('HEAD~3'))
					ORDER BY to_c, to_pk;`,
				Expected: []sql.Row{
					{"c2", 2, "b"},
				},
			},
		},
	},
}

// diffSystemTableShallowCloneScripts returns script tests for dolt_diff_<table>
// on shallow clones backed by |remoteURL|.
func diffSystemTableShallowCloneScripts(remoteURL string) []queries.ScriptTest {
	return []queries.ScriptTest{
		{
			// https://github.com/dolthub/dolt/issues/12139
			Name: "dolt_diff_<table> shallow clone diffs grafted boundaries against empty",
			SetUpScript: []string{
				"create table t (pk int primary key, v varchar(10));",
				"insert into t values (1, 'a'), (2, 'b');",
				"call dolt_commit('-Am', 'c0');",
				"call dolt_branch('feat');",
				"call dolt_checkout('feat');",
				"update t set v = 'b1' where pk = 2;",
				"call dolt_commit('-am', 'f1');",
				"update t set v = 'b2' where pk = 2;",
				"call dolt_commit('-am', 'f2');",
				"call dolt_checkout('main');",
				"update t set v = 'a1' where pk = 1;",
				"call dolt_commit('-am', 'c1');",
				"update t set v = 'a2' where pk = 1;",
				"call dolt_commit('-am', 'c2');",
				"update t set v = 'a3' where pk = 1;",
				"call dolt_commit('-am', 'c3');",
				"update t set v = 'a4' where pk = 1;",
				"call dolt_commit('-am', 'c4');",
				"call dolt_merge('--no-ff', 'feat', '-m', 'merge');",
				fmt.Sprintf("call dolt_backup('sync-url', '%s');", remoteURL),
				fmt.Sprintf("call dolt_clone('--depth', '3', '%s', 'shallow3');", remoteURL),
				fmt.Sprintf("call dolt_clone('--depth', '1', '%s', 'shallow1');", remoteURL),
				"use shallow3;",
			},
			Assertions: []queries.ScriptTestAssertion{
				{
					Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
							(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
							to_pk, to_v, diff_type
						FROM dolt_diff_t
						ORDER BY to_c, from_c, to_pk;`,
					Expected: []sql.Row{
						{"c3", nil, 1, "a3", "added"},
						{"c3", nil, 2, "b", "added"},
						{"c4", "c3", 1, "a4", "modified"},
						{"f1", nil, 1, "a", "added"},
						{"f1", nil, 2, "b1", "added"},
						{"f2", "f1", 2, "b2", "modified"},
						{"merge", "c4", 2, "b2", "modified"},
						{"merge", "f2", 1, "a4", "modified"},
					},
				},
				{
					Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
							(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
							to_pk, to_v, diff_type
						FROM dolt_diff_t
						WHERE from_commit = hashof('main^2~1')
						ORDER BY to_c, to_pk;`,
					Expected: []sql.Row{
						{"f2", "f1", 2, "b2", "modified"},
					},
				},
				{
					Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
							(SELECT message FROM dolt_log WHERE commit_hash = from_commit) AS from_c,
							to_pk, to_v, diff_type
						FROM dolt_diff_t
						WHERE to_commit IN (hashof('main~2'), hashof('main^2'))
						ORDER BY to_c, to_pk;`,
					Expected: []sql.Row{
						{"c3", nil, 1, "a3", "added"},
						{"c3", nil, 2, "b", "added"},
						{"f2", "f1", 2, "b2", "modified"},
					},
				},
				{
					Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
							from_commit, from_commit_date, to_pk, to_v, diff_type
						FROM dolt_diff_t
						WHERE from_commit IS NULL
						ORDER BY to_c, to_pk;`,
					Expected: []sql.Row{
						{"c3", nil, nil, 1, "a3", "added"},
						{"c3", nil, nil, 2, "b", "added"},
						{"f1", nil, nil, 1, "a", "added"},
						{"f1", nil, nil, 2, "b1", "added"},
					},
				},
				{
					Query:    "USE shallow1;",
					Expected: []sql.Row{},
				},
				{
					Query: `SELECT (SELECT message FROM dolt_log WHERE commit_hash = to_commit) AS to_c,
							from_commit, from_commit_date, to_pk, to_v, diff_type
						FROM dolt_diff_t
						ORDER BY to_pk;`,
					Expected: []sql.Row{
						{"merge", nil, nil, 1, "a4", "added"},
						{"merge", nil, nil, 2, "b2", "added"},
					},
				},
			},
		},
	}
}

var Dolt1DiffSystemTableScripts = []queries.ScriptTest{
	{
		Name: "widening a VARCHAR primary key column keeps diff history",
		SetUpScript: []string{
			"CREATE TABLE t (pk1 VARCHAR(100), pk2 VARCHAR(100), PRIMARY KEY (pk1, pk2));",
			"CALL DOLT_ADD('.')",
			"INSERT INTO t VALUES ('1', '1');",
			"CALL DOLT_COMMIT('-am', 'setup');",

			"ALTER TABLE t MODIFY COLUMN pk2 VARCHAR(101)",
			"CALL DOLT_COMMIT('-am', 'modify column type');",

			"INSERT INTO t VALUES ('2', '2');",
			"CALL DOLT_COMMIT('-am', 'insert new row');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT to_pk1, to_pk2, from_pk1, from_pk2, diff_type from dolt_diff_t;",
				Expected: []sql.Row{{"2", "2", nil, nil, "added"}, {"1", "1", nil, nil, "added"}},
			},
		},
	},
}

// assertDoltDiffColumnCount returns assertions that verify a dolt_diff view
// has the expected number of distinct data columns (excluding commit metadata).
func assertDoltDiffColumnCount(view, selectStmt string, expected int64) []queries.ScriptTestAssertion {
	excluded := []string{
		"'to_commit'",
		"'from_commit'",
		"'to_commit_date'",
		"'from_commit_date'",
		"'diff_type'",
	}

	query := fmt.Sprintf(`
		SELECT COUNT(DISTINCT REPLACE(REPLACE(column_name, 'to_', ''), 'from_', ''))
		FROM information_schema.columns
		WHERE table_schema = DATABASE()
		  AND table_name = '%s'
		  AND column_name NOT IN (%s)`,
		view, strings.Join(excluded, ", "),
	)

	return []queries.ScriptTestAssertion{
		{Query: fmt.Sprintf("DROP VIEW IF EXISTS %s;", view)},
		{Query: fmt.Sprintf("CREATE VIEW %s AS %s;", view, selectStmt)},
		{Query: query, Expected: []sql.Row{{expected}}},
		{Query: fmt.Sprintf("DROP VIEW %s;", view)},
	}
}

var DiffTableFunctionScriptTests = []queries.ScriptTest{
	{
		Name: "IN clause with NOT IN correctly returns table names from DOLT_DIFF",
		SetUpScript: []string{
			"CREATE TABLE test_table (id INT PRIMARY KEY, name VARCHAR(50));",
			"INSERT INTO test_table VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie');",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'Initial commit');",
			"CALL DOLT_BRANCH('branch1');",

			"CALL DOLT_CHECKOUT('branch1');",
			"INSERT INTO test_table VALUES (4, 'David'), (5, 'Eve');",
			"CALL DOLT_COMMIT('-am', 'Add David and Eve');",

			"CALL DOLT_CHECKOUT('main');",
			"INSERT INTO test_table VALUES (6, 'Frank');",
			"UPDATE test_table SET name = 'Alice Updated' WHERE id = 1;",
			"CALL DOLT_COMMIT('-am', 'Update Alice and add Frank');",

			"CREATE TABLE filter_table (name VARCHAR(50));",
			"INSERT INTO filter_table VALUES ('Alice Updated'), ('Bob'), ('Charlie'), ('David');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT table_name FROM dolt_diff WHERE commit_hash = HASHOF('main') 
						  AND data_change = 1 
						  AND table_name NOT IN (SELECT 'dropped_table')
						  AND table_name IN (SELECT 'filter_table' UNION SELECT 'test_table')`,
				Expected: []sql.Row{{"test_table"}},
			},
			{
				Query: `SELECT table_name FROM dolt_diff WHERE commit_hash = HASHOF('main') 
						  AND data_change = 1 
						  AND table_name NOT IN (SELECT 'dropped_table')
						  AND table_name IN (SELECT 'other_name' UNION SELECT 'another_name')`,
				Expected: []sql.Row{},
			},
			{
				Query: `SELECT table_name FROM dolt_diff WHERE commit_hash = HASHOF('main') 
						  AND data_change = 1 
						  AND table_name IN (SELECT 'other_name' UNION SELECT 'another_name')`,
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "dolt_diff: SELECT * skinny schema visibility",
		SetUpScript: []string{
			`CREATE TABLE t (
				pk BIGINT NOT NULL COMMENT 'tag:0',
				c1 BIGINT COMMENT 'tag:1',
				c2 BIGINT COMMENT 'tag:2',
				c3 BIGINT COMMENT 'tag:3',
				c4 BIGINT COMMENT 'tag:4',
				c5 BIGINT COMMENT 'tag:5',
				PRIMARY KEY (pk)
			);`,
			"call dolt_add('.')",
			"set @C0 = '';",
			"call dolt_commit_hash_out(@C0, '-m', 'Created table t');",
			"INSERT INTO t VALUES (0,1,2,3,4,5), (1,1,2,3,4,5);",
			"call dolt_add('.')",
			"set @C1 = '';",
			"call dolt_commit_hash_out(@C1, '-m', 'Added initial data');",

			"UPDATE t SET c1=100, c3=300 WHERE pk=0;",
			"UPDATE t SET c2=200 WHERE pk=1;",
			"call dolt_add('.')",
			"set @C2 = '';",
			"call dolt_commit_hash_out(@C2, '-m', 'Updated some columns');",

			"ALTER TABLE t ADD COLUMN c6 BIGINT;",
			"UPDATE t SET c6=600 WHERE pk=0;",
			"call dolt_add('.')",
			"set @C3 = '';",
			"call dolt_commit_hash_out(@C3, '-m', 'Added new column and updated it');",

			"DELETE FROM t WHERE pk=1;",
			"call dolt_add('.')",
			"set @C4 = '';",
			"call dolt_commit_hash_out(@C4, '-m', 'Deleted a row');",
		},
		Assertions: func() []queries.ScriptTestAssertion {
			asserts := []queries.ScriptTestAssertion{
				{
					Query: "SELECT d.to_pk, d.to_c1, d.to_c2, d.to_c3, d.to_c4, d.to_c5, d.from_pk, d.from_c1, d.from_c2, d.from_c3, d.from_c4, d.from_c5, d.diff_type " +
						"FROM (SELECT * FROM dolt_diff('--skinny', @C0, @C1, 't')) d " +
						"ORDER BY COALESCE(d.to_pk, d.from_pk)",
					Expected: []sql.Row{
						{int64(0), int64(1), int64(2), int64(3), int64(4), int64(5), interface{}(nil), interface{}(nil), interface{}(nil), interface{}(nil), interface{}(nil), interface{}(nil), "added"},
						{int64(1), int64(1), int64(2), int64(3), int64(4), int64(5), interface{}(nil), interface{}(nil), interface{}(nil), interface{}(nil), interface{}(nil), interface{}(nil), "added"},
					},
				},
				{
					Query: "SELECT d.to_pk, d.to_c1, d.to_c2, d.to_c3, d.from_pk, d.from_c1, d.from_c2, d.from_c3, d.diff_type " +
						"FROM (SELECT * FROM dolt_diff(@C1, @C2, 't')) d " +
						"ORDER BY COALESCE(d.to_pk, d.from_pk)",
					Expected: []sql.Row{
						{int64(0), int64(100), int64(2), int64(300), int64(0), int64(1), int64(2), int64(3), "modified"},
						{int64(1), int64(1), int64(200), int64(3), int64(1), int64(1), int64(2), int64(3), "modified"},
					},
				},
				{
					Query: "SELECT d.to_pk, d.to_c1, d.to_c2, d.to_c3, d.diff_type " +
						"FROM (SELECT * FROM dolt_diff('--skinny', @C1, @C2, 't')) d " +
						"ORDER BY d.to_pk",
					Expected: []sql.Row{
						{int64(0), int64(100), int64(2), int64(300), "modified"},
						{int64(1), int64(1), int64(200), int64(3), "modified"},
					},
				},
				{
					Query: "SELECT d.to_pk, d.to_c6, d.diff_type " +
						"FROM (SELECT * FROM dolt_diff('--skinny', @C2, @C3, 't')) d",
					Expected: []sql.Row{
						{int64(0), int64(600), "modified"},
					},
				},
				{
					Query: "SELECT d.to_pk, d.to_c1, d.to_c2, d.to_c6, d.diff_type " +
						"FROM (SELECT * FROM dolt_diff('--skinny', '--include-cols=c1,c2', @C2, @C3, 't')) d",
					Expected: []sql.Row{
						{int64(0), int64(100), int64(2), int64(600), "modified"},
					},
				},
				{
					Query: "SELECT d.from_pk, d.from_c1, d.from_c2, d.from_c3, d.from_c4, d.from_c5, d.from_c6, d.diff_type " +
						"FROM (SELECT * FROM dolt_diff('--skinny', @C3, @C4, 't')) d",
					Expected: []sql.Row{
						{int64(1), int64(1), int64(200), int64(3), int64(4), int64(5), nil, "removed"},
					},
				},
			}
			asserts = append(asserts, assertDoltDiffColumnCount("v_all_01", "SELECT * FROM dolt_diff(@C0, @C1, 't')", 6)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_skinny_01", "SELECT * FROM dolt_diff('--skinny', @C0, @C1, 't')", 6)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_all_12", "SELECT * FROM dolt_diff(@C1, @C2, 't')", 6)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_skinny_12", "SELECT * FROM dolt_diff('--skinny', @C1, @C2, 't')", 4)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_all_23", "SELECT * FROM dolt_diff(@C2, @C3, 't')", 7)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_skinny_23", "SELECT * FROM dolt_diff('--skinny', @C2, @C3, 't')", 2)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_skinny_23", "SELECT * FROM dolt_diff(@C2, @C3, 't', '--skinny')", 2)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_skinny_23", "SELECT * FROM dolt_diff('--skinny', '--include-cols=c1,c2', @C2, @C3, 't')", 4)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_skinny_23", "SELECT * FROM dolt_diff('--skinny', '--include-cols=c1,c2,c6', @C2, @C3, 't')", 4)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_all_34", "SELECT * FROM dolt_diff(@C3, @C4, 't')", 7)...)
			asserts = append(asserts, assertDoltDiffColumnCount("v_skinny_34", "SELECT * FROM dolt_diff('--skinny', @C3, @C4, 't')", 7)...)

			return asserts
		}(),
	},
	{
		Name: "invalid arguments",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "SELECT * from dolt_diff();",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff('t');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff(@Commit1, 't');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff(@Commit1, @Commit2, 'extra', 't');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff(null, null, null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff(@Commit1, @Commit2, 123);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff(123, @Commit2, 't');",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff(@Commit1, 123, 't');",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff(@Commit1, @Commit2, 'doesnotexist');",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:          "SELECT * from dolt_diff('fakefakefakefakefakefakefakefake', @Commit2, 't');",
				ExpectedErrStr: "target commit not found",
			},
			{
				Query:          "SELECT * from dolt_diff(@Commit1, 'fake-branch', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:       "SELECT * from dolt_diff(@Commit1, concat('fake', '-', 'branch'), 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_diff(hashof('main'), @Commit2, 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_diff(hashof('main'), @Commit2, LOWER('T'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},

			{
				Query:       "SELECT * from dolt_diff('main..main~');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff('main..main~', 'extra', 't');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff('main..main^', 123);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff('main..main~', 'doesnotexist');",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:          "SELECT * from dolt_diff('fakefakefakefakefakefakefakefake..main', 't');",
				ExpectedErrStr: "target commit not found",
			},
			{
				Query:          "SELECT * from dolt_diff('main..fakefakefakefakefakefakefakefake', 't');",
				ExpectedErrStr: "target commit not found",
			},
			{
				Query:          "SELECT * from dolt_diff('fakefakefakefakefakefakefakefake...main', 't');",
				ExpectedErrStr: "target commit not found",
			},
			{
				Query:          "SELECT * from dolt_diff('main...fakefakefakefakefakefakefakefake', 't');",
				ExpectedErrStr: "target commit not found",
			},
			{
				Query:       "SELECT * from dolt_diff('main..main~', LOWER('T'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11187
		Name: "dolt_diff: column reference commit arguments are rejected with a clear error",
		SetUpScript: []string{
			"CREATE TABLE airspaces (id INT PRIMARY KEY, name VARCHAR(20));",
			"INSERT INTO airspaces VALUES (1, 'a');",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'init');",
			"CALL DOLT_BRANCH('branch-x');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "SELECT branch.name, (SELECT COUNT(*) FROM DOLT_DIFF(branch.name, 'branch-x', 'airspaces')) FROM dolt_branches branch;",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT branch.name, (SELECT COUNT(*) FROM DOLT_DIFF(CONCAT(branch.name, '...branch-x'), 'airspaces')) FROM dolt_branches branch;",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT branch.name, (SELECT COUNT(*) FROM DOLT_DIFF('main', 'branch-x', branch.name)) FROM dolt_branches branch;",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query: "SELECT COUNT(*) FROM DOLT_DIFF('main', 'branch-x', 'airspaces');",
				Expected: []sql.Row{
					{0},
				},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11187
		Name: "dolt_diff: per branch diffs run as one literal statement per branch",
		SetUpScript: []string{
			"CREATE TABLE airspaces (id INT PRIMARY KEY, name VARCHAR(20));",
			"INSERT INTO airspaces VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd');",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'init');",

			"CALL DOLT_BRANCH('branch-x');",
			"CALL DOLT_BRANCH('branch-y');",

			"CALL DOLT_CHECKOUT('branch-x');",
			"UPDATE airspaces SET name = 'x1' WHERE id = 1;",
			"UPDATE airspaces SET name = 'x2' WHERE id = 2;",
			"CALL DOLT_COMMIT('-am', 'x edits');",

			"CALL DOLT_CHECKOUT('branch-y');",
			"UPDATE airspaces SET name = 'y2' WHERE id = 2;",
			"UPDATE airspaces SET name = 'y3' WHERE id = 3;",
			"CALL DOLT_COMMIT('-am', 'y edits');",

			"CALL DOLT_CHECKOUT('main');",
			"CALL DOLT_CHECKOUT('-b', 'widened');",
			"ALTER TABLE airspaces ADD COLUMN altitude INT;",
			"UPDATE airspaces SET name = 'w2', altitude = 100 WHERE id = 2;",
			"CALL DOLT_COMMIT('-am', 'widen and edit');",

			"CALL DOLT_CHECKOUT('main');",

			`CREATE PROCEDURE airspace_warnings(IN base VARCHAR(64))
BEGIN
  DECLARE done INT DEFAULT FALSE;
  DECLARE b VARCHAR(64);
  DECLARE cur CURSOR FOR SELECT name FROM dolt_branches WHERE name != base;
  DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = TRUE;
  DROP TEMPORARY TABLE IF EXISTS warning_counts;
  CREATE TEMPORARY TABLE warning_counts (branch VARCHAR(64), warning_count INT);
  OPEN cur;
  read_loop: LOOP
    FETCH cur INTO b;
    IF done THEN LEAVE read_loop; END IF;
    SET @q = CONCAT(
      'INSERT INTO warning_counts SELECT ?, COUNT(*) FROM (',
      'SELECT COALESCE(to_id, from_id) AS id FROM DOLT_DIFF(', QUOTE(CONCAT(b, '...', base)), ', ''airspaces'') ',
      'INTERSECT ',
      'SELECT COALESCE(to_id, from_id) FROM DOLT_DIFF(', QUOTE(CONCAT(base, '...', b)), ', ''airspaces'')',
      ') co');
    SET @b = b;
    PREPARE s FROM @q;
    EXECUTE s USING @b;
    DEALLOCATE PREPARE s;
  END LOOP;
  CLOSE cur;
  SELECT * FROM warning_counts ORDER BY branch;
END`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "CALL airspace_warnings('branch-x');",
				// branch-y and widened each modified a row that branch-x also modified. The
				// widened branch has a different column set, which each per branch statement
				// handles because its literal arguments plan with that exact pair's schemas.
				Expected: []sql.Row{
					{"branch-y", 1},
					{"main", 0},
					{"widened", 1},
				},
			},
			{
				Query: "SELECT * FROM warning_counts ORDER BY branch;",
				Expected: []sql.Row{
					{"branch-y", 1},
					{"main", 0},
					{"widened", 1},
				},
			},
		},
	},
	{
		Name: "basic case",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",

			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into table t');",

			"create table t2 (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"insert into t2 values(100, 'hundred', 'hundert');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting into table t2');",

			"insert into t values(2, 'two', 'three'), (3, 'three', 'four');",
			"update t set c1='uno', c2='dos' where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting into table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{{1, "one", "two", nil, nil, nil, "added"}},
			},
			{
				Query:    "SELECT COUNT(*) from dolt_diff(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{
					{1, "uno", "dos", 1, "one", "two", "modified"},
					{2, "two", "three", nil, nil, nil, "added"},
					{3, "three", "four", nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit4, @Commit3, 't');",
				Expected: []sql.Row{
					{1, "one", "two", 1, "uno", "dos", "modified"},
					{nil, nil, nil, 2, "two", "three", "removed"},
					{nil, nil, nil, 3, "three", "four", "removed"},
				},
			},
			{
				// Table t2 had no changes between Commit3 and Commit4, so results should be empty
				Query:    "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type  from dolt_diff(@Commit3, @Commit4, 'T2');",
				Expected: []sql.Row{},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type  from dolt_diff(@Commit1, @Commit4, 't');",
				Expected: []sql.Row{
					{1, "uno", "dos", nil, nil, nil, "added"},
					{2, "two", "three", nil, nil, nil, "added"},
					{3, "three", "four", nil, nil, nil, "added"},
				},
			},
			{
				// Use index when to_pk is specified.
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type  from dolt_diff(@Commit1, @Commit4, 't') where to_pk = 2;",
				Expected: []sql.Row{
					{2, "two", "three", nil, nil, nil, "added"},
				},
				ExpectedIndexes: []string{"commits_to"},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type  from dolt_diff(@Commit1, @Commit4, 't') where from_pk IS NULL;",
				Expected: []sql.Row{
					{1, "uno", "dos", nil, nil, nil, "added"},
					{2, "two", "three", nil, nil, nil, "added"},
					{3, "three", "four", nil, nil, nil, "added"},
				},
				ExpectedIndexes: []string{"commits_from"},
			},
			{
				// Reverse the to/from commits to see the diff from the other direction
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type  from dolt_diff(@Commit4, @Commit1, 'T');",
				Expected: []sql.Row{
					{nil, nil, nil, 1, "uno", "dos", "removed"},
					{nil, nil, nil, 2, "two", "three", "removed"},
					{nil, nil, nil, 3, "three", "four", "removed"},
				},
			},
			{
				// Use index when from_pk is specified.
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type  from dolt_diff(@Commit4, @Commit1, 'T') where from_pk = 2;",
				Expected: []sql.Row{
					{nil, nil, nil, 2, "two", "three", "removed"},
				},
				ExpectedIndexes: []string{"commits_from"},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type  from dolt_diff(@Commit4, @Commit1, 'T') where to_pk IS NULL;",
				Expected: []sql.Row{
					{nil, nil, nil, 1, "uno", "dos", "removed"},
					{nil, nil, nil, 2, "two", "three", "removed"},
					{nil, nil, nil, 3, "three", "four", "removed"},
				},
				ExpectedIndexes: []string{"commits_to"},
			},
			{
				Query: `
SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type
from dolt_diff(@Commit1, @Commit2, 't')
inner join t on to_pk = t.pk;`,
				Expected: []sql.Row{{1, "one", "two", nil, nil, nil, "added"}},
			},
			{
				Query: `
SELECT to_pk, from_c1, to_c1, from_c1, to_c1, diff_type, diff_type
from dolt_diff(@Commit1, @Commit2, 't') inner join dolt_diff(@Commit1, @Commit3, 't');`,
				ExpectedErr: sql.ErrAmbiguousColumnName,
			},
			{
				Query: `
SELECT a.to_pk, a.from_c1, a.to_c1, b.from_c1, b.to_c1, a.diff_type, b.diff_type
from dolt_diff(@Commit1, @Commit2, 't') a inner join dolt_diff(@Commit1, @Commit3, 't') b
on a.to_pk = b.to_pk;`,
				Expected: []sql.Row{
					{1, nil, "one", nil, "one", "added", "added"},
				},
			},
		},
	},
	{
		Name: "WORKING and STAGED",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",

			"create table t (pk int primary key, c1 text, c2 text);",
			"call dolt_add('.')",
			"insert into t values (1, 'one', 'two'), (2, 'three', 'four');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'inserting two rows into table t');",

			"insert into t values (3, 'five', 'six');",
			"delete from t where pk = 2",
			"update t set c2 = '100' where pk = 1",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT from_pk, from_c1, from_c2, to_pk, to_c1, to_c2, diff_type from dolt_diff(@Commit1, 'WORKING', 't') order by coalesce(from_pk, to_pk)",
				Expected: []sql.Row{
					{1, "one", "two", 1, "one", "100", "modified"},
					{2, "three", "four", nil, nil, nil, "removed"},
					{nil, nil, nil, 3, "five", "six", "added"},
				},
			},
			{
				Query: "SELECT from_pk, from_c1, from_c2, to_pk, to_c1, to_c2, diff_type from dolt_diff('STAGED', 'WORKING', 't') order by coalesce(from_pk, to_pk);",
				Expected: []sql.Row{
					{1, "one", "two", 1, "one", "100", "modified"},
					{2, "three", "four", nil, nil, nil, "removed"},
					{nil, nil, nil, 3, "five", "six", "added"},
				},
			},
			{
				Query: "SELECT from_pk, from_c1, from_c2, to_pk, to_c1, to_c2, diff_type from dolt_diff('STAGED..WORKING', 't') order by coalesce(from_pk, to_pk);",
				Expected: []sql.Row{
					{1, "one", "two", 1, "one", "100", "modified"},
					{2, "three", "four", nil, nil, nil, "removed"},
					{nil, nil, nil, 3, "five", "six", "added"},
				},
			},
			{
				Query: "SELECT from_pk, from_c1, from_c2, to_pk, to_c1, to_c2, diff_type from dolt_diff('WORKING', 'STAGED', 't') order by coalesce(from_pk, to_pk);",
				Expected: []sql.Row{
					{1, "one", "100", 1, "one", "two", "modified"},
					{nil, nil, nil, 2, "three", "four", "added"},
					{3, "five", "six", nil, nil, nil, "removed"},
				},
			},
			{
				Query:    "SELECT from_pk, from_c1, from_c2, to_pk, to_c1, to_c2, diff_type from dolt_diff('WORKING', 'WORKING', 't') order by coalesce(from_pk, to_pk);",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT from_pk, from_c1, from_c2, to_pk, to_c1, to_c2, diff_type from dolt_diff('WORKING..WORKING', 't') order by coalesce(from_pk, to_pk);",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT from_pk, from_c1, from_c2, to_pk, to_c1, to_c2, diff_type from dolt_diff('STAGED', 'STAGED', 't') order by coalesce(from_pk, to_pk);",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_add('.')",
				SkipResultsCheck: true,
			},
			{
				Query:    "SELECT from_pk, from_c1, from_c2, to_pk, to_c1, to_c2, diff_type from dolt_diff('WORKING', 'STAGED', 't') order by coalesce(from_pk, to_pk);",
				Expected: []sql.Row{},
			},
			{
				Query: "SELECT from_pk, from_c1, from_c2, to_pk, to_c1, to_c2, diff_type from dolt_diff('HEAD', 'STAGED', 't') order by coalesce(from_pk, to_pk);",
				Expected: []sql.Row{
					{1, "one", "two", 1, "one", "100", "modified"},
					{2, "three", "four", nil, nil, nil, "removed"},
					{nil, nil, nil, 3, "five", "six", "added"},
				},
			},
		},
	},
	{
		Name: "diff with branch refs",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting row 1 into t in main');",

			"CALL DOLT_checkout('-b', 'branch1');",
			"alter table t drop column c2;",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'dropping column c2 in branch1');",

			"delete from t where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'deleting row 1 in branch1');",

			"insert into t values (2, 'two');",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'inserting row 2 in branch1');",

			"CALL DOLT_checkout('main');",
			"insert into t values (2, 'two', 'three');",
			"set @Commit6 = '';",
			"call dolt_commit_hash_out(@Commit6, '-am', 'inserting row 2 in main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, from_c2, diff_type from dolt_diff('main', 'branch1', 't');",
				Expected: []sql.Row{
					{nil, nil, 1, "one", "two", "removed"},
					{2, "two", 2, "two", "three", "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, from_c2, diff_type from dolt_diff('main..branch1', 't');",
				Expected: []sql.Row{
					{nil, nil, 1, "one", "two", "removed"},
					{2, "two", 2, "two", "three", "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, diff_type from dolt_diff('branch1', 'main', 't');",
				Expected: []sql.Row{
					{1, "one", "two", nil, nil, "added"},
					{2, "two", "three", 2, "two", "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, diff_type from dolt_diff('branch1..main', 't');",
				Expected: []sql.Row{
					{1, "one", "two", nil, nil, "added"},
					{2, "two", "three", 2, "two", "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, from_c2, diff_type from dolt_diff('main~', 'branch1', 't');",
				Expected: []sql.Row{
					{nil, nil, 1, "one", "two", "removed"},
					{2, "two", nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, from_c2, diff_type from dolt_diff('main~..branch1', 't');",
				Expected: []sql.Row{
					{nil, nil, 1, "one", "two", "removed"},
					{2, "two", nil, nil, nil, "added"},
				},
			},

			// Three dot
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, from_c2, diff_type from dolt_diff('main...branch1', 't');",
				Expected: []sql.Row{
					{nil, nil, 1, "one", "two", "removed"},
					{2, "two", nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, diff_type from dolt_diff('branch1...main', 't');",
				Expected: []sql.Row{
					{2, "two", "three", nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, from_c2, diff_type from dolt_diff('main~...branch1', 't');",
				Expected: []sql.Row{
					{nil, nil, 1, "one", "two", "removed"},
					{2, "two", nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, from_c2, diff_type from dolt_diff('main...branch1~', 't');",
				Expected: []sql.Row{
					{nil, nil, 1, "one", "two", "removed"},
				},
			},
		},
	},
	{
		Name: "schema modification: drop and recreate column with same type",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",

			"alter table t drop column c2;",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'dropping column c2');",

			"alter table t add column c2 varchar(20);",
			"insert into t values (3, 'three', 'four');",
			"update t set c2='foo' where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'adding column c2, inserting, and updating data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{
					{1, "one", "two", nil, nil, nil, "added"},
					{2, "two", "three", nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{
					{1, "one", 1, "one", "two", "modified"},
					{2, "two", 2, "two", "three", "modified"},
				},
			},
			{
				Query:       "SELECT to_c2 from dolt_diff(@Commit2, @Commit3, 't');",
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, diff_type from dolt_diff(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{
					{1, "one", "foo", 1, "one", "modified"},
					// This row doesn't show up as changed because adding a column doesn't touch the row data.
					//{2, "two", nil, 2, "two", "modified"},
					{3, "three", "four", nil, nil, "added"},
				},
			},
			{
				Query:       "SELECT from_c2 from dolt_diff(@Commit3, @Commit4, 't');",
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit1, @Commit4, 't');",
				Expected: []sql.Row{
					{1, "one", "foo", nil, nil, nil, "added"},
					{2, "two", nil, nil, nil, nil, "added"},
					{3, "three", "four", nil, nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "schema modification: rename columns",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 int);",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', -1), (2, 'two', -2);",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",

			"alter table t rename column c2 to c3;",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'renaming column c2 to c3');",

			"insert into t values (3, 'three', -3);",
			"update t set c3=1 where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting and updating data');",

			"alter table t rename column c3 to c2;",
			"insert into t values (4, 'four', -4);",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'renaming column c3 to c2, and inserting data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{
					{1, "one", -1, nil, nil, nil, "added"},
					{2, "two", -2, nil, nil, nil, "added"},
				},
			},
			{
				Query:       "SELECT to_c2 from dolt_diff(@Commit2, @Commit3, 't');",
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query:    "SELECT to_pk, to_c1, to_c3, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c3, from_pk, from_c1, from_c3, diff_type from dolt_diff(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{
					{3, "three", -3, nil, nil, nil, "added"},
					{1, "one", 1, 1, "one", -1, "modified"},
				},
			},
			{
				Query:       "SELECT from_c2 from dolt_diff(@Commit4, @Commit5, 't');",
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query:       "SELECT to_c3 from dolt_diff(@Commit4, @Commit5, 't');",
				ExpectedErr: sql.ErrColumnNotFound,
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c3, diff_type from dolt_diff(@Commit4, @Commit5, 't');",
				Expected: []sql.Row{
					{4, "four", -4, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit1, @Commit5, 't');",
				Expected: []sql.Row{
					{1, "one", 1, nil, nil, nil, "added"},
					{2, "two", -2, nil, nil, nil, "added"},
					{3, "three", -3, nil, nil, nil, "added"},
					{4, "four", -4, nil, nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "schema modification: drop and rename columns with different types",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'asdf'), (2, 'two', '2');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",

			"alter table t drop column c2;",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'dropping column c2');",

			"insert into t values (3, 'three');",
			"update t set c1='fdsa' where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting and updating data');",

			"alter table t add column c2 int;",
			"insert into t values (4, 'four', -4);",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'adding column c2, and inserting data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{
					{1, "one", "asdf", nil, nil, nil, "added"},
					{2, "two", "2", nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{
					{1, "one", 1, "one", "asdf", "modified"},
					{2, "two", 2, "two", "2", "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, diff_type from dolt_diff(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{
					{3, "three", nil, nil, "added"},
					{1, "fdsa", 1, "one", "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, diff_type from dolt_diff(@Commit4, @Commit5, 't');",
				Expected: []sql.Row{
					{4, "four", -4, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type from dolt_diff(@Commit1, @Commit5, 't');",
				Expected: []sql.Row{
					{1, "fdsa", nil, nil, nil, nil, "added"},
					{2, "two", nil, nil, nil, nil, "added"},
					{3, "three", nil, nil, nil, nil, "added"},
					{4, "four", -4, nil, nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "new table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"insert into t1 values (1,2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select to_a, to_b, from_commit, to_commit, diff_type from dolt_diff('HEAD', 'WORKING', 't1')",
				Expected: []sql.Row{{1, 2, "HEAD", "WORKING", "added"}},
			},
			{
				Query:    "select to_a, from_b, from_commit, to_commit, diff_type from dolt_diff('HEAD', 'WORKING', 't1')",
				Expected: []sql.Row{{1, nil, "HEAD", "WORKING", "added"}},
			},
			{
				Query:    "select from_a, from_b, to_a, from_commit, to_commit, diff_type from dolt_diff('WORKING', 'HEAD', 't1')",
				Expected: []sql.Row{{1, 2, nil, "WORKING", "HEAD", "removed"}},
			},
		},
	},
	{
		Name: "dropped table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"call dolt_add('.')",
			"insert into t1 values (1,2)",
			"call dolt_commit('-am', 'new table')",
			"drop table t1",
			"call dolt_commit('-am', 'dropped table')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select from_a, from_b, from_commit, to_commit, diff_type from dolt_diff('HEAD~', 'HEAD', 't1')",
				Expected: []sql.Row{{1, 2, "HEAD~", "HEAD", "removed"}},
			},
			{
				Query:    "select from_a, from_b, from_commit, to_commit, diff_type from dolt_diff('HEAD~..HEAD', 't1')",
				Expected: []sql.Row{{1, 2, "HEAD~", "HEAD", "removed"}},
			},
		},
	},
	{
		Name: "renamed table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"call dolt_add('.')",
			"insert into t1 values (1,2)",
			"call dolt_commit('-am', 'new table')",
			"alter table t1 rename to t2",
			"call dolt_add('.')",
			"insert into t2 values (3,4)",
			"call dolt_commit('-am', 'renamed table')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select to_a, to_b, from_commit, to_commit, diff_type from dolt_diff('HEAD~', 'HEAD', 't2')",
				Expected: []sql.Row{{3, 4, "HEAD~", "HEAD", "added"}},
			},
			{
				Query:    "select to_a, to_b, from_commit, to_commit, diff_type from dolt_diff('HEAD~..HEAD', 't2')",
				Expected: []sql.Row{{3, 4, "HEAD~", "HEAD", "added"}},
			},
			{
				// Maybe confusing? We match the old table name as well
				Query:    "select to_a, to_b, from_commit, to_commit, diff_type from dolt_diff('HEAD~', 'HEAD', 't1')",
				Expected: []sql.Row{{3, 4, "HEAD~", "HEAD", "added"}},
			},
		},
	},
	{
		Name: "Renaming a primary key column shows PK values in both the to and from columns",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk int PRIMARY KEY, col1 int);",
			"INSERT INTO t1 VALUES (1, 1);",
			"CREATE TABLE t2 (pk1a int, pk1b int, col1 int, PRIMARY KEY (pk1a, pk1b));",
			"INSERT INTO t2 VALUES (1, 1, 1);",
			"CALL DOLT_ADD('.')",
			"CALL DOLT_COMMIT('-am', 'initial');",

			"ALTER TABLE t1 RENAME COLUMN pk to pk2;",
			"UPDATE t1 set col1 = 100;",
			"ALTER TABLE t2 RENAME COLUMN pk1a to pk2a;",
			"ALTER TABLE t2 RENAME COLUMN pk1b to pk2b;",
			"UPDATE t2 set col1 = 100;",
			"CALL DOLT_COMMIT('-am', 'edit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select to_pk2, to_col1, from_pk, from_col1, diff_type from dolt_diff('HEAD~', 'HEAD', 't1')",
				Expected: []sql.Row{{1, 100, 1, 1, "modified"}},
			},
			{
				Query:    "select to_pk2, to_col1, from_pk, from_col1, diff_type from dolt_diff('HEAD~..HEAD', 't1')",
				Expected: []sql.Row{{1, 100, 1, 1, "modified"}},
			},
			{
				Query:    "select to_pk2a, to_pk2b, to_col1, from_pk1a, from_pk1b, from_col1, diff_type from dolt_diff('HEAD~', 'HEAD', 't2');",
				Expected: []sql.Row{{1, 1, 100, 1, 1, 1, "modified"}},
			},
			{
				Query:    "select to_pk2a, to_pk2b, to_col1, from_pk1a, from_pk1b, from_col1, diff_type from dolt_diff('HEAD~..HEAD', 't2');",
				Expected: []sql.Row{{1, 1, 100, 1, 1, 1, "modified"}},
			},
		},
	},
	{
		Name: "diff on dolt_schemas on events",
		SetUpScript: []string{
			"CREATE TABLE messages (id INT PRIMARY KEY AUTO_INCREMENT, message VARCHAR(255) NOT NULL, created_at DATETIME NOT NULL);",
			"CREATE EVENT IF NOT EXISTS msg_event ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 YEAR DISABLE DO INSERT INTO messages(message,created_at) VALUES('Test Dolt Event 1',NOW());",
			"CREATE EVENT my_commit ON SCHEDULE EVERY 1 DAY DISABLE DO CALL DOLT_COMMIT('--allow-empty','-am','my daily commit');",
			"CALL DOLT_ADD('.')",
			"SET @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'Creating table and events')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT type, name FROM dolt_schemas;",
				Expected: []sql.Row{
					{"event", "msg_event"},
					{"event", "my_commit"},
				},
			},
			{
				Query:       "CREATE EVENT msg_event ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 YEAR DISABLE DO INSERT INTO messages(message,created_at) VALUES('Test Dolt Event 2',NOW());",
				ExpectedErr: sql.ErrEventAlreadyExists,
			},
			{
				Query:            "DROP EVENT msg_event;",
				SkipResultsCheck: true,
			},
			{
				Query:            "CREATE EVENT msg_event ON SCHEDULE AT CURRENT_TIMESTAMP + INTERVAL 1 YEAR ON COMPLETION PRESERVE DISABLE DO INSERT INTO messages(message,created_at) VALUES('Test Dolt Event 2',NOW());",
				SkipResultsCheck: true,
			},
			{
				Query:    "SELECT from_type, from_name, to_name, diff_type FROM DOLT_DIFF('HEAD', 'WORKING', 'dolt_schemas')",
				Expected: []sql.Row{{"event", "msg_event", "msg_event", "modified"}},
			},
			{
				Query: "SELECT type, name FROM dolt_schemas;",
				Expected: []sql.Row{
					{"event", "msg_event"},
					{"event", "my_commit"},
				},
			},
		},
	},
	{
		Name: "diff table function works with views",
		SetUpScript: []string{
			"create table t (i int primary key);",
			"call dolt_commit('-Am', 'created table')",
			"insert into t values (1), (2), (3);",
			"call dolt_commit('-Am', 'inserted into table')",
			"create view v as select to_i, to_commit, from_i, from_commit, diff_type from dolt_diff('HEAD', 'HEAD~1', 't');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from v;",
				Expected: []sql.Row{
					{nil, "HEAD~1", 1, "HEAD", "removed"},
					{nil, "HEAD~1", 2, "HEAD", "removed"},
					{nil, "HEAD~1", 3, "HEAD", "removed"},
				},
			},
			{
				Query: "insert into t values (4), (5), (6);",
				Expected: []sql.Row{
					{gmstypes.NewOkResult(3)},
				},
			},
			{
				Query:            "call dolt_commit('-Am', 'inserted into table again');",
				SkipResultsCheck: true,
			},
			{
				Query: "select * from v;",
				Expected: []sql.Row{
					{nil, "HEAD~1", 4, "HEAD", "removed"},
					{nil, "HEAD~1", 5, "HEAD", "removed"},
					{nil, "HEAD~1", 6, "HEAD", "removed"},
				},
			},
		},
	},
	{
		Name: "diff table function works with virtual generated columns",
		SetUpScript: []string{
			"create table t (i int primary key, j int, k int, jk int generated always as (10 * j + k), l int);",
			"call dolt_commit('-Am', 'created table')",
			"insert into t(i, j, k, l) values (1, 2, 3, 4);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{1, 2, 3, 23, 4},
				},
			},
			{
				Query: "select to_i, to_jk, from_i, from_jk from dolt_diff_t;",
				Expected: []sql.Row{
					{1, nil, nil, nil},
				},
			},
			{
				Query: "select to_i, to_jk, from_i, from_jk from dolt_diff('HEAD', 'WORKING', 't');",
				Expected: []sql.Row{
					{1, nil, nil, nil},
				},
			},
		},
	},
	{
		Name: "diff table function works with stored generated columns",
		SetUpScript: []string{
			"create table t (i int primary key, j int, k int, jk int generated always as (10 * j + k) stored, l int);",
			"call dolt_commit('-Am', 'created table')",
			"insert into t(i, j, k, l) values (1, 2, 3, 4);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from t;",
				Expected: []sql.Row{
					{1, 2, 3, 23, 4},
				},
			},
			{
				Query: "select to_i, to_jk, from_i, from_jk from dolt_diff_t;",
				Expected: []sql.Row{
					{1, 23, nil, nil},
				},
			},
			{
				Query: "select to_i, to_jk, from_i, from_jk from dolt_diff('HEAD', 'WORKING', 't');",
				Expected: []sql.Row{
					{1, 23, nil, nil},
				},
			},
		},
	},
	{
		Name: "dolt_diff commit-to-commit shows tables added to dolt_ignore after the commit",
		SetUpScript: []string{
			"CREATE TABLE the_table (pk int primary key, c1 int);",
			"INSERT INTO the_table VALUES (1, 10), (2, 20);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'add the_table');",
			"INSERT INTO dolt_ignore VALUES ('the_table', true);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'ignore the_table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c1, diff_type FROM dolt_diff('HEAD~2', 'HEAD~1', 'the_table') ORDER BY to_pk;",
				// the_table was committed before the ignore pattern existed, so it must appear.
				Expected: []sql.Row{{1, 10, "added"}, {2, 20, "added"}},
			},
		},
	},
	{
		Name: "dolt_diff with subquery arguments",
		SetUpScript: []string{
			"CREATE TABLE t (pk int primary key, c1 varchar(100));",
			"INSERT INTO t VALUES (1, 'a');",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"UPDATE t SET c1 = 'b' WHERE pk = 1;",
			"CALL DOLT_COMMIT('-am', 'change');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT to_pk, to_c1, from_c1 FROM dolt_diff((SELECT commit_hash FROM dolt_log ORDER BY date DESC LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log ORDER BY date DESC LIMIT 1), 't');",
				Expected: []sql.Row{{1, "b", "a"}},
			},
			{
				Query:    "SELECT to_pk, to_c1, from_c1 FROM dolt_diff((SELECT commit_hash FROM dolt_log WHERE NOW() IS NOT NULL ORDER BY date DESC LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log WHERE NOW() IS NOT NULL ORDER BY date DESC LIMIT 1), 't');",
				Expected: []sql.Row{{1, "b", "a"}},
			},
			{
				Query:       "SELECT to_pk FROM dolt_diff((SELECT commit_hash FROM dolt_log), 'HEAD', 't');",
				ExpectedErr: sql.ErrExpectedSingleRow,
			},
			{
				Query:          "SELECT to_pk FROM dolt_diff((SELECT commit_hash FROM dolt_log WHERE 1 = 0), 'HEAD', 't');",
				ExpectedErrStr: "received '<nil>' when expecting commit hash string",
			},
			{
				Query:       "SELECT * FROM t WHERE EXISTS (SELECT to_pk FROM dolt_diff((SELECT commit_hash FROM dolt_log WHERE message = t.c1 LIMIT 1), 'HEAD', 't'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT to_pk FROM dolt_diff(CAST((SELECT 1) AS CHAR), 'HEAD', 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT to_pk FROM dolt_diff(CONCAT((SELECT commit_hash FROM dolt_log LIMIT 1), '~1'), 'HEAD', 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "PREPARE diff_subq_stmt FROM 'SELECT to_pk FROM dolt_diff((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET ?), ''HEAD'', ''t'')';",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
		},
	},
	{
		Name:        "prepending an existing column to the primary key pairs rows by the new key",
		SetUpScript: compositePrimaryKeyScript(),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT diff_type, from_a, from_b, from_v, to_a, to_b, to_v
					FROM dolt_diff(@initialRows, @editAfterKeyChange, 't') ORDER BY COALESCE(to_a, from_a);`,
				Expected: []sql.Row{{"modified", 1, 9, 10, 1, 9, 11}, {"modified", 2, 8, 20, 2, 8, 21}, {"removed", 3, 7, 30, nil, nil, nil}, {"added", nil, nil, nil, 4, 6, 40}},
			},
			{
				Query:    "SELECT diff_type, from_a, from_b, from_v, to_a, to_b, to_v FROM dolt_diff(@editBeforeKeyChange, @keyChanged, 't');",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "adding a primary key column pairs rows by the old key",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1, 10), (2, 20);",
			"CALL DOLT_COMMIT('-Am', 'key (pk)');",
			"ALTER TABLE t ADD c INT NOT NULL DEFAULT 0;",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (pk, c);",
			"UPDATE t SET v = 21 WHERE pk = 2;",
			"INSERT INTO t VALUES (1, 11, 1);",
			"CALL DOLT_COMMIT('-am', 'key (pk, c)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "SELECT diff_type, from_pk, from_v, to_pk, to_v, to_c FROM dolt_diff('HEAD~1', 'HEAD', 't') ORDER BY diff_type, to_c;",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "rows with NULL or duplicate key values are reported as removed and added",
				Expected:                        []sql.Row{{"added", nil, nil, 1, 10, 0}, {"added", nil, nil, 1, 11, 1}, {"modified", 2, 20, 2, 21, 0}, {"removed", 1, 10, nil, nil, nil}},
			},
		},
	},
	{
		Name: "dropping a primary key column pairs unique rows and leaves duplicates unpaired",
		SetUpScript: []string{
			"CREATE TABLE t (a VARCHAR(10) NOT NULL, b VARCHAR(10) NOT NULL, d DATE NOT NULL, PRIMARY KEY (a, b, d));",
			"INSERT INTO t VALUES ('a1', 'b1', '2026-01-01'), ('a2', 'b2', '2026-01-01'), ('a3', 'b3', '2026-01-01'), ('a3', 'b3', '2026-01-02');",
			"CALL DOLT_COMMIT('-Am', 'key (a, b, d)');",
			"DELETE FROM t WHERE d = '2026-01-02';",
			"ALTER TABLE t DROP PRIMARY KEY;",
			"ALTER TABLE t DROP COLUMN d;",
			"ALTER TABLE t ADD PRIMARY KEY (a, b);",
			"INSERT INTO t VALUES ('a4', 'b4');",
			"CALL DOLT_COMMIT('-am', 'key (a, b) and add a4');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT diff_type, from_a, from_b, CAST(from_d AS CHAR), to_a, to_b
					FROM dolt_diff('HEAD~1', 'HEAD', 't') ORDER BY diff_type, COALESCE(to_a, from_a), from_d;`,
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "rows with NULL or duplicate key values are reported as removed and added",
				Expected:                        []sql.Row{{"added", nil, nil, nil, "a3", "b3"}, {"added", nil, nil, nil, "a4", "b4"}, {"modified", "a1", "b1", "2026-01-01", "a1", "b1"}, {"modified", "a2", "b2", "2026-01-01", "a2", "b2"}, {"removed", "a3", "b3", "2026-01-01", nil, nil}, {"removed", "a3", "b3", "2026-01-02", nil, nil}},
			},
			{
				Query:                           "SELECT rows_unmodified, rows_added, rows_deleted, rows_modified, old_row_count, new_row_count FROM dolt_diff_stat('HEAD~1', 'HEAD', 't');",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "rows with NULL or duplicate key values are reported as removed and added",
				Expected:                        []sql.Row{{0, 2, 2, 2, 4, 4}},
			},
			{
				Query:                           "SELECT data_change, schema_change FROM dolt_diff_summary('HEAD~1', 'HEAD', 't');",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "rows with NULL or duplicate key values are reported as removed and added",
				Expected:                        []sql.Row{{true, true}},
			},
		},
	},
	{
		Name: "replacing the primary key with a new column reports each row as removed and added",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, x INT);",
			"INSERT INTO t VALUES (1, 10);",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"ALTER TABLE t DROP PRIMARY KEY, DROP COLUMN a, ADD COLUMN c INT NOT NULL, ADD PRIMARY KEY (c);",
			"CALL DOLT_COMMIT('-am', 'key (c)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "SELECT diff_type, from_a, from_x, to_c, to_x FROM dolt_diff('HEAD~1', 'HEAD', 't') ORDER BY diff_type;",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "no common key column exists, so all rows are reported as removed and added",
				Expected:                        []sql.Row{{"added", nil, nil, 0, 10}, {"removed", 1, 10, nil, nil}},
			},
		},
	},
	{
		Name: "changing the primary key to an existing column pairs rows by the new key",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, email VARCHAR(50) NOT NULL);",
			"INSERT INTO t VALUES (1, 'old@example.com'), (3, 'kept@example.com');",
			"CALL DOLT_COMMIT('-Am', 'key (id)');",
			"UPDATE t SET email = 'new@example.com' WHERE id = 1;",
			"UPDATE t SET id = 30 WHERE id = 3;",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (email);",
			"CALL DOLT_COMMIT('-am', 'key (email)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_id, from_email, to_id, to_email FROM dolt_diff('main~1', 'main', 't') ORDER BY diff_type;",
				Expected: []sql.Row{{"added", nil, nil, 1, "new@example.com"}, {"modified", 3, "kept@example.com", 30, "kept@example.com"}, {"removed", 1, "old@example.com", nil, nil}},
			},
		},
	},
	{
		Name:        "filtering on a new key column returns all rows",
		SetUpScript: addedPrimaryKeyColumnScript(),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, from_v, to_a, to_v, to_c FROM dolt_diff('HEAD~1', 'HEAD', 't') ORDER BY to_a;",
				Expected: []sql.Row{{"modified", 1, 10, 1, 11, 0}, {"modified", 2, 20, 2, 20, 0}},
			},
			{
				Query:    "SELECT diff_type, from_a, from_v, to_a, to_v, to_c FROM dolt_diff('HEAD~1', 'HEAD', 't') WHERE to_c = 0 ORDER BY to_a;",
				Expected: []sql.Row{{"modified", 1, 10, 1, 11, 0}, {"modified", 2, 20, 2, 20, 0}},
			},
		},
	},
	{
		Name: "filtering on dolt_diff WORKING with an added primary key column returns matching rows",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1, 10), (2, 20);",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"ALTER TABLE t ADD c INT NOT NULL DEFAULT 0, DROP PRIMARY KEY, ADD PRIMARY KEY(c, a);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT to_c FROM dolt_diff('HEAD', 'WORKING', 't') WHERE to_c = 0;",
				Expected: []sql.Row{{0}, {0}},
			},
		},
	},
	{
		Name: "changing the primary key of a table with a virtual column pairs rows by the new key",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT NOT NULL, c INT, v INT AS (a + b) VIRTUAL);",
			"INSERT INTO t (a, b, c) VALUES (1, 10, 100), (2, 20, 200);",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b, a);",
			"UPDATE t SET c = 101 WHERE a = 1;",
			"CALL DOLT_COMMIT('-am', 'key (b, a)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, from_b, from_c, from_v, to_a, to_b, to_c, to_v FROM dolt_diff('HEAD~1', 'HEAD', 't');",
				Expected: []sql.Row{{"modified", 1, 10, 100, nil, 1, 10, 101, nil}},
			},
			{
				Query:    "SELECT rows_unmodified, rows_modified, cells_modified FROM dolt_diff_stat('HEAD~1', 'HEAD', 't');",
				Expected: []sql.Row{{1, 1, 1}},
			},
		},
	},
	{
		Name: "reordering the primary key columns reports only the edited row",
		SetUpScript: []string{
			"CREATE TABLE t (a INT, b INT, v INT, PRIMARY KEY (a, b));",
			"INSERT INTO t VALUES (1, 2, 10), (3, 4, 30);",
			"CALL DOLT_COMMIT('-Am', 'key (a, b)');",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b, a);",
			"UPDATE t SET v = 11 WHERE a = 1 AND b = 2;",
			"CALL DOLT_COMMIT('-am', 'key (b, a)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, from_b, from_v, to_a, to_b, to_v FROM dolt_diff('HEAD~1', 'HEAD', 't');",
				Expected: []sql.Row{{"modified", 1, 2, 10, 1, 2, 11}},
			},
		},
	},
	{
		Name: "reversing a key change pairs rows by the to commit's key",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT);",
			"INSERT INTO t VALUES (1, 10), (2, 20);",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b, a);",
			"UPDATE t SET b = 11 WHERE a = 1;",
			"CALL DOLT_COMMIT('-am', 'key (b, a), b of row 1 changed');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, from_b, to_a, to_b FROM dolt_diff('HEAD~1', 'HEAD', 't') ORDER BY diff_type;",
				Expected: []sql.Row{{"added", nil, nil, 1, 11}, {"removed", 1, 10, nil, nil}},
			},
			{
				Query:    "SELECT diff_type, from_a, from_b, to_a, to_b FROM dolt_diff('HEAD', 'HEAD~1', 't') ORDER BY diff_type;",
				Expected: []sql.Row{{"modified", 1, 11, 1, 10}},
			},
		},
	},
	{
		Name: "retagging a primary key column pairs rows by its name",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1, 10);",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"CALL dolt_update_column_tag('t', 'pk', '9001');",
			"UPDATE t SET v = 11 WHERE pk = 1;",
			"CALL DOLT_COMMIT('-am', 'retagged key');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_pk, from_v, to_pk, to_v FROM dolt_diff('HEAD~1', 'HEAD', 't');",
				Expected: []sql.Row{{"modified", 1, 10, 1, 11}},
			},
		},
	},
	{
		Name: "changing a primary key column from INT to BIGINT skips diff with a warning",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1, 10);",
			"CALL DOLT_COMMIT('-Am', 'key a INT');",
			"ALTER TABLE t MODIFY COLUMN a BIGINT;",
			"CALL DOLT_COMMIT('-am', 'key a BIGINT');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "SELECT * FROM dolt_diff('HEAD~1', 'HEAD', 't');",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "column a is int on the from side and bigint on the to side",
				Expected:                        []sql.Row{},
			},
		},
	},
	{
		Name: "widening a VARCHAR primary key column pairs rows by key",
		SetUpScript: []string{
			"CREATE TABLE t (a VARCHAR(20) PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES ('row1', 10);",
			"CALL DOLT_COMMIT('-Am', 'key a VARCHAR(20)');",
			"ALTER TABLE t MODIFY COLUMN a VARCHAR(30);",
			"INSERT INTO t VALUES ('row2', 20);",
			"UPDATE t SET v = 11 WHERE a = 'row1';",
			"CALL DOLT_COMMIT('-am', 'key a VARCHAR(30)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, to_a, from_v, to_v FROM dolt_diff('HEAD~1', 'HEAD', 't') ORDER BY COALESCE(to_a, from_a);",
				Expected: []sql.Row{{"modified", "row1", "row1", 10, 11}, {"added", nil, "row2", nil, 20}},
			},
		},
	},
	{
		Name: "widening a VARCHAR column and promoting it to primary key pairs rows by the new key",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, code VARCHAR(20) NOT NULL, v INT);",
			"INSERT INTO t VALUES (1, 'alpha', 10), (2, 'beta', 20);",
			"CALL DOLT_COMMIT('-Am', 'key (id)');",
			"ALTER TABLE t MODIFY COLUMN code VARCHAR(30) NOT NULL, DROP PRIMARY KEY, ADD PRIMARY KEY (code);",
			"UPDATE t SET v = 11 WHERE code = 'alpha';",
			"CALL DOLT_COMMIT('-am', 'widen code and promote to PK');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_id, from_code, from_v, to_id, to_code, to_v FROM dolt_diff('HEAD~1', 'HEAD', 't');",
				Expected: []sql.Row{{"modified", 1, "alpha", 10, 1, "alpha", 11}},
			},
		},
	},
	{
		Name: "widening a VARCHAR primary key on a FULLTEXT table pairs rows",
		SetUpScript: []string{
			"CREATE TABLE t (a VARCHAR(20) PRIMARY KEY, b VARCHAR(100), FULLTEXT idx(b));",
			"INSERT INTO t VALUES ('row1', 'hello world');",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"ALTER TABLE t MODIFY a VARCHAR(30);",
			"UPDATE t SET b = 'goodbye world' WHERE a = 'row1';",
			"CALL DOLT_COMMIT('-am', 'widen key on fulltext table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, from_b, to_a, to_b FROM dolt_diff('HEAD~1', 'HEAD', 't');",
				Expected: []sql.Row{{"modified", "row1", "hello world", "row1", "goodbye world"}},
			},
			{
				Query:    "SELECT diff_type, from_a, from_b, to_a, to_b FROM dolt_diff_t WHERE to_commit = HASHOF('HEAD');",
				Expected: []sql.Row{{"modified", "row1", "hello world", "row1", "goodbye world"}},
			},
		},
	},
	{
		Name: "changing the primary key on a FULLTEXT table pairs rows cleanly in dolt_diff and dolt_diff_t",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT NOT NULL, txt VARCHAR(100), FULLTEXT idx(txt));",
			"INSERT INTO t VALUES (1, 10, 'one'), (2, 20, 'two');",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (a, b);",
			"CALL DOLT_COMMIT_HASH_OUT(@keyChanged, '-am', 'change pk on fulltext table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * FROM dolt_diff('HEAD~1', 'HEAD', 't');",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM dolt_diff_t WHERE to_commit = @keyChanged;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT diff_type, to_a, to_b, to_txt FROM dolt_diff_t ORDER BY to_a;",
				Expected: []sql.Row{{"added", 1, 10, "one"}, {"added", 2, 20, "two"}},
			},
		},
	},
	{
		Name: "dolt_commit_diff_t join across column rename does not reuse stale cached schema",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT NOT NULL, c INT);",
			"INSERT INTO t VALUES (1, 10, 100);",
			"CALL DOLT_COMMIT_HASH_OUT(@cA, '-Am', 'cA');",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b);",
			"UPDATE t SET c = 101 WHERE b = 10;",
			"CALL DOLT_COMMIT_HASH_OUT(@cB, '-am', 'cB');",
			"ALTER TABLE t RENAME COLUMN c TO d;",
			"CALL DOLT_COMMIT_HASH_OUT(@cC, '-am', 'cC');",
			"CREATE TABLE tg (ord INT PRIMARY KEY, h VARCHAR(64));",
			"INSERT INTO tg VALUES (1, @cB), (2, @cC);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT tg.ord, d.diff_type, d.to_d FROM tg JOIN dolt_commit_diff_t d ON d.to_commit = tg.h AND d.from_commit = @cA ORDER BY tg.ord;",
				Expected: []sql.Row{{1, "modified", nil}, {2, "modified", 101}},
			},
			{
				Query:    "SELECT tg.ord, d.diff_type, d.to_d FROM (SELECT ord, h FROM tg ORDER BY ord DESC) tg JOIN dolt_commit_diff_t d ON d.to_commit = tg.h AND d.from_commit = @cA ORDER BY tg.ord DESC;",
				Expected: []sql.Row{{2, "modified", 101}, {1, "modified", nil}},
			},
		},
	},
	{
		Name: "swapping column names, with or without moving the key, keeps each historical value in dolt_diff",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT);",
			"INSERT INTO t VALUES (1, 10);",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"ALTER TABLE t RENAME COLUMN a TO x;",
			"ALTER TABLE t RENAME COLUMN b TO a;",
			"ALTER TABLE t RENAME COLUMN x TO b;",
			"UPDATE t SET a = 11 WHERE b = 1;",
			"INSERT INTO t (a, b) VALUES (20, 2);",
			"CALL DOLT_COMMIT('-am', 'swap names');",
			"CALL DOLT_CHECKOUT('-b', 'key_moved', 'HEAD~1');",
			"ALTER TABLE t RENAME COLUMN a TO x;",
			"ALTER TABLE t RENAME COLUMN b TO a;",
			"ALTER TABLE t RENAME COLUMN x TO b;",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (a);",
			"UPDATE t SET b = 2 WHERE a = 10;",
			"CALL DOLT_COMMIT('-am', 'swap names and key');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, from_b, to_a, to_b FROM dolt_diff('main~1', 'main', 't') ORDER BY COALESCE(to_b, from_b);",
				Expected: []sql.Row{{"modified", 1, 10, 11, 1}, {"added", nil, nil, 20, 2}},
			},
			{
				Query:    "SELECT diff_type, from_a, from_b, to_a, to_b FROM dolt_diff('key_moved~1', 'key_moved', 't') ORDER BY COALESCE(to_a, from_a);",
				Expected: []sql.Row{{"modified", 1, 10, 10, 2}},
			},
		},
	},
	{
		Name: "lookup join against dolt_commit_diff_t emits unmatched-row warning once",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT);",
			"INSERT INTO t VALUES (1, 10), (2, 10), (3, 30);",
			"CALL DOLT_COMMIT('-Am', 'before');",
			"SET @c0 = hashof('HEAD');",
			"DELETE FROM t WHERE a = 2;",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b);",
			"CALL DOLT_COMMIT('-am', 'after');",
			"SET @c1 = hashof('HEAD');",
			"CREATE TABLE probes (id INT PRIMARY KEY, h VARCHAR(64));",
			"INSERT INTO probes VALUES (1, @c1), (2, @c1), (3, @c1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "SELECT p.id, d.diff_type, d.from_a, d.to_a FROM probes p JOIN dolt_commit_diff_t d ON d.from_commit = @c0 AND d.to_commit = p.h ORDER BY p.id, d.diff_type, d.from_a, d.to_a;",
				ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "rows with NULL or duplicate key values",
				Expected: []sql.Row{
					{1, "added", nil, 1}, {1, "removed", 1, nil}, {1, "removed", 2, nil},
					{2, "added", nil, 1}, {2, "removed", 1, nil}, {2, "removed", 2, nil},
					{3, "added", nil, 1}, {3, "removed", 1, nil}, {3, "removed", 2, nil},
				},
			},
		},
	},
}

var DiffStatTableFunctionScriptTests = []queries.ScriptTest{
	{
		Name: "invalid arguments",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "SELECT * from dolt_diff_stat();",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff_stat('t');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff_stat('t', @Commit1, @Commit2, 'extra');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff_stat(null, null, null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff_stat(123, @Commit1, @Commit2);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff_stat('t', 123, @Commit2);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff_stat('t', @Commit1, 123);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:          "SELECT * from dolt_diff_stat('fake-branch', @Commit2, 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_diff_stat('fake-branch..main', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_diff_stat(@Commit1, 'fake-branch', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_diff_stat('main..fake-branch', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:       "SELECT * from dolt_diff_stat(@Commit1, @Commit2, 'doesnotexist');",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:       "SELECT * from dolt_diff_stat('main^..main', 'doesnotexist');",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:       "SELECT * from dolt_diff_stat(@Commit1, concat('fake', '-', 'branch'), 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_diff_stat(hashof('main'), @Commit2, 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_diff_stat(@Commit1, @Commit2, LOWER('T'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_diff_stat('main..main~', LOWER('T'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
		},
	},
	{
		Name: "basic case with single table",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '--allow-empty', '-m', 'creating table t');",

			// create table t only
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'creating table t');",

			// insert 1 row into t
			"insert into t values(1, 'one', 'two');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting 1 into table t');",

			// insert 2 rows into t and update two cells
			"insert into t values(2, 'two', 'three'), (3, 'three', 'four');",
			"update t set c1='uno', c2='dos' where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting 2 into table t');",

			// drop table t only
			"drop table t;",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'drop table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// table is added, no data diff, result is empty
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{{"t", 0, 1, 0, 0, 3, 0, 0, 0, 1, 0, 3}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{{"t", 0, 2, 0, 1, 6, 0, 2, 1, 3, 3, 9}},
			},
			{
				// change from and to commits
				Query:    "SELECT * from dolt_diff_stat(@Commit4, @Commit3, 't');",
				Expected: []sql.Row{{"t", 0, 0, 2, 1, 0, 6, 2, 3, 1, 9, 3}},
			},
			{
				// table is dropped
				Query:    "SELECT * from dolt_diff_stat(@Commit4, @Commit5, 't');",
				Expected: []sql.Row{{"t", 0, 0, 3, 0, 0, 9, 0, 3, 0, 9, 0}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit4, 't');",
				Expected: []sql.Row{{"t", 0, 3, 0, 0, 9, 0, 0, 0, 3, 0, 9}},
			},
			{
				Query:       "SELECT * from dolt_diff_stat(@Commit1, @Commit5, 't');",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query: `
SELECT *
from dolt_diff_stat(@Commit3, @Commit4, 't') 
inner join t as of @Commit3 on rows_unmodified = t.pk;`,
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "basic case with single keyless table",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '--allow-empty', '-m', 'creating table t');",

			// create table t only
			"create table t (id int, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'creating table t');",

			// insert 1 row into t
			"insert into t values(1, 'one', 'two');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting 1 into table t');",

			// insert 2 rows into t and update two cells
			"insert into t values(2, 'two', 'three'), (3, 'three', 'four');",
			"update t set c1='uno', c2='dos' where id=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting 2 into table t');",

			// drop table t only
			"drop table t;",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'drop table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// table is added, no data diff, result is empty
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{{"t", nil, 1, 0, nil, nil, nil, nil, nil, nil, nil, nil}},
			},
			{
				// TODO : (correct result is commented out)
				//      update row for keyless table deletes the row and insert the new row
				// 		this causes row added = 3 and row deleted = 1
				Query: "SELECT * from dolt_diff_stat(@Commit3, @Commit4, 't');",
				//Expected:         []sql.Row{{"t", nil, 2, 0, nil, nil, nil, nil, nil, nil, nil, nil}},
				Expected: []sql.Row{{"t", nil, 3, 1, nil, nil, nil, nil, nil, nil, nil, nil}},
			},
			{
				Query: "SELECT * from dolt_diff_stat(@Commit4, @Commit3, 't');",
				//Expected:         []sql.Row{{"t", nil, 0, 2, nil, nil, nil, nil, nil, nil, nil, nil}},
				Expected: []sql.Row{{"t", nil, 1, 3, nil, nil, nil, nil, nil, nil, nil, nil}},
			},
			{
				// table is dropped
				Query:    "SELECT * from dolt_diff_stat(@Commit4, @Commit5, 't');",
				Expected: []sql.Row{{"t", nil, 0, 3, nil, nil, nil, nil, nil, nil, nil, nil}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit4, 't');",
				Expected: []sql.Row{{"t", nil, 3, 0, nil, nil, nil, nil, nil, nil, nil, nil}},
			},
			{
				Query:       "SELECT * from dolt_diff_stat(@Commit1, @Commit5, 't');",
				ExpectedErr: sql.ErrTableNotFound,
			},
		},
	},
	{
		Name: "keyless table with a duplicate row",
		SetUpScript: []string{
			"create table t (id int, c1 varchar(20));",
			"insert into t values (1, 'one');",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'inserting 1 into table t');",

			// insert the same row again
			"insert into t values (1, 'one');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting a duplicate of 1 into table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{{"t", nil, 1, 0, nil, nil, nil, nil, nil, nil, nil, nil}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit2, @Commit1, 't');",
				Expected: []sql.Row{{"t", nil, 0, 1, nil, nil, nil, nil, nil, nil, nil, nil}},
			},
		},
	},
	{
		Name: "basic case with multiple tables",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",

			// add table t with 1 row
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"insert into t values(1, 'one', 'two');",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'inserting into table t');",

			// add table t2 with 1 row
			"create table t2 (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"insert into t2 values(100, 'hundred', 'hundert');",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into table t2');",

			// changes on both tables
			"insert into t values(2, 'two', 'three'), (3, 'three', 'four'), (4, 'four', 'five');",
			"update t set c1='uno', c2='dos' where pk=1;",
			"insert into t2 values(101, 'hundred one', 'one');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting into table t');",

			// changes on both tables
			"delete from t where c2 = 'four';",
			"update t2 set c2='zero' where pk=100;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting into table t');",

			// create keyless table
			"create table keyless (id int);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit0, @Commit1);",
				Expected: []sql.Row{{"t", 0, 1, 0, 0, 3, 0, 0, 0, 1, 0, 3}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit2);",
				Expected: []sql.Row{{"t2", 0, 1, 0, 0, 3, 0, 0, 0, 1, 0, 3}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit2, @Commit3);",
				Expected: []sql.Row{{"t", 0, 3, 0, 1, 9, 0, 2, 1, 4, 3, 12}, {"t2", 1, 1, 0, 0, 3, 0, 0, 1, 2, 3, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit3, @Commit4);",
				Expected: []sql.Row{{"t", 3, 0, 1, 0, 0, 3, 0, 4, 3, 12, 9}, {"t2", 1, 0, 0, 1, 0, 0, 1, 2, 2, 6, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit4, @Commit2);",
				Expected: []sql.Row{{"t", 0, 0, 2, 1, 0, 6, 2, 3, 1, 9, 3}, {"t2", 0, 0, 1, 1, 0, 3, 1, 2, 1, 6, 3}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit3, 'WORKING');",
				Expected: []sql.Row{{"t", 3, 0, 1, 0, 0, 3, 0, 4, 3, 12, 9}, {"t2", 1, 0, 0, 1, 0, 0, 1, 2, 2, 6, 6}},
			},
		},
	},
	{
		Name: "WORKING and STAGED",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",

			"create table t (pk int primary key, c1 text, c2 text);",
			"call dolt_add('.')",
			"insert into t values (1, 'one', 'two'), (2, 'three', 'four');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'inserting two rows into table t');",

			"insert into t values (3, 'five', 'six');",
			"delete from t where pk = 2",
			"update t set c2 = '100' where pk = 1",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, 'WORKING', 't')",
				Expected: []sql.Row{{"t", 0, 1, 1, 1, 3, 3, 1, 2, 2, 6, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('STAGED', 'WORKING', 't')",
				Expected: []sql.Row{{"t", 0, 1, 1, 1, 3, 3, 1, 2, 2, 6, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('STAGED..WORKING', 't')",
				Expected: []sql.Row{{"t", 0, 1, 1, 1, 3, 3, 1, 2, 2, 6, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('WORKING', 'STAGED', 't')",
				Expected: []sql.Row{{"t", 0, 1, 1, 1, 3, 3, 1, 2, 2, 6, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('WORKING', 'WORKING', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('WORKING..WORKING', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('STAGED', 'STAGED', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_add('.')",
				SkipResultsCheck: true,
			},
			{
				Query:    "SELECT * from dolt_diff_stat('WORKING', 'STAGED', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('HEAD', 'STAGED', 't')",
				Expected: []sql.Row{{"t", 0, 1, 1, 1, 3, 3, 1, 2, 2, 6, 6}},
			},
		},
	},
	{
		Name: "diff with branch refs",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting row 1 into t in main');",

			"CALL DOLT_checkout('-b', 'branch1');",
			"alter table t drop column c2;",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'dropping column c2 in branch1');",

			"delete from t where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'deleting row 1 in branch1');",

			"insert into t values (2, 'two');",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'inserting row 2 in branch1');",

			"CALL DOLT_checkout('main');",
			"insert into t values (2, 'two', 'three');",
			"set @Commit6 = '';",
			"call dolt_commit_hash_out(@Commit6, '-am', 'inserting row 2 in main');",

			"create table newtable (pk int primary key);",
			"insert into newtable values (1), (2);",
			"set @Commit7 = '';",
			"call dolt_commit_hash_out(@Commit7, '-Am', 'new table newtable');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_stat('main', 'branch1', 't');",
				Expected: []sql.Row{{"t", 0, 0, 1, 1, 0, 4, 0, 2, 1, 6, 2}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('main..branch1', 't');",
				Expected: []sql.Row{{"t", 0, 0, 1, 1, 0, 4, 0, 2, 1, 6, 2}},
			},
			{
				Query: "SELECT * from dolt_diff_stat('main', 'branch1');",
				Expected: []sql.Row{
					{"t", 0, 0, 1, 1, 0, 4, 0, 2, 1, 6, 2},
					{"newtable", 0, 0, 2, 0, 0, 2, 0, 2, 0, 2, 0},
				},
			},
			{
				Query: "SELECT * from dolt_diff_stat('main..branch1');",
				Expected: []sql.Row{
					{"t", 0, 0, 1, 1, 0, 4, 0, 2, 1, 6, 2},
					{"newtable", 0, 0, 2, 0, 0, 2, 0, 2, 0, 2, 0},
				},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('branch1', 'main', 't');",
				Expected: []sql.Row{{"t", 0, 1, 0, 1, 4, 0, 1, 1, 2, 2, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('branch1..main', 't');",
				Expected: []sql.Row{{"t", 0, 1, 0, 1, 4, 0, 1, 1, 2, 2, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('main~2', 'branch1', 't');",
				Expected: []sql.Row{{"t", 0, 1, 1, 0, 2, 3, 0, 1, 1, 3, 2}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('main~2..branch1', 't');",
				Expected: []sql.Row{{"t", 0, 1, 1, 0, 2, 3, 0, 1, 1, 3, 2}},
			},

			// Three dot
			{
				Query:    "SELECT * from dolt_diff_stat('main...branch1', 't');",
				Expected: []sql.Row{{"t", 0, 1, 1, 0, 2, 3, 0, 1, 1, 3, 2}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('main...branch1');",
				Expected: []sql.Row{{"t", 0, 1, 1, 0, 2, 3, 0, 1, 1, 3, 2}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('branch1...main', 't');",
				Expected: []sql.Row{{"t", 1, 1, 0, 0, 3, 0, 0, 1, 2, 3, 6}},
			},
			{
				Query: "SELECT * from dolt_diff_stat('branch1...main');",
				Expected: []sql.Row{
					{"t", 1, 1, 0, 0, 3, 0, 0, 1, 2, 3, 6},
					{"newtable", 0, 2, 0, 0, 2, 0, 0, 0, 2, 0, 2},
				},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('branch1...main^');",
				Expected: []sql.Row{{"t", 1, 1, 0, 0, 3, 0, 0, 1, 2, 3, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('branch1...main', 'newtable');",
				Expected: []sql.Row{{"newtable", 0, 2, 0, 0, 2, 0, 0, 0, 2, 0, 2}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('main...main', 'newtable');",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "schema modification: drop and add column",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.');",
			"insert into t values (1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'inserting row 1, 2 into t');",

			// drop 1 column and add 1 row
			"alter table t drop column c2;",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'dropping column c2');",

			// drop 1 column and add 1 row
			"insert into t values (3, 'three');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting row 3');",

			// add 1 column and 1 row and update
			"alter table t add column c2 varchar(20);",
			"insert into t values (4, 'four', 'five');",
			"update t set c2='foo' where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'adding column c2, inserting, and updating data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{{"t", 0, 0, 0, 2, 0, 2, 0, 2, 2, 6, 4}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{{"t", 2, 1, 0, 0, 2, 0, 0, 2, 3, 4, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit3, 't');",
				Expected: []sql.Row{{"t", 0, 1, 0, 2, 2, 2, 0, 2, 3, 6, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{{"t", 2, 1, 0, 1, 6, 0, 1, 3, 4, 6, 12}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit4, 't');",
				Expected: []sql.Row{{"t", 0, 2, 0, 2, 6, 0, 2, 2, 4, 6, 12}},
			},
		},
	},
	{
		Name: "schema modification: rename columns",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 int);",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', -1), (2, 'two', -2);",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",

			"alter table t rename column c2 to c3;",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'renaming column c2 to c3');",

			"insert into t values (3, 'three', -3);",
			"update t set c3=1 where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting and updating data');",

			"alter table t rename column c3 to c2;",
			"insert into t values (4, 'four', -4);",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'renaming column c3 to c2, and inserting data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{{"t", 0, 2, 0, 0, 6, 0, 0, 0, 2, 0, 6}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{{"t", 1, 1, 0, 1, 3, 0, 1, 2, 3, 6, 9}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit4, @Commit5, 't');",
				Expected: []sql.Row{{"t", 3, 1, 0, 0, 3, 0, 0, 3, 4, 9, 12}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat(@Commit1, @Commit5, 't');",
				Expected: []sql.Row{{"t", 0, 4, 0, 0, 12, 0, 0, 0, 4, 0, 12}},
			},
		},
	},
	{
		Name: "new table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_diff_stat('HEAD', 'WORKING')",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_diff_stat('WORKING', 'HEAD')",
				Expected: []sql.Row{},
			},
			{
				Query:            "insert into t1 values (1,2)",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from dolt_diff_stat('HEAD', 'WORKING', 't1')",
				Expected: []sql.Row{{"t1", 0, 1, 0, 0, 2, 0, 0, 0, 1, 0, 2}},
			},
			{
				Query:    "select * from dolt_diff_stat('WORKING', 'HEAD', 't1')",
				Expected: []sql.Row{{"t1", 0, 0, 1, 0, 0, 2, 0, 1, 0, 2, 0}},
			},
		},
	},
	{
		Name: "dropped table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"call dolt_add('.')",
			"insert into t1 values (1,2)",
			"call dolt_commit('-am', 'new table')",
			"drop table t1",
			"call dolt_commit('-am', 'dropped table')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_diff_stat('HEAD~', 'HEAD', 't1')",
				Expected: []sql.Row{{"t1", 0, 0, 1, 0, 0, 2, 0, 1, 0, 2, 0}},
			},
			{
				Query:    "select * from dolt_diff_stat('HEAD', 'HEAD~', 't1')",
				Expected: []sql.Row{{"t1", 0, 1, 0, 0, 2, 0, 0, 0, 1, 0, 2}},
			},
		},
	},
	{
		Name: "renamed table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"call dolt_add('.')",
			"insert into t1 values (1,2)",
			"call dolt_commit('-am', 'new table')",
			"alter table t1 rename to t2",
			"call dolt_add('.')",
			"insert into t2 values (3,4)",
			"call dolt_commit('-am', 'renamed table')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_diff_stat('HEAD~', 'HEAD', 't2')",
				Expected: []sql.Row{{"t2", 1, 1, 0, 0, 2, 0, 0, 1, 2, 2, 4}},
			},
			{
				Query:    "select * from dolt_diff_stat('HEAD~..HEAD', 't2')",
				Expected: []sql.Row{{"t2", 1, 1, 0, 0, 2, 0, 0, 1, 2, 2, 4}},
			},
			{
				// Old table name can be matched as well
				Query:    "select * from dolt_diff_stat('HEAD~', 'HEAD', 't1')",
				Expected: []sql.Row{{"t1", 1, 1, 0, 0, 2, 0, 0, 1, 2, 2, 4}},
			},
			{
				// Old table name can be matched as well
				Query:    "select * from dolt_diff_stat('HEAD~..HEAD', 't1')",
				Expected: []sql.Row{{"t1", 1, 1, 0, 0, 2, 0, 0, 1, 2, 2, 4}},
			},
		},
	},
	{
		Name: "add multiple columns, then set and unset a value. Should not show a diff",
		SetUpScript: []string{
			"CREATE table t (pk int primary key);",
			"Insert into t values (1);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-am', 'setup');",
			"alter table t add column col1 int;",
			"alter table t add column col2 int;",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-am', 'add columns');",
			"UPDATE t set col1 = 1 where pk = 1;",
			"UPDATE t set col1 = null where pk = 1;",
			"CALL DOLT_COMMIT('--allow-empty', '-am', 'fix short tuple');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_stat('HEAD~2', 'HEAD');",
				Expected: []sql.Row{{"t", 1, 0, 0, 0, 2, 0, 0, 1, 1, 1, 3}},
			},
			{
				Query:    "SELECT * from dolt_diff_stat('HEAD~', 'HEAD');",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "adding a primary key column pairs rows by the old key for 3 argument dolt_diff_stat",
		SetUpScript: []string{
			"CREATE table t (pk int primary key);",
			"INSERT INTO t values (1);",
			"CALL DOLT_COMMIT('-Am', 'table with row');",
			"ALTER TABLE t ADD col1 int not null default 0;",
			"ALTER TABLE t drop primary key;",
			"ALTER TABLE t add primary key (pk, col1);",
			"CALL DOLT_COMMIT('-am', 'add secondary column with primary key');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_stat('HEAD~', 'HEAD', 't');",
				Expected: []sql.Row{{"t", 0, 0, 0, 1, 1, 0, 1, 1, 1, 1, 2}},
			},
		},
	},
	{
		Name: "adding a primary key column pairs rows by the old key for 2 argument dolt_diff_stat",
		SetUpScript: []string{
			"CREATE table t (pk int primary key);",
			"INSERT INTO t values (1);",
			"CREATE table t2 (pk int primary key);",
			"INSERT INTO t2 values (2);",
			"CALL DOLT_COMMIT('-Am', 'multiple tables');",
			"ALTER TABLE t ADD col1 int not null default 0;",
			"ALTER TABLE t drop primary key;",
			"ALTER TABLE t add primary key (pk, col1);",
			"INSERT INTO t2 values (3), (4), (5);",
			"CALL DOLT_COMMIT('-am', 'add secondary column with primary key to t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_stat('HEAD~', 'HEAD')",
				Expected: []sql.Row{{"t", 0, 0, 0, 1, 1, 0, 1, 1, 1, 1, 2}, {"t2", 1, 3, 0, 0, 3, 0, 0, 1, 4, 1, 4}},
			},
		},
	},
	{
		Name:        "prepending an existing column to the primary key counts paired rows by the new key",
		SetUpScript: compositePrimaryKeyScript(),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT table_name, rows_unmodified, rows_added, rows_deleted, rows_modified, old_row_count, new_row_count
					FROM dolt_diff_stat(@initialRows, @editAfterKeyChange, 't');`,
				Expected: []sql.Row{{"t", 2, 1, 1, 2, 5, 5}},
			},
			{
				Query: `SELECT table_name, rows_unmodified, rows_added, rows_deleted, rows_modified, old_row_count, new_row_count
					FROM dolt_diff_stat(@editBeforeKeyChange, @keyChanged, 't');`,
				// Like any commit without row changes, the key change has no stat.
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM dolt_diff_summary(@initialRows, @editAfterKeyChange, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * FROM dolt_diff_summary(@editBeforeKeyChange, @keyChanged, 't');",
				Expected: []sql.Row{{"t", "t", "modified", false, true}},
			},
		},
	},
	{
		Name: "keyed and keyless transitions count every row as deleted and added and preserve duplicate multiplicity",
		SetUpScript: []string{
			"CREATE TABLE t (pk int primary key, v int);",
			"INSERT INTO t VALUES (1, 1), (2, 2);",
			"CALL DOLT_COMMIT('-Am', 'keyed');",
			"ALTER TABLE t DROP PRIMARY KEY;",
			"CALL DOLT_COMMIT('-am', 'keyless');",
			"INSERT INTO t VALUES (1, 1);",
			"CALL DOLT_COMMIT('-am', 'keyless with duplicate');",
		},
		Assertions: []queries.ScriptTestAssertion{
			pkChangeWarnAssertion("SELECT * from dolt_diff_stat('HEAD~2', 'HEAD~1');", warnDisjointKeys, []sql.Row{{"t", nil, 2, 2, nil, nil, nil, nil, nil, nil, nil, nil}}),
			pkChangeWarnAssertion("SELECT * from dolt_diff_stat('HEAD~1', 'HEAD~2', 't');", warnDisjointKeys, []sql.Row{{"t", nil, 2, 2, nil, nil, nil, nil, nil, nil, nil, nil}}),
			pkChangeWarnAssertion("SELECT table_name, rows_added, rows_deleted FROM dolt_diff_stat('HEAD~2', 'HEAD');", warnDisjointKeys, []sql.Row{{"t", 3, 2}}),
			pkChangeWarnAssertion("SELECT table_name, rows_added, rows_deleted FROM dolt_diff_stat('HEAD', 'HEAD~2');", warnDisjointKeys, []sql.Row{{"t", 2, 3}}),
			{
				Query:    "SELECT * from dolt_diff_summary('HEAD~2', 'HEAD~1');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('HEAD~2', 'HEAD~1', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT diff_type, COUNT(*) from dolt_diff('HEAD~2', 'HEAD~1', 't') GROUP BY diff_type ORDER BY diff_type;",
				Expected: []sql.Row{{"added", 2}, {"removed", 2}},
			},
			pkChangeWarnAssertion("SELECT diff_type, COUNT(*) FROM dolt_diff('HEAD~2', 'HEAD', 't') GROUP BY diff_type ORDER BY diff_type;", warnDisjointKeys, []sql.Row{{"added", 3}, {"removed", 2}}),
			pkChangeWarnAssertion("SELECT diff_type, COUNT(*) FROM dolt_diff('HEAD', 'HEAD~2', 't') GROUP BY diff_type ORDER BY diff_type;", warnDisjointKeys, []sql.Row{{"added", 2}, {"removed", 3}}),
		},
	},
	{
		Name: "replacing the primary key with a new column counts each row as deleted and added and tracks cell counts",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, x INT);",
			"INSERT INTO t VALUES (1, 10);",
			"CREATE TABLE t2 (pk INT PRIMARY KEY);",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"ALTER TABLE t DROP PRIMARY KEY, DROP COLUMN a, ADD COLUMN c INT NOT NULL, ADD PRIMARY KEY (c);",
			"INSERT INTO t2 VALUES (1);",
			"CALL DOLT_COMMIT('-am', 'key (c)');",
			"ALTER TABLE t DROP PRIMARY KEY, DROP COLUMN c, ADD COLUMN d INT NOT NULL DEFAULT 7, ADD COLUMN e INT NOT NULL DEFAULT 99, ADD PRIMARY KEY (d);",
			"CALL DOLT_COMMIT('-am', 'key (d) with extra col');",
		},
		Assertions: []queries.ScriptTestAssertion{
			pkChangeWarnAssertion("SELECT * from dolt_diff_stat('HEAD~2', 'HEAD~1') ORDER BY table_name;", warnDisjointKeys, []sql.Row{{"t", 0, 1, 1, 0, 2, 2, 0, 1, 1, 2, 2}, {"t2", 0, 1, 0, 0, 1, 0, 0, 0, 1, 0, 1}}),
			pkChangeWarnAssertion("SELECT * from dolt_diff_stat('HEAD~2', 'HEAD~1', 't');", warnDisjointKeys, []sql.Row{{"t", 0, 1, 1, 0, 2, 2, 0, 1, 1, 2, 2}}),
			pkChangeWarnAssertion("SELECT * from dolt_diff_stat('HEAD~2', 'HEAD', 't');", warnDisjointKeys, []sql.Row{{"t", 0, 1, 1, 0, 3, 2, 0, 1, 1, 2, 3}}),
			pkChangeWarnAssertion("SELECT * FROM dolt_diff_summary('HEAD~2', 'HEAD~1') ORDER BY to_table_name;", warnDisjointKeys, []sql.Row{{"t", "t", "modified", true, true}, {"t2", "t2", "modified", true, false}}),
		},
	},
	{
		Name: "skips a table whose primary key column changed to BIGINT and retains healthy tables",
		SetUpScript: []string{
			"CREATE TABLE bad (a INT PRIMARY KEY, v INT);",
			"INSERT INTO bad VALUES (1, 10);",
			"CREATE TABLE good (a INT PRIMARY KEY, v INT);",
			"INSERT INTO good VALUES (1, 10);",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"ALTER TABLE bad MODIFY COLUMN a BIGINT;",
			"INSERT INTO good VALUES (2, 20);",
		},
		Assertions: []queries.ScriptTestAssertion{
			pkChangeWarnAssertion("SELECT table_name, rows_unmodified, rows_added, rows_deleted, rows_modified FROM dolt_diff_stat('HEAD', 'WORKING');", "failed to compute diff stat for table bad", []sql.Row{{"good", 1, 1, 0, 0}}),
			{
				Query:          "SELECT * FROM dolt_diff_stat('HEAD', 'WORKING', 'bad');",
				ExpectedErrStr: "failed to compute diff stat for table bad: primary key set changed: column a is int on the from side and bigint on the to side, so rows cannot be paired across the change",
			},
		},
	},
	{
		Name: "errors when a virtual generated column becomes the primary key",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, g INT GENERATED ALWAYS AS (a + 1) VIRTUAL);",
			"INSERT INTO t (a) VALUES (1), (2);",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"ALTER TABLE t DROP COLUMN g;",
			"ALTER TABLE t ADD COLUMN g INT NOT NULL DEFAULT 0;",
			"UPDATE t SET g = a + 1;",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (g);",
			"ALTER TABLE t DROP COLUMN a;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "SELECT * FROM dolt_diff_stat('HEAD', 'WORKING', 't');",
				ExpectedErrStr: "failed to compute diff stat for table t: primary key set changed: column g is a virtual generated column on the from side, so its value is not stored and rows cannot be paired across the change",
			},
			pkChangeWarnAssertion(
				"SELECT from_table_name, to_table_name, diff_type, data_change, schema_change FROM dolt_diff_summary('HEAD', 'WORKING', 't');",
				"virtual generated column on the from side",
				[]sql.Row{{"t", "t", "modified", true, true}},
			),
		},
	},
	{
		Name: "changing the primary key on a FULLTEXT table pairs rows cleanly in diff stat and summary",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT NOT NULL, txt VARCHAR(100), FULLTEXT idx(txt));",
			"INSERT INTO t VALUES (1, 10, 'one'), (2, 20, 'two');",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (a, b);",
			"UPDATE t SET txt = 'ONE' WHERE a = 1;",
			"CALL DOLT_COMMIT('-am', 'change pk and update row on fulltext table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                 "SELECT rows_unmodified, rows_added, rows_deleted, rows_modified FROM dolt_diff_stat('HEAD~1', 'HEAD', 't');",
				ExpectedWarningsCount: 0,
				Expected:              []sql.Row{{1, 0, 0, 1}},
			},
			{
				Query:                 "SELECT from_table_name, to_table_name, diff_type, data_change, schema_change FROM dolt_diff_summary('HEAD~1', 'HEAD', 't');",
				ExpectedWarningsCount: 0,
				Expected:              []sql.Row{{"t", "t", "modified", true, true}},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/12067
	{
		Name:        "table drop and recreate with identical primary key reports modified row in diff stat",
		SetUpScript: dropAndRecreateScript("int"),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT rows_modified, cells_modified, old_row_count, new_row_count FROM dolt_diff_stat(@Commit2, @Commit3, 't1');",
				Expected: []sql.Row{{1, 1, 1, 1}},
			},
		},
	},
}

var DiffSummaryTableFunctionScriptTests = []queries.ScriptTest{
	{
		Name: "invalid arguments",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "SELECT * from dolt_diff_summary();",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff_summary('t');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff_summary('t', @Commit1, @Commit2, 'extra');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_diff_summary(null, null, null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff_summary(123, @Commit1, @Commit2);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff_summary('t', 123, @Commit2);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_diff_summary('t', @Commit1, 123);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:          "SELECT * from dolt_diff_summary('fake-branch', @Commit2, 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_diff_summary('fake-branch..main', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_diff_summary(@Commit1, 'fake-branch', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_diff_summary('main..fake-branch', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:       "SELECT * from dolt_diff_summary(@Commit1, concat('fake', '-', 'branch'), 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_diff_summary(hashof('main'), @Commit2, 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_diff_summary(@Commit1, @Commit2, LOWER('T'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
		},
	},
	{
		Name: "basic case with single table",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '--allow-empty', '-m', 'creating table t');",

			// create table t only
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'creating table t');",

			// insert 1 row into t
			"insert into t values(1, 'one', 'two');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting 1 into table t');",

			// insert 2 rows into t and update two cells
			"insert into t values(2, 'two', 'three'), (3, 'three', 'four');",
			"update t set c1='uno', c2='dos' where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting 2 into table t');",

			// drop table t only
			"drop table t;",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'drop table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// table does not exist, empty result
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit2, 'doesnotexist');",
				Expected: []sql.Row{},
			},
			{
				// table is added, no data changes
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{{"", "t", "added", false, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				// change from and to commits
				Query:    "SELECT * from dolt_diff_summary(@Commit4, @Commit3, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				// table is dropped
				Query:    "SELECT * from dolt_diff_summary(@Commit4, @Commit5, 't');",
				Expected: []sql.Row{{"t", "", "dropped", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit4, 't');",
				Expected: []sql.Row{{"", "t", "added", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit5, 't');",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "basic case with single keyless table",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '--allow-empty', '-m', 'creating table t');",

			// create table t only
			"create table t (id int, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'creating table t');",

			// insert 1 row into t
			"insert into t values(1, 'one', 'two');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting 1 into table t');",

			// insert 2 rows into t and update two cells
			"insert into t values(2, 'two', 'three'), (3, 'three', 'four');",
			"update t set c1='uno', c2='dos' where id=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting 2 into table t');",

			// drop table t only
			"drop table t;",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'drop table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// table is added, no data diff, result is empty
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{{"", "t", "added", false, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit4, @Commit3, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				// table is dropped
				Query:    "SELECT * from dolt_diff_summary(@Commit4, @Commit5, 't');",
				Expected: []sql.Row{{"t", "", "dropped", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit4, 't');",
				Expected: []sql.Row{{"", "t", "added", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit5, 't');",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "basic case with multiple tables",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",

			// add table t with 1 row
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"insert into t values(1, 'one', 'two');",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'inserting into table t');",

			// add table t2 with 1 row
			"create table t2 (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"insert into t2 values(100, 'hundred', 'hundert');",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into table t2');",

			// changes on both tables
			"insert into t values(2, 'two', 'three'), (3, 'three', 'four'), (4, 'four', 'five');",
			"update t set c1='uno', c2='dos' where pk=1;",
			"insert into t2 values(101, 'hundred one', 'one');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting into table t');",

			// changes on both tables
			"delete from t where c2 = 'four';",
			"update t2 set c2='zero' where pk=100;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting into table t');",

			// create keyless table
			"create table keyless (id int);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit0, @Commit1);",
				Expected: []sql.Row{{"", "t", "added", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit2);",
				Expected: []sql.Row{{"", "t2", "added", true, true}},
			},
			{
				Query: "SELECT * from dolt_diff_summary(@Commit2, @Commit3);",
				Expected: []sql.Row{
					{"t", "t", "modified", true, false},
					{"t2", "t2", "modified", true, false},
				},
			},
			{
				Query: "SELECT * from dolt_diff_summary(@Commit3, @Commit4);",
				Expected: []sql.Row{
					{"t", "t", "modified", true, false},
					{"t2", "t2", "modified", true, false},
				},
			},
			{
				Query: "SELECT * from dolt_diff_summary(@Commit0, @Commit4);",
				Expected: []sql.Row{
					{"", "t", "added", true, true},
					{"", "t2", "added", true, true},
				},
			},
			{
				Query: "SELECT * from dolt_diff_summary(@Commit4, @Commit2);",

				Expected: []sql.Row{
					{"t", "t", "modified", true, false},
					{"t2", "t2", "modified", true, false},
				},
			},
			{
				Query: "SELECT * from dolt_diff_summary(@Commit3, 'WORKING');",
				Expected: []sql.Row{
					{"t", "t", "modified", true, false},
					{"t2", "t2", "modified", true, false},
					{"", "keyless", "added", false, true}},
			},
		},
	},
	{
		Name: "WORKING and STAGED",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",

			"create table t (pk int primary key, c1 text, c2 text);",
			"call dolt_add('.')",
			"insert into t values (1, 'one', 'two'), (2, 'three', 'four');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'inserting two rows into table t');",

			"insert into t values (3, 'five', 'six');",
			"delete from t where pk = 2",
			"update t set c2 = '100' where pk = 1",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, 'WORKING', 't')",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('STAGED', 'WORKING', 't')",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('STAGED..WORKING', 't')",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('WORKING', 'STAGED', 't')",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('WORKING', 'WORKING', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('WORKING..WORKING', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('STAGED', 'STAGED', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_add('.')",
				SkipResultsCheck: true,
			},
			{
				Query:    "SELECT * from dolt_diff_summary('WORKING', 'STAGED', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('HEAD', 'STAGED', 't')",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
		},
	},
	{
		Name: "diff with branch refs",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting row 1 into t in main');",

			"CALL DOLT_checkout('-b', 'branch1');",
			"alter table t drop column c2;",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'dropping column c2 in branch1');",

			"delete from t where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'deleting row 1 in branch1');",

			"insert into t values (2, 'two');",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'inserting row 2 in branch1');",

			"CALL DOLT_checkout('main');",
			"insert into t values (2, 'two', 'three');",
			"set @Commit6 = '';",
			"call dolt_commit_hash_out(@Commit6, '-am', 'inserting row 2 in main');",

			"create table newtable (pk int primary key);",
			"insert into newtable values (1), (2);",
			"set @Commit7 = '';",
			"call dolt_commit_hash_out(@Commit7, '-Am', 'new table newtable');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_summary('main', 'branch1', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('main..branch1', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query: "SELECT * from dolt_diff_summary('main', 'branch1');",
				Expected: []sql.Row{
					{"t", "t", "modified", true, true},
					{"newtable", "", "dropped", true, true},
				},
			},
			{
				Query: "SELECT * from dolt_diff_summary('main..branch1');",
				Expected: []sql.Row{
					{"t", "t", "modified", true, true},
					{"newtable", "", "dropped", true, true},
				},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('branch1', 'main', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('branch1..main', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('main~2', 'branch1', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('main~2..branch1', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},

			// Three dot
			{
				Query:    "SELECT * from dolt_diff_summary('main...branch1', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('main...branch1');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('branch1...main', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query: "SELECT * from dolt_diff_summary('branch1...main');",
				Expected: []sql.Row{
					{"t", "t", "modified", true, false},
					{"", "newtable", "added", true, true},
				},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('branch1...main^');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('branch1...main', 'newtable');",
				Expected: []sql.Row{{"", "newtable", "added", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('main...main', 'newtable');",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "schema modification: drop and add column",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.');",
			"insert into t values (1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'inserting row 1, 2 into t');",

			// drop 1 column
			"alter table t drop column c2;",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'dropping column c2');",

			// add 1 row
			"insert into t values (3, 'three');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting row 3');",

			// add 1 column
			"alter table t add column c2 varchar(20);",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'adding column c2');",

			// add 1 row and update
			"insert into t values (4, 'four', 'five');",
			"update t set c2='foo' where pk=1;",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'inserting and updating data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit3, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{{"t", "t", "modified", false, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit3, @Commit5, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit5, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
		},
	},
	{
		Name: "schema modification: rename columns",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 int);",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			// add rows
			"insert into t values(1, 'one', -1), (2, 'two', -2);",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",

			// rename column
			"alter table t rename column c2 to c3;",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'renaming column c2 to c3');",

			// add row and update
			"insert into t values (3, 'three', -3);",
			"update t set c3=1 where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting and updating data');",

			// rename column and add row
			"alter table t rename column c3 to c2;",
			"insert into t values (4, 'four', -4);",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'renaming column c3 to c2, and inserting data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit2, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{{"t", "t", "modified", false, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit4, @Commit5, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit5, 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, false}},
			},
		},
	},

	{
		Name: "new table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_diff_summary('HEAD', 'WORKING')",
				Expected: []sql.Row{{"", "t1", "added", false, true}},
			},
			{
				Query:    "select * from dolt_diff_summary('WORKING', 'HEAD')",
				Expected: []sql.Row{{"t1", "", "dropped", false, true}},
			},
			{
				Query:            "insert into t1 values (1,2)",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from dolt_diff_summary('HEAD', 'WORKING', 't1')",
				Expected: []sql.Row{{"", "t1", "added", true, true}},
			},
			{
				Query:    "select * from dolt_diff_summary('WORKING', 'HEAD', 't1')",
				Expected: []sql.Row{{"t1", "", "dropped", true, true}},
			},
		},
	},

	{
		Name: "dropped table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"call dolt_add('.')",
			"insert into t1 values (1,2)",
			"call dolt_commit('-am', 'new table')",
			"drop table t1",
			"call dolt_commit('-am', 'dropped table')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_diff_summary('HEAD~', 'HEAD', 't1')",
				Expected: []sql.Row{{"t1", "", "dropped", true, true}},
			},
			{
				Query:    "select * from dolt_diff_summary('HEAD', 'HEAD~', 't1')",
				Expected: []sql.Row{{"", "t1", "added", true, true}},
			},
		},
	},

	{
		Name: "renamed table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"call dolt_add('.')",
			"insert into t1 values (1,2)",
			"call dolt_commit('-am', 'new table')",
			"alter table t1 rename to t2",
			"call dolt_add('.')",
			"insert into t2 values (3,4)",
			"call dolt_commit('-am', 'renamed table')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_diff_summary('HEAD~', 'HEAD', 't2')",
				Expected: []sql.Row{{"t1", "t2", "renamed", true, true}},
			},
			{
				Query:    "select * from dolt_diff_summary('HEAD~..HEAD', 't2')",
				Expected: []sql.Row{{"t1", "t2", "renamed", true, true}},
			},
			{
				Query:    "select * from dolt_diff_summary('HEAD~', 'HEAD')",
				Expected: []sql.Row{{"t1", "t2", "renamed", true, true}},
			},
			{
				Query:    "select * from dolt_diff_summary('HEAD~..HEAD')",
				Expected: []sql.Row{{"t1", "t2", "renamed", true, true}},
			},
			{
				// Old table name can be matched as well
				Query:    "select * from dolt_diff_summary('HEAD~', 'HEAD', 't1')",
				Expected: []sql.Row{{"t1", "t2", "renamed", true, true}},
			},
			{
				// Old table name can be matched as well
				Query:    "select * from dolt_diff_summary('HEAD~..HEAD', 't1')",
				Expected: []sql.Row{{"t1", "t2", "renamed", true, true}},
			},
		},
	},
	{
		Name: "foreign key change",
		SetUpScript: []string{
			"create table test (id int primary key);",
			"INSERT INTO test values (1), (2);",
			"set @Commit1 = '';",
			"CALL dolt_commit_hash_out(@Commit1, '-Am', 'create table test');",

			"create table test2 (pk int primary key, test_id int);",
			"alter table test2 add constraint fk_test_id foreign key (test_id) references test(id);",
			"insert into test2 values (1, 1);",
			"set @Commit2 = '';",
			"CALL dolt_commit_hash_out(@Commit2, '-Am', 'table with foreign key and row');",

			"alter table test2 drop foreign key fk_test_id;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, @Commit2);",
				Expected: []sql.Row{{"", "test2", "added", true, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('HEAD', 'WORKING');",
				Expected: []sql.Row{{"test2", "test2", "modified", false, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary(@Commit1, 'WORKING');",
				Expected: []sql.Row{{"", "test2", "added", true, true}},
			},
		},
	},
	{
		Name: "add multiple columns, then set and unset a value. Should not show a diff",
		SetUpScript: []string{
			"CREATE table t (pk int primary key);",
			"insert into t values (1);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-am', 'setup');",
			"alter table t add column col1 int;",
			"alter table t add column col2 int;",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-am', 'add columns');",
			"UPDATE t set col1 = 1 where pk = 1;",
			"UPDATE t set col1 = null where pk = 1;",
			"CALL DOLT_COMMIT('--allow-empty', '-am', 'fix short tuple');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_summary('HEAD~2', 'HEAD');",
				Expected: []sql.Row{{"t", "t", "modified", false, true}},
			},
			{
				Query:    "SELECT * from dolt_diff_summary('HEAD~', 'HEAD');",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "adding a primary key column pairs rows by the old key for 3 argument dolt_diff_summary",
		SetUpScript: []string{
			"CREATE table t (pk int primary key);",
			"INSERT INTO t values (1);",
			"CALL DOLT_COMMIT('-Am', 'table with row');",
			"ALTER TABLE t ADD col1 int not null default 0;",
			"ALTER TABLE t drop primary key;",
			"ALTER TABLE t add primary key (pk, col1);",
			"CALL DOLT_COMMIT('-am', 'add secondary column with primary key');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_summary('HEAD~', 'HEAD', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
		},
	},
	{
		Name: "adding a primary key column pairs rows by the old key for 2 argument dolt_diff_summary",
		SetUpScript: []string{
			"CREATE table t (pk int primary key);",
			"INSERT INTO t values (1);",
			"CREATE table t2 (pk int primary key);",
			"INSERT INTO t2 values (2);",
			"CALL DOLT_COMMIT('-Am', 'multiple tables');",
			"ALTER TABLE t ADD col1 int not null default 0;",
			"ALTER TABLE t drop primary key;",
			"ALTER TABLE t add primary key (pk, col1);",
			"INSERT INTO t2 values (3), (4), (5);",
			"CALL DOLT_COMMIT('-am', 'add secondary column with primary key to t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from dolt_diff_summary('HEAD~', 'HEAD');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}, {"t2", "t2", "modified", true, false}},
			},
		},
	},
	{
		Name: "changing the primary key to a column with a NULL leaves that row unpaired",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT);",
			"INSERT INTO t VALUES (1, NULL), (2, 20);",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"UPDATE t SET b = 10 WHERE a = 1;",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b);",
			"CALL DOLT_COMMIT('-am', 'key (b)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			pkChangeWarnAssertion("SELECT * FROM dolt_diff_summary('HEAD~1', 'HEAD', 't');", warnKeyConflict, []sql.Row{{"t", "t", "modified", true, true}}),
			pkChangeWarnAssertion("SELECT table_name, rows_added, rows_deleted FROM dolt_diff_stat('HEAD~1', 'HEAD', 't');", warnKeyConflict, []sql.Row{{"t", 1, 1}}),
		},
	},
	{
		Name: "partial primary key subset with duplicate values and differing row counts warns in both stat and summary",
		SetUpScript: []string{
			"CREATE TABLE t (a INT NOT NULL, b INT NOT NULL, v INT, PRIMARY KEY (a, b));",
			"INSERT INTO t VALUES (1, 1, 10), (1, 2, 20), (1, 3, 30), (2, 1, 40);",
			"CALL DOLT_COMMIT('-Am', 'key (a, b)');",
			"ALTER TABLE t ADD COLUMN c INT NOT NULL DEFAULT 0;",
			"UPDATE t SET c = b;",
			"ALTER TABLE t DROP PRIMARY KEY, DROP COLUMN b, ADD PRIMARY KEY (a, c);",
			"INSERT INTO t VALUES (3, 50, 1);",
			"CALL DOLT_COMMIT('-am', 'key (a, c)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			pkChangeWarnAssertion("SELECT * FROM dolt_diff_summary('HEAD~1', 'HEAD', 't');", warnKeyConflict, []sql.Row{{"t", "t", "modified", true, true}}),
			pkChangeWarnAssertion("SELECT table_name, rows_unmodified, rows_added, rows_deleted, rows_modified FROM dolt_diff_stat('HEAD~1', 'HEAD', 't');", warnKeyConflict, []sql.Row{{"t", 0, 4, 3, 1}}),
		},
	},
	{
		Name: "demoting a large VARCHAR key beside an adaptive TEXT column stays read-only and pairs rows",
		SetUpScript: []string{
			"CREATE TABLE t (a VARCHAR(1000) PRIMARY KEY, b INT NOT NULL, txt TEXT);",
			"INSERT INTO t VALUES (REPEAT('x', 1000), 1, REPEAT('y', 1500));",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b);",
			"CALL DOLT_COMMIT('-am', 'key (b)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT table_name, rows_unmodified, rows_added, rows_deleted, rows_modified FROM dolt_diff_stat('HEAD~1', 'HEAD', 't');",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM dolt_diff_summary('HEAD~1', 'HEAD', 't');",
				Expected: []sql.Row{{"t", "t", "modified", false, true}},
			},
			{
				Query:    "SELECT table_name, rows_unmodified, rows_added, rows_deleted, rows_modified FROM dolt_diff_stat('HEAD', 'HEAD~1', 't');",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM dolt_diff_summary('HEAD', 'HEAD~1', 't');",
				Expected: []sql.Row{{"t", "t", "modified", false, true}},
			},
		},
	},
	{
		Name: "comparing inline TEXT against out-of-band adaptive TEXT written during rekey succeeds",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, txt TEXT);",
			"INSERT INTO t VALUES (1, REPEAT('x', 1500));",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"ALTER TABLE t ADD COLUMN b VARCHAR(700) NOT NULL DEFAULT 'a';",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b);",
			"UPDATE t SET b = REPEAT('b', 700);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT table_name, rows_unmodified, rows_added, rows_deleted, rows_modified, cells_added, cells_deleted, cells_modified FROM dolt_diff_stat('HEAD', 'WORKING', 't');",
				Expected: []sql.Row{{"t", 0, 0, 0, 1, 1, 0, 1}},
			},
			{
				Query:    "SELECT * FROM dolt_diff_summary('HEAD', 'WORKING', 't');",
				Expected: []sql.Row{{"t", "t", "modified", true, true}},
			},
		},
	},
	{
		Name: "case-insensitive collation collisions on the new primary key are reported as unmatched",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, s VARCHAR(10) COLLATE utf8mb4_0900_ai_ci NOT NULL);",
			"INSERT INTO t VALUES (1, 'A'), (2, 'a'), (3, 'Á'), (4, 'ok');",
			"CALL DOLT_COMMIT('-Am', 'key (id)');",
			"UPDATE t SET s = 'b' WHERE id = 2;",
			"UPDATE t SET s = 'c' WHERE id = 3;",
			"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (s);",
			"CALL DOLT_COMMIT('-am', 'key (s)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			pkChangeWarnAssertion("SELECT table_name, rows_unmodified, rows_added, rows_deleted, rows_modified FROM dolt_diff_stat('HEAD~1', 'HEAD', 't');", warnKeyConflict, []sql.Row{{"t", 1, 3, 3, 0}}),
			pkChangeWarnAssertion("SELECT * FROM dolt_diff_summary('HEAD~1', 'HEAD', 't');", warnKeyConflict, []sql.Row{{"t", "t", "modified", true, true}}),
		},
	},
	{
		Name: "renaming an old column and adding a new primary key column with its old name treats keys as disjoint",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, b INT);",
			"INSERT INTO t VALUES (1, 10);",
			"CALL DOLT_COMMIT('-Am', 'key (a)');",
			"ALTER TABLE t RENAME COLUMN b TO c;",
			"ALTER TABLE t DROP PRIMARY KEY, DROP COLUMN a, ADD COLUMN b INT NOT NULL DEFAULT 1, ADD PRIMARY KEY (b);",
			"CALL DOLT_COMMIT('-am', 'new key (b)');",
		},
		Assertions: []queries.ScriptTestAssertion{
			pkChangeWarnAssertion("SELECT table_name, rows_added, rows_deleted FROM dolt_diff_stat('HEAD~1', 'HEAD', 't');", warnDisjointKeys, []sql.Row{{"t", 1, 1}}),
			pkChangeWarnAssertion("SELECT * FROM dolt_diff_summary('HEAD~1', 'HEAD', 't');", warnDisjointKeys, []sql.Row{{"t", "t", "modified", true, true}}),
			pkChangeWarnAssertion("SELECT diff_type, from_a, from_b, to_b, to_c FROM dolt_diff('HEAD~1', 'HEAD', 't') ORDER BY diff_type;", warnDisjointKeys, []sql.Row{{"added", nil, nil, 1, 10}, {"removed", 1, 10, nil, nil}}),
		},
	},
	{
		Name: "raising the autoincrement value should be seen as a schema change",
		SetUpScript: []string{
			"CREATE table t (pk int primary key auto_increment);",
			"INSERT INTO t values (1);",
			"CALL DOLT_COMMIT('-Am', 'first commit');",
			"INSERT INTO t values (2);",
			"DELETE FROM t where pk = 2",
			"CALL DOLT_COMMIT('-am', 'second commit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT * from dolt_diff_summary('HEAD~', 'HEAD')",
				Expected: []sql.Row{
					{"t", "t", "modified", false, true},
				},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/12067
	{
		Name:        "table drop and recreate with identical primary key reports modified data in diff summary",
		SetUpScript: dropAndRecreateScript("int"),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, data_change FROM dolt_diff_summary(@Commit2, @Commit3, 't1');",
				Expected: []sql.Row{{"modified", true}},
			},
		},
	},
}

var PatchTableFunctionScriptTests = []queries.ScriptTest{
	{
		Name: "invalid arguments",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "SELECT * from dolt_patch();",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_patch('t');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_patch('t', @Commit1, @Commit2, 'extra');",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:       "SELECT * from dolt_patch(null, null, null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_patch(123, @Commit1, @Commit2);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_patch('t', 123, @Commit2);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_patch('t', @Commit1, 123);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:          "SELECT * from dolt_patch('fake-branch', @Commit2, 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_patch('fake-branch..main', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_patch(@Commit1, 'fake-branch', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_patch('main..fake-branch', 't');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:       "SELECT * from dolt_patch(@Commit1, @Commit2, 'doesnotexist');",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:       "SELECT * from dolt_patch('main^..main', 'doesnotexist');",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:       "SELECT * from dolt_patch(@Commit1, concat('fake', '-', 'branch'), 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_patch(hashof('main'), @Commit2, 't');",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_patch(@Commit1, @Commit2, LOWER('T'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_patch('main..main~', LOWER('T'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
		},
	},
	{
		Name: "basic case with single table",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '--allow-empty', '-m', 'creating table t');",

			// create table t only
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'creating table t');",

			// insert 1 row into t
			"insert into t values(1, 'one', 'two');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting 1 into table t');",

			// insert 2 rows into t and update two cells
			"insert into t values(2, 'two', 'three'), (3, 'three', 'four');",
			"update t set c1='uno', c2='dos' where pk=1;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting 2 into table t');",

			// drop table t only
			"drop table t;",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'drop table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// table is added, no data diff, result is empty
				Query:    "SELECT * from dolt_patch(@Commit1, @Commit2, 't') WHERE diff_type = 'data';",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT statement_order, table_name, statement from dolt_patch(@Commit1, @Commit2, 't') WHERE diff_type = 'schema';",
				Expected: []sql.Row{{1, "t", "CREATE TABLE `t` (\n  `pk` int NOT NULL,\n  `c1` varchar(20),\n  `c2` varchar(20),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"}},
			},
			{
				Query:    "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit2, @Commit3, 't');",
				Expected: []sql.Row{{1, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (1,'one','two');"}},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit3, @Commit4, 't');",
				Expected: []sql.Row{
					{1, "t", "data", "UPDATE `t` SET `c1`='uno',`c2`='dos' WHERE `pk`=1;"},
					{2, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (2,'two','three');"},
					{3, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (3,'three','four');"},
				},
			},
			{
				// change from and to commits
				Query: "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit4, @Commit3, 't');",
				Expected: []sql.Row{
					{1, "t", "data", "UPDATE `t` SET `c1`='one',`c2`='two' WHERE `pk`=1;"},
					{2, "t", "data", "DELETE FROM `t` WHERE `pk`=2;"},
					{3, "t", "data", "DELETE FROM `t` WHERE `pk`=3;"},
				},
			},
			{
				// table is dropped
				Query:    "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit4, @Commit5, 't');",
				Expected: []sql.Row{{1, "t", "schema", "DROP TABLE `t`;"}},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit1, @Commit4, 't');",
				Expected: []sql.Row{
					{1, "t", "schema", "CREATE TABLE `t` (\n  `pk` int NOT NULL,\n  `c1` varchar(20),\n  `c2` varchar(20),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{2, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (1,'uno','dos');"},
					{3, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (2,'two','three');"},
					{4, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (3,'three','four');"},
				},
			},
			{
				Query:       "SELECT * from dolt_patch(@Commit1, @Commit5, 't');",
				ExpectedErr: sql.ErrTableNotFound,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/6350
		Name: "binary data in patch statements is hex encoded",
		SetUpScript: []string{
			"create table t (pk varbinary(16) primary key, c1  binary(16));",
			"insert into t values (0x42, NULL);",
			"call dolt_commit('-Am', 'new table with binary pk');",
			"update t set c1 = 0xeeee where pk = 0x42;",
			"insert into t values (0x012345, NULL), (0x054321, binary 'efg_!4');",
			"call dolt_commit('-am', 'more rows');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select statement from dolt_patch('HEAD~', 'HEAD', 't');",
				Expected: []sql.Row{
					{"INSERT INTO `t` (`pk`,`c1`) VALUES (0x012345,NULL);"},
					{"INSERT INTO `t` (`pk`,`c1`) VALUES (0x054321,0x6566675f213400000000000000000000);"},
					{"UPDATE `t` SET `c1`=0xeeee0000000000000000000000000000 WHERE `pk`=0x42;"},
				},
			},
		},
	},
	{
		Name: "basic case with multiple tables",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",

			// add table t with 1 row
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"insert into t values(1, 'one', 'two');",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'inserting into table t');",

			// add table t2 with 1 row
			"create table t2 (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"insert into t2 values(100, 'hundred', 'hundert');",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into table t2');",

			// changes on both tables
			"insert into t values(2, 'two', 'three'), (3, 'three', 'four'), (4, 'four', 'five');",
			"update t set c1='uno', c2='dos' where pk=1;",
			"insert into t2 values(101, 'hundred one', 'one');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting into table t');",

			// changes on both tables
			"delete from t where c2 = 'four';",
			"update t2 set c2='zero' where pk=100;",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting into table t');",

			// create keyless table
			"create table keyless (id int);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit0, @Commit1);",
				Expected: []sql.Row{
					{1, "t", "schema", "CREATE TABLE `t` (\n  `pk` int NOT NULL,\n  `c1` varchar(20),\n  `c2` varchar(20),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{2, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (1,'one','two');"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit1, @Commit2);",
				Expected: []sql.Row{
					{1, "t2", "schema", "CREATE TABLE `t2` (\n  `pk` int NOT NULL,\n  `c1` varchar(20),\n  `c2` varchar(20),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{2, "t2", "data", "INSERT INTO `t2` (`pk`,`c1`,`c2`) VALUES (100,'hundred','hundert');"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit2, @Commit3);",
				Expected: []sql.Row{
					{1, "t", "data", "UPDATE `t` SET `c1`='uno',`c2`='dos' WHERE `pk`=1;"},
					{2, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (2,'two','three');"},
					{3, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (3,'three','four');"},
					{4, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (4,'four','five');"},
					{5, "t2", "data", "INSERT INTO `t2` (`pk`,`c1`,`c2`) VALUES (101,'hundred one','one');"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit3, @Commit4);",
				Expected: []sql.Row{
					{1, "t", "data", "DELETE FROM `t` WHERE `pk`=3;"},
					{2, "t2", "data", "UPDATE `t2` SET `c2`='zero' WHERE `pk`=100;"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit4, @Commit2);",
				Expected: []sql.Row{
					{1, "t", "data", "UPDATE `t` SET `c1`='one',`c2`='two' WHERE `pk`=1;"},
					{2, "t", "data", "DELETE FROM `t` WHERE `pk`=2;"},
					{3, "t", "data", "DELETE FROM `t` WHERE `pk`=4;"},
					{4, "t2", "data", "UPDATE `t2` SET `c2`='hundert' WHERE `pk`=100;"},
					{5, "t2", "data", "DELETE FROM `t2` WHERE `pk`=101;"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement from dolt_patch(@Commit3, 'WORKING');",
				Expected: []sql.Row{
					{1, "keyless", "schema", "CREATE TABLE `keyless` (\n  `id` int\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{2, "t", "data", "DELETE FROM `t` WHERE `pk`=3;"},
					{3, "t2", "data", "UPDATE `t2` SET `c2`='zero' WHERE `pk`=100;"},
				},
			},
		},
	},
	{
		Name: "using WORKING and STAGED refs on RENAME, DROP and ADD column",
		SetUpScript: []string{
			"set @Commit0 = HashOf('HEAD');",
			"create table t (pk int primary key, c1 int, c2 int, c3 int, c4 int, c5 int comment 'tag:5');",
			"insert into t values (0,1,2,3,4,5), (1,1,2,3,4,5);",
			"call dolt_commit('-Am', 'inserting two rows into table t');",
			"alter table t rename column c1 to c0;",
			"alter table t drop column c4;",
			"alter table t add c6 bigint;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('HEAD', 'WORKING', 't')",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` RENAME COLUMN `c1` TO `c0`;"},
					{2, "t", "schema", "ALTER TABLE `t` DROP `c4`;"},
					{3, "t", "schema", "ALTER TABLE `t` ADD `c6` bigint;"},
					// NOTE: These two update statements aren't technically needed, but we can't tell that from the diff.
					//       Because the rows were altered on disk due to the `drop column` statement above, these rows
					//       really did change on disk and we can't currently safely tell that it was ONLY the column
					//       rename and that there weren't other updates to that column.
					{4, "t", "data", "UPDATE `t` SET `c0`=1 WHERE `pk`=0;"},
					{5, "t", "data", "UPDATE `t` SET `c0`=1 WHERE `pk`=1;"},
				},
			},
			{
				Query: "SELECT * FROM dolt_patch('STAGED', 'WORKING', 't')",
				Expected: []sql.Row{
					{1, "STAGED", "WORKING", "t", "schema", "ALTER TABLE `t` RENAME COLUMN `c1` TO `c0`;"},
					{2, "STAGED", "WORKING", "t", "schema", "ALTER TABLE `t` DROP `c4`;"},
					{3, "STAGED", "WORKING", "t", "schema", "ALTER TABLE `t` ADD `c6` bigint;"},
					// NOTE: These two update statements aren't technically needed, but we can't tell that from the diff.
					//       Because the rows were altered on disk due to the `drop column` statement above, these rows
					//       really did change on disk and we can't currently safely tell that it was ONLY the column
					//       rename and that there weren't other updates to that column.
					{4, "STAGED", "WORKING", "t", "data", "UPDATE `t` SET `c0`=1 WHERE `pk`=0;"},
					{5, "STAGED", "WORKING", "t", "data", "UPDATE `t` SET `c0`=1 WHERE `pk`=1;"},
				},
			},
			{
				Query: "SELECT * FROM dolt_patch('STAGED..WORKING', 't')",
				Expected: []sql.Row{
					{1, "STAGED", "WORKING", "t", "schema", "ALTER TABLE `t` RENAME COLUMN `c1` TO `c0`;"},
					{2, "STAGED", "WORKING", "t", "schema", "ALTER TABLE `t` DROP `c4`;"},
					{3, "STAGED", "WORKING", "t", "schema", "ALTER TABLE `t` ADD `c6` bigint;"},
					// NOTE: These two update statements aren't technically needed, but we can't tell that from the diff.
					//       Because the rows were altered on disk due to the `drop column` statement above, these rows
					//       really did change on disk and we can't currently safely tell that it was ONLY the column
					//       rename and that there weren't other updates to that column.
					{4, "STAGED", "WORKING", "t", "data", "UPDATE `t` SET `c0`=1 WHERE `pk`=0;"},
					{5, "STAGED", "WORKING", "t", "data", "UPDATE `t` SET `c0`=1 WHERE `pk`=1;"},
				},
			},
			{
				Query: "SELECT * FROM dolt_patch('WORKING', 'STAGED', 't')",
				Expected: []sql.Row{
					{1, "WORKING", "STAGED", "t", "schema", "ALTER TABLE `t` RENAME COLUMN `c0` TO `c1`;"},
					{2, "WORKING", "STAGED", "t", "schema", "ALTER TABLE `t` DROP `c6`;"},
					{3, "WORKING", "STAGED", "t", "schema", "ALTER TABLE `t` ADD `c4` int;"},
					// NOTE: Setting c1 in these two update statements isn't technically needed, but we can't tell that
					//       from the diff. Because the rows were altered on disk due to the `drop column` statement above,
					//       these rows really did change on disk and we can't currently safely tell that it was ONLY the
					//       column rename and that there weren't other updates to that column.
					{4, "WORKING", "STAGED", "t", "data", "UPDATE `t` SET `c1`=1,`c4`=4 WHERE `pk`=0;"},
					{5, "WORKING", "STAGED", "t", "data", "UPDATE `t` SET `c1`=1,`c4`=4 WHERE `pk`=1;"},
				},
			},
			{
				Query:    "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('WORKING', 'WORKING', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('WORKING..WORKING', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('STAGED', 'STAGED', 't')",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_add('.')",
				SkipResultsCheck: true,
			},
			{
				Query:    "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('WORKING', 'STAGED', 't')",
				Expected: []sql.Row{},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('HEAD', 'STAGED', 't')",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` RENAME COLUMN `c1` TO `c0`;"},
					{2, "t", "schema", "ALTER TABLE `t` DROP `c4`;"},
					{3, "t", "schema", "ALTER TABLE `t` ADD `c6` bigint;"},
					{4, "t", "data", "UPDATE `t` SET `c0`=1 WHERE `pk`=0;"},
					{5, "t", "data", "UPDATE `t` SET `c0`=1 WHERE `pk`=1;"},
				},
			},
		},
	},
	{
		Name: "using branch refs different ways",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'creating table t');",
			"set @Commit1 = hashof('HEAD');",

			"insert into t values(1, 'one', 'two');",
			"call dolt_commit('-am', 'inserting row 1 into t in main');",
			"set @Commit2 = hashof('HEAD');",

			"CALL DOLT_checkout('-b', 'branch1');",
			"alter table t drop column c2;",
			"call dolt_commit('-am', 'dropping column c2 in branch1');",
			"set @Commit3 = hashof('HEAD');",

			"delete from t where pk=1;",
			"call dolt_commit('-am', 'deleting row 1 in branch1');",
			"set @Commit4 = hashof('HEAD');",

			"insert into t values (2, 'two');",
			"call dolt_commit('-am', 'inserting row 2 in branch1');",
			"set @Commit5 = hashof('HEAD');",

			"CALL DOLT_checkout('main');",
			"insert into t values (2, 'two', 'three');",
			"call dolt_commit('-am', 'inserting row 2 in main');",
			"set @Commit6 = hashof('HEAD');",

			"create table newtable (pk int primary key);",
			"insert into newtable values (1), (2);",
			"call dolt_commit('-Am', 'new table newtable');",
			"set @Commit7 = hashof('HEAD');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('main', 'branch1', 't');",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` DROP `c2`;"},
					{2, "t", "data", "DELETE FROM `t` WHERE `pk`=1;"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('main..branch1', 't');",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` DROP `c2`;"},
					{2, "t", "data", "DELETE FROM `t` WHERE `pk`=1;"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('main', 'branch1');",
				Expected: []sql.Row{
					{1, "newtable", "schema", "DROP TABLE `newtable`;"},
					{2, "t", "schema", "ALTER TABLE `t` DROP `c2`;"},
					{3, "t", "data", "DELETE FROM `t` WHERE `pk`=1;"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('main..branch1');",
				Expected: []sql.Row{
					{1, "newtable", "schema", "DROP TABLE `newtable`;"},
					{2, "t", "schema", "ALTER TABLE `t` DROP `c2`;"},
					{3, "t", "data", "DELETE FROM `t` WHERE `pk`=1;"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('branch1', 'main', 't');",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` ADD `c2` varchar(20);"},
					{2, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (1,'one','two');"},
					{3, "t", "data", "UPDATE `t` SET `c2`='three' WHERE `pk`=2;"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('branch1..main', 't');",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` ADD `c2` varchar(20);"},
					{2, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (1,'one','two');"},
					{3, "t", "data", "UPDATE `t` SET `c2`='three' WHERE `pk`=2;"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('main~2', 'branch1', 't');",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` DROP `c2`;"},
					{2, "t", "data", "DELETE FROM `t` WHERE `pk`=1;"},
					{3, "t", "data", "INSERT INTO `t` (`pk`,`c1`) VALUES (2,'two');"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('main~2..branch1', 't');",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` DROP `c2`;"},
					{2, "t", "data", "DELETE FROM `t` WHERE `pk`=1;"},
					{3, "t", "data", "INSERT INTO `t` (`pk`,`c1`) VALUES (2,'two');"},
				},
			},
			// Three dot
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('main...branch1', 't');",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` DROP `c2`;"},
					{2, "t", "data", "DELETE FROM `t` WHERE `pk`=1;"},
					{3, "t", "data", "INSERT INTO `t` (`pk`,`c1`) VALUES (2,'two');"},
				},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('main...branch1');",
				Expected: []sql.Row{
					{1, "t", "schema", "ALTER TABLE `t` DROP `c2`;"},
					{2, "t", "data", "DELETE FROM `t` WHERE `pk`=1;"},
					{3, "t", "data", "INSERT INTO `t` (`pk`,`c1`) VALUES (2,'two');"},
				},
			},
			{
				Query:    "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('branch1...main', 't');",
				Expected: []sql.Row{{1, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (2,'two','three');"}},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('branch1...main');",
				Expected: []sql.Row{
					{1, "newtable", "schema", "CREATE TABLE `newtable` (\n  `pk` int NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{2, "newtable", "data", "INSERT INTO `newtable` (`pk`) VALUES (1);"},
					{3, "newtable", "data", "INSERT INTO `newtable` (`pk`) VALUES (2);"},
					{4, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (2,'two','three');"},
				},
			},
			{
				Query:    "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('branch1...main^');",
				Expected: []sql.Row{{1, "t", "data", "INSERT INTO `t` (`pk`,`c1`,`c2`) VALUES (2,'two','three');"}},
			},
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('branch1...main', 'newtable');",
				Expected: []sql.Row{
					{1, "newtable", "schema", "CREATE TABLE `newtable` (\n  `pk` int NOT NULL,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{2, "newtable", "data", "INSERT INTO `newtable` (`pk`) VALUES (1);"},
					{3, "newtable", "data", "INSERT INTO `newtable` (`pk`) VALUES (2);"},
				},
			},
			{
				Query:    "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('main...main', 'newtable');",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "renamed table",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int)",
			"call dolt_add('.')",
			"insert into t1 values (1,2)",
			"call dolt_commit('-am', 'new table')",
			"alter table t1 rename to t2",
			"call dolt_add('.')",
			"insert into t2 values (3,4)",
			"call dolt_commit('-am', 'renamed table')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select statement_order, table_name, diff_type, statement FROM dolt_patch('HEAD~', 'HEAD', 't2')",
				Expected: []sql.Row{
					{1, "t2", "schema", "RENAME TABLE `t1` TO `t2`;"},
					{2, "t2", "data", "INSERT INTO `t2` (`a`,`b`) VALUES (3,4);"},
				},
			},
			{
				Query: "select statement_order, table_name, diff_type, statement FROM dolt_patch('HEAD~..HEAD', 't2')",
				Expected: []sql.Row{
					{1, "t2", "schema", "RENAME TABLE `t1` TO `t2`;"},
					{2, "t2", "data", "INSERT INTO `t2` (`a`,`b`) VALUES (3,4);"},
				},
			},
			{
				// Old table name can be matched as well
				Query: "select statement_order, table_name, diff_type, statement FROM dolt_patch('HEAD~', 'HEAD', 't1')",
				Expected: []sql.Row{
					{1, "t2", "schema", "RENAME TABLE `t1` TO `t2`;"},
					{2, "t2", "data", "INSERT INTO `t2` (`a`,`b`) VALUES (3,4);"},
				},
			},
			{
				// Old table name can be matched as well
				Query: "select statement_order, table_name, diff_type, statement FROM dolt_patch('HEAD~..HEAD', 't1')",
				Expected: []sql.Row{
					{1, "t2", "schema", "RENAME TABLE `t1` TO `t2`;"},
					{2, "t2", "data", "INSERT INTO `t2` (`a`,`b`) VALUES (3,4);"},
				},
			},
		},
	},
	{
		Name: "multi PRIMARY KEY and FOREIGN KEY",
		SetUpScript: []string{
			"CREATE TABLE parent (id int PRIMARY KEY, id_ext int, v1 int, v2 text COMMENT 'tag:1', INDEX v1 (v1));",
			"CREATE TABLE child (id int primary key, v1 int);",
			"call dolt_commit('-Am', 'new tables')",
			"ALTER TABLE child ADD CONSTRAINT fk_named FOREIGN KEY (v1) REFERENCES parent(v1);",
			"insert into parent values (0, 1, 2, NULL);",
			"ALTER TABLE parent DROP PRIMARY KEY;",
			"ALTER TABLE parent ADD PRIMARY KEY(id, id_ext);",
			"call dolt_add('.')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('HEAD~', 'WORKING')",
				Expected: []sql.Row{
					{1, "child", "schema", "CREATE TABLE `child` (\n  `id` int NOT NULL,\n  `v1` int,\n  PRIMARY KEY (`id`),\n  KEY `fk_named` (`v1`),\n  CONSTRAINT `fk_named` FOREIGN KEY (`v1`) REFERENCES `parent` (`v1`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{2, "parent", "schema", "CREATE TABLE `parent` (\n  `id` int NOT NULL,\n  `id_ext` int NOT NULL,\n  `v1` int,\n  `v2` text COMMENT 'tag:1',\n  PRIMARY KEY (`id`,`id_ext`),\n  KEY `v1` (`v1`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{3, "parent", "data", "INSERT INTO `parent` (`id`,`id_ext`,`v1`,`v2`) VALUES (0,1,2,NULL);"},
				},
			},
			{
				Query: "SELECT statement_order, to_commit_hash, table_name, diff_type, statement FROM dolt_patch('HEAD', 'STAGED')",
				Expected: []sql.Row{
					{1, "STAGED", "child", "schema", "ALTER TABLE `child` ADD INDEX `fk_named`(`v1`);"},
					{2, "STAGED", "child", "schema", "ALTER TABLE `child` ADD CONSTRAINT `fk_named` FOREIGN KEY (`v1`) REFERENCES `parent` (`v1`);"},
					{3, "STAGED", "parent", "schema", "ALTER TABLE `parent` DROP PRIMARY KEY;"},
					{4, "STAGED", "parent", "schema", "ALTER TABLE `parent` ADD PRIMARY KEY (id,id_ext);"},
				},
				ExpectedWarningsCount: 1,
			},
			{
				Query: "SHOW WARNINGS;",
				Expected: []sql.Row{
					{"Warning", 1235, "Primary key sets differ between revisions for table 'parent', skipping data diff"},
				},
			},
		},
	},
	{
		Name: "CHECK CONSTRAINTS",
		SetUpScript: []string{
			"create table foo (pk int, c1 int, CHECK (c1 > 3), PRIMARY KEY (pk));",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch('HEAD', 'WORKING')",
				Expected: []sql.Row{
					{1, "foo", "schema", "CREATE TABLE `foo` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c1` int,\n" +
						"  PRIMARY KEY (`pk`),\n" +
						"  CONSTRAINT `foo_chk_rvgogafi` CHECK ((`c1` > 3))\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
		},
	},
	{
		Name: "charset and collation changes",
		SetUpScript: []string{
			"create table t (pk int primary key) collate='utf8mb4_0900_bin';",
			"call dolt_commit('-Am', 'empty table')",
			"set @commit0=hashof('HEAD');",
			"insert into t values (1)",
			"alter table t collate='utf8mb4_0900_ai_ci';",
			"call dolt_commit('-am', 'inserting a row and altering the collation')",
			"set @commit1=hashof('HEAD');",
			"alter table t CHARACTER SET='utf8mb3';",
			"insert into t values (2)",
			"call dolt_commit('-am', 'inserting a row and altering the collation')",
			"set @commit2=hashof('HEAD');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_patch(@commit1, @commit0);",
				Expected: []sql.Row{
					{1, doltCommit, doltCommit, "t", "schema", "ALTER TABLE `t` COLLATE='utf8mb4_0900_bin';"},
					{2, doltCommit, doltCommit, "t", "data", "DELETE FROM `t` WHERE `pk`=1;"},
				},
			},
			{
				Query: "select * from dolt_patch(@commit1, @commit2);",
				Expected: []sql.Row{
					{1, doltCommit, doltCommit, "t", "schema", "ALTER TABLE `t` COLLATE='utf8mb3_general_ci';"},
					{2, doltCommit, doltCommit, "t", "data", "INSERT INTO `t` (`pk`) VALUES (2);"},
				},
			},
		},
	},
	{
		Name: "patch DDL changes",
		SetUpScript: []string{
			"create table t (pk int primary key, a int, b int, c int)",
			"insert into t values (1, null, 1, 1), (2, 2, null, 2), (3, 3, 3, 3)",
			"CALL dolt_commit('-Am', 'new table t')",
			"CALL dolt_checkout('-b', 'other')",
			"alter table t modify column a varchar(100) comment 'foo';",
			"alter table t rename column c to z;",
			"alter table t drop column b",
			"alter table t add column d int",
			"delete from t where pk = 3",
			"update t set a = 9 where a is NULL",
			"insert into t values (7,7,7,7)",
			"CALL dolt_commit('-am', 'modified table t')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT statement FROM dolt_patch('main', 'other', 't') ORDER BY statement_order",
				Expected: []sql.Row{
					{"ALTER TABLE `t` MODIFY COLUMN `a` varchar(100) COMMENT 'foo';"},
					{"ALTER TABLE `t` DROP `b`;"},
					{"ALTER TABLE `t` RENAME COLUMN `c` TO `z`;"},
					{"ALTER TABLE `t` ADD `d` int;"},
					// TODO: The two updates to z below aren't necessary, since the column
					//       was renamed and those are the old values, but it shows as a diff
					//       because of the column name change, so we output UPDATE statements
					//       for them. This isn't a correctness issue, but it is inefficient.
					{"UPDATE `t` SET `a`='9',`z`=1 WHERE `pk`=1;"},
					{"UPDATE `t` SET `z`=2 WHERE `pk`=2;"},
					{"DELETE FROM `t` WHERE `pk`=3;"},
					{"INSERT INTO `t` (`pk`,`a`,`z`,`d`) VALUES (7,'7',7,7);"},
				},
			},
		},
	},
	{
		Name: "tag collision",
		SetUpScript: []string{
			"CALL dolt_checkout('-b', 'other')",
			"CREATE TABLE `MOTOR_TARIFA_COEFICIENTE_RIESGO_144_075_01` (\n" +
				"  `ID` varchar(8) NOT NULL,\n" +
				"  `PRODUCTO` varchar(255),\n" +
				"  `TARIFA` int,\n" +
				"  `VERSION_INICIO` int,\n" +
				"  `VERSION_FIN` int,\n" +
				"  `COBERTURA` varchar(255),\n" +
				"  `INDICADOR_NM` varchar(255),\n" +
				"  `ANOS_COMPANIA_PROCEDENCIA_MIN` int,\n" +
				"  `ANOS_COMPANIA_PROCEDENCIA_MAX` int,\n" +
				"  `COEFICIENTE` double,\n" +
				"  `DWB_IDENTITY` varchar(64),\n" +
				"  PRIMARY KEY (`ID`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
			"CREATE TABLE `MOTOR_TARIFA_COEFICIENTE_RIESGO_144_075` (\n" +
				"  `ID` varchar(8) NOT NULL,\n" +
				"  `PRODUCTO` varchar(255),\n" +
				"  `TARIFA` int,\n" +
				"  `VERSION_INICIO` int,\n" +
				"  `VERSION_FIN` int,\n" +
				"  `COBERTURA` varchar(255),\n" +
				"  `INDICADOR_NM` varchar(255),\n" +
				"  `ANOS_COMPANIA_PROCEDENCIA_MIN` int,\n" +
				"  `ANOS_COMPANIA_PROCEDENCIA_MAX` int,\n" +
				"  `COEFICIENTE` double,\n" +
				"  `DWB_IDENTITY` varchar(64),\n" +
				"  PRIMARY KEY (`ID`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
			"CALL dolt_commit('-A', '-m', 'create tables on other');",

			"CALL dolt_checkout('main')",
			"CREATE TABLE `MOTOR_TARIFA_COEFICIENTE_RIESGO_060` (\n" +
				"  `ID` varchar(8) NOT NULL,\n" +
				"  `PRODUCTO` varchar(255),\n" +
				"  `TARIFA` int,\n" +
				"  `VERSION_INICIO` int,\n" +
				"  `VERSION_FIN` int,\n" +
				"  `COBERTURA` varchar(255),\n" +
				"  `FRECUENCIA_PAGO` varchar(255),\n" +
				"  `COEFICIENTE` double,\n" +
				"  `DWB_IDENTITY` varchar(64),\n" +
				"  PRIMARY KEY (`ID`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
			"CREATE TABLE `MOTOR_TARIFA_COEFICIENTE_RIESGO_060_01` (\n" +
				"  `ID` varchar(8) NOT NULL,\n" +
				"  `PRODUCTO` varchar(255),\n" +
				"  `TARIFA` int,\n" +
				"  `VERSION_INICIO` int,\n" +
				"  `VERSION_FIN` int,\n" +
				"  `COBERTURA` varchar(255),\n" +
				"  `FRECUENCIA_PAGO` varchar(255),\n" +
				"  `COEFICIENTE` double,\n" +
				"  `DWB_IDENTITY` varchar(64),\n" +
				"  PRIMARY KEY (`ID`)\n" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
			"call dolt_commit('-A', '-m', 'create tables on main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT statement FROM dolt_patch('main', 'other') ORDER BY statement_order",
				Expected: []sql.Row{
					{"DROP TABLE `MOTOR_TARIFA_COEFICIENTE_RIESGO_060`;"},
					{"DROP TABLE `MOTOR_TARIFA_COEFICIENTE_RIESGO_060_01`;"},
					{"CREATE TABLE `MOTOR_TARIFA_COEFICIENTE_RIESGO_144_075` (\n" +
						"  `ID` varchar(8) NOT NULL,\n" +
						"  `PRODUCTO` varchar(255),\n" +
						"  `TARIFA` int,\n" +
						"  `VERSION_INICIO` int,\n" +
						"  `VERSION_FIN` int,\n" +
						"  `COBERTURA` varchar(255),\n" +
						"  `INDICADOR_NM` varchar(255),\n" +
						"  `ANOS_COMPANIA_PROCEDENCIA_MIN` int,\n" +
						"  `ANOS_COMPANIA_PROCEDENCIA_MAX` int,\n" +
						"  `COEFICIENTE` double,\n" +
						"  `DWB_IDENTITY` varchar(64),\n" +
						"  PRIMARY KEY (`ID`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{"CREATE TABLE `MOTOR_TARIFA_COEFICIENTE_RIESGO_144_075_01` (\n" +
						"  `ID` varchar(8) NOT NULL,\n" +
						"  `PRODUCTO` varchar(255),\n" +
						"  `TARIFA` int,\n" +
						"  `VERSION_INICIO` int,\n" +
						"  `VERSION_FIN` int,\n" +
						"  `COBERTURA` varchar(255),\n" +
						"  `INDICADOR_NM` varchar(255),\n" +
						"  `ANOS_COMPANIA_PROCEDENCIA_MIN` int,\n" +
						"  `ANOS_COMPANIA_PROCEDENCIA_MAX` int,\n" +
						"  `COEFICIENTE` double,\n" +
						"  `DWB_IDENTITY` varchar(64),\n" +
						"  PRIMARY KEY (`ID`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
		},
	},
	{
		Name: "dolt_patch commit-to-commit shows tables added to dolt_ignore after the commit",
		SetUpScript: []string{
			"CREATE TABLE the_table (pk int primary key, c1 int);",
			"INSERT INTO the_table VALUES (1, 10), (2, 20);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'add the_table');",
			"INSERT INTO dolt_ignore VALUES ('the_table', true);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'ignore the_table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT DISTINCT table_name FROM dolt_patch('HEAD~2', 'HEAD~1', 'the_table');",
				// the_table was committed before the ignore pattern existed, so it must appear.
				Expected: []sql.Row{{"the_table"}},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/12067
	{
		Name:        "table drop and recreate with identical primary key generates an UPDATE in diff patch",
		SetUpScript: dropAndRecreateScript("int"),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT statement_order, table_name, diff_type, statement FROM dolt_patch(@Commit2, @Commit3, 't1');",
				Expected: []sql.Row{{1, "t1", "data", "UPDATE `t1` SET `name`='dolt' WHERE `id`=1;"}},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/12271
	{
		Name: "schema patch keeps UNIQUE, CHECK and column definition changes on an existing table",
		SetUpScript: []string{
			"create table t (id int primary key, x int, y int);",
			"call dolt_commit('-Am', 'create t');",
			"set @Commit1 = hashof('HEAD');",
			"create unique index u on t (x);",
			"alter table t add constraint c check (x > 0);",
			"alter table t modify x int not null default 5;",
			"call dolt_commit('-Am', 'constrain t');",
			"set @Commit2 = hashof('HEAD');",
			"alter table t drop constraint c;",
			"call dolt_commit('-Am', 'drop check');",
			"set @Commit3 = hashof('HEAD');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT statement_order, statement FROM dolt_patch(@Commit1, @Commit2, 't') WHERE diff_type = 'schema';",
				Expected: []sql.Row{
					{1, "ALTER TABLE `t` MODIFY COLUMN `x` int NOT NULL DEFAULT '5';"},
					{2, "ALTER TABLE `t` ADD UNIQUE INDEX `u`(`x`);"},
					{3, "ALTER TABLE `t` ADD CONSTRAINT `c` CHECK ((`x` > 0));"},
				},
			},
			{
				Query: "SELECT statement_order, statement FROM dolt_patch(@Commit2, @Commit3, 't') WHERE diff_type = 'schema';",
				Expected: []sql.Row{
					{1, "ALTER TABLE `t` DROP CONSTRAINT `c`;"},
				},
			},
		},
	},
}

var UnscopedDiffSystemTableScriptTests = []queries.ScriptTest{
	{
		Name: "working set changes",
		SetUpScript: []string{
			"create table regularTable (a int primary key, b int, c int);",
			"create table droppedTable (a int primary key, b int, c int);",
			"create table renamedEmptyTable (a int primary key, b int, c int);",
			"call dolt_add('.')",
			"insert into regularTable values (1, 2, 3), (2, 3, 4);",
			"insert into droppedTable values (1, 2, 3), (2, 3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'Creating tables x and y');",

			// changeSet: STAGED; data change: false; schema change: true
			"create table addedTable (a int primary key, b int, c int);",
			"call DOLT_ADD('addedTable');",
			// changeSet: STAGED; data change: true; schema change: true
			"drop table droppedTable;",
			"call DOLT_ADD('droppedTable');",
			// changeSet: WORKING; data change: false; schema change: true
			"rename table renamedEmptyTable to newRenamedEmptyTable",
			// changeSet: WORKING; data change: true; schema change: false
			"insert into regularTable values (3, 4, 5);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF;",
				Expected: []sql.Row{{7}},
			},
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF WHERE commit_hash = @Commit1;",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT * FROM DOLT_DIFF WHERE commit_hash = @Commit1 AND committer <> 'root';",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT commit_hash, committer FROM DOLT_DIFF WHERE commit_hash <> @Commit1 AND committer = 'root' AND commit_hash NOT IN ('WORKING','STAGED');",
				Expected: []sql.Row{},
			},
			{
				Query: "SELECT commit_hash, table_name FROM DOLT_DIFF WHERE commit_hash = 'WORKING'",
				Expected: []sql.Row{
					{"WORKING", "newRenamedEmptyTable"},
					{"WORKING", "regularTable"},
				},
			},
			{
				Query: "SELECT commit_hash, table_name FROM DOLT_DIFF WHERE commit_hash = 'STAGED'",
				Expected: []sql.Row{
					{"STAGED", "addedTable"},
					{"STAGED", "droppedTable"},
				},
			},
			{
				Query: "SELECT commit_hash, table_name FROM DOLT_DIFF WHERE commit_hash <> @Commit1 AND commit_hash NOT IN ('STAGED') ORDER BY table_name;",
				Expected: []sql.Row{
					{"WORKING", "newRenamedEmptyTable"},
					{"WORKING", "regularTable"},
				},
			},
			{
				Query: "SELECT commit_hash, table_name FROM DOLT_DIFF WHERE commit_hash <> @Commit1 OR committer <> 'root' ORDER BY table_name;",
				Expected: []sql.Row{
					{"STAGED", "addedTable"},
					{"STAGED", "droppedTable"},
					{"WORKING", "newRenamedEmptyTable"},
					{"WORKING", "regularTable"},
				},
			},
			{
				Query: "SELECT * FROM DOLT_DIFF WHERE COMMIT_HASH in ('WORKING', 'STAGED') ORDER BY table_name;",
				Expected: []sql.Row{
					{"STAGED", "addedTable", nil, nil, nil, nil, false, true, nil, nil, nil},
					{"STAGED", "droppedTable", nil, nil, nil, nil, true, true, nil, nil, nil},
					{"WORKING", "newRenamedEmptyTable", nil, nil, nil, nil, false, true, nil, nil, nil},
					{"WORKING", "regularTable", nil, nil, nil, nil, true, false, nil, nil, nil},
				},
			},
		},
	},
	{
		Name: "basic case with three tables",
		SetUpScript: []string{
			"create table x (a int primary key, b int, c int);",
			"create table y (a int primary key, b int, c int);",
			"call dolt_add('.')",
			"insert into x values (1, 2, 3), (2, 3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'Creating tables x and y');",

			"create table z (a int primary key, b int, c int);",
			"call dolt_add('.')",
			"insert into z values (100, 101, 102);",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'Creating tables z');",

			"insert into y values (-1, -2, -3), (-2, -3, -4);",
			"insert into z values (101, 102, 103);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'Inserting into tables y and z');",

			"alter table y add column d int;",
			"set @Commit4 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit4, '-am', 'Modify schema of table y');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF",
				Expected: []sql.Row{{6}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash = @Commit1",
				Expected: []sql.Row{{"x", true, true}, {"y", true, false}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit2)",
				Expected: []sql.Row{{"z", true, true}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit3)",
				Expected: []sql.Row{{"y", false, true}, {"z", false, true}},
			},
		},
	},
	{
		Name: "renamed table",
		SetUpScript: []string{
			"create table x (a int primary key, b int, c int)",
			"create table y (a int primary key, b int, c int)",
			"call dolt_add('.')",
			"insert into x values (1, 2, 3), (2, 3, 4)",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'Creating tables x and y')",

			"create table z (a int primary key, b int, c int)",
			"call dolt_add('.')",
			"insert into z values (100, 101, 102)",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'Creating tables z')",

			"rename table x to x1",
			"call dolt_add('.')",
			"insert into x1 values (1000, 1001, 1002);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'Renaming table x to x1 and inserting data')",

			"rename table x1 to x2",
			"call dolt_add('.')",
			"set @Commit4 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit4, '-am', 'Renaming table x1 to x2')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit1)",
				Expected: []sql.Row{{"x", true, true}, {"y", true, false}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit2)",
				Expected: []sql.Row{{"z", true, true}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit3)",
				Expected: []sql.Row{{"x1", true, true}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit4)",
				Expected: []sql.Row{{"x2", true, false}},
			},
		},
	},
	{
		Name: "dropped table",
		SetUpScript: []string{
			"create table x (a int primary key, b int, c int)",
			"create table y (a int primary key, b int, c int)",
			"call dolt_add('.')",
			"insert into x values (1, 2, 3), (2, 3, 4)",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'Creating tables x and y')",

			"drop table x",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'Dropping non-empty table x')",

			"drop table y",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'Dropping empty table y')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit1)",
				Expected: []sql.Row{{"x", true, true}, {"y", true, false}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit2)",
				Expected: []sql.Row{{"x", true, true}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit3)",
				Expected: []sql.Row{{"y", true, false}},
			},
		},
	},
	{
		Name: "empty commit handling",
		SetUpScript: []string{
			"create table x (a int primary key, b int, c int)",
			"create table y (a int primary key, b int, c int)",
			"call dolt_add('.')",
			"insert into x values (1, 2, 3), (2, 3, 4)",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'Creating tables x and y')",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '--allow-empty', '-m', 'Empty!')",
			"insert into y values (-1, -2, -3), (-2, -3, -4)",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'Inserting into table y')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit1)",
				Expected: []sql.Row{{"x", true, true}, {"y", true, false}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit2)",
				Expected: []sql.Row{},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit3)",
				Expected: []sql.Row{{"y", false, true}},
			},
		},
	},
	{
		Name: "includes commits from all branches",
		SetUpScript: []string{
			"CALL DOLT_checkout('-b', 'branch1')",
			"create table x (a int primary key, b int, c int)",
			"create table y (a int primary key, b int, c int)",
			"call dolt_add('.')",
			"insert into x values (1, 2, 3), (2, 3, 4)",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'Creating tables x and y')",

			"CALL DOLT_checkout('-b', 'branch2')",
			"create table z (a int primary key, b int, c int)",
			"call dolt_add('.')",
			"insert into z values (100, 101, 102)",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'Creating tables z')",

			"insert into y values (-1, -2, -3), (-2, -3, -4)",
			"insert into z values (101, 102, 103)",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'Inserting into tables y and z')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit1)",
				Expected: []sql.Row{{"x", true, true}, {"y", true, false}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit2)",
				Expected: []sql.Row{{"z", true, true}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit3)",
				Expected: []sql.Row{{"y", false, true}, {"z", false, true}},
			},
		},
	},
	// The DOLT_DIFF system table doesn't currently show any diff data for a merge commit.
	// When processing a merge commit, diff.GetTableDeltas isn't aware of branch context, so it
	// doesn't detect that any tables have changed.
	{
		Name: "merge history handling",
		SetUpScript: []string{
			"CALL DOLT_checkout('-b', 'branch1')",
			"create table x (a int primary key, b int, c int)",
			"create table y (a int primary key, b int, c int)",
			"insert into x values (1, 2, 3), (2, 3, 4)",
			"set @Commit1 = ''",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-Am', 'Creating tables x and y')",

			"CALL DOLT_checkout('-b', 'branch2', 'HEAD~1')",
			"create table z (a int primary key, b int, c int)",
			"insert into z values (100, 101, 102)",
			"set @Commit2 = ''",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-Am', 'Creating tables z')",

			"CALL DOLT_MERGE('--no-commit', 'branch1')",
			"set @Commit3 = ''",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'Merging branch1 into branch2')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_DIFF",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit1)",
				Expected: []sql.Row{{"x", true, true}, {"y", true, false}},
			},
			{
				Query:    "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit2)",
				Expected: []sql.Row{{"z", true, true}},
			},
			{
				Query: "select table_name, schema_change, data_change from DOLT_DIFF where commit_hash in (@Commit3) order by table_name",
				Expected: []sql.Row{
					{"x", true, true},
					{"y", true, false},
				},
			},
		},
	},
	{
		Name: "dolt_diff committer columns when unset reflect --author",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'create table', '--author', 'Test Author <author@example.com>');",
			"INSERT INTO t VALUES (1);",
			"CALL DOLT_COMMIT('-am', 'insert row', '--author', 'Test Author <author@example.com>');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT committer, email, author, author_email FROM dolt_diff WHERE message = 'insert row' LIMIT 1;",
				Expected: []sql.Row{{"Test Author", "author@example.com", "Test Author", "author@example.com"}},
			},
		},
	},
}

var ColumnDiffSystemTableScriptTests = []queries.ScriptTest{
	{
		Name: "primary key type change from INT to BIGINT does not fail dolt_column_diff",
		SetUpScript: []string{
			"CREATE TABLE t (a INT PRIMARY KEY, v INT);",
			"INSERT INTO t VALUES (1, 10);",
			"CALL DOLT_COMMIT('-Am', 'initial');",
			"ALTER TABLE t MODIFY COLUMN a BIGINT;",
			"UPDATE t SET v = 11 WHERE a = 1;",
			"CALL DOLT_COMMIT('-am', 'widen pk to bigint');",
			"INSERT INTO t VALUES (2, 20);",
			"CALL DOLT_COMMIT('-am', 'after bigint');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT table_name, column_name, diff_type FROM dolt_column_diff WHERE table_name = 't' ORDER BY column_name, diff_type;",
				Expected: []sql.Row{
					{"t", "a", "added"},
					{"t", "a", "modified"},
					{"t", "v", "added"},
					{"t", "v", "modified"},
				},
			},
		},
	},
	{
		Name: "table changes - commit history",
		SetUpScript: []string{
			"create table modifiedTable (a int primary key, b int);",
			"insert into modifiedTable values (1, 2), (2, 3);",
			"create table droppedTable (a int primary key, b int);",
			"insert into droppedTable values (1, 2), (2, 3);",
			"create table renamedTable (a int primary key, b int);",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'creating tables');",

			"update modifiedTable set b = 5 where a = 1;",
			"drop table droppedTable;",
			"rename table renamedTable to newRenamedTable;",
			"create table addedTable (a int primary key, b int);",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'make table changes');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE table_name = 'modifiedTable';",
				Expected: []sql.Row{
					{"modifiedTable", "a", "added"},
					{"modifiedTable", "b", "added"},
					{"modifiedTable", "b", "modified"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE table_name = 'droppedTable';",
				Expected: []sql.Row{
					{"droppedTable", "a", "added"},
					{"droppedTable", "b", "added"},
					{"droppedTable", "a", "removed"},
					{"droppedTable", "b", "removed"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE table_name = 'renamedTable' OR table_name = 'newRenamedTable';",
				Expected: []sql.Row{
					{"renamedTable", "a", "added"},
					{"renamedTable", "b", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE table_name = 'addedTable';",
				Expected: []sql.Row{
					{"addedTable", "a", "added"},
					{"addedTable", "b", "added"},
				},
			},
		},
	},
	{
		Name: "table changes - working set",
		SetUpScript: []string{
			"create table modifiedTable (a int primary key, b int);",
			"insert into modifiedTable values (1, 2), (2, 3);",
			"create table droppedTable (a int primary key, b int);",
			"insert into droppedTable values (1, 2), (2, 3);",
			"create table renamedTable (a int primary key, b int);",
			"call dolt_add('.')",

			"update modifiedTable set b = 5 where a = 1;",
			"drop table droppedTable;",
			"rename table renamedTable to newRenamedTable;",
			"create table addedTable (a int primary key, b int);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT commit_hash, table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE table_name = 'modifiedTable' ORDER BY commit_hash, table_name, column_name;",
				Expected: []sql.Row{
					{"STAGED", "modifiedTable", "a", "added"},
					{"STAGED", "modifiedTable", "b", "added"},
					{"WORKING", "modifiedTable", "b", "modified"},
				},
			},
			{
				Query: "SELECT commit_hash, table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE table_name = 'droppedTable' ORDER BY commit_hash, table_name, column_name;",
				Expected: []sql.Row{
					{"STAGED", "droppedTable", "a", "added"},
					{"STAGED", "droppedTable", "b", "added"},
					{"WORKING", "droppedTable", "a", "removed"},
					{"WORKING", "droppedTable", "b", "removed"},
				},
			},
			{
				Query: "SELECT commit_hash, table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE table_name = 'renamedTable' OR table_name = 'newRenamedTable' ORDER BY commit_hash, table_name, column_name;",
				Expected: []sql.Row{
					{"STAGED", "renamedTable", "a", "added"},
					{"STAGED", "renamedTable", "b", "added"},
				},
			},
			{
				Query: "SELECT commit_hash, table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE table_name = 'addedTable' ORDER BY commit_hash, table_name, column_name;",
				Expected: []sql.Row{
					{"WORKING", "addedTable", "a", "added"},
					{"WORKING", "addedTable", "b", "added"},
				},
			},
		},
	},
	{
		Name: "add column - commit history",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"alter table t add column d int;",
			"set @Commit2 = '';",
			"call dolt_add('.')",
			"call dolt_commit_hash_out(@Commit2, '-m', 'updating d in t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from dolt_column_diff where commit_hash = @Commit1;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select table_name, column_name, diff_type from dolt_column_diff where commit_hash = @Commit2;",
				Expected: []sql.Row{{"t", "d", "added"}},
			},
		},
	},
	{
		Name: "add column - working set",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"insert into t values (1, 2), (3, 4);",
			"call dolt_add('.')",

			"alter table t add column d int;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from dolt_column_diff where commit_hash = 'STAGED';",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select table_name, column_name, diff_type from dolt_column_diff where commit_hash = 'WORKING';",
				Expected: []sql.Row{{"t", "d", "added"}},
			},
		},
	},
	{
		Name: "modify column - commit history",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"update t set c = 5 where pk = 3;",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'updating value in t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from dolt_column_diff where commit_hash = @Commit1;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select table_name, column_name, diff_type from dolt_column_diff where commit_hash = @Commit2;",
				Expected: []sql.Row{{"t", "c", "modified"}},
			},
		},
	},
	{
		Name: "modify column - working set",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"insert into t values (1, 2), (3, 4);",
			"call dolt_add('.')",

			"update t set c = 5 where pk = 3;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from dolt_column_diff where commit_hash = 'STAGED';",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select table_name, column_name, diff_type from dolt_column_diff where commit_hash = 'WORKING';",
				Expected: []sql.Row{{"t", "c", "modified"}},
			},
		},
	},
	{
		Name: "drop column - commit history",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"call dolt_add('.')",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'dropping column c in t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from dolt_column_diff where commit_hash = @Commit1;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select table_name, column_name, diff_type from dolt_column_diff where commit_hash = @Commit2;",
				Expected: []sql.Row{{"t", "c", "removed"}},
			},
		},
	},
	{
		Name: "drop column - working set",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"insert into t values (1, 2), (3, 4);",
			"call dolt_add('.')",

			"alter table t drop column c;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from dolt_column_diff where commit_hash = 'STAGED';",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select table_name, column_name, diff_type from dolt_column_diff where commit_hash = 'WORKING';",
				Expected: []sql.Row{{"t", "c", "removed"}},
			},
		},
	},
	{
		Name: "drop column and recreate with same type - commit history",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",

			"alter table t add column c int;",
			"insert into t values (100, 101);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit1;",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit2;",
				Expected: []sql.Row{
					{"t", "c", "removed"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit3",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c", "added"},
				},
			},
		},
	},
	{
		Name: "drop column and recreate with same type - working set",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"insert into t values (1, 2), (3, 4);",
			"call dolt_add('.')",

			"alter table t drop column c;",
			"alter table t add column c int;",
			"insert into t values (100, 101);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{4}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='STAGED';",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='WORKING';",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c", "modified"},
				},
			},
		},
	},
	{
		Name: "drop column, then rename column with same type to same name - commit history",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c1;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c1');",

			"alter table t rename column c2 to c1;",
			"insert into t values (100, 101);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{6}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit1;",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c1", "added"},
					{"t", "c2", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit2;",
				Expected: []sql.Row{
					{"t", "c1", "removed"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit3;",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c1", "modified"},
				},
			},
		},
	},
	{
		Name: "drop column, then rename column with same type to same name - working set",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"call dolt_add('.')",

			"alter table t drop column c1;",
			"alter table t rename column c2 to c1;",
			"insert into t values (100, 101);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{6}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='STAGED';",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c1", "added"},
					{"t", "c2", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='WORKING';",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c1", "removed"},
					{"t", "c1", "modified"},
				},
			},
		},
	},
	{
		Name: "column drop and recreate with different type that can be coerced (int -> string) - commit history",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",

			"alter table t add column c varchar(20);",
			"insert into t values (100, '101');",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 're-adding column c');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit1;",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit2;",
				Expected: []sql.Row{
					{"t", "c", "removed"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit3;",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c", "added"},
				},
			},
		},
	},
	{
		Name: "column drop and recreate with different type that can be coerced (int -> string) - working set",
		SetUpScript: []string{
			"create table t (pk int primary key, c int);",
			"insert into t values (1, 2), (3, 4);",
			"call dolt_add('.')",

			"alter table t drop column c;",
			"alter table t add column c varchar(20);",
			"insert into t values (100, '101');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='STAGED';",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='WORKING';",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c", "removed"},
					{"t", "c", "added"},
				},
			},
		},
	},
	{
		Name: "column drop and recreate with different type that can NOT be coerced (string -> int) - commit history",
		SetUpScript: []string{
			"create table t (pk int primary key, c varchar(20));",
			"call dolt_add('.')",
			"insert into t values (1, 'two'), (3, 'four');",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",

			"alter table t add column c int;",
			"insert into t values (100, 101);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 're-adding column c');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit1;",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit2;",
				Expected: []sql.Row{
					{"t", "c", "removed"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit3;",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c", "added"},
				},
			},
		},
	},
	{
		Name: "column drop and recreate with different type that can NOT be coerced (string -> int) - working set",
		SetUpScript: []string{
			"create table t (pk int primary key, c varchar(20));",
			"insert into t values (1, 'two'), (3, 'four');",
			"call dolt_add('.')",

			"alter table t drop column c;",
			"alter table t add column c int;",
			"insert into t values (100, 101);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='STAGED';",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='WORKING';",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c", "removed"},
					{"t", "c", "added"},
				},
			},
		},
	},
	{
		Name: "multiple column renames - commit history",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t rename column c1 to c2;",
			"insert into t values (3, 4);",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'renaming c1 to c2');",

			"alter table t drop column c2;",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'dropping column c2');",

			"alter table t add column c2 int;",
			"insert into t values (100, '101');",
			"set @Commit4 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit4, '-am', 'recreating column c2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{7}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit1;",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c1", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit2;",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c2", "modified"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit3;",
				Expected: []sql.Row{
					{"t", "c2", "removed"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit4;",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c2", "added"},
				},
			},
		},
	},
	{
		Name: "multiple column renames - working set",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int);",
			"insert into t values (1, 2);",
			"call dolt_add('.')",

			"alter table t rename column c1 to c2;",
			"insert into t values (3, 4);",

			"alter table t drop column c2;",
			"alter table t add column c2 int;",
			"insert into t values (100, '101');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{5}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='STAGED';",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c1", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='WORKING';",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c1", "removed"},
					{"t", "c2", "added"},
				},
			},
		},
	},
	{
		Name: "primary key change - commit history",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop primary key;",
			"insert into t values (5, 6);",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping primary key');",

			"alter table t add primary key (c1);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'adding primary key');",

			"insert into t values (7, 8);",
			"set @Commit4 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit4, '-am', 'adding more data');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{8}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit1;",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c1", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit2;",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c1", "modified"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit3;",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c1", "modified"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash=@Commit4;",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c1", "modified"},
				},
			},
		},
	},
	{
		Name: "primary key change - working set",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int);",
			"insert into t values (1, 2), (3, 4);",
			"call dolt_add('.')",

			"alter table t drop primary key;",
			"alter table t add primary key (c1);",
			"insert into t values (7, 8);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM DOLT_COLUMN_DIFF;",
				Expected: []sql.Row{{4}},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='STAGED';",
				Expected: []sql.Row{
					{"t", "pk", "added"},
					{"t", "c1", "added"},
				},
			},
			{
				Query: "SELECT table_name, column_name, diff_type FROM DOLT_COLUMN_DIFF WHERE commit_hash='WORKING';",
				Expected: []sql.Row{
					{"t", "pk", "modified"},
					{"t", "c1", "modified"},
				},
			},
		},
	},
	{
		Name: "json column change",
		SetUpScript: []string{
			"create table t (pk int primary key, j json);",
			`insert into t values (1, '{"test": 123}');`,
			"call dolt_add('.')",
			"call dolt_commit('-m', 'commit1');",

			`update t set j = '{"nottest": 321}'`,
			"call dolt_add('.')",
			"call dolt_commit('-m', 'commit2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select column_name, diff_type from dolt_column_diff;",
				Expected: []sql.Row{
					{"j", "modified"},
					{"pk", "added"},
					{"j", "added"},
				},
			},
		},
	},
	{
		Name: "dolt_column_diff committer columns when unset reflect --author",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, c VARCHAR(10));",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'create table', '--author', 'Test Author <author@example.com>');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT committer, email, author, author_email FROM dolt_column_diff WHERE message = 'create table' LIMIT 1;",
				Expected: []sql.Row{{"Test Author", "author@example.com", "Test Author", "author@example.com"}},
			},
		},
	},
}

var CommitDiffSystemTableScriptTests = []queries.ScriptTest{
	{
		Name: "error handling",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "SELECT * FROM DOLT_COMMIT_DIFF_t;",
				ExpectedErrStr: "error querying table dolt_commit_diff_t: dolt_commit_diff_* tables must be filtered to a single 'to_commit'",
			},
			{
				Query:          "SELECT * FROM DOLT_COMMIT_DIFF_t where to_commit=@Commit1;",
				ExpectedErrStr: dtables.ErrInvalidCommitDiffTableArgs.Error(),
			},
			{
				Query:          "SELECT * FROM DOLT_COMMIT_DIFF_t where from_commit=@Commit1;",
				ExpectedErrStr: "error querying table dolt_commit_diff_t: dolt_commit_diff_* tables must be filtered to a single 'to_commit'",
			},
		},
	},
	{
		Name: "base case: insert, update, delete",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit0, '-am', 'creating table t');",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'populating table t');",

			"update t set c2=0 where pk=1",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'modifying row');",

			"update t set c2=-1 where pk=1",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'modifying row');",

			"update t set c2=-2 where pk=1",
			"set @Commit4 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit4, '-am', 'modifying row');",

			"delete from t where pk=1",
			"set @Commit5 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit5, '-am', 'modifying row');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit1 and FROM_COMMIT=@Commit0;",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
					{4, 5, 6, nil, nil, nil, "added"},
				},
			},
			{
				// Test case-insensitive table name
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_T WHERE TO_COMMIT=@Commit1 and FROM_COMMIT=@Commit0;",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
					{4, 5, 6, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit2 and FROM_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 2, 0, 1, 2, 3, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_T WHERE TO_COMMIT=@Commit4 and FROM_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 2, -2, 1, 2, 3, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_commit_DIFF_t WHERE TO_COMMIT=@Commit5 and FROM_COMMIT=@Commit4 ORDER BY to_pk;",
				Expected: []sql.Row{
					{nil, nil, nil, 1, 2, -2, "removed"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit5 and FROM_COMMIT=@Commit0 ORDER BY to_pk;",
				Expected: []sql.Row{
					{4, 5, 6, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit5 and FROM_COMMIT=@Commit0 AND from_pk IS NULL;",
				Expected: []sql.Row{
					{4, 5, 6, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit5 and FROM_COMMIT=@Commit3 AND from_pk IS NOT NULL;",
				Expected: []sql.Row{
					{nil, nil, nil, 1, 2, -1, "removed"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_commit_DIFF_t WHERE TO_COMMIT=@Commit5 and FROM_COMMIT=@Commit4 AND to_pk IS NULL;",
				Expected: []sql.Row{
					{nil, nil, nil, 1, 2, -2, "removed"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_commit_DIFF_t WHERE TO_COMMIT=@Commit5 and FROM_COMMIT=@Commit0 AND to_pk IS NOT NULL;",
				Expected: []sql.Row{
					{4, 5, 6, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_commit_DIFF_t WHERE TO_COMMIT=@Commit1 and FROM_COMMIT=@Commit0 AND to_pk = 1;",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
				},
				ExpectedIndexes: []string{"commits_to"},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_commit_DIFF_t WHERE TO_COMMIT=@Commit0 and FROM_COMMIT=@Commit1 AND from_pk = 1;",
				Expected: []sql.Row{
					{nil, nil, nil, 1, 2, 3, "removed"},
				},
				ExpectedIndexes: []string{"commits_from"},
			},
		},
	},
	{
		// When a column is dropped we should see the column's value set to null in that commit
		Name: "schema modification: column drop",
		SetUpScript: []string{
			"set @Commit0 = HASHOF('HEAD');",
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c1;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c2, from_pk, from_c2 FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit1 and FROM_COMMIT=@Commit0 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 3, nil, nil},
					{4, 6, nil, nil},
				},
			},
			{
				Query: "SELECT to_pk, to_c2, from_pk, from_c2 FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit2 and FROM_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 3, 1, 3},
					{4, 6, 4, 6},
				},
			},
		},
	},
	{
		// When a column is dropped and recreated with the same type, we expect it to be included in dolt_diff output
		Name: "schema modification: column drop, recreate with same type",
		SetUpScript: []string{
			"set @Commit0 = HASHOF('HEAD');",
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",

			"alter table t add column c int;",
			"insert into t values (100, 101);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit1 and FROM_COMMIT=@Commit0 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 2, nil, nil, "added"},
					{3, 4, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, from_pk, from_c, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit2 and FROM_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 1, 2, "modified"},
					{3, 3, 4, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit3 and FROM_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{100, 101, nil, nil, "added"},
				},
			},
		},
	},
	{
		// When a column is dropped and another column with the same type is renamed to that name, we expect it to be included in dolt_diff output
		Name: "schema modification: column drop, rename column with same type to same name",
		SetUpScript: []string{
			"set @Commit0 = HASHOF('HEAD');",
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2, 3), (4, 5, 6);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c1;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c1');",

			"alter table t rename column c2 to c1;",
			"insert into t values (100, 101);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'inserting into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit1 and FROM_COMMIT=@Commit0 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, 2, nil, nil, "added"},
					{4, 5, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit2 and FROM_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, 1, 2, "modified"},
					{4, nil, 4, 5, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit3 and FROM_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					// TODO: Missing rows here see TestDiffSystemTable tests
					{100, 101, nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "working, staged, and head commits",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 int);",
			"call dolt_commit('-Am', 'created table');",
			"call dolt_branch('Commit0');",
			"insert into t values (7, 8, 9);",
			"call dolt_commit('-Am', 'insert into table');",
			"call dolt_branch('Commit1')",
			"insert into t values (1, 2, 3);",
			"call dolt_add('.');",
			"insert into t values (4, 5, 6);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT='WORKING' and FROM_COMMIT='HEAD';",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
					{4, 5, 6, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT='WORKING' and FROM_COMMIT='HEAD~';",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
					{4, 5, 6, nil, nil, nil, "added"},
					{7, 8, 9, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT='STAGED' and FROM_COMMIT='HEAD';",
				Expected: []sql.Row{
					{1, 2, 3, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT='WORKING' and FROM_COMMIT='STAGED';",
				Expected: []sql.Row{
					{4, 5, 6, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT='STAGED' and FROM_COMMIT='WORKING';",
				Expected: []sql.Row{
					{nil, nil, nil, 4, 5, 6, "removed"},
				},
			},
			{
				Query: "SELECT to_pk, to_c1, to_c2, from_pk, from_c1, from_c2, diff_type FROM DOLT_COMMIT_DIFF_t AS OF Commit1 WHERE TO_COMMIT='HEAD' and FROM_COMMIT='Commit0';",
				Expected: []sql.Row{
					{7, 8, 9, nil, nil, nil, "added"},
				},
			},
		},
	},
	{
		// When in a detached head mode, dolt_commit_diff should still work, even though it doesn't have a staged root
		Name: "detached head",
		SetUpScript: []string{
			"CREATE TABLE t (pk int primary key, c1 varchar(100));",
			"CALL dolt_commit('-Am', 'create table t');",
			"SET @commit1 = hashof('HEAD');",
			"INSERT INTO t VALUES (1, 'one');",
			"CALL dolt_commit('-Am', 'insert 1');",
			"SET @commit2 = hashof('HEAD');",
			"CALL dolt_tag('v1', @commit2);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "use mydb/v1;",
				Expected: []sql.Row{},
			},
			{
				// With no working set, this query should still compute the diff between two commits
				Query:    "SELECT COUNT(*) AS table_diff_num FROM dolt_commit_diff_t WHERE from_commit=@commit1 AND to_commit=@commit2;",
				Expected: []sql.Row{{1}},
			},
			{
				// With no working set, STAGED should reference the current root of the checked out tag
				Query:    "SELECT COUNT(*) AS table_diff_num FROM dolt_commit_diff_t WHERE from_commit=@commit1 AND to_commit='STAGED';",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		// When a column is dropped and recreated with a different type, we expect only the new column
		// to be included in dolt_commit_diff output, with previous values coerced (with any warnings reported) to the new type
		Name: "schema modification: column drop, recreate with different type that can be coerced (int -> string)",
		SetUpScript: []string{
			"set @Commit0 = HASHOF('HEAD');",
			"create table t (pk int primary key, c int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",

			"alter table t add column c varchar(20);",
			"insert into t values (100, '101');",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 're-adding column c');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit1 and FROM_COMMIT=@Commit0 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, "2", nil, nil, "added"},
					{3, "4", nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit2 and FROM_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, 1, "2", "modified"},
					{3, nil, 3, "4", "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit3 and FROM_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{100, "101", nil, nil, "added"},
				},
			},
		},
	},
	{
		Name: "schema modification: column drop, recreate with different type that can't be coerced (string -> int)",
		SetUpScript: []string{
			"set @Commit0 = HASHOF('HEAD');",
			"create table t (pk int primary key, c varchar(20));",
			"call dolt_add('.')",
			"insert into t values (1, 'two'), (3, 'four');",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop column c;",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping column c');",

			"alter table t add column c int;",
			"insert into t values (100, 101);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 're-adding column c');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit1 and FROM_COMMIT=@Commit0 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, nil, nil, "added"},
					{3, nil, nil, nil, "added"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit2 and FROM_COMMIT=@Commit1 ORDER BY to_pk;",
				Expected: []sql.Row{
					{1, nil, 1, nil, "modified"},
					{3, nil, 3, nil, "modified"},
				},
			},
			{
				Query: "SELECT to_pk, to_c, from_pk, from_c, diff_type FROM DOLT_COMMIT_DIFF_t WHERE TO_COMMIT=@Commit3 and FROM_COMMIT=@Commit2 ORDER BY to_pk;",
				Expected: []sql.Row{
					{100, 101, nil, nil, "added"},
				},
			},
			{
				Query:                           "select * from dolt_commit_diff_t where to_commit=@Commit3 and from_commit=@Commit1;",
				ExpectedWarning:                 1105,
				ExpectedWarningsCount:           2,
				ExpectedWarningMessageSubstring: "unable to coerce value from field",
				SkipResultsCheck:                true,
			},
		},
	},
	{
		Name: "schema modification: primary key change",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"alter table t drop primary key;",
			"insert into t values (5, 6);",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping primary key');",

			"alter table t add primary key (c1);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-am', 'adding primary key');",

			"insert into t values (7, 8);",
			"set @Commit4 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit4, '-am', 'adding more data');",

			"update t set pk = 10 where c1 = 2;",
			"CALL DOLT_COMMIT_HASH_OUT(@nonKeyUpdate, '-am', 'updating a non-key column');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM dolt_commit_diff_t WHERE from_commit=@Commit4 AND to_commit=@nonKeyUpdate;",
				Expected: []sql.Row{{10, 2, 1, 2, "modified"}},
			},
			{
				Query:                           "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM dolt_commit_diff_t WHERE from_commit=@Commit1 AND to_commit=@Commit2 ORDER BY diff_type, COALESCE(to_pk, from_pk);",
				ExpectedWarning:                 1105,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "no common key column exists",
				Expected:                        []sql.Row{{1, 2, nil, nil, "added"}, {3, 4, nil, nil, "added"}, {5, 6, nil, nil, "added"}, {nil, nil, 1, 2, "removed"}, {nil, nil, 3, 4, "removed"}},
			},
			{
				Query:    "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM dolt_commit_diff_t WHERE from_commit=@Commit1 AND to_commit=@Commit4;",
				Expected: []sql.Row{{5, 6, nil, nil, "added"}, {7, 8, nil, nil, "added"}},
			},
			{
				Query:    "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_commit_DIFF_t where from_commit=@Commit3 and to_commit=@Commit4;",
				Expected: []sql.Row{{7, 8, nil, nil, "added"}},
			},
		},
	},
	{
		Name: "added and dropped table",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2), (3, 4);",
			"set @Commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit1, '-am', 'creating table t');",

			"drop table t",
			"set @Commit2 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit2, '-am', 'dropping table');",

			"create table unrelated (a int primary key);",
			"set @Commit3 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit3, '-Am', 'created unrelated table');",

			"create table t (pk int primary key, c1 int);",
			"call dolt_add('.')",
			"insert into t values (1, 2);",
			"set @Commit4 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@Commit4, '-Am', 'recreating table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:                           "select * from dolt_commit_diff_t where from_commit=@Commit2 and to_commit=@Commit3;",
				ExpectedWarning:                 1105,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "cannot render full diff between commits",
				Expected:                        []sql.Row{},
			},
			{
				Query:                           "select * from dolt_commit_diff_t where from_commit=@Commit3 and to_commit=@Commit3;",
				ExpectedWarning:                 1105,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "cannot render full diff between commits",
				Expected:                        []sql.Row{},
			},
			{
				Query:    "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_commit_DIFF_t where from_commit=@Commit3 and to_commit=@Commit4;",
				Expected: []sql.Row{{1, 2, nil, nil, "added"}},
			},
			{
				Query:    "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM DOLT_commit_DIFF_t where from_commit=@Commit1 and to_commit=@Commit4;",
				Expected: []sql.Row{{nil, nil, 3, 4, "removed"}},
			},
		},
	},
	{
		// Test a LEFT JOIN to exercise the case where the CommitDiffIterator
		// must reload its partitions multiple times while executing the join.
		Name: "Left outer join on dolt_commit_diff",
		SetUpScript: []string{
			"CREATE TABLE t (pk int primary key, c1 varchar(100));",
			"CALL DOLT_COMMIT('-Am', 'Create table t on main');",
			"INSERT INTO t VALUES (1, 'one'), (2, 'two');",
			"CALL DOLT_COMMIT('-Am', 'Adding two rows to t on main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT * from t LEFT JOIN (SELECT from_pk, from_c1 from dolt_commit_diff_t where from_commit = HASHOF('HEAD~') and to_commit = HASHOF('HEAD')) as dt on 1 = 1;",
				Expected: []sql.Row{
					{1, "one", interface{}(nil), interface{}(nil)},
					{1, "one", interface{}(nil), interface{}(nil)},
					{2, "two", interface{}(nil), interface{}(nil)},
					{2, "two", interface{}(nil), interface{}(nil)},
				},
			},
		},
	},
	{
		Name: "dolt_commit_diff filtered by subqueries",
		SetUpScript: []string{
			"CREATE TABLE t (pk int primary key, c1 varchar(100));",
			"INSERT INTO t VALUES (1, 'a');",
			"CALL DOLT_COMMIT('-Am', 'base');",
			"UPDATE t SET c1 = 'b' WHERE pk = 1;",
			"CALL DOLT_COMMIT('-am', 'change');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT to_pk FROM dolt_commit_diff_t WHERE to_commit = (SELECT commit_hash FROM dolt_log ORDER BY date DESC LIMIT 1) AND from_commit = (SELECT commit_hash FROM dolt_log ORDER BY date DESC LIMIT 1 OFFSET 1);",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT d.to_pk FROM dolt_commit_diff_t d WHERE d.to_commit = (SELECT commit_hash FROM dolt_log ORDER BY date DESC LIMIT 1) AND d.from_commit = HASHOF('HEAD~');",
				Expected: []sql.Row{{1}},
			},
			{
				Query:       "SELECT to_pk FROM dolt_commit_diff_t WHERE to_commit = (SELECT commit_hash FROM dolt_log) AND from_commit = HASHOF('HEAD~');",
				ExpectedErr: sql.ErrExpectedSingleRow,
			},
			{
				Query:    "SELECT to_pk FROM dolt_commit_diff_t WHERE to_commit = (SELECT commit_hash FROM dolt_log WHERE 1 = 0) AND from_commit = HASHOF('HEAD~');",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name:        "filtering commit diffs on a new key column returns all rows",
		SetUpScript: addedPrimaryKeyColumnScript(),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT diff_type, from_a, from_v, to_a, to_v, to_c FROM dolt_commit_diff_t WHERE to_commit = @keyChanged AND from_commit = @beforeKeyChange ORDER BY to_a;",
				Expected: []sql.Row{{"modified", 1, 10, 1, 11, 0}, {"modified", 2, 20, 2, 20, 0}},
			},
			{
				Query:    "SELECT diff_type, from_a, from_v, to_a, to_v, to_c FROM dolt_commit_diff_t WHERE to_commit = @keyChanged AND from_commit = @beforeKeyChange AND to_c = 0 ORDER BY to_a;",
				Expected: []sql.Row{{"modified", 1, 10, 1, 11, 0}, {"modified", 2, 20, 2, 20, 0}},
			},
		},
	},
}

var SchemaDiffTableFunctionScriptTests = []queries.ScriptTest{
	{
		Name: "basic schema changes",
		SetUpScript: []string{
			"create table employees (pk int primary key, name varchar(50));",
			"create table vacations (pk int primary key, name varchar(50));",
			"call dolt_add('.');",
			"set @Commit0 = '';",
			"call dolt_commit_hash_out(@Commit0, '-am', 'commit 0');",

			"call dolt_checkout('-b', 'branch1');",
			"create table inventory (pk int primary key, name varchar(50), quantity int);",
			"drop table employees;",
			"rename table vacations to trips;",
			"call dolt_add('.');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'commit 1');",
			"call dolt_tag('tag1');",

			"call dolt_checkout('-b', 'branch2');",
			"alter table inventory drop column quantity, add column color varchar(10);",
			"call dolt_add('.');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-m', 'commit 2');",
			"call dolt_tag('tag2');",

			"call dolt_checkout('-b', 'branch3');",
			"insert into inventory values (1, 2, 3);",
			"call dolt_add('.');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-m', 'commit 3');",
			"call dolt_tag('tag3');",
		},
		Assertions: []queries.ScriptTestAssertion{
			// Error cases
			{
				Query:          "select * from dolt_schema_diff();",
				ExpectedErrStr: "function 'dolt_schema_diff' expected 1 to 3 arguments, 0 received",
			},
			{
				Query:          "select * from dolt_schema_diff('HEAD');",
				ExpectedErrStr: "Invalid argument to dolt_schema_diff: There are less than 2 arguments present, and the first does not contain '..'",
			},
			{
				Query:          "select * from dolt_schema_diff(@Commit1);",
				ExpectedErrStr: "Invalid argument to dolt_schema_diff: There are less than 2 arguments present, and the first does not contain '..'",
			},
			{
				Query:          "select * from dolt_schema_diff('branc1');",
				ExpectedErrStr: "Invalid argument to dolt_schema_diff: There are less than 2 arguments present, and the first does not contain '..'",
			},
			{
				Query:          "select * from dolt_schema_diff('tag1');",
				ExpectedErrStr: "Invalid argument to dolt_schema_diff: There are less than 2 arguments present, and the first does not contain '..'",
			},
			{
				Query:          "select * from dolt_schema_diff('HEAD', '');",
				ExpectedErrStr: "expected strings for from and to revisions, got: HEAD, ",
			},
			{
				Query:          "select * from dolt_schema_diff('tag1', '');",
				ExpectedErrStr: "expected strings for from and to revisions, got: tag1, ",
			},
			{
				Query:          "select * from dolt_schema_diff('HEAD', 'inventory');",
				ExpectedErrStr: "branch not found: inventory",
			},
			{
				Query:          "select * from dolt_schema_diff('inventory');",
				ExpectedErrStr: "Invalid argument to dolt_schema_diff: There are less than 2 arguments present, and the first does not contain '..'",
			},
			{
				Query:          "select * from dolt_schema_diff('tag3', 'tag4');",
				ExpectedErrStr: "branch not found: tag4",
			},
			{
				Query:          "select * from dolt_schema_diff('tag3', 'tag4', 'inventory');",
				ExpectedErrStr: "branch not found: tag4",
			},
			// Empty diffs due to same refs
			{
				Query:    "select * from dolt_schema_diff('HEAD', 'HEAD');",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff(@Commit1, @Commit1);",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff('branch1', 'branch1');",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff('tag1', 'tag1');",
				Expected: []sql.Row{},
			},
			// Empty diffs due to fake table
			{
				Query:    "select * from dolt_schema_diff(@Commit1, @Commit2, 'fake-table');",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff('tag1', 'tag2', 'fake-table');",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff('branch1', 'branch2', 'fake-table');",
				Expected: []sql.Row{},
			},
			// Empty diffs due to no changes between different commits
			{
				Query:    "select * from dolt_schema_diff(@Commit2, @Commit3);",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff(@Commit2, @Commit3, 'inventory');",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff('tag2', 'tag3');",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff('tag2', 'tag3', 'inventory');",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff('branch2', 'branch3');",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_schema_diff('branch2', 'branch3', 'inventory');",
				Expected: []sql.Row{},
			},
			// Compare diffs where between from and to where: tables are added, tables are dropped, tables are renamed
			{
				Query: "select * from dolt_schema_diff(@Commit0, @Commit1);",
				Expected: []sql.Row{
					{"employees", "", "CREATE TABLE `employees` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", ""},
					{"", "inventory", "", "CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{"vacations", "trips", "CREATE TABLE `vacations` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", "CREATE TABLE `trips` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit1, @Commit0);",
				Expected: []sql.Row{
					{"inventory", "", "CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", ""},
					{"", "employees", "", "CREATE TABLE `employees` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
					{"trips", "vacations", "CREATE TABLE `trips` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", "CREATE TABLE `vacations` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
			// Compare diffs with explicit table names
			{
				Query: "select * from dolt_schema_diff(@Commit0, @Commit1, 'employees');",
				Expected: []sql.Row{
					{"employees", "", "CREATE TABLE `employees` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", ""},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit1, @Commit0, 'employees');",
				Expected: []sql.Row{
					{"", "employees", "", "CREATE TABLE `employees` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit0, @Commit1, 'inventory');",
				Expected: []sql.Row{
					{"", "inventory", "", "CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit1, @Commit0, 'inventory');",
				Expected: []sql.Row{
					{"inventory", "", "CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", ""},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit0, @Commit1, 'trips');",
				Expected: []sql.Row{
					{"vacations", "trips", "CREATE TABLE `vacations` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", "CREATE TABLE `trips` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit1, @Commit0, 'trips');",
				Expected: []sql.Row{
					{"trips", "vacations", "CREATE TABLE `trips` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", "CREATE TABLE `vacations` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit0, @Commit1, 'vacations');",
				Expected: []sql.Row{
					{"vacations", "trips", "CREATE TABLE `vacations` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", "CREATE TABLE `trips` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit1, @Commit0, 'vacations');",
				Expected: []sql.Row{
					{"trips", "vacations", "CREATE TABLE `trips` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;", "CREATE TABLE `vacations` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"},
				},
			},
			// Compare two different commits, get expected results
			{
				Query: "select * from dolt_schema_diff(@Commit1, @Commit2);",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit1, @Commit2, 'inventory');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('branch1', 'branch2');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('branch1..branch2');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('branch1...branch2');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('branch1', 'branch2', 'inventory');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('tag1', 'tag2');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('tag1..tag2');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('tag1...tag2');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('tag1', 'tag2', 'inventory');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			// Swap the order of the refs, get opposite diff
			{
				Query: "select * from dolt_schema_diff(@Commit2, @Commit1);",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff(@Commit2, @Commit1, 'inventory');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('branch2', 'branch1');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('branch2', 'branch1', 'inventory');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('tag2', 'tag1');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
			{
				Query: "select * from dolt_schema_diff('tag2', 'tag1', 'inventory');",
				Expected: []sql.Row{
					{
						"inventory",
						"inventory",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `color` varchar(10),\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
						"CREATE TABLE `inventory` (\n  `pk` int NOT NULL,\n  `name` varchar(50),\n  `quantity` int,\n  PRIMARY KEY (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					},
				},
			},
		},
	},
	{
		Name: "prepared table functions",
		SetUpScript: []string{
			"create table t1 (a int primary key)",
			"insert into t1 values (0), (1)",
			"call dolt_add('.');",
			"set @Commit0 = '';",
			"call dolt_commit_hash_out(@Commit0, '-am', 'commit 0');",
			//
			"alter table t1 add column b int default 1",
			"call dolt_add('.');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'commit 1');",
			//
			"create table t2 (a int primary key)",
			"insert into t2 values (0), (1)",
			"insert into t1 values (2,2), (3,2)",
			"call dolt_add('.');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'commit 2');",
			//
			"prepare sch_diff from 'select count(*) from dolt_schema_diff(?,?,?)'",
			"prepare diff_stat from 'select count(*) from dolt_diff_stat(?,?,?)'",
			"prepare diff_sum from 'select count(*) from dolt_diff_summary(?,?,?)'",
			//"prepare table_diff from 'select * from dolt_diff(?,?,?)'",
			"prepare patch from 'select count(*) from dolt_schema_diff(?,?,?)'",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "set @t1_name = 't1';",
			},
			{
				Query:    "execute sch_diff using @Commit0, @Commit1, @t1_name",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "execute diff_stat using @Commit1, @Commit2, @t1_name",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "execute diff_sum using @Commit1, @Commit2, @t1_name",
				Expected: []sql.Row{{1}},
			},
			//{
			//	Query:    "execute table_diff using @Commit2, @Commit2, @t1_name",
			//	Expected: []sql.Row{},
			//},
			{
				Query:    "execute patch using @Commit0, @Commit1, @t1_name",
				Expected: []sql.Row{{1}},
			},
		},
	},
}

var DoltDatabaseCollationScriptTests = []queries.ScriptTest{
	{
		Name:        "can't use __DATABASE__ prefix in table names",
		SetUpScript: []string{},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "create table __DATABASE__t(i int);",
				ExpectedErrStr: "Invalid table name __DATABASE__t. Table names beginning with `__DATABASE__` are reserved for internal use",
			},
		},
	},
	{
		Name:        "db collation change with dolt_add('.')",
		SetUpScript: []string{},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_status",
				Expected: []sql.Row{},
			},
			{
				Query:    "select commit_hash, table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{},
			},

			{
				Query: "alter database mydb collate utf8mb4_spanish_ci",
				Expected: []sql.Row{
					{gmstypes.NewOkResult(1)},
				},
			},
			{
				Query: "select * from dolt_status",
				Expected: []sql.Row{
					{"__DATABASE__mydb", byte(0), "modified"},
				},
			},
			{
				Query: "select commit_hash, table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{
					{"WORKING", "__DATABASE__mydb", false, true},
				},
			},

			{
				Query: "call dolt_add('.')",
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query: "select * from dolt_status",
				Expected: []sql.Row{
					{"__DATABASE__mydb", byte(1), "modified"},
				},
			},
			{
				Query: "select commit_hash, table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{
					{"STAGED", "__DATABASE__mydb", false, true},
				},
			},
			{
				Query: "select message from dolt_log",
				Expected: []sql.Row{
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},

			{
				Query:            "call dolt_commit('-m', 'db collation changed')",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from dolt_status",
				Expected: []sql.Row{},
			},
			{
				Query: "select table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{
					{"__DATABASE__mydb", false, true},
				},
			},
			{
				Query: "select message from dolt_log",
				Expected: []sql.Row{
					{"db collation changed"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
		},
	},
	{
		Name:        "db collation change with dolt_add('__DATABASE__mydb')",
		SetUpScript: []string{},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_status",
				Expected: []sql.Row{},
			},
			{
				Query:    "select commit_hash, table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{},
			},

			{
				Query: "alter database mydb collate utf8mb4_spanish_ci",
				Expected: []sql.Row{
					{gmstypes.NewOkResult(1)},
				},
			},
			{
				Query: "select * from dolt_status",
				Expected: []sql.Row{
					{"__DATABASE__mydb", byte(0), "modified"},
				},
			},
			{
				Query: "select commit_hash, table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{
					{"WORKING", "__DATABASE__mydb", false, true},
				},
			},

			{
				Query: "call dolt_add('__DATABASE__mydb')",
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query: "select * from dolt_status",
				Expected: []sql.Row{
					{"__DATABASE__mydb", byte(1), "modified"},
				},
			},
			{
				Query: "select commit_hash, table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{
					{"STAGED", "__DATABASE__mydb", false, true},
				},
			},
			{
				Query: "select message from dolt_log",
				Expected: []sql.Row{
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},

			{
				Query:            "call dolt_commit('-m', 'db collation changed')",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from dolt_status",
				Expected: []sql.Row{},
			},
			{
				Query: "select table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{
					{"__DATABASE__mydb", false, true},
				},
			},
			{
				Query: "select message from dolt_log",
				Expected: []sql.Row{
					{"db collation changed"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
		},
	},
	{
		Name:        "db collation change with dolt_commit('-Am', '')",
		SetUpScript: []string{},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_status",
				Expected: []sql.Row{},
			},
			{
				Query:    "select commit_hash, table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{},
			},

			{
				Query: "alter database mydb collate utf8mb4_spanish_ci",
				Expected: []sql.Row{
					{gmstypes.NewOkResult(1)},
				},
			},
			{
				Query: "select * from dolt_status",
				Expected: []sql.Row{
					{"__DATABASE__mydb", byte(0), "modified"},
				},
			},
			{
				Query: "select commit_hash, table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{
					{"WORKING", "__DATABASE__mydb", false, true},
				},
			},
			{
				Query: "select message from dolt_log",
				Expected: []sql.Row{
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},

			{
				Query:            "call dolt_commit('-Am', 'db collation changed')",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from dolt_status",
				Expected: []sql.Row{},
			},
			{
				Query: "select table_name, data_change, schema_change from dolt_diff",
				Expected: []sql.Row{
					{"__DATABASE__mydb", false, true},
				},
			},
			{
				Query: "select message from dolt_log",
				Expected: []sql.Row{
					{"db collation changed"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
		},
	},
	{
		Name: "db collation hard reset",
		SetUpScript: []string{
			"alter database mydb collate utf8mb4_spanish_ci",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_status;",
				Expected: []sql.Row{
					{"__DATABASE__mydb", byte(0), "modified"},
				},
			},
			{
				Query: "call dolt_reset('--hard');",
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query:    "select * from dolt_status;",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "db collation with branch",
		SetUpScript: []string{
			"call dolt_checkout('-b', 'other');",
			"alter database mydb collate utf8mb4_spanish_ci;",
			"call dolt_commit('-Am', 'db collation');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "show create database mydb;",
				Expected: []sql.Row{
					{"mydb", "CREATE DATABASE `mydb` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_spanish_ci */"},
				},
			},
			{
				Query:            "call dolt_checkout('main');",
				SkipResultsCheck: true,
			},
			{
				Query: "show create database mydb;",
				Expected: []sql.Row{
					{"mydb", "CREATE DATABASE `mydb` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin */"},
				},
			},
		},
	},
	{
		Name: "db collation with ff merge",
		SetUpScript: []string{
			"call dolt_checkout('-b', 'other');",
			"alter database mydb collate utf8mb4_spanish_ci;",
			"call dolt_commit('-Am', 'db collation');",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "show create database mydb;",
				Expected: []sql.Row{
					{"mydb", "CREATE DATABASE `mydb` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin */"},
				},
			},
			{
				Query:            "call dolt_merge('other');",
				SkipResultsCheck: true,
			},
			{
				Query: "show create database mydb;",
				Expected: []sql.Row{
					{"mydb", "CREATE DATABASE `mydb` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_spanish_ci */"},
				},
			},
		},
	},
	{
		Name: "db collation merge conflict",
		SetUpScript: []string{
			"call dolt_branch('other');",
			"alter database mydb collate utf8mb4_spanish_ci;",
			"call dolt_commit('-Am', 'main collation');",
			"call dolt_checkout('other');",
			"alter database mydb collate utf8mb4_danish_ci;",
			"call dolt_commit('-Am', 'main collation');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_merge('main');",
				ExpectedErrStr: "database collation conflict, please resolve manually. ours: utf8mb4_danish_ci, theirs: utf8mb4_spanish_ci",
			},
		},
	},
}

type systabScript struct {
	name    string
	setup   []string
	queries []systabQuery
}

type systabQuery struct {
	query string
	exp   []sql.Row
	skip  bool
}

var systabSetup = []string{
	"create table xy (x int primary key, y varchar(20));",
	"insert into xy values (0, 'row 0'), (1, 'row 1'), (2, 'row 2'), (3, 'row 3'), (4, 'row 4');",
	"call dolt_add('.');",
	"call dolt_commit('-m', 'commit 0');",
	"update xy set y = y+1 where x < 10",
	"insert into xy values (20, 'row 20'), (21, 'row 21'), (22, 'row 22'), (23, 'row 23'), (24, 'row 24');",
	"call dolt_add('.');",
	"call dolt_commit('-m', 'commit 1');",
	"update xy set y = y+1 where x > 10 and x < 30",
	"insert into xy values (40, 'row 40'), (41, 'row 41'), (42, 'row 42'), (43, 'row 43'), (44, 'row 44');",
	"call dolt_add('.');",
	"call dolt_commit('-m', 'commit 2');",
	"update xy set y = y+1 where x > 30 and x < 50",
	"insert into xy values (60, 'row 60'), (61, 'row 61'), (62, 'row 62'), (63, 'row 63'), (64, 'row 64');",
	"call dolt_add('.');",
	"call dolt_commit('-m', 'commit 3');",
	"update xy set y = y+1 where x > 50 and x < 70",
	"insert into xy values (80, 'row 80'), (81, 'row 81'), (82, 'row 82'), (83, 'row 83'), (84, 'row 84');",
	"call dolt_add('.');",
	"call dolt_commit('-m', 'commit 4');",
}

var SystemTableIndexTests = []systabScript{
	{
		name: "systab benchmarks",
		setup: append(systabSetup,
			"set @commit = (select commit_hash from dolt_log where message = 'commit 2');",
		),
		queries: []systabQuery{
			{
				query: "select from_x, to_x from dolt_diff_xy where to_commit = @commit;",
				exp:   []sql.Row{{20, 20}, {21, 21}, {22, 22}, {23, 23}, {24, 24}, {nil, 40}, {nil, 41}, {nil, 42}, {nil, 43}, {nil, 44}},
			},
			{
				query: "select from_x, to_x from dolt_diff_xy where from_commit = @commit;",
				exp:   []sql.Row{{40, 40}, {41, 41}, {42, 42}, {43, 43}, {44, 44}, {nil, 60}, {nil, 61}, {nil, 62}, {nil, 63}, {nil, 64}},
			},
			{
				query: "select count(*) from dolt_diff where commit_hash = @commit;",
				exp:   []sql.Row{{1}},
			},
			{
				query: "select count(*) from dolt_history_xy where commit_hash = @commit;",
				exp:   []sql.Row{{15}},
			},
			{
				query: "select count(*) from dolt_log where commit_hash = @commit;",
				exp:   []sql.Row{{1}},
			},
			{
				query: "select count(*) from dolt_commits where commit_hash = @commit;",
				exp:   []sql.Row{{1}},
			},
			{
				query: "select count(*) from dolt_commit_ancestors where commit_hash = @commit;",
				exp:   []sql.Row{{1}},
			},
			{
				query: "select count(*) from dolt_diff_xy join dolt_log on commit_hash = to_commit",
				exp:   []sql.Row{{45}},
			},
			{
				query: "select count(*) from dolt_diff_xy join dolt_log on commit_hash = from_commit",
				exp:   []sql.Row{{45}},
			},
			{
				query: "select count(*) from dolt_blame_xy",
				exp:   []sql.Row{{25}},
			},
			{
				query: `SELECT count(*)
           FROM dolt_commits as cm
           JOIN dolt_commit_ancestors as an
           ON cm.commit_hash = an.parent_hash
           ORDER BY cm.date, cm.message asc`,
				exp: []sql.Row{{5}},
			},
			{
				query: "select count(*) /*+ JOIN_ORDER(a,b) */ from dolt_diff_xy a join xy b on x = to_x",
				exp:   []sql.Row{{45}},
			},
			{
				query: "select count(*) /*+ JOIN_ORDER(b,a) */ from dolt_diff_xy a join xy b on x = to_x",
				exp:   []sql.Row{{45}},
			},
		},
	},
	{
		name: "required index lookup in join",
		setup: append(systabSetup,
			"set @tag_head = hashof('main^');",
			"call dolt_tag('t1', concat(@tag_head, '^'));",
		),
		queries: []systabQuery{
			{
				query: `
select /*+ HASH_JOIN(t,cd) */ distinct t.tag_name
from dolt_tags t
left join dolt_commit_diff_xy cd
    on cd.to_commit = t.tag_name and
       cd.from_commit = concat(t.tag_name, '^')`,
				exp: []sql.Row{{"t1"}},
			},
		},
	},
	{
		name: "commit indexing edge cases",
		setup: append(systabSetup,
			"call dolt_checkout('-b', 'feat');",
			"call dolt_commit('--allow-empty', '-m', 'feat commit 1');",
			"call dolt_commit('--allow-empty', '-m', 'feat commit 2');",
			"call dolt_checkout('main');",
			"update xy set y = y+1 where x > 70 and x < 90;",
			"set @commit = (select commit_hash from dolt_log where message = 'commit 1');",
			"set @root_commit = (select commit_hash from dolt_log where message = 'Initialize data repository');",
			"set @feat_head = hashof('feat');",
			"set @feat_head1 = hashof('feat~');",
		),
		queries: []systabQuery{
			{
				query: "select from_x, to_x from dolt_diff_xy where to_commit = 'WORKING';",
				exp:   []sql.Row{{80, 80}, {81, 81}, {82, 82}, {83, 83}, {84, 84}},
			},
			{
				query: "select * from dolt_diff_xy where from_commit = @feat_head1;",
				exp:   []sql.Row{},
			},
			{
				query: "select * from dolt_diff_xy where from_commit = 'WORKING';",
				exp:   []sql.Row{},
			},
			{
				query: "select count(*) from dolt_diff where commit_hash = 'WORKING';",
				exp:   []sql.Row{{1}},
			},
			{
				query: "select count(*) from dolt_history_xy where commit_hash = 'WORKING';",
				exp:   []sql.Row{{0}},
			},
			{
				query: "select count(*) from dolt_commit_ancestors where commit_hash = 'WORKING';",
				exp:   []sql.Row{{0}},
			},
			{
				query: "select sum(to_x) from dolt_diff_xy where to_commit in (@commit, 'WORKING');",
				exp:   []sql.Row{{530.0}},
			},
			{
				// TODO from_commit optimization
				query: "select sum(to_x) from dolt_diff_xy where from_commit in (@commit, 'WORKING');",
				exp:   []sql.Row{{320.0}},
			},
			{
				query: "select count(*) from dolt_diff where commit_hash in (@commit, 'WORKING');",
				exp:   []sql.Row{{2}},
			},
			{
				query: "select sum(x) from dolt_history_xy where commit_hash in (@commit, 'WORKING');",
				exp:   []sql.Row{{120.0}},
			},
			{
				// init commit has nil ancestor
				query: "select count(*) from dolt_commit_ancestors where commit_hash in (@commit, @root_commit);",
				exp:   []sql.Row{{2}},
			},
			{
				query: "select count(*) from dolt_log where commit_hash in (@commit, @root_commit);",
				exp:   []sql.Row{{2}},
			},
			{
				// log table cannot access commits is feature branch
				query: "select count(*) from dolt_log where commit_hash = @feat_head;",
				exp:   []sql.Row{{0}},
			},
			{
				// commit table can access all commits
				query: "select count(*) from dolt_commits where commit_hash = @feat_head;",
				exp:   []sql.Row{{1}},
			},
			{
				query: "select count(*) from dolt_commits where commit_hash in (@commit, @root_commit);",
				exp:   []sql.Row{{2}},
			},
			// unknown
			{
				query: "select from_x, to_x from dolt_diff_xy where to_commit = 'unknown';",
				exp:   []sql.Row{},
			},
			{
				query: "select * from dolt_diff_xy where from_commit = 'unknown';",
				exp:   []sql.Row{},
			},
			{
				query: "select * from dolt_diff where commit_hash = 'unknown';",
				exp:   []sql.Row{},
			},
			{
				query: "select * from dolt_history_xy where commit_hash = 'unknown';",
				exp:   []sql.Row{},
			},
			{
				query: "select * from dolt_commit_ancestors where commit_hash = 'unknown';",
				exp:   []sql.Row{},
			},
		},
	},
	{
		name: "empty log table",
		setup: []string{
			"create table xy (x int primary key, y int)",
		},
		queries: []systabQuery{
			{
				query: "select count(*) from dolt_log as dc join dolt_commit_ancestors as dca on dc.commit_hash = dca.commit_hash;",
				exp:   []sql.Row{{1}},
			},
		},
	},
	{
		name: "from_commit with children at multiple heights",
		setup: []string{
			"create table x (x int primary key)",
			"call dolt_add('.');",
			"call dolt_commit_hash_out(@m1h1, '-am', 'main 1');",
			"insert into x values (1),(2);",
			"call dolt_commit_hash_out(@m2h2, '-am', 'main 2');",
			"call dolt_checkout('-b', 'other');",
			"call dolt_reset('--hard', @m1h1);",
			"insert into x values (3),(4);",
			"call dolt_commit_hash_out(@o1h2, '-am', 'other 1');",
			"insert into x values (5),(6);",
			"call dolt_commit_hash_out(@o2h3, '-am', 'other 2');",
			"call dolt_merge('main');",
			"set @o3h4 = hashof('head~');",
			"call dolt_checkout('main');",
			"insert into x values (7),(8);",
			"call dolt_commit_hash_out(@m32h3, '-am', 'main 3');",
			"call dolt_merge('other');",
			"set @m4h5 = hashof('head~');",
		},
		queries: []systabQuery{
			{
				query: "select count(*) from dolt_diff_x where from_commit = @m2h2",
				exp:   []sql.Row{{6}},
			},
		},
	},
	{
		name: "indexes work when table doesn't exist on one branch",
		setup: []string{
			"call dolt_checkout('-b', 'mod')",
			"create table newTable(id int)",
			"call dolt_add('newTable')",
			"call dolt_commit('-am', 'added new table')",
		},
		queries: []systabQuery{
			{
				query: "select count(*) from dolt_diff('main', 'mod', 'newTable') where to_commit='def'",
				exp:   []sql.Row{{0}},
			},
			{
				query: "select count(*) from dolt_diff('mod', 'main', 'newTable') where to_commit='def'",
				exp:   []sql.Row{{0}},
			},
		},
	},
}

var QueryDiffTableScriptTests = []queries.ScriptTest{
	{
		Name: "basic query diff tests",
		SetUpScript: []string{
			"create table t (i int primary key, j int);",
			"insert into t values (1, 1), (2, 2), (3, 3);",
			"create table tt (i int primary key, j int);",
			"insert into tt values (10, 10), (20, 20), (30, 30);",
			"call dolt_add('.');",
			"call dolt_commit('-m', 'first');",
			"call dolt_branch('other');",
			"update t set j = 10 where i = 2;",
			"delete from t where i = 3;",
			"insert into t values (4, 4);",
			"call dolt_add('.');",
			"call dolt_commit('-m', 'second');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "select * from dolt_query_diff();",
				ExpectedErrStr: "function 'dolt_query_diff' expected 2 arguments, 0 received",
			},
			{
				Query:          "select * from dolt_query_diff('selectsyntaxerror', 'selectsyntaxerror');",
				ExpectedErrStr: "syntax error at position 18 near 'selectsyntaxerror'",
			},
			{
				Query:          "select * from dolt_query_diff('', '');",
				ExpectedErrStr: "query must be a SELECT statement",
			},
			{
				Query:          "select * from dolt_query_diff('create table tt (i int)', 'create table ttt (j int)');",
				ExpectedErrStr: "query must be a SELECT statement",
			},
			{
				Query:          "select * from dolt_query_diff('select * from missingtable', '');",
				ExpectedErrStr: "table not found: missingtable",
			},
			{
				Query: "select * from dolt_query_diff('select * from t as of other', 'select * from t as of head');",
				Expected: []sql.Row{
					{2, 2, 2, 10, "modified"},
					{3, 3, nil, nil, "deleted"},
					{nil, nil, 4, 4, "added"},
				},
			},
			{
				Query: "select * from dolt_query_diff('select * from t as of head', 'select * from t as of other');",
				Expected: []sql.Row{
					{2, 10, 2, 2, "modified"},
					{nil, nil, 3, 3, "added"},
					{4, 4, nil, nil, "deleted"},
				},
			},
			{
				Query: "select * from dolt_query_diff('select * from t as of other where i = 2', 'select * from t as of head where i = 2');",
				Expected: []sql.Row{
					{2, 2, 2, 10, "modified"},
				},
			},
			{
				Query: "select * from dolt_query_diff('select * from t as of other where i < 2', 'select * from t as of head where i > 2');",
				Expected: []sql.Row{
					{1, 1, nil, nil, "deleted"},
					{nil, nil, 4, 4, "added"},
				},
			},
			{
				Query: "select * from dolt_query_diff('select * from t', 'select * from tt');",
				Expected: []sql.Row{
					{1, 1, nil, nil, "deleted"},
					{2, 10, nil, nil, "deleted"},
					{4, 4, nil, nil, "deleted"},
					{nil, nil, 10, 10, "added"},
					{nil, nil, 20, 20, "added"},
					{nil, nil, 30, 30, "added"},
				},
			},
		},
	},
	{
		Name: "dolt_diff_summary respects dolt_ignore: basic ignore functionality",
		SetUpScript: []string{
			"CREATE TABLE ignored_table (pk int primary key, c1 int);",
			"CREATE TABLE not_ignored_table (pk int primary key, c1 int);",
			"CALL DOLT_ADD('.')",
			"CALL DOLT_COMMIT('-m', 'add tables');",
			"INSERT INTO dolt_ignore VALUES ('ignored_table2', true);",
			"CREATE TABLE ignored_table2 (pk int primary key, c2 int);",
			"CREATE TABLE not_ignored_table2 (pk int primary key, c2 int);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_summary('HEAD', 'WORKING');",
				Expected: []sql.Row{{2}}, // dolt_ignore and not_ignored_table2 should appear
			},
			{
				Query:    "SELECT to_table_name FROM dolt_diff_summary('HEAD', 'WORKING') ORDER BY to_table_name;",
				Expected: []sql.Row{{"dolt_ignore"}, {"not_ignored_table2"}},
			},
		},
	},
	{
		Name: "dolt_diff_summary respects dolt_ignore: wildcard patterns",
		SetUpScript: []string{
			"CREATE TABLE initial_table (pk int primary key);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'initial');",
			"INSERT INTO dolt_ignore VALUES ('temp_*', true);",
			"CREATE TABLE temp_table1 (pk int primary key);",
			"CREATE TABLE temp_table2 (pk int primary key);",
			"CREATE TABLE regular_table (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_summary('HEAD', 'WORKING');",
				Expected: []sql.Row{{2}}, // dolt_ignore and regular_table should appear
			},
			{
				Query:    "SELECT to_table_name FROM dolt_diff_summary('HEAD', 'WORKING') ORDER BY to_table_name;",
				Expected: []sql.Row{{"dolt_ignore"}, {"regular_table"}},
			},
		},
	},
	{
		Name: "dolt_diff_summary respects dolt_ignore: mixed ignore/don't ignore patterns",
		SetUpScript: []string{
			"CREATE TABLE initial_table (pk int primary key);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'initial');",
			"INSERT INTO dolt_ignore VALUES ('temp_*', true);",
			"INSERT INTO dolt_ignore VALUES ('temp_important', false);", // don't ignore this one
			"CREATE TABLE temp_table1 (pk int primary key);",
			"CREATE TABLE temp_important (pk int primary key);",
			"CREATE TABLE regular_table (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_summary('HEAD', 'WORKING');",
				Expected: []sql.Row{{3}}, // dolt_ignore, temp_important and regular_table should appear
			},
			{
				Query:    "SELECT to_table_name FROM dolt_diff_summary('HEAD', 'WORKING') ORDER BY to_table_name;",
				Expected: []sql.Row{{"dolt_ignore"}, {"regular_table"}, {"temp_important"}},
			},
		},
	},
	{
		Name: "dolt_diff_summary respects dolt_ignore: specific table query",
		SetUpScript: []string{
			"CREATE TABLE initial_table (pk int primary key);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'initial');",
			"INSERT INTO dolt_ignore VALUES ('ignored_table', true);",
			"CREATE TABLE ignored_table (pk int primary key);",
			"CREATE TABLE not_ignored_table (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_summary('HEAD', 'WORKING', 'ignored_table');",
				Expected: []sql.Row{{0}}, // specific query for ignored table returns empty
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_summary('HEAD', 'WORKING', 'not_ignored_table');",
				Expected: []sql.Row{{1}}, // specific query for non-ignored table works
			},
		},
	},
	{
		Name: "dolt_diff_summary respects dolt_ignore: dropped tables",
		SetUpScript: []string{
			"INSERT INTO dolt_ignore VALUES ('dummy', true);", // Create dolt_ignore in initial commit
			"CREATE TABLE will_be_ignored (pk int primary key);",
			"CREATE TABLE will_not_be_ignored (pk int primary key);",
			"CALL DOLT_ADD('.')",
			"CALL DOLT_COMMIT('-m', 'add tables');",
			"DELETE FROM dolt_ignore WHERE pattern = 'dummy';",          // Remove dummy row
			"INSERT INTO dolt_ignore VALUES ('will_be_ignored', true);", // Now this modifies dolt_ignore
			"DROP TABLE will_be_ignored;",
			"DROP TABLE will_not_be_ignored;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_diff_summary('HEAD', 'WORKING');",
				Expected: []sql.Row{{2}}, // dolt_ignore (modified) and will_not_be_ignored (dropped)
			},
			{
				Query:    "SELECT from_table_name, diff_type FROM dolt_diff_summary('HEAD', 'WORKING') ORDER BY from_table_name;",
				Expected: []sql.Row{{"dolt_ignore", "modified"}, {"will_not_be_ignored", "dropped"}},
			},
		},
	},
	{
		Name: "dolt_diff_summary commit-to-commit shows tables added to dolt_ignore after the commit",
		SetUpScript: []string{
			"CREATE TABLE the_table (pk int primary key, c1 int);",
			"INSERT INTO the_table VALUES (1, 10), (2, 20);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'add the_table');",
			"INSERT INTO dolt_ignore VALUES ('the_table', true);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'ignore the_table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_table_name, diff_type FROM dolt_diff_summary('HEAD~2', 'HEAD~1');",
				// the_table was committed before the ignore pattern existed, so it must appear.
				Expected: []sql.Row{{"the_table", "added"}},
			},
		},
	},
	{
		Name: "dolt_query_diff in read-only transaction",
		SetUpScript: []string{
			"create table t (i int primary key, j int);",
			"insert into t values (1, 1), (2, 2);",
			"create table tt (i int primary key, j int);",
			"insert into tt values (1, 1), (2, 3);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "START TRANSACTION READ ONLY;",
				Expected: []sql.Row{},
			},
			{
				Query: "SELECT * FROM dolt_query_diff('SELECT * FROM t', 'SELECT * FROM tt');",
				Expected: []sql.Row{
					{1, 1, nil, nil, "deleted"},
					{2, 2, nil, nil, "deleted"},
					{nil, nil, 1, 1, "added"},
					{nil, nil, 2, 3, "added"},
				},
			},
			{
				Query:    "COMMIT;",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12262
		Name: "case-only text changes under case-insensitive collation and decimal NULL transitions are modified",
		SetUpScript: []string{
			`CREATE TABLE t (
				id INT PRIMARY KEY,
				s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci,
				x TEXT,
				n DECIMAL(5,2)
			);`,
			`INSERT INTO t VALUES
				(1, 'a', REPEAT('a', 2048), NULL),
				(2, 'same', NULL, 1.5),
				(3, 'same', 'same', NULL),
				(4, 'same', REPEAT('a', 2048), NULL),
				(5, 'same', NULL, NULL);`,
			"CALL dolt_commit('-Am', 'c1');",
			"UPDATE t SET s = 'A', n = 2 WHERE id = 1;",
			"UPDATE t SET n = NULL WHERE id = 2;",
			"UPDATE t SET n = 1.5 WHERE id = 3;",
			"UPDATE t SET x = CONCAT('A', SUBSTRING(x, 2)) WHERE id = 4;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT to_id, diff_type FROM dolt_query_diff(
					'SELECT id, s FROM t AS OF HEAD WHERE id = 1',
					'SELECT id, s FROM t WHERE id = 1');`,
				Expected: []sql.Row{{1, "modified"}},
			},
			{
				Query: `SELECT to_id, diff_type FROM dolt_query_diff(
					'SELECT id, s, x, n FROM t AS OF HEAD',
					'SELECT id, s, x, n FROM t');`,
				Expected: []sql.Row{{1, "modified"}, {2, "modified"}, {3, "modified"}, {4, "modified"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12262
		Name: "rows with equal decimal, json, out-of-band text, varbinary, binary, and blob values are not reported as modified",
		SetUpScript: []string{
			`CREATE TABLE t (
				id INT PRIMARY KEY,
				n INT,
				d DECIMAL(5,2),
				j JSON,
				s TEXT,
				v VARBINARY(5),
				b BINARY(5),
				x BLOB
			);`,
			`INSERT INTO t VALUES
				(1, 1, 1.5, '{"a": 1}', REPEAT('a', 2048), 'a', 'a', 'a'),
				(2, 2, 2.5, '{"a": 2}', REPEAT('b', 2048), 'b', 'b', 'b');`,
			"CALL dolt_commit('-Am', 'c1');",
			"UPDATE t SET n = 5 WHERE id = 2;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT to_id, diff_type FROM dolt_query_diff(
					'SELECT id, n, d FROM t AS OF HEAD', 'SELECT id, n, d FROM t');`,
				Expected: []sql.Row{{2, "modified"}},
			},
			{
				Query: `SELECT to_id, diff_type FROM dolt_query_diff(
					'SELECT id, n, j FROM t AS OF HEAD', 'SELECT id, n, j FROM t');`,
				Expected: []sql.Row{{2, "modified"}},
			},
			{
				Query: `SELECT to_id, diff_type FROM dolt_query_diff(
					'SELECT id, n, s FROM t AS OF HEAD', 'SELECT id, n, s FROM t');`,
				Expected: []sql.Row{{2, "modified"}},
			},
			{
				Query: `SELECT to_id, diff_type FROM dolt_query_diff(
					'SELECT id, n, v FROM t AS OF HEAD', 'SELECT id, n, v FROM t');`,
				Expected: []sql.Row{{2, "modified"}},
			},
			{
				Query: `SELECT to_id, diff_type FROM dolt_query_diff(
					'SELECT id, n, b FROM t AS OF HEAD', 'SELECT id, n, b FROM t');`,
				Expected: []sql.Row{{2, "modified"}},
			},
			{
				Query: `SELECT to_id, diff_type FROM dolt_query_diff(
					'SELECT id, n, x FROM t AS OF HEAD', 'SELECT id, n, x FROM t');`,
				Expected: []sql.Row{{2, "modified"}},
			},
			{
				Query: `SELECT * FROM dolt_query_diff(
					'SELECT SUM(d) AS total FROM t AS OF HEAD',
					'SELECT SUM(d) AS total FROM t');`,
				Expected: []sql.Row{},
			},
		},
	},
}

const (
	warnDisjointKeys = "no common key column exists, so all rows are reported as removed and added"
	warnKeyConflict  = "rows with NULL or duplicate key values are reported as removed and added"
)

func pkChangeWarnAssertion(query, substr string, expected []sql.Row) queries.ScriptTestAssertion {
	return queries.ScriptTestAssertion{
		Query:                           query,
		ExpectedWarning:                 dtables.PrimaryKeyChangeWarningCode,
		ExpectedWarningsCount:           1,
		ExpectedWarningMessageSubstring: substr,
		Expected:                        expected,
	}
}

// compositePrimaryKeyScript returns a four-commit SQL setup script for
// table t, storing commit hashes in @initialRows, @editBeforeKeyChange,
// @keyChanged, and @editAfterKeyChange. The @keyChanged commit changes the
// primary key from (a) to (b, a).
//
// Because b = 10 - a, the leading primary key column b differs from a in every
// row except (5, 5), verifying that rows pair by the new (b, a) primary key.
func compositePrimaryKeyScript() []string {
	return []string{
		"CREATE TABLE t (a INT NOT NULL, b INT NOT NULL, v INT, PRIMARY KEY (a));",
		"INSERT INTO t VALUES (1, 9, 10), (2, 8, 20), (3, 7, 30), (5, 5, 50), (6, 4, 60);",
		"CALL DOLT_COMMIT_HASH_OUT(@initialRows, '-Am', 'base rows');",

		"UPDATE t SET v = 21 WHERE a = 2;",
		"CALL DOLT_COMMIT_HASH_OUT(@editBeforeKeyChange, '-am', 'edit before key change');",

		"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b, a);",
		"CALL DOLT_COMMIT_HASH_OUT(@keyChanged, '-am', 'change key from (a) to (b, a)');",

		"UPDATE t SET v = 11 WHERE a = 1;",
		"INSERT INTO t VALUES (4, 6, 40);",
		"DELETE FROM t WHERE a = 3;",
		"CALL DOLT_COMMIT_HASH_OUT(@editAfterKeyChange, '-am', 'edits after key change');",
	}
}

// addedPrimaryKeyColumnScript returns a two-commit SQL setup script for
// table t, storing commit hashes in @beforeKeyChange and @keyChanged. The
// @keyChanged commit adds column c with default 0, changes the primary key
// from (a) to (c, a), and updates one row.
func addedPrimaryKeyColumnScript() []string {
	return []string{
		"CREATE TABLE t (a INT PRIMARY KEY, v INT);",
		"INSERT INTO t VALUES (1, 10), (2, 20);",
		"CALL DOLT_COMMIT_HASH_OUT(@beforeKeyChange, '-Am', 'key (a)');",
		"ALTER TABLE t ADD c INT NOT NULL DEFAULT 0;",
		"ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (c, a);",
		"UPDATE t SET v = 11 WHERE a = 1;",
		"CALL DOLT_COMMIT_HASH_OUT(@keyChanged, '-am', 'key (c, a)');",
	}
}
