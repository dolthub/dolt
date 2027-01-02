// Copyright 2021 Dolthub, Inc.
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
	"encoding/json"
	"fmt"
	"strings"

	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/google/uuid"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dtablefunctions"
)

var ViewsWithAsOfScriptTest = queries.ScriptTest{
	SkipPrepared: true,
	Name:         "Querying a view with a union using an as of expression",
	SetUpScript: []string{
		"CALL dolt_commit('--allow-empty', '-m', 'cm0');",

		"CREATE TABLE t1 (pk int PRIMARY KEY AUTO_INCREMENT, c0 int);",
		"CALL dolt_add('.')",
		"CALL dolt_commit('-am', 'cm1');",
		"INSERT INTO t1 (c0) VALUES (1), (2);",
		"CALL dolt_commit('-am', 'cm2');",

		"CREATE TABLE t2 (pk int PRIMARY KEY AUTO_INCREMENT, vc varchar(100));",
		"CALL dolt_add('.')",
		"CALL dolt_commit('-am', 'cm3');",
		"INSERT INTO t2 (vc) VALUES ('one'), ('two');",
		"CALL dolt_commit('-am', 'cm4');",

		"CREATE VIEW v1 as select * from t1 union select * from t2",
		"call dolt_add('.');",
		"CALL dolt_commit('-am', 'cm5');",
	},
	Assertions: []queries.ScriptTestAssertion{
		{
			Query:    "select * from v1",
			Expected: []sql.Row{{1, "1"}, {2, "2"}, {1, "one"}, {2, "two"}},
		},
		{
			Query:    "select * from v1 as of 'HEAD'",
			Expected: []sql.Row{{1, "1"}, {2, "2"}, {1, "one"}, {2, "two"}},
		},
		{
			Query:    "select * from v1 as of 'HEAD~1'",
			Expected: []sql.Row{{1, "1"}, {2, "2"}, {1, "one"}, {2, "two"}},
		},
		{
			Query:    "select * from v1 as of 'HEAD~2'",
			Expected: []sql.Row{{1, "1"}, {2, "2"}},
		},
		{
			// At this point table t1 doesn't exist yet, so the view should return an error
			Query:          "select * from v1 as of 'HEAD~3'",
			ExpectedErrStr: "View 'mydb.v1' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them",
		},
		{
			Query:          "select * from v1 as of 'HEAD~4'",
			ExpectedErrStr: "View 'mydb.v1' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them",
		},
		{
			Query:          "select * from v1 as of 'HEAD~5'",
			ExpectedErrStr: "View 'mydb.v1' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them",
		},
		{
			Query:    "select * from v1 as of HEAD",
			Expected: []sql.Row{{1, "1"}, {2, "2"}, {1, "one"}, {2, "two"}},
		},
		{
			Query:          "select * from v1 as of HEAD.ASDF",
			ExpectedErrStr: "branch not found: HEAD.ASDF",
		},
	},
}

var ShowCreateTableScriptTests = []queries.ScriptTest{
	{
		Name: "Show create table as of",
		SetUpScript: []string{
			"set @Commit0 = '';",
			"set @Commit1 = '';",
			"set @Commit2 = '';",
			"set @Commit3 = '';",
			"set @Commit0 = hashof('main');",
			"create table a (pk int primary key, c1 int);",
			"call dolt_add('.');",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table a');",
			"alter table a add column c2 varchar(20);",
			"call dolt_commit_hash_out(@Commit2, '-am', 'adding column c2');",
			"alter table a drop column c1;",
			"alter table a add constraint unique_c2 unique(c2);",
			"call dolt_commit_hash_out(@Commit3, '-am', 'dropping column c1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "show create table a as of @Commit0;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query: "show create table a as of @Commit1;",
				Expected: []sql.Row{
					{"a", "CREATE TABLE `a` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c1` int,\n" +
						"  PRIMARY KEY (`pk`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
			{
				Query: "show create table a as of @Commit2;",
				Expected: []sql.Row{
					{"a", "CREATE TABLE `a` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c1` int,\n" +
						"  `c2` varchar(20),\n" +
						"  PRIMARY KEY (`pk`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
			{
				Query: "show create table a as of @Commit3;",
				Expected: []sql.Row{
					{"a", "CREATE TABLE `a` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c2` varchar(20),\n" +
						"  PRIMARY KEY (`pk`),\n" +
						"  UNIQUE KEY `unique_c2` (`c2`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
			{
				Query: "show create table a as of HEAD;",
				Expected: []sql.Row{
					{"a", "CREATE TABLE `a` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c2` varchar(20),\n" +
						"  PRIMARY KEY (`pk`),\n" +
						"  UNIQUE KEY `unique_c2` (`c2`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
		},
	},
	{
		// "https://github.com/dolthub/dolt/issues/5478"
		Name: "show table for default types with unique indexes",
		SetUpScript: []string{
			`create table tbl (a int primary key,
                                   b int not null default 42,
                                   c int not null default (24),
                                   d int not null default '-108',
                                   e int not null default ((((7+11)))),
                                   f int default (now()))`,
			`call dolt_commit('-Am', 'new table');`,
			`create index tbl_bc on tbl (b,c);`,
			`create unique index tbl_cbd on tbl (c,b,d);`,
			`create unique index tbl_c on tbl (c);`,
			`create unique index tbl_e on tbl (e);`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "show create table tbl",
				Expected: []sql.Row{{"tbl", "CREATE TABLE `tbl` (\n" +
					"  `a` int NOT NULL,\n" +
					"  `b` int NOT NULL DEFAULT '42',\n" + //
					"  `c` int NOT NULL DEFAULT (24),\n" + // Ensure these match setup above.
					"  `d` int NOT NULL DEFAULT '-108',\n" + //
					"  `e` int NOT NULL DEFAULT ((7 + 11)),\n" + // Matches MySQL behavior.
					"  `f` int DEFAULT CURRENT_TIMESTAMP,\n" + // MySql preserves now as lower case.
					"  PRIMARY KEY (`a`),\n" +
					"  KEY `tbl_bc` (`b`,`c`),\n" +
					"  UNIQUE KEY `tbl_c` (`c`),\n" +
					"  UNIQUE KEY `tbl_cbd` (`c`,`b`,`d`),\n" +
					"  UNIQUE KEY `tbl_e` (`e`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		// "https://github.com/dolthub/dolt/issues/5478"
		Name: "show table for default types with unique indexes no PK",
		SetUpScript: []string{
			`create table tbl (a int not null default (now()),
                                   b int not null default 42,
                                   c int not null default (24),
                                   d int not null default '-108',
                                   e int not null default ((((7+11)))));`,
			`call dolt_commit('-Am', 'new table');`,
			`create index tbl_bc on tbl (b,c);`,
			`create unique index tbl_cab on tbl (c,a,b);`,
			`create unique index tbl_c on tbl (c);`,
			`create unique index tbl_e on tbl (e);`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "show create table tbl",
				Expected: []sql.Row{{"tbl", "CREATE TABLE `tbl` (\n" +
					"  `a` int NOT NULL DEFAULT CURRENT_TIMESTAMP,\n" + // MySql preserves now as lower case.
					"  `b` int NOT NULL DEFAULT '42',\n" + //
					"  `c` int NOT NULL DEFAULT (24),\n" + // Ensure these match setup above.
					"  `d` int NOT NULL DEFAULT '-108',\n" + //
					"  `e` int NOT NULL DEFAULT ((7 + 11)),\n" + // Matches MySQL behavior.
					"  KEY `tbl_bc` (`b`,`c`),\n" +
					"  UNIQUE KEY `tbl_c` (`c`),\n" +
					"  UNIQUE KEY `tbl_cab` (`c`,`a`,`b`),\n" +
					"  UNIQUE KEY `tbl_e` (`e`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "Show create table as of with FKs",
		SetUpScript: []string{
			"set @Commit0 = '';",
			"set @Commit1 = '';",
			"set @Commit2 = '';",
			"set @Commit3 = '';",
			"set @Commit0 = hashof('main');",
			"create table parent(id int primary key,  pv1 int,  pv2 varchar(20), index v1 (pv1),  index v2 (pv2));",
			"create table child (pk int primary key, c1 int, c3 int);",
			"alter table child add constraint fk1 foreign key (c1) references parent(pv1);",
			"call dolt_add('.');",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating tables parent and child');",
			"alter table child add column c2 varchar(20);",
			"alter table child drop foreign key fk1;",
			"alter table child add constraint fk2 foreign key (c2) references parent(pv2);",
			"call dolt_commit_hash_out(@Commit2, '-am', 'adding column c2 and constraint');",
			"alter table child drop column c1;",
			"alter table child add constraint unique_c2 unique(c2);",
			"call dolt_commit_hash_out(@Commit3, '-am', 'dropping column c1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "show create table child as of @Commit0;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query: "show create table child as of @Commit1;",
				Expected: []sql.Row{
					{"child", "CREATE TABLE `child` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c1` int,\n" +
						"  `c3` int,\n" +
						"  PRIMARY KEY (`pk`),\n" +
						"  KEY `fk1` (`c1`),\n" +
						"  CONSTRAINT `fk1` FOREIGN KEY (`c1`) REFERENCES `parent` (`pv1`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
			{
				Query: "show create table child as of @Commit2;",
				Expected: []sql.Row{
					{"child", "CREATE TABLE `child` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c1` int,\n" +
						"  `c3` int,\n" +
						"  `c2` varchar(20),\n" +
						"  PRIMARY KEY (`pk`),\n" +
						"  KEY `fk1` (`c1`),\n" +
						"  KEY `fk2` (`c2`),\n" +
						"  CONSTRAINT `fk2` FOREIGN KEY (`c2`) REFERENCES `parent` (`pv2`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
			{
				Query: "show create table child as of @Commit3;",
				Expected: []sql.Row{
					{"child", "CREATE TABLE `child` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c3` int,\n" +
						"  `c2` varchar(20),\n" +
						"  PRIMARY KEY (`pk`),\n" +
						"  UNIQUE KEY `unique_c2` (`c2`),\n" +
						"  CONSTRAINT `fk2` FOREIGN KEY (`c2`) REFERENCES `parent` (`pv2`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
			{
				Query: "show create table child as of HEAD;",
				Expected: []sql.Row{
					{"child", "CREATE TABLE `child` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c3` int,\n" +
						"  `c2` varchar(20),\n" +
						"  PRIMARY KEY (`pk`),\n" +
						"  UNIQUE KEY `unique_c2` (`c2`),\n" +
						"  CONSTRAINT `fk2` FOREIGN KEY (`c2`) REFERENCES `parent` (`pv2`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
					},
				},
			},
		},
	},
}

var DescribeTableAsOfScriptTest = queries.ScriptTest{
	Name: "Describe table as of",
	SetUpScript: []string{
		"set @Commit0 = '';",
		"set @Commit1 = '';",
		"set @Commit2 = '';",
		"set @Commit3 = '';",
		"call dolt_commit_hash_out(@Commit0, '--allow-empty', '-m', 'before creating table a');",
		"create table a (pk int primary key, c1 int);",
		"call dolt_add('.');",
		"call dolt_commit_hash_out(@Commit1, '-am', 'creating table a');",
		"alter table a add column c2 varchar(20);",
		"call dolt_commit_hash_out(@Commit2, '-am', 'adding column c2');",
		"alter table a drop column c1;",
		"call dolt_commit_hash_out(@Commit3, '-am', 'dropping column c1');",
	},
	Assertions: []queries.ScriptTestAssertion{
		{
			Query:       "describe a as of @Commit0;",
			ExpectedErr: sql.ErrTableNotFound,
		},
		{
			Query: "describe a as of @Commit1;",
			Expected: []sql.Row{
				{"pk", "int", "NO", "PRI", nil, ""},
				{"c1", "int", "YES", "", nil, ""},
			},
		},
		{
			Query: "describe a as of @Commit2;",
			Expected: []sql.Row{
				{"pk", "int", "NO", "PRI", nil, ""},
				{"c1", "int", "YES", "", nil, ""},
				{"c2", "varchar(20)", "YES", "", nil, ""},
			},
		},
		{
			Query: "describe a as of @Commit3;",
			Expected: []sql.Row{
				{"pk", "int", "NO", "PRI", nil, ""},
				{"c2", "varchar(20)", "YES", "", nil, ""},
			},
		},
		{
			Query: "describe a as of HEAD;",
			Expected: []sql.Row{
				{"pk", "int", "NO", "PRI", nil, ""},
				{"c2", "varchar(20)", "YES", "", nil, ""},
			},
		},
	},
}

// DoltScripts are script tests specific to Dolt (not the engine in general), e.g. by involving Dolt functions. Break
// this slice into others with good names as it grows.
var DoltScripts = []queries.ScriptTest{
	{
		Name: "dolt_status_ignored basic tests",
		SetUpScript: []string{
			"CREATE TABLE t (pk int primary key);",
			"INSERT INTO dolt_ignore VALUES ('ignored_*', true);",
			"CREATE TABLE ignored_test (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// Verify schema has 4 columns
				Query: "DESCRIBE dolt_status_ignored;",
				Expected: []sql.Row{
					{"table_name", "text", "NO", "PRI", nil, ""},
					{"staged", "tinyint(1)", "NO", "PRI", nil, ""},
					{"status", "text", "NO", "PRI", nil, ""},
					{"ignored", "tinyint(1)", "NO", "", nil, ""},
				},
			},
			{
				// Non-ignored unstaged table has ignored=false
				Query:    "SELECT table_name, staged, status, ignored FROM dolt_status_ignored WHERE table_name = 't';",
				Expected: []sql.Row{{"t", byte(0), "new table", false}},
			},
			{
				// Ignored unstaged table has ignored=true
				Query:    "SELECT table_name, staged, status, ignored FROM dolt_status_ignored WHERE table_name = 'ignored_test';",
				Expected: []sql.Row{{"ignored_test", byte(0), "new table", true}},
			},
			{
				// dolt_ignore table itself shows as not ignored
				Query:    "SELECT table_name, ignored FROM dolt_status_ignored WHERE table_name = 'dolt_ignore';",
				Expected: []sql.Row{{"dolt_ignore", false}},
			},
		},
	},
	{
		Name: "dolt_status_ignored staged tables always have ignored=0",
		SetUpScript: []string{
			// Create and stage table BEFORE adding ignore pattern
			"CREATE TABLE staged_test (pk int primary key);",
			"CALL DOLT_ADD('staged_test');",
			// Now add pattern that matches the already-staged table name
			"INSERT INTO dolt_ignore VALUES ('staged_*', true);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// Staged table has ignored=false even if name matches ignore pattern
				Query:    "SELECT table_name, staged, ignored FROM dolt_status_ignored WHERE table_name = 'staged_test';",
				Expected: []sql.Row{{"staged_test", byte(1), false}},
			},
		},
	},
	{
		Name: "dolt_status_ignored with AS OF and branch queries",
		SetUpScript: []string{
			"CALL DOLT_COMMIT('--allow-empty', '-m', 'empty commit');",
			"SET @commit1 = HASHOF('HEAD');",
			"CALL DOLT_TAG('tag1');",
			"CALL DOLT_CHECKOUT('-b', 'branch1');",
			"CREATE TABLE abc (pk int);",
			"CALL DOLT_ADD('abc');",
			"CALL DOLT_CHECKOUT('main');",
			"CREATE TABLE t (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT table_name, staged, status, ignored FROM dolt_status_ignored;",
				Expected: []sql.Row{{"t", byte(0), "new table", false}},
			},
			{
				Query:    "SELECT * FROM dolt_status_ignored AS OF 'tag1';",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM dolt_status_ignored AS OF @commit1;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT table_name, staged, status, ignored FROM dolt_status_ignored AS OF 'branch1';",
				Expected: []sql.Row{{"abc", byte(1), "new table", false}},
			},
			{
				Query:    "SELECT table_name, staged, status, ignored FROM `mydb/branch1`.dolt_status_ignored;",
				Expected: []sql.Row{{"abc", byte(1), "new table", false}},
			},
		},
	},
	{
		Name: "dolt_status_ignored with multiple ignore patterns",
		SetUpScript: []string{
			"INSERT INTO dolt_ignore VALUES ('temp_*', true);",
			"INSERT INTO dolt_ignore VALUES ('*_backup', true);",
			"CREATE TABLE temp_data (pk int primary key);",
			"CREATE TABLE users_backup (pk int primary key);",
			"CREATE TABLE normal_table (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT table_name, ignored FROM dolt_status_ignored WHERE table_name = 'temp_data';",
				Expected: []sql.Row{{"temp_data", true}},
			},
			{
				Query:    "SELECT table_name, ignored FROM dolt_status_ignored WHERE table_name = 'users_backup';",
				Expected: []sql.Row{{"users_backup", true}},
			},
			{
				Query:    "SELECT table_name, ignored FROM dolt_status_ignored WHERE table_name = 'normal_table';",
				Expected: []sql.Row{{"normal_table", false}},
			},
		},
	},
	{
		Name: "dolt_status_ignored with empty dolt_ignore",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk int primary key);",
			"CREATE TABLE t2 (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// With no ignore patterns, all tables should have ignored=false
				Query: "SELECT table_name, ignored FROM dolt_status_ignored ORDER BY table_name;",
				Expected: []sql.Row{
					{"t1", false},
					{"t2", false},
				},
			},
		},
	},
	{
		Name: "dolt_status_ignored with conflicting patterns",
		SetUpScript: []string{
			// First pattern ignores tables starting with "test_"
			"INSERT INTO dolt_ignore VALUES ('test_*', true);",
			// Second pattern un-ignores specific table
			"INSERT INTO dolt_ignore VALUES ('test_special', false);",
			"CREATE TABLE test_normal (pk int primary key);",
			"CREATE TABLE test_special (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// test_normal matches ignore pattern
				Query:    "SELECT table_name, ignored FROM dolt_status_ignored WHERE table_name = 'test_normal';",
				Expected: []sql.Row{{"test_normal", true}},
			},
			{
				// test_special is explicitly not ignored (false overrides wildcard)
				Query:    "SELECT table_name, ignored FROM dolt_status_ignored WHERE table_name = 'test_special';",
				Expected: []sql.Row{{"test_special", false}},
			},
		},
	},
	{
		Name: "dolt_status errors on irreconcilable dolt_ignore patterns",
		SetUpScript: []string{
			"INSERT INTO dolt_ignore VALUES ('*_ignore', true), ('commit_*', false);",
			"CREATE TABLE commit_ignore (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "SELECT * FROM dolt_status;",
				ExpectedErrStr: "the table commit_ignore matches conflicting patterns in dolt_ignore:\nignored:     *_ignore\nnot ignored: commit_*",
			},
			{
				// dolt_status_ignored reports a table matched by conflicting patterns as not ignored
				Query:    "SELECT table_name, staged, status, ignored FROM dolt_status_ignored WHERE table_name = 'commit_ignore';",
				Expected: []sql.Row{{"commit_ignore", byte(0), "new table", false}},
			},
		},
	},
	{
		Name: "dolt_status shows tracked tables that match dolt_ignore patterns",
		SetUpScript: []string{
			"INSERT INTO dolt_ignore VALUES ('scratch_*', true);",
			"CREATE TABLE scratch_one (pk int primary key);",
			"CALL DOLT_ADD('--force', 'scratch_one');",
			"CALL DOLT_COMMIT('-m', 'track scratch_one');",
			"INSERT INTO scratch_one VALUES (1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT table_name, staged, status FROM dolt_status WHERE table_name = 'scratch_one';",
				Expected: []sql.Row{{"scratch_one", byte(0), "modified"}},
			},
			{
				Query:    "SELECT table_name, staged, status, ignored FROM dolt_status_ignored WHERE table_name = 'scratch_one';",
				Expected: []sql.Row{{"scratch_one", byte(0), "modified", false}},
			},
		},
	},
	{
		Name: "dolt_status reports AUTO_INCREMENT value changes",
		// See https://github.com/dolthub/dolt/issues/11145
		SetUpScript: []string{
			"CREATE TABLE ainc (id int NOT NULL AUTO_INCREMENT, PRIMARY KEY (id));",
			"INSERT INTO ainc VALUES ();",
			"CALL DOLT_COMMIT('-Am', 'create ainc');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "ALTER TABLE ainc AUTO_INCREMENT = 100;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT table_name, staged, status FROM dolt_status;",
				Expected: []sql.Row{{"ainc", byte(0), "modified"}},
			},
			{
				Query:    "CALL DOLT_ADD('ainc');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT table_name, staged, status FROM dolt_status;",
				Expected: []sql.Row{{"ainc", byte(1), "modified"}},
			},
			{
				Query:    "CALL DOLT_COMMIT('-m', 'bump auto_increment');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_status;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "ALTER TABLE ainc AUTO_INCREMENT = 100;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_status;",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "dolt_commit with only ignored table changes leaves transaction open unless --skip-empty",
		SetUpScript: []string{
			"INSERT INTO dolt_ignore VALUES ('ignored_*', true)",
			"CALL dolt_add('dolt_ignore')",
			"CALL dolt_commit('-m', 'set up ignore rules')",
			"CREATE TABLE ignored_t1 (pk int primary key)",
			"START TRANSACTION",
			"INSERT INTO ignored_t1 VALUES (42)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-Am', 'commit ignored changes')",
				ExpectedErrStr: "nothing to commit",
			},
			{
				// Because dolt_commit failed with nothing to commit, the SQL transaction must remain open.
				Query:    "ROLLBACK",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT * FROM ignored_t1 ORDER BY pk",
				Expected: []sql.Row{},
			},
			{
				Query:    "START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:            "INSERT INTO ignored_t1 VALUES (42)",
				SkipResultsCheck: true,
			},
			{
				Query:    "CALL dolt_commit('-Am', 'commit ignored changes', '--skip-empty')",
				Expected: []sql.Row{},
			},
			{
				// With --skip-empty, dolt_commit succeeds and commits the SQL transaction so a new session sees it.
				NewSession: true,
				Query:      "SELECT * FROM ignored_t1 ORDER BY pk",
				Expected:   []sql.Row{{42}},
			},
		},
	},
	{
		Name: "dolt_hashof_table tests",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SHOW TABLES;",
				Expected: []sql.Row{
					{"t1"},
				},
			},
			{
				Query:    "SELECT dolt_hashof_table('t1');",
				Expected: []sql.Row{{"0lvgnnqah2lj1p6ilvfg0ssaec1v0jgk"}},
			},
			{
				Query:    "INSERT INTO t1 VALUES (1);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "SELECT dolt_hashof_table('t1');",
				Expected: []sql.Row{{"a2vkt9d1mtuhd90opbcseo5gqjae7tv6"}},
			},
			{
				Query:          "SELECT dolt_hashof_table('noexist');",
				ExpectedErrStr: "table not found: noexist",
			},
		},
	},
	{
		Name: "dolt_join_cost tests",
		SetUpScript: []string{
			"create table xy (x int primary key, y varchar(10))",
			"create table ab (a int primary key, b varchar(10))",
			"create table cd (c int primary key, d varchar(10))",
			"insert into xy values (0,'0'), (1,'1'), (2,'2')",
			"insert into ab values (0,'0'), (1,'1'), (2,'2')",
			"insert into cd values (0,'0'), (1,'1'), (2,'2')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select dolt_join_cost('select * from ab, cd, xy where a = c and b = d and y = d')",
				Expected: []sql.Row{
					{`memo:
├── G1: (tablescan: ab 3.0)*
├── G2: (tablescan: cd 3.0)*
├── G3: (hashjoin 1[ab] 2[cd] 12.1) (hashjoin 2[cd] 1[ab] 12.1) (mergejoin 1[ab] 2[cd] 6.1)* (mergejoin 2[cd] 1[ab] 6.1)* (lookupjoin 1[ab] 2[cd] on PRIMARY 9.9) (lookupjoin 2[cd] 1[ab] on PRIMARY 9.9) (innerjoin 2[cd] 1[ab] 10.1) (innerjoin 1[ab] 2[cd] 10.1)
├── G4: (tablescan: xy 3.0)*
├── G5: (hashjoin 3 4[xy] 12.1) (hashjoin 1[ab] 7 12.1) (hashjoin 7 1[ab] 12.1) (hashjoin 2[cd] 6 12.1) (hashjoin 6 2[cd] 12.1) (hashjoin 4[xy] 3 12.1) (lookupjoin 7 1[ab] on PRIMARY 9.9) (lookupjoin 6 2[cd] on PRIMARY 9.9) (innerjoin 4[xy] 3 10.1)* (innerjoin 6 2[cd] 10.1) (innerjoin 2[cd] 6 10.1) (innerjoin 7 1[ab] 10.1) (innerjoin 1[ab] 7 10.1) (innerjoin 3 4[xy] 10.1)*
├── G6: (hashjoin 1[ab] 4[xy] 12.1) (hashjoin 4[xy] 1[ab] 12.1) (innerjoin 4[xy] 1[ab] 10.1)* (innerjoin 1[ab] 4[xy] 10.1)*
└── G7: (hashjoin 2[cd] 4[xy] 12.1) (hashjoin 4[xy] 2[cd] 12.1) (innerjoin 4[xy] 2[cd] 10.1)* (innerjoin 2[cd] 4[xy] 10.1)*
`},
				},
			},
		},
	},
	{
		Name: "dolt_diff.from_commit test",
		SetUpScript: []string{
			"CREATE TABLE test (pk INT, c1 INT, PRIMARY KEY(pk))",
			"call dolt_add('test')",
			"call dolt_commit('-m', 'added test table')",
			"INSERT INTO test (pk, c1) VALUES (1,1),(2,2),(3,3)",
			"call dolt_add('test')",
			"call dolt_commit('-m', 'add rows 1-3')",
			"UPDATE  test SET c1=4 WHERE pk=2",
			"UPDATE  test SET c1=5 WHERE pk=3",
			"call dolt_add('test')",
			"call dolt_commit('-m', 'modified')",
			"UPDATE test SET c1=2 WHERE pk=2",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM dolt_diff_test WHERE to_commit=\"WORKING\" and from_commit=hashof(\"main\") ORDER BY to_pk;",
				Expected: []sql.Row{{2, 2, 2, 4, "modified"}},
			},
			{
				Query:    "SELECT to_pk, to_c1, from_pk, from_c1, diff_type FROM dolt_diff_test WHERE from_commit=hashof(\"main\") ORDER BY to_pk;",
				Expected: []sql.Row{{2, 2, 2, 4, "modified"}},
			},
		},
	},
	{
		Name: "dolt_hashof_db tests",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk int primary key);",
			"CREATE TABLE t2 (pk int primary key);",
			"CREATE TABLE t3 (pk int primary key);",
			"call dolt_commit('-Am','table creation commit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SHOW TABLES;",
				Expected: []sql.Row{
					{"t1"},
					{"t2"},
					{"t3"},
				},
			},
			{
				Query:    "SET @hashofdb = dolt_hashof_db();",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('HEAD');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('STAGED');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('WORKING');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('main');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "CALL dolt_checkout('-b','new');",
				Expected: []sql.Row{{0, "Switched to branch 'new'"}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('new');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "INSERT INTO t1 VALUES (1);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db();",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('HEAD');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('STAGED');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('WORKING');",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('main');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('new');",
				Expected: []sql.Row{{true}},
			},

			{
				Query:    "SET @hashofdb = dolt_hashof_db();",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('STAGED');",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "CALL dolt_add('t1');",
				Expected: []sql.Row{{int64(0)}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('STAGED');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('HEAD');",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('new');",
				Expected: []sql.Row{{false}},
			},
			{
				Query:            "CALL dolt_commit('-m', 'added some rows to branch `new`');",
				SkipResultsCheck: true, // returned hash is not deterministic
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('HEAD');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('new');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db('main');",
				Expected: []sql.Row{{false}},
			},

			{
				Query:    "INSERT INTO t2 VALUES (1);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db();",
				Expected: []sql.Row{{false}},
			},

			{
				Query:    "SET @hashofdb = dolt_hashof_db();",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "create procedure proc1() SELECT * FROM t3;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "SELECT @hashofdb = dolt_hashof_db();",
				Expected: []sql.Row{{false}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/7384
		Name: "multiple unresolved foreign keys can be created on the same table",
		SetUpScript: []string{
			"SET @@FOREIGN_KEY_CHECKS=0;",
			"create table t1(pk int primary key);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "create table t2 (pk int primary key, c1 int, c2 int, " +
					"FOREIGN KEY (`c1`) REFERENCES `t1` (`pk`) ON DELETE CASCADE ON UPDATE CASCADE, " +
					"FOREIGN KEY (`c2`) REFERENCES `t1` (`pk`) ON DELETE CASCADE ON UPDATE CASCADE);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		Name: "test has_ancestor",
		SetUpScript: []string{
			"create table xy (x int primary key)",
			"call dolt_commit('-Am', 'create')",
			"set @main1 = hashof('HEAD');",
			"insert into xy values (0)",
			"call dolt_commit('-Am', 'add 0')",
			"set @main2 = hashof('HEAD');",
			"call dolt_branch('bone', @main1)",
			"call dolt_checkout('bone')",
			"insert into xy values (1)",
			"call dolt_commit('-Am', 'add 1')",
			"set @bone1 = hashof('HEAD');",
			"insert into xy values (2)",
			"call dolt_commit('-Am', 'add 2')",
			"set @bone2 = hashof('HEAD');",
			"call dolt_branch('btwo', @main1)",
			"call dolt_checkout('btwo')",
			"insert into xy values (3)",
			"call dolt_commit('-Am', 'add 3')",
			"set @btwo1 = hashof('HEAD');",
			"call dolt_tag('tag_btwo1')",
			"call dolt_checkout('main')",
			"insert into xy values (4)",
			"call dolt_commit('-Am', 'add 4')",
			"set @main3 = hashof('HEAD');",
			"call dolt_branch('onetwo', @bone2)",
			"call dolt_checkout('onetwo')",
			"call dolt_merge('btwo')",
			"set @onetwo1 = hashof('HEAD');",
			"call dolt_checkout('bone')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select has_ancestor('main', @main1), has_ancestor('main', @main2), has_ancestor('main', @bone1), has_ancestor('main', @bone2), has_ancestor('main', @btwo1), has_ancestor('main', @onetwo1), has_ancestor('main', 'HEAD')",
				Expected: []sql.Row{{true, true, false, false, false, false, false}},
			},
			{
				Query:    "select has_ancestor('bone', @main1), has_ancestor('bone', @main2), has_ancestor('bone', @bone1), has_ancestor('bone', @bone2), has_ancestor('bone', @btwo1), has_ancestor('bone', @onetwo1), has_ancestor('bone', 'HEAD')",
				Expected: []sql.Row{{true, false, true, true, false, false, true}},
			},
			{
				Query:    "select has_ancestor('btwo', @main1), has_ancestor('btwo', @main2), has_ancestor('btwo', @bone1), has_ancestor('btwo', @bone2), has_ancestor('btwo', @btwo1), has_ancestor('btwo', @onetwo1), has_ancestor('btwo', 'HEAD')",
				Expected: []sql.Row{{true, false, false, false, true, false, false}},
			},
			{
				Query:    "select has_ancestor('onetwo', @main1), has_ancestor('onetwo', @main2), has_ancestor('onetwo', @bone1), has_ancestor('onetwo', @bone2), has_ancestor('onetwo', @btwo1), has_ancestor('onetwo', @onetwo1), has_ancestor('onetwo', 'HEAD')",
				Expected: []sql.Row{{true, false, true, true, true, true, true}},
			},
			{
				Query:    "select has_ancestor(commit_hash, 'btwo') from dolt_log where commit_hash = @onetwo1",
				Expected: []sql.Row{},
			},
			{
				Query:    "select has_ancestor(commit_hash, 'btwo') from dolt_log as of 'onetwo' where commit_hash = @onetwo1",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select has_ancestor('HEAD', 'tag_btwo1'), has_ancestor(@bone2, 'tag_btwo1'),has_ancestor(@onetwo1, 'tag_btwo1'), has_ancestor(@btwo1, 'tag_btwo1'), has_ancestor(@main2, 'tag_btwo1'), has_ancestor(@main1, 'tag_btwo1')",
				Expected: []sql.Row{{false, false, true, true, false, false}},
			},
			{
				Query:    "select has_ancestor('tag_btwo1', 'HEAD'), has_ancestor('tag_btwo1', @bone2), has_ancestor('tag_btwo1', @onetwo1), has_ancestor('tag_btwo1', @btwo1), has_ancestor('tag_btwo1', @main2), has_ancestor('tag_btwo1', @main1)",
				Expected: []sql.Row{{false, false, false, true, false, true}},
			},
			{
				Query: "use `mydb/onetwo`;",
			},
			{
				Query:    "select has_ancestor(commit_hash, 'btwo') from dolt_log where commit_hash = @onetwo1",
				Expected: []sql.Row{{true}},
			},
		},
	},
	{
		Name: "test null filtering in secondary indexes (https://github.com/dolthub/dolt/issues/4199)",
		SetUpScript: []string{
			"create table t (pk int primary key auto_increment, d datetime, index index1 (d));",
			"insert into t (d) values (NOW()), (NOW());",
			"insert into t (d) values (NULL), (NULL);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from t where d is not null",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select count(*) from t where d is null",
				Expected: []sql.Row{{2}},
			},
			{
				// Test the null-safe equals operator
				Query:    "select count(*) from t where d <=> NULL",
				Expected: []sql.Row{{2}},
			},
			{
				// Test the null-safe equals operator
				Query:    "select count(*) from t where not(d <=> null)",
				Expected: []sql.Row{{2}},
			},
			{
				// Test an IndexedJoin
				Query:    "select count(ifnull(t.d, 1)) from t, t as t2 where t.d is not null and t.pk = t2.pk and t2.d is not null;",
				Expected: []sql.Row{{2}},
			},
			{
				// Test an IndexedJoin
				Query:    "select count(ifnull(t.d, 1)) from t, t as t2 where t.d is null and t.pk = t2.pk and t2.d is null;",
				Expected: []sql.Row{{2}},
			},
			{
				// Test an IndexedJoin
				Query:    "select count(ifnull(t.d, 1)) from t, t as t2 where t.d is null and t.pk = t2.pk and t2.d is not null;",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "test backticks in index name (https://github.com/dolthub/dolt/issues/3776)",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "alter table t add index ```i```(c1);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "show create table t;",
				Expected: []sql.Row{{"t",
					"CREATE TABLE `t` (\n" +
						"  `pk` int NOT NULL,\n" +
						"  `c1` int,\n" +
						"  PRIMARY KEY (`pk`),\n" +
						"  KEY ```i``` (`c1`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "test AS OF indexed queries (https://github.com/dolthub/dolt/issues/7488)",
		SetUpScript: []string{
			"create table indexedTable (pk int primary key, c0 int, c1 varchar(255), key c1_idx(c1));",
			"insert into indexedTable (pk, c1) values (1, 'one');",
			"call dolt_commit('-Am', 'adding table t with index');",
			"SET @commit1 = hashof('HEAD');",

			"update indexedTable set c1='two';",
			"call dolt_commit('-am', 'updating one to two');",
			"SET @commit2 = hashof('HEAD');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:           "SELECT c1 from indexedTable;",
				Expected:        []sql.Row{{"two"}},
				ExpectedIndexes: []string{},
			},
			{
				Query:           "SELECT c1 from indexedTable where c1 > 'o';",
				Expected:        []sql.Row{{"two"}},
				ExpectedIndexes: []string{"c1_idx"},
			},
			{
				Query:           "SELECT c1 from indexedTable as of @commit2;",
				Expected:        []sql.Row{{"two"}},
				ExpectedIndexes: []string{},
			},
			{
				Query:           "SELECT c1 from indexedTable as of @commit2 where c1 > 'o';",
				Expected:        []sql.Row{{"two"}},
				ExpectedIndexes: []string{"c1_idx"},
			},
			{
				Query:           "SELECT c1 from indexedTable as of @commit1;",
				Expected:        []sql.Row{{"one"}},
				ExpectedIndexes: []string{},
			},
			{
				Query:           "SELECT c1 from indexedTable as of @commit1 where c1 > 'o';",
				Expected:        []sql.Row{{"one"}},
				ExpectedIndexes: []string{"c1_idx"},
			},
		},
	},
	{
		Name: "test AS OF vector indexed queries",
		SetUpScript: []string{
			"create table vectors (id int primary key, v vector(2) not null, vector index v_idx(v));",
			"insert into vectors values (1, string_to_vector('[3.0,4.0]')), (2, string_to_vector('[1.0,1.0]')), (3, string_to_vector('[5.0,5.0]'));",
			"call dolt_commit('-Am', 'adding table vectors with vector index');",
			"SET @commit1 = hashof('HEAD');",
			"insert into vectors values (4, string_to_vector('[0.0,0.0]'));",
			"call dolt_commit('-am', 'adding closest vector');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:           "select id from vectors order by vec_distance('[0.0,0.0]', v) limit 2;",
				Expected:        []sql.Row{{4}, {2}},
				ExpectedIndexes: []string{"v_idx"},
			},
			{
				Query:           "select id from vectors as of @commit1 order by vec_distance('[0.0,0.0]', v) limit 2;",
				Expected:        []sql.Row{{2}, {1}},
				ExpectedIndexes: []string{"v_idx"},
			},
		},
	},
	{
		Name: "test as of indexed join (https://github.com/dolthub/dolt/issues/2189)",
		SetUpScript: []string{
			"create table a (pk int primary key, c1 int)",
			"call DOLT_ADD('.')",
			"insert into a values (1,1), (2,2), (3,3)",
			"CALL DOLT_COMMIT('-a', '-m', 'first commit')",
			"insert into a values (4,4), (5,5), (6,6)",
			"CALL DOLT_COMMIT('-a', '-m', 'second commit')",
			"set @second_commit = (select commit_hash from dolt_log order by date desc limit 1)",
			"set @first_commit = (select commit_hash from dolt_log order by date desc limit 1,1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select a1.* from a as of @second_commit a1 " +
					"left join a as of @first_commit a2 on a1.pk = a2.pk where a2.pk is null order by 1",
				Expected: []sql.Row{
					{4, 4},
					{5, 5},
					{6, 6},
				},
			},
			{
				Query: "select a1.* from a as of @second_commit a1 " +
					"left join a as of @second_commit a2 on a1.pk = a2.pk where a2.pk is null order by 1",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "left outer merge join with a single matching right row per key and non-merge filter (https://github.com/dolthub/doltgresql/issues/3939)",
		SetUpScript: []string{
			"create table r (id varchar(4) primary key, grp varchar(4) not null, key(grp))",
			"create table l (id varchar(4) primary key, k varchar(4), m varchar(4) not null, st varchar(10) not null, key(k), key(m))",
			"insert into r values ('0a','01'),('14','01'),('1e','02')",
			"insert into l values ('a1','0a','02','active'),('a2','0a','01','active'),('b1','14','01','active'),('b2','1e','02','active'),('b3','1e','02','removed'),('b4',null,'02','active'),('b5','14','09','active'),('b6','1e','09','active')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select /*+ JOIN_ORDER(f, s) MERGE_JOIN(f, s) */ f.id, s.id from l f " +
					"left join r s on s.id = f.k and s.grp = f.m where f.st = 'active' and f.k is not null order by 1",
				Expected: []sql.Row{
					{"a1", nil},
					{"a2", "0a"},
					{"b1", "14"},
					{"b2", "1e"},
					{"b5", nil},
					{"b6", nil},
				},
			},
			{
				Query: "select /*+ JOIN_ORDER(f, s) MERGE_JOIN(f, s) */ f.id from l f " +
					"left join r s on s.id = f.k and s.grp = f.m where f.st = 'active' and f.k is not null and s.id is null order by 1",
				Expected: []sql.Row{{"a1"}, {"b5"}, {"b6"}},
			},
		},
	},
	{
		// The left join column's collation differs from that of the first field in its tuple, so comparing with the first
		// field's collation instead of the join column's gives wrong results.
		Name: "merge join on a column that is not the first field of the index tuple",
		SetUpScript: []string{
			"create table l (id int primary key, a varchar(10) collate utf8mb4_0900_bin, b varchar(10) collate utf8mb4_0900_ai_ci, key ab (a, b))",
			"create table r (id int primary key, b varchar(10) collate utf8mb4_0900_ai_ci, key b (b))",
			"insert into l values (1,'x','apple'),(2,'x','BANANA'),(3,'x','cherry'),(4,'x','Date'),(5,'y','apple')",
			"insert into r values (1,'APPLE'),(2,'banana'),(3,'Cherry'),(4,'elderberry')",

			"create table l_int (id int primary key, a int, b varchar(10) collate utf8mb4_0900_ai_ci, key ab (a, b))",
			"insert into l_int values (1,1,'apple'),(2,1,'BANANA'),(3,1,'cherry'),(4,1,'Date'),(5,2,'apple')",

			// the first field of a keyless table's value tuple is the row's cardinality
			"create table l_keyless (b varchar(10) collate utf8mb4_0900_ai_ci, id int, key b (b))",
			"create table r_keyless (id int, b varchar(10) collate utf8mb4_0900_ai_ci, key b (b))",
			"insert into l_keyless values ('apple',1),('BANANA',2),('cherry',3),('Date',4)",
			"insert into r_keyless values (1,'APPLE'),(2,'banana'),(3,'Cherry'),(4,'elderberry')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// left key, right key
				Query:    "select /*+ JOIN_ORDER(l, r) MERGE_JOIN(l, r) */ l.id, r.id from l join r on l.b = r.b where l.a = 'x' order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "select /*+ JOIN_ORDER(l, r) MERGE_JOIN(l, r) */ l.id, r.id from l left join r on l.b = r.b where l.a = 'x' order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, nil}},
			},
			{
				Query:    "select /*+ JOIN_ORDER(l_int, r) MERGE_JOIN(l_int, r) */ l_int.id, r.id from l_int join r on l_int.b = r.b where l_int.a = 1 order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				// left key, right value
				Query:    "select /*+ JOIN_ORDER(l, r_keyless) MERGE_JOIN(l, r_keyless) */ l.id, r_keyless.id from l join r_keyless on l.b = r_keyless.b where l.a = 'x' order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				// left value, right key
				Query:    "select /*+ JOIN_ORDER(l_keyless, r) MERGE_JOIN(l_keyless, r) */ l_keyless.id, r.id from l_keyless join r on l_keyless.b = r.b order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				// left value, right value
				Query:    "select /*+ JOIN_ORDER(l_keyless, r_keyless) MERGE_JOIN(l_keyless, r_keyless) */ l_keyless.id, r_keyless.id from l_keyless join r_keyless on l_keyless.b = r_keyless.b order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
		},
	},
	{
		// The left rows only differ by case, so the right rows matching the first must be reused for the second.
		Name: "merge join with equivalent left values in a column that is not the first field of the index tuple",
		SetUpScript: []string{
			"create table l (id int primary key, a varchar(10) collate utf8mb4_0900_bin, b varchar(10) collate utf8mb4_0900_ai_ci, key ab (a, b))",
			"create table l_keyless (id int, b varchar(10) collate utf8mb4_0900_ai_ci, key b (b))",
			"create table r (id int primary key, b varchar(10) collate utf8mb4_0900_ai_ci, key b (b))",
			"insert into l values (1,'x','apple'),(2,'x','APPLE'),(3,'x','banana')",
			"insert into l_keyless values (1,'apple'),(2,'APPLE'),(3,'banana')",
			"insert into r values (1,'apple'),(2,'APPLE'),(3,'Banana')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select /*+ JOIN_ORDER(l, r) MERGE_JOIN(l, r) */ l.id, r.id from l join r on l.b = r.b where l.a = 'x' order by 1, 2",
				Expected: []sql.Row{{1, 1}, {1, 2}, {2, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "select /*+ JOIN_ORDER(l_keyless, r) MERGE_JOIN(l_keyless, r) */ l_keyless.id, r.id from l_keyless join r on l_keyless.b = r.b order by 1, 2",
				Expected: []sql.Row{{1, 1}, {1, 2}, {2, 1}, {2, 2}, {3, 3}},
			},
		},
	},
	{
		Name: "Show create table with various keys and constraints",
		SetUpScript: []string{
			"create table t1(a int primary key, b varchar(10) not null default 'abc')",
			"alter table t1 add constraint ck1 check (b like '%abc%')",
			"create index t1b on t1(b)",
			"create table t2(c int primary key, d varchar(10))",
			"alter table t2 add constraint fk1 foreign key (d) references t1 (b)",
			"alter table t2 add constraint t2du unique (d)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "show create table t1",
				Expected: []sql.Row{
					{"t1", "CREATE TABLE `t1` (\n" +
						"  `a` int NOT NULL,\n" +
						"  `b` varchar(10) NOT NULL DEFAULT 'abc',\n" +
						"  PRIMARY KEY (`a`),\n" +
						"  KEY `t1b` (`b`),\n" +
						"  CONSTRAINT `ck1` CHECK (`b` LIKE '%abc%')\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
			{
				Query: "show create table t2",
				Expected: []sql.Row{
					{"t2", "CREATE TABLE `t2` (\n" +
						"  `c` int NOT NULL,\n" +
						"  `d` varchar(10),\n" +
						"  PRIMARY KEY (`c`),\n" +
						"  UNIQUE KEY `t2du` (`d`),\n" +
						"  CONSTRAINT `fk1` FOREIGN KEY (`d`) REFERENCES `t1` (`b`)\n" +
						") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"},
				},
			},
		},
	},
	{
		Name: "Query table with 10K rows ",
		SetUpScript: []string{
			"create table bigTable (pk int primary key, c0 int);",
			makeLargeInsert(10_000),
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select count(*) from bigTable;",
				Expected: []sql.Row{
					{int32(10_000)},
				},
			},
			{
				Query: "select * from bigTable order by pk limit 5 offset 9990;",
				Expected: []sql.Row{
					{int64(9990), int64(9990)},
					{int64(9991), int64(9991)},
					{int64(9992), int64(9992)},
					{int64(9993), int64(9993)},
					{int64(9994), int64(9994)},
				},
			},
		},
	},
	{
		Name: "SHOW CREATE PROCEDURE works with Dolt external procedures",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SHOW CREATE PROCEDURE dolt_checkout;",
				Expected: []sql.Row{
					{
						"dolt_checkout",
						"",
						"CREATE PROCEDURE dolt_checkout() SELECT 'External stored procedure';",
						"utf8mb4",
						"utf8mb4_0900_bin",
						"utf8mb4_0900_bin",
					},
				},
			},
		},
	},
	{
		Name: "Prepared ASOF",
		SetUpScript: []string{
			"set @Commit1 = '';",
			"set @Commit2 = '';",
			"create table test (pk int primary key, c1 int)",
			"call dolt_add('.')",
			"insert into test values (0,0), (1,1);",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table');",
			"call dolt_branch('-c', 'main', 'newb')",
			"alter table test add column c2 int;",
			"call dolt_commit_hash_out(@Commit2, '-am', 'alter table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from test as of 'HEAD~' where pk=?;",
				Expected: []sql.Row{{0, 0}},
				Bindings: map[string]sqlparser.Expr{
					"v1": sqlparser.NewIntVal([]byte("0")),
				},
			},
			{
				Query:    "select * from test as of hashof('HEAD') where pk=?;",
				Expected: []sql.Row{{1, 1, nil}},
				Bindings: map[string]sqlparser.Expr{
					"v1": sqlparser.NewIntVal([]byte("1")),
				},
			},
			{
				Query:    "select * from test as of @Commit1 where pk=?;",
				Expected: []sql.Row{{0, 0}},
				Bindings: map[string]sqlparser.Expr{
					"v1": sqlparser.NewIntVal([]byte("0")),
				},
			},
			{
				Query:    "select * from test as of @Commit2 where pk=?;",
				Expected: []sql.Row{{0, 0, nil}},
				Bindings: map[string]sqlparser.Expr{
					"v1": sqlparser.NewIntVal([]byte("0")),
				},
			},
		},
	},
	{
		Name: "blame: composite pk ordered output with correct header (bats repro)",
		SetUpScript: []string{
			"CREATE TABLE t(pk varchar(20), val int)",
			"ALTER TABLE t ADD PRIMARY KEY (pk, val)",
			"INSERT INTO t VALUES ('zzz',4),('mult',1),('sub',2),('add',5)",
			"CALL dolt_commit('-Am', 'add rows');",
			"INSERT INTO t VALUES ('dolt',0),('alt',12),('del',8),('ctl',3)",
			"CALL dolt_commit('-am', 'add more rows');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT pk, val, message FROM dolt_blame_t",
				Expected: []sql.Row{
					{"add", 5, "add rows"},
					{"alt", 12, "add more rows"},
					{"ctl", 3, "add more rows"},
					{"del", 8, "add more rows"},
					{"dolt", 0, "add more rows"},
					{"mult", 1, "add rows"},
					{"sub", 2, "add rows"},
					{"zzz", 4, "add rows"},
				},
			},
			{
				// Test case-insensitive table name
				Query: "SELECT count(*) FROM dolt_blame_T",
				Expected: []sql.Row{
					{8},
				},
			},
		},
	},
	{
		Name: "blame: table and pk require identifier quoting",
		SetUpScript: []string{
			"create table `t-1` (`p-k` int primary key, col1 varchar(100));",
			"insert into `t-1` values (1, 'one');",
			"CALL dolt_commit('-Am', 'adding table t-1');",
			"insert into `t-1` values (2, 'two');",
			"CALL dolt_commit('-Am', 'adding another row to t-1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT `p-k`, message FROM `dolt_blame_t-1`;",
				Expected: []sql.Row{
					{1, "adding table t-1"},
					{2, "adding another row to t-1"},
				},
			},
		},
	},
	{
		Name: "dolt_docs panic",
		SetUpScript: []string{
			"INSERT INTO dolt_docs VALUES ('name','content1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "INSERT INTO dolt_docs VALUES ('name','content2') ON DUPLICATE KEY UPDATE doc_text = '789';",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT * FROM dolt_docs order by doc_name desc;",
				Expected: []sql.Row{{"name", "789"}, {doltdb.AgentDoc, doltdb.DefaultAgentDocValue}},
			},
		},
	},
	{
		Name: "Nautobot FOREIGN KEY panic repro",
		SetUpScript: []string{
			"CREATE TABLE `auth_user` (" +
				"	`password` varchar(128) NOT NULL," +
				"	`last_login` datetime," +
				"	`is_superuser` tinyint NOT NULL," +
				"	`username` varchar(150) NOT NULL," +
				"	`first_name` varchar(150) NOT NULL," +
				"	`last_name` varchar(150) NOT NULL," +
				"	`email` varchar(254) NOT NULL," +
				"	`is_staff` tinyint NOT NULL," +
				"	`is_active` tinyint NOT NULL," +
				"	`date_joined` datetime NOT NULL," +
				"	`id` char(32) NOT NULL," +
				"	`config_data` json NOT NULL," +
				"	PRIMARY KEY (`id`)," +
				"	UNIQUE KEY `username` (`username`)" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin",
			"CREATE TABLE `users_token` (" +
				"	`id` char(32) NOT NULL," +
				"	`created` datetime NOT NULL," +
				"	`expires` datetime," +
				"	`key` varchar(40) NOT NULL," +
				"	`write_enabled` tinyint NOT NULL," +
				"	`description` varchar(200) NOT NULL," +
				"	`user_id` char(32) NOT NULL," +
				"	PRIMARY KEY (`id`)," +
				"	UNIQUE KEY `key` (`key`)," +
				"	KEY `users_token_user_id_af964690` (`user_id`)," +
				"	CONSTRAINT `users_token_user_id_af964690_fk_auth_user_id` FOREIGN KEY (`user_id`) REFERENCES `auth_user` (`id`)" +
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
			"INSERT INTO `auth_user` (`password`,`last_login`,`is_superuser`,`username`,`first_name`,`last_name`,`email`,`is_staff`,`is_active`,`date_joined`,`id`,`config_data`)" +
				"VALUES ('pbkdf2_sha256$216000$KRpZeDPgwc5E$vl/2hwrmtnckaBT0A8pf63Ph+oYuCHYI7qozMTZihTo=',NULL,1,'admin','','','admin@example.com',1,1,'2022-08-30 18:27:21.810049','1056443cc03446c592fa4c06bb06a1a6','{}');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "INSERT INTO `users_token` (`id`, `user_id`, `created`, `expires`, `key`, `write_enabled`, `description`) " +
					"VALUES ('acc2e157db2845a79221cc654b1dcecc', '1056443cc03446c592fa4c06bb06a1a6', '2022-08-30 18:27:21.948487', NULL, '0123456789abcdef0123456789abcdef01234567', 1, '');",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0x1, InsertID: 0x0}}},
			},
		},
	},
	{
		Name: "dolt_schemas schema",
		SetUpScript: []string{
			"CREATE TABLE viewtest(v1 int, v2 int)",
			"CREATE VIEW view1 AS SELECT v1 FROM viewtest",
			"CREATE VIEW view2 AS SELECT v2 FROM viewtest",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT type, name, fragment FROM dolt_schemas ORDER BY 1, 2",
				Expected: []sql.Row{
					{"view", "view1", "CREATE VIEW view1 AS SELECT v1 FROM viewtest"},
					{"view", "view2", "CREATE VIEW view2 AS SELECT v2 FROM viewtest"},
				},
			},
			{
				Query:       "CREATE VIEW VIEW1 AS SELECT v2 FROM viewtest",
				ExpectedErr: sql.ErrExistingView,
			},
			{
				Query:            "drop view view1",
				SkipResultsCheck: true,
			},
			{
				Query: "SELECT type, name, fragment FROM dolt_schemas ORDER BY 1, 2",
				Expected: []sql.Row{
					{"view", "view2", "CREATE VIEW view2 AS SELECT v2 FROM viewtest"},
				},
			},
			{
				Query:            "CREATE VIEW VIEW1 AS SELECT v1 FROM viewtest",
				SkipResultsCheck: true,
			},
			{
				Query: "SELECT type, name, fragment FROM dolt_schemas ORDER BY 1, 2",
				Expected: []sql.Row{
					{"view", "view1", "CREATE VIEW VIEW1 AS SELECT v1 FROM viewtest"},
					{"view", "view2", "CREATE VIEW view2 AS SELECT v2 FROM viewtest"},
				},
			},
			{
				// dolt_schemas is not directly modifiable; a direct UPDATE
				// must return a clean error, not panic.
				Query:          "UPDATE dolt_schemas SET name = 'x' WHERE name = 'view1'",
				ExpectedErrStr: "the dolt_schemas table cannot be modified directly",
			},
		},
	},
	{
		// Regression test for a customer-reported issue where the length of the
		// information_schema.triggers.name column was too short for a long trigger name.
		Name: "join dolt_schemas on information_schema.triggers for a trigger with a long name",
		SetUpScript: []string{
			`CREATE TABLE example_table (id INT AUTO_INCREMENT PRIMARY KEY, value VARCHAR(50));`,
			`CREATE TRIGGER this_is_a_trigger_name_that_is_exactly_sixty_five_characters_long
					BEFORE INSERT ON example_table
					FOR EACH ROW BEGIN SET NEW.value = UPPER(NEW.value); END;`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `SELECT t.trigger_name, length(s.fragment)
							FROM information_schema.triggers t
							JOIN dolt_schemas s ON s.type = 'trigger' AND s.name = t.TRIGGER_NAME
							WHERE t.EVENT_OBJECT_TABLE IN ('example_table');`,
				Expected: []sql.Row{{"this_is_a_trigger_name_that_is_exactly_sixty_five_characters_long", 178}},
			},
		},
	},
	{
		Name: "test hashof",
		SetUpScript: []string{
			"CREATE TABLE hashof_test (pk int primary key, c1 int)",
			"INSERT INTO hashof_test values (1,1), (2,2), (3,3)",
			"CALL DOLT_ADD('hashof_test')",
			"CALL DOLT_COMMIT('-a', '-m', 'first commit')",
			"SET @Commit1 = (SELECT commit_hash FROM DOLT_LOG() LIMIT 1)",
			"INSERT INTO hashof_test values (4,4), (5,5), (6,6)",
			"CALL DOLT_COMMIT('-a', '-m', 'second commit')",
			"SET @Commit2 = (SELECT commit_hash from DOLT_LOG() LIMIT 1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT (hashof(@Commit1) = hashof(@Commit2))",
				Expected: []sql.Row{{false}},
			},
			{
				Query: "SELECT (hashof(@Commit1) = hashof('HEAD~1'))",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query: "SELECT (hashof(@Commit2) = hashof('HEAD'))",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query: "SELECT (hashof(@Commit2) = hashof('main'))",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query:          "SELECT hashof('non_branch')",
				ExpectedErrStr: "invalid ref spec",
			},
			{
				// Test that a short commit is invalid. This may change in the future.
				Query:          "SELECT hashof(left(@Commit2,30))",
				ExpectedErrStr: "invalid ref spec",
			},
		},
	},
	{
		// Assert that tables can have the same tag values without causing any problems.
		Name: "Overlapping column tags – errors",
		SetUpScript: []string{
			"CREATE TABLE t2(pk int primary key, c1 int, c2 float);",
			"INSERT INTO t2 VALUES (1, -1, 1.11), (2, -2, 2.22);",
			"CALL dolt_update_column_tag('t2', 'pk', 1);",
			"CALL dolt_update_column_tag('t2', 'c1', 2);",
			"CALL dolt_update_column_tag('t2', 'c2', 3);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// re-using the same column tag in a table is not allowed
				Query:          "CALL dolt_update_column_tag('t2', 'c2', 2);",
				ExpectedErrStr: "failed to update table schema: two different columns with the same tag",
			},
		},
	},
	{
		// Assert that tables can have the same tag values without causing any problems.
		Name: "Overlapping column tags – join",
		SetUpScript: []string{
			"CREATE TABLE t1(pk int primary key, c1 varchar(100), c2 int);",
			"CREATE TABLE t2(pk int primary key, c1 int, c2 float);",
			"INSERT INTO t1 VALUES (1, 'one', 1), (2, 'two', 2);",
			"INSERT INTO t2 VALUES (1, -1, 1.11), (2, -2, 2.22);",

			// reset column tags so that each table has the same tags
			"CALL dolt_update_column_tag('t1', 'pk', 1);",
			"CALL dolt_update_column_tag('t1', 'c1', 2);",
			"CALL dolt_update_column_tag('t1', 'c2', 3);",
			"CALL dolt_update_column_tag('t2', 'pk', 1);",
			"CALL dolt_update_column_tag('t2', 'c1', 2);",
			"CALL dolt_update_column_tag('t2', 'c2', 3);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// Assert that we can pull out each column correctly, without confusing columns
				Query: "SELECT t1.pk, t2.pk, t1.c1, t2.c1, t1.c2, t2.c2 from t1 join t2 on t1.pk = t2.pk;",
				Expected: []sql.Row{
					{1, 1, "one", -1, 1, 1.11},
					{2, 2, "two", -2, 2, 2.22},
				},
			},
			{
				Query: "SELECT dt1.pk, dt2.pk, dt1.c1, dt2.c1, dt1.c2, dt2.c2 from (SELECT * FROM t1) dt1 join (SELECT * FROM t2) dt2 on dt1.pk = dt2.pk;",
				Expected: []sql.Row{
					{1, 1, "one", -1, 1, 1.11},
					{2, 2, "two", -2, 2, 2.22},
				},
			},
		},
	},
	{
		// Assert that multiple tables can have the same tag values without causing problems.
		Name: "Overlapping column tags – merge",
		SetUpScript: []string{
			"CREATE TABLE t1(pk int primary key, c1 varchar(100), c2 int);",
			"CREATE TABLE t2(pk int primary key, c1 int, c2 float);",
			"INSERT INTO t1 VALUES (1, 'one', 1), (2, 'two', 2);",
			"INSERT INTO t2 VALUES (1, -1, 1.11), (2, -2, 2.22);",

			// reset column tags so that each table has the same tags
			"CALL dolt_update_column_tag('t1', 'pk', 1);",
			"CALL dolt_update_column_tag('t1', 'c1', 2);",
			"CALL dolt_update_column_tag('t1', 'c2', 3);",
			"CALL dolt_update_column_tag('t2', 'pk', 1);",
			"CALL dolt_update_column_tag('t2', 'c1', 2);",
			"CALL dolt_update_column_tag('t2', 'c2', 3);",

			"CALL dolt_commit('-Am', 'initial tables');",
			"CALL dolt_branch('b1');",
			"CALL dolt_commit('--allow-empty', '-m', 'empty commit');",

			// Check out branch b1, make a change
			"CALL dolt_checkout('b1');",
			"UPDATE t1 SET c1 = 'UNO' where pk=1;",
			"CALL dolt_commit('-Am', 'changes on b1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_checkout('main');",
				Expected: []sql.Row{{0, "Switched to branch 'main'"}},
			},
			{
				Query:    "CALL dolt_merge('b1');",
				Expected: []sql.Row{{doltCommit, 0, 0, "merge successful"}},
			},
			{
				// Assert that we can pull out each column correctly, without confusing columns
				Query: "SELECT t1.pk, t2.pk, t1.c1, t2.c1, t1.c2, t2.c2 from t1 join t2 on t1.pk = t2.pk;",
				Expected: []sql.Row{
					{1, 1, "UNO", -1, 1, 1.11},
					{2, 2, "two", -2, 2, 2.22},
				},
			},
			{
				// Alter the schema to test DDL operations
				Query:    "ALTER TABLE t1 drop column c2, add column c3 varchar(100) default 'foo';",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// Assert that we can still pull out the data in a join correctly after altering the schema
				Query: "SELECT t1.pk, t2.pk, t1.c1, t2.c1, t1.c3, t2.c2 from t1 join t2 on t1.pk = t2.pk;",
				Expected: []sql.Row{
					{1, 1, "UNO", -1, "foo", 1.11},
					{2, 2, "two", -2, "foo", 2.22},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10003
		Name: "Nonmatching column tags – preserves FK",
		SetUpScript: []string{
			"CREATE TABLE parent(pk int primary key);",
			"INSERT INTO parent VALUES (1), (2), (3);",
			"CREATE TABLE t1(pk int primary key, c1 varchar(100), c2 int);",
			"ALTER TABLE t1 ADD CONSTRAINT fk1 FOREIGN KEY (c2) REFERENCES parent(pk);",
			"INSERT INTO t1 VALUES (1, 'one', 1), (2, 'two', 2);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_update_column_tag('t1', 'c2', 3);",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_commit('-Am', 'initial tables');",
				Expected: []sql.Row{{doltCommit}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/pull/11152
		Name: "Updating column tag preserves foreign keys, indexes, checks, and table metadata",
		SetUpScript: []string{
			"CREATE TABLE parent (pk INT PRIMARY KEY);",
			"INSERT INTO parent VALUES (1), (2), (3);",
			`CREATE TABLE t1 (
				pk INT NOT NULL,
				region VARCHAR(8) NOT NULL,
				email VARCHAR(255) NOT NULL,
				c2 INT,
				parent_pk INT,
				PRIMARY KEY (region, pk),
				UNIQUE KEY email_idx (email(16)) COMMENT 'email lookup',
				KEY c2_desc_idx (c2 DESC, region),
				CONSTRAINT email_format CHECK (email LIKE '%@%'),
				CONSTRAINT fk1 FOREIGN KEY (c2) REFERENCES parent(pk),
				CONSTRAINT fk_self FOREIGN KEY (region, parent_pk) REFERENCES t1(region, pk)
			) COLLATE=utf8mb4_general_ci COMMENT='accounts table';`,
			"INSERT INTO t1 VALUES (1, 'us', 'a@example.com', 1, 1), (2, 'us', 'b@example.com', 2, 1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_update_column_tag('parent', 'pk', 9001);",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_update_column_tag('t1', 'pk', 9002);",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_update_column_tag('t1', 'email', 9003);",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_update_column_tag('t1', 'c2', 9004);",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_update_column_tag('t1', 'parent_pk', 9005);",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_commit('-Am', 'updated column tags');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:          "CALL dolt_update_column_tag('t1', 'c2', 9002);",
				ExpectedErrStr: "failed to update table schema: two different columns with the same tag",
			},
			{
				Query:    "CALL dolt_verify_constraints('--all');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SHOW CREATE TABLE t1;",
				Expected: []sql.Row{{"t1", "CREATE TABLE `t1` (\n  `pk` int NOT NULL,\n  `region` varchar(8) NOT NULL,\n  `email` varchar(255) NOT NULL,\n  `c2` int,\n  `parent_pk` int,\n  PRIMARY KEY (`region`,`pk`),\n  KEY `c2_desc_idx` (`c2` DESC,`region`),\n  UNIQUE KEY `email_idx` (`email`(16)) COMMENT 'email lookup',\n  KEY `fk_self` (`region`,`parent_pk`),\n  CONSTRAINT `fk1` FOREIGN KEY (`c2`) REFERENCES `parent` (`pk`),\n  CONSTRAINT `fk_self` FOREIGN KEY (`region`,`parent_pk`) REFERENCES `t1` (`region`,`pk`),\n  CONSTRAINT `email_format` CHECK (`email` LIKE '%@%')\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci COMMENT='accounts table'"}},
			},
			{
				Query:       "INSERT INTO t1 VALUES (3, 'us', 'invalid', 1, 1);",
				ExpectedErr: sql.ErrCheckConstraintViolated,
			},
			{
				Query:       "INSERT INTO t1 VALUES (3, 'us', 'c@example.com', 99, 1);",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				Query:       "INSERT INTO t1 VALUES (3, 'us', 'c@example.com', 1, 99);",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				Query:       "DELETE FROM parent WHERE pk = 1;",
				ExpectedErr: sql.ErrForeignKeyParentViolation,
			},
			{
				Query:       "DELETE FROM t1 WHERE pk = 1;",
				ExpectedErr: sql.ErrForeignKeyParentViolation,
			},
			{
				Query:    "SELECT pk, email FROM t1 WHERE email = 'b@example.com';",
				Expected: []sql.Row{{2, "b@example.com"}},
			},
			{
				Query:    "SELECT pk, c2 FROM t1 WHERE c2 = 2;",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:    "SELECT pk, region, email FROM t1 WHERE region = 'us' AND pk = 2;",
				Expected: []sql.Row{{2, "us", "b@example.com"}},
			},
			{
				Query:    "SELECT pk, region, email, c2, parent_pk FROM t1 ORDER BY pk;",
				Expected: []sql.Row{{1, "us", "a@example.com", 1, 1}, {2, "us", "b@example.com", 2, 1}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/pull/11152
		Name: "Updating column tag on keyless table preserves index and foreign key",
		SetUpScript: []string{
			"CREATE TABLE k_parent (pk INT PRIMARY KEY);",
			"INSERT INTO k_parent VALUES (1), (2);",
			`CREATE TABLE k_child (
				a INT,
				b VARCHAR(32),
				KEY b_idx (b),
				CONSTRAINT fk_k FOREIGN KEY (a) REFERENCES k_parent(pk)
			);`,
			"INSERT INTO k_child VALUES (1, 'one'), (2, 'two');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_update_column_tag('k_parent', 'pk', 9101);",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_update_column_tag('k_child', 'a', 9102);",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_update_column_tag('k_child', 'b', 9103);",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_commit('-Am', 'updated keyless column tags');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "CALL dolt_verify_constraints('--all');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SHOW CREATE TABLE k_child;",
				Expected: []sql.Row{{"k_child", "CREATE TABLE `k_child` (\n  `a` int,\n  `b` varchar(32),\n  KEY `b_idx` (`b`),\n  KEY `fk_k` (`a`),\n  CONSTRAINT `fk_k` FOREIGN KEY (`a`) REFERENCES `k_parent` (`pk`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:       "INSERT INTO k_child VALUES (99, 'bad');",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				Query:       "DELETE FROM k_parent WHERE pk = 1;",
				ExpectedErr: sql.ErrForeignKeyParentViolation,
			},
			{
				Query:    "SELECT a, b FROM k_child WHERE b = 'two';",
				Expected: []sql.Row{{2, "two"}},
			},
		},
	},
	{
		Name: "descending index columns",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, a INT, b INT NOT NULL, INDEX ab (a DESC, b));",
			"INSERT INTO t VALUES (1, 1, 1), (2, 1, 2), (3, 2, 1), (4, NULL, 3), (5, 3, 4);",
			"CALL dolt_commit('-Am', 'table with a descending index');",
			"ALTER TABLE t ADD INDEX b_desc (b DESC);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT statement FROM dolt_patch('HEAD~', 'HEAD', 't') WHERE diff_type = 'schema'",
				Expected: []sql.Row{{"CREATE TABLE `t` (\n  `pk` int NOT NULL,\n  `a` int,\n  `b` int NOT NULL,\n  PRIMARY KEY (`pk`),\n  KEY `ab` (`a` DESC,`b`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;"}},
			},
			{
				Query:    "SELECT statement FROM dolt_patch('HEAD', 'WORKING', 't')",
				Expected: []sql.Row{{"ALTER TABLE `t` ADD INDEX `b_desc`(`b` DESC);"}},
			},
			{
				Query: "SHOW CREATE TABLE t",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n" +
					"  `pk` int NOT NULL,\n" +
					"  `a` int,\n" +
					"  `b` int NOT NULL,\n" +
					"  PRIMARY KEY (`pk`),\n" +
					"  KEY `ab` (`a` DESC,`b`),\n" +
					"  KEY `b_desc` (`b` DESC)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query: "SELECT index_name, column_name, collation FROM information_schema.statistics WHERE table_name = 't' ORDER BY index_name, seq_in_index",
				Expected: []sql.Row{
					{"ab", "a", "D"},
					{"ab", "b", "A"},
					{"b_desc", "b", "D"},
					{"PRIMARY", "pk", "A"},
				},
			},
			{
				Query: "EXPLAIN PLAN SELECT pk FROM t WHERE a > 0 ORDER BY a DESC, b",
				Expected: []sql.Row{
					{"Project"},
					{" ├─ columns: [t.pk]"},
					{" └─ IndexedTableAccess(t)"},
					{"     ├─ index: [t.a DESC,t.b]"},
					{"     ├─ filters: [{(0, ∞), [NULL, ∞)}]"},
					{"     └─ columns: [pk a b]"},
				},
			},
			{
				Query: "EXPLAIN PLAN SELECT pk FROM t WHERE a > 0 ORDER BY a, b DESC",
				Expected: []sql.Row{
					{"Project"},
					{" ├─ columns: [t.pk]"},
					{" └─ IndexedTableAccess(t)"},
					{"     ├─ index: [t.a DESC,t.b]"},
					{"     ├─ filters: [{(0, ∞), [NULL, ∞)}]"},
					{"     ├─ columns: [pk a b]"},
					{"     └─ reverse: true"},
				},
			},
			{
				Query: "EXPLAIN PLAN SELECT pk FROM t WHERE a > 0 ORDER BY a, b",
				Expected: []sql.Row{
					{"Project"},
					{" ├─ columns: [t.pk]"},
					{" └─ Sort(t.a ASC, t.b ASC)"},
					{"     └─ IndexedTableAccess(t)"},
					{"         ├─ index: [t.a DESC,t.b]"},
					{"         ├─ filters: [{(0, ∞), [NULL, ∞)}]"},
					{"         └─ columns: [pk a b]"},
				},
			},
			{
				Query: "EXPLAIN PLAN SELECT pk FROM t ORDER BY b DESC",
				Expected: []sql.Row{
					{"Project"},
					{" ├─ columns: [t.pk]"},
					{" └─ IndexedTableAccess(t)"},
					{"     ├─ index: [t.b DESC]"},
					{"     ├─ filters: [{[NULL, ∞)}]"},
					{"     └─ columns: [pk b]"},
				},
			},
			{
				Query:    "SELECT pk FROM t WHERE a > 0 ORDER BY a DESC, b",
				Expected: []sql.Row{{5}, {3}, {1}, {2}},
			},
			{
				Query:    "SELECT pk FROM t WHERE a > 0 ORDER BY a, b DESC",
				Expected: []sql.Row{{2}, {1}, {3}, {5}},
			},
			{
				Query:    "SELECT pk FROM t ORDER BY b DESC, pk",
				Expected: []sql.Row{{5}, {4}, {2}, {1}, {3}},
			},
			{
				Query:    "SELECT pk FROM t WHERE a IS NULL",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "SELECT pk FROM t WHERE a = 1 AND b > 1",
				Expected: []sql.Row{{2}},
			},
			{
				Query: "ALTER TABLE t MODIFY COLUMN a BIGINT",
			},
			{
				Query:    "SELECT pk FROM t WHERE a > 1 ORDER BY a DESC",
				Expected: []sql.Row{{5}, {3}},
			},
			{
				Query:    "SELECT statement FROM dolt_patch('HEAD', 'WORKING', 't') ORDER BY statement_order",
				Expected: []sql.Row{{"ALTER TABLE `t` MODIFY COLUMN `a` bigint;"}, {"ALTER TABLE `t` ADD INDEX `b_desc`(`b` DESC);"}},
			},
		},
	},
	{
		Name: "descending index chosen among candidates",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, a INT, b INT, INDEX ab (a DESC, b), INDEX ab_desc (a DESC, b DESC));",
			"INSERT INTO t VALUES (1, 1, 1), (2, 1, 2), (3, 2, 1), (4, NULL, 3), (5, 2, NULL);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "EXPLAIN PLAN SELECT pk FROM t ORDER BY a DESC, b DESC",
				Expected: []sql.Row{
					{"Project"},
					{" ├─ columns: [t.pk]"},
					{" └─ IndexedTableAccess(t)"},
					{"     ├─ index: [t.a DESC,t.b DESC]"},
					{"     ├─ filters: [{[NULL, ∞), [NULL, ∞)}]"},
					{"     └─ columns: [pk a b]"},
				},
			},
			{
				Query: "EXPLAIN PLAN SELECT pk FROM t ORDER BY a, b",
				Expected: []sql.Row{
					{"Project"},
					{" ├─ columns: [t.pk]"},
					{" └─ IndexedTableAccess(t)"},
					{"     ├─ index: [t.a DESC,t.b DESC]"},
					{"     ├─ filters: [{[NULL, ∞), [NULL, ∞)}]"},
					{"     ├─ columns: [pk a b]"},
					{"     └─ reverse: true"},
				},
			},
			{
				Query: "EXPLAIN PLAN SELECT pk FROM t ORDER BY a DESC, b",
				Expected: []sql.Row{
					{"Project"},
					{" ├─ columns: [t.pk]"},
					{" └─ IndexedTableAccess(t)"},
					{"     ├─ index: [t.a DESC,t.b]"},
					{"     ├─ filters: [{[NULL, ∞), [NULL, ∞)}]"},
					{"     └─ columns: [pk a b]"},
				},
			},
			{
				Query:    "SELECT pk FROM t ORDER BY a DESC, b DESC",
				Expected: []sql.Row{{3}, {5}, {2}, {1}, {4}},
			},
			{
				Query:    "SELECT pk FROM t ORDER BY a, b",
				Expected: []sql.Row{{4}, {1}, {2}, {5}, {3}},
			},
			{
				Query:    "SELECT pk FROM t ORDER BY a DESC, b",
				Expected: []sql.Row{{5}, {3}, {1}, {2}, {4}},
			},
		},
	},
	{
		Name: "descending indexes across branches and merges",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, a INT, b VARCHAR(10), INDEX idx_a (a DESC));",
			"INSERT INTO t VALUES (1, 3, 'c'), (2, 1, 'a'), (3, NULL, 'b');",
			"CALL dolt_commit('-Am', 'create table');",
			"CALL dolt_checkout('-b', 'branch1');",
			"ALTER TABLE t ADD INDEX idx_ab (a, b DESC);",
			"INSERT INTO t VALUES (4, 2, 'd');",
			"CALL dolt_commit('-Am', 'add index on branch1');",
			"CALL dolt_checkout('main');",
			"INSERT INTO t VALUES (5, 4, 'e');",
			"CALL dolt_commit('-Am', 'insert on main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT from_create_statement, to_create_statement FROM dolt_schema_diff('main', 'branch1', 't')",
				Expected: []sql.Row{{
					"CREATE TABLE `t` (\n  `pk` int NOT NULL,\n  `a` int,\n  `b` varchar(10),\n  PRIMARY KEY (`pk`),\n  KEY `idx_a` (`a` DESC)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
					"CREATE TABLE `t` (\n  `pk` int NOT NULL,\n  `a` int,\n  `b` varchar(10),\n  PRIMARY KEY (`pk`),\n  KEY `idx_a` (`a` DESC),\n  KEY `idx_ab` (`a`,`b` DESC)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;",
				}},
			},
			{
				Query:    "SELECT statement FROM dolt_patch('main', 'branch1', 't') WHERE diff_type = 'schema'",
				Expected: []sql.Row{{"ALTER TABLE `t` ADD INDEX `idx_ab`(`a`,`b` DESC);"}},
			},
			{
				Query:    "SELECT pk FROM t AS OF 'branch1' ORDER BY a DESC",
				Expected: []sql.Row{{1}, {4}, {2}, {3}},
			},
			{
				Query:    "CALL dolt_merge('branch1')",
				Expected: []sql.Row{{doltCommit, 0, 0, "merge successful"}},
			},
			{
				Query: "SHOW CREATE TABLE t",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n" +
					"  `pk` int NOT NULL,\n" +
					"  `a` int,\n" +
					"  `b` varchar(10),\n" +
					"  PRIMARY KEY (`pk`),\n" +
					"  KEY `idx_a` (`a` DESC),\n" +
					"  KEY `idx_ab` (`a`,`b` DESC)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				Query:    "SELECT to_pk, diff_type FROM dolt_diff('HEAD~', 'HEAD', 't')",
				Expected: []sql.Row{{4, "added"}},
			},
			{
				Query:    "SELECT pk FROM t ORDER BY a DESC",
				Expected: []sql.Row{{5}, {1}, {4}, {2}, {3}},
			},
			{
				Query:    "SELECT pk, a, b FROM t ORDER BY a, b DESC",
				Expected: []sql.Row{{3, nil, "b"}, {2, 1, "a"}, {4, 2, "d"}, {1, 3, "c"}, {5, 4, "e"}},
			},
			{
				Query: "EXPLAIN PLAN SELECT pk, a, b FROM t ORDER BY a, b DESC",
				Expected: []sql.Row{
					{"IndexedTableAccess(t)"},
					{" ├─ index: [t.a,t.b DESC]"},
					{" ├─ filters: [{[NULL, ∞), [NULL, ∞)}]"},
					{" └─ columns: [pk a b]"},
				},
			},
			{
				Query: "EXPLAIN PLAN SELECT pk FROM t ORDER BY a DESC LIMIT 2",
				Expected: []sql.Row{
					{"Limit(2)"},
					{" └─ Project"},
					{"     ├─ columns: [t.pk]"},
					{"     └─ IndexedTableAccess(t)"},
					{"         ├─ index: [t.a DESC]"},
					{"         ├─ filters: [{[NULL, ∞)}]"},
					{"         └─ columns: [pk a]"},
				},
			},
			{
				Query:    "SELECT pk FROM t ORDER BY a DESC LIMIT 2",
				Expected: []sql.Row{{5}, {1}},
			},
			{
				Query: "ALTER TABLE t DROP INDEX idx_ab",
			},
			{
				Query:    "SELECT statement FROM dolt_patch('HEAD', 'WORKING', 't')",
				Expected: []sql.Row{{"ALTER TABLE `t` DROP INDEX `idx_ab`;"}},
			},
			{
				Query: "CALL dolt_reset('--hard')",
			},
			{
				Query: "SELECT index_name, column_name, collation FROM information_schema.statistics WHERE table_name = 't' ORDER BY index_name, seq_in_index",
				Expected: []sql.Row{
					{"idx_a", "a", "D"},
					{"idx_ab", "a", "A"},
					{"idx_ab", "b", "D"},
					{"PRIMARY", "pk", "A"},
				},
			},
			{
				Query:    "SELECT pk FROM t WHERE a = 2 AND b < 'z'",
				Expected: []sql.Row{{4}},
			},
		},
	},
	{
		Name: "descending index scans over several ranges",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY, a INT, b INT, INDEX a_desc (a DESC), INDEX ab (a, b DESC));",
			"INSERT INTO t VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3), (4, 40, 4), (5, NULL, 5), (6, 20, 6), (7, 30, NULL);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "EXPLAIN PLAN SELECT a FROM t WHERE a IN (10, 30, 40) ORDER BY a DESC",
				Expected: []sql.Row{
					{"IndexedTableAccess(t)"},
					{" ├─ index: [t.a DESC]"},
					{" ├─ filters: [{[10, 10]}, {[30, 30]}, {[40, 40]}]"},
					{" └─ columns: [a]"},
				},
			},
			{
				Query:    "SELECT a FROM t WHERE a IN (10, 30, 40) ORDER BY a DESC",
				Expected: []sql.Row{{40}, {30}, {30}, {10}},
			},
			{
				Query:    "SELECT a FROM t WHERE a IN (10, 30, 40) ORDER BY a",
				Expected: []sql.Row{{10}, {30}, {30}, {40}},
			},
			{
				Query:    "SELECT a FROM t WHERE a < 20 OR a > 30 ORDER BY a DESC",
				Expected: []sql.Row{{40}, {10}},
			},
			{
				Query:    "SELECT a FROM t WHERE a < 20 OR a > 30 ORDER BY a",
				Expected: []sql.Row{{10}, {40}},
			},
			{
				Query:    "SELECT a FROM t WHERE a > 30 OR b = 2 ORDER BY a DESC",
				Expected: []sql.Row{{40}, {20}},
			},
			{
				Query:    "SELECT a FROM t WHERE a > 30 OR b = 2 ORDER BY a",
				Expected: []sql.Row{{20}, {40}},
			},
			{
				Query:    "SELECT a, b FROM t WHERE a IN (20, 30) ORDER BY a DESC, b",
				Expected: []sql.Row{{30, nil}, {30, 3}, {20, 2}, {20, 6}},
			},
			{
				Query:    "SELECT a, b FROM t WHERE a IN (20, 30) ORDER BY a, b DESC",
				Expected: []sql.Row{{20, 6}, {20, 2}, {30, 3}, {30, nil}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11900
		Name: "primary key table uses random sample plan",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, val VARCHAR(32))",
			`INSERT INTO t
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n < 100)
SELECT n, CONCAT('val-', n) FROM seq`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(DISTINCT id), COUNT(*) FROM (SELECT id, val FROM t ORDER BY RAND() LIMIT 5) s",
				Expected: []sql.Row{{int64(5), int64(5)}},
				ExpectedPlan: "Project\n" +
					" ├─ columns: [count(distinct s.id):1!null->COUNT(DISTINCT id), count(1):0!null->COUNT(*)]\n" +
					" └─ GroupBy\n" +
					"     ├─ select: COUNT(1 (bigint)), COUNT(DISTINCT s.id)\n" +
					"     ├─ group: \n" +
					"     └─ SubqueryAlias\n" +
					"         ├─ name: s\n" +
					"         ├─ outerVisibility: false\n" +
					"         ├─ isLateral: false\n" +
					"         ├─ cacheable: false\n" +
					"         ├─ colSet: (4,5)\n" +
					"         ├─ tableId: 2\n" +
					"         └─ RandomSample(t, PRIMARY, 5)\n" +
					"",
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT a.id, a.val FROM t AS a ORDER BY RAND() LIMIT 5) s WHERE val = CONCAT('val-', id)",
				Expected: []sql.Row{{int64(5)}},
			},
			{
				Query:    "SELECT COUNT(DISTINCT id) FROM (SELECT id, val FROM t ORDER BY RAND() LIMIT 10) s",
				Expected: []sql.Row{{int64(10)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11900
		Name: "limit exceeding table size returns all rows",
		SetUpScript: []string{
			"CREATE TABLE t3 (id INT PRIMARY KEY, val VARCHAR(32))",
			"INSERT INTO t3 VALUES (1, 'a'), (2, 'b'), (3, 'c')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(DISTINCT id), COUNT(*) FROM (SELECT id FROM t3 ORDER BY RAND() LIMIT 10) s",
				Expected: []sql.Row{{int64(3), int64(3)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11900
		Name: "keyless table keeps topn plan",
		SetUpScript: []string{
			"CREATE TABLE kl (id INT, val VARCHAR(32))",
			"INSERT INTO kl VALUES (1, 'a'), (2, 'b'), (3, 'c')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM (SELECT id FROM kl ORDER BY RAND() LIMIT 1) s",
				Expected: []sql.Row{{int64(1)}},
				ExpectedPlan: "Project\n" +
					" ├─ columns: [count(1):0!null->COUNT(*)]\n" +
					" └─ GroupBy\n" +
					"     ├─ select: COUNT(1 (bigint))\n" +
					"     ├─ group: \n" +
					"     └─ SubqueryAlias\n" +
					"         ├─ name: s\n" +
					"         ├─ outerVisibility: false\n" +
					"         ├─ isLateral: false\n" +
					"         ├─ cacheable: false\n" +
					"         ├─ colSet: (4)\n" +
					"         ├─ tableId: 2\n" +
					"         └─ TopN(Limit: [1 (bigint)]; rand() ASC nullsFirst)\n" +
					"             └─ Table\n" +
					"                 ├─ name: kl\n" +
					"                 ├─ columns: [id]\n" +
					"                 ├─ colSet: (1)\n" +
					"                 └─ tableId: 1\n" +
					"",
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/11900
		Name: "uncommitted transaction edits fall back to topn",
		SetUpScript: []string{
			"CREATE TABLE tx_t (id INT PRIMARY KEY, val VARCHAR(32))",
			"INSERT INTO tx_t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "BEGIN",
				Expected: []sql.Row{},
			},
			{
				Query:    "INSERT INTO tx_t VALUES (4, 'd'), (5, 'e')",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "SELECT COUNT(DISTINCT id), COUNT(*) FROM (SELECT id FROM tx_t ORDER BY RAND() LIMIT 5) s",
				Expected: []sql.Row{{int64(5), int64(5)}},
			},
			{
				Query:    "COMMIT",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/13034
		Name: "ORDER BY RAND() LIMIT reads requested root across AS OF and working queries",
		SetUpScript: []string{
			"CREATE TABLE s_asof (a INT PRIMARY KEY)",
			"CALL dolt_commit('-Am', 'create empty s_asof')",
			"INSERT INTO s_asof VALUES (1)",
			"CALL dolt_commit('-am', 'seed one row')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT a FROM s_asof AS OF 'HEAD~1' WHERE a = 1",
				Expected: []sql.Row{},
			},
			{
				Query:    "INSERT INTO s_asof VALUES (2), (3), (4)",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "SELECT COUNT(DISTINCT a), COUNT(*) FROM (SELECT a FROM s_asof ORDER BY RAND() LIMIT 10) r",
				Expected: []sql.Row{{int64(4), int64(4)}},
			},
			{
				Query:    "DELETE FROM s_asof",
				Expected: []sql.Row{{types.NewOkResult(4)}},
			},
			{
				Query:    "SELECT a FROM s_asof WHERE a = 1",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT a FROM s_asof AS OF 'HEAD' ORDER BY RAND() LIMIT 1) r",
				Expected: []sql.Row{{int64(1)}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/pull/13041
		Name: "ORDER BY RAND() LIMIT after case-changing table rename",
		SetUpScript: []string{
			"CREATE TABLE CaseTbl (a INT PRIMARY KEY)",
			"INSERT INTO CaseTbl VALUES (1), (2), (3)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT a FROM CaseTbl WHERE a = 1",
				Expected: []sql.Row{{int32(1)}},
			},
			{
				Query:    "RENAME TABLE CaseTbl TO casetbl_tmp",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "RENAME TABLE casetbl_tmp TO casetbl",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM (SELECT a FROM casetbl ORDER BY RAND() LIMIT 1) r",
				Expected: []sql.Row{{int64(1)}},
			},
		},
	},
}

func makeLargeInsert(sz int) string {
	var sb strings.Builder
	sb.WriteString("insert into bigTable values (0,0)")
	for i := 1; i < sz; i++ {
		sb.WriteString(fmt.Sprintf(",(%d,%d)", i, i))
	}
	sb.WriteString(";")
	return sb.String()
}

// DoltUserPrivTests are tests for Dolt-specific functionality that includes privilege checking logic.
var DoltUserPrivTests = []queries.UserPrivilegeTest{
	{
		Name: "dolt_purge_dropped_databases() privilege checking",
		SetUpScript: []string{
			"create database mydb2;",
			"DROP DATABASE mydb2;",
			"CREATE USER tester@localhost;",
			"CREATE DATABASE other;",
			"GRANT EXECUTE ON *.* TO tester@localhost;",
		},
		Assertions: []queries.UserPrivilegeTestAssertion{
			{
				// Users without SUPER privilege cannot execute dolt_purge_dropped_databases
				User:        "tester",
				Host:        "localhost",
				Query:       "call dolt_purge_dropped_databases;",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// Grant SUPER privileges to tester
				User:     "root",
				Host:     "localhost",
				Query:    "GRANT SUPER ON *.* TO tester@localhost;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// Now that tester has SUPER privileges, they can execute dolt_purge_dropped_databases
				User:     "tester",
				Host:     "localhost",
				Query:    "call dolt_purge_dropped_databases;",
				Expected: []sql.Row{{0}},
			},
			{
				// Since root has SUPER privileges, they can execute dolt_purge_dropped_databases
				User:     "root",
				Host:     "localhost",
				Query:    "call dolt_purge_dropped_databases;",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "table function privilege checking",
		SetUpScript: []string{
			"CREATE TABLE mydb.test (pk BIGINT PRIMARY KEY);",
			"CREATE TABLE mydb.test2 (pk BIGINT PRIMARY KEY);",
			"CALL DOLT_ADD('.')",
			"CALL DOLT_COMMIT('-am', 'creating tables test and test2');",
			"INSERT INTO mydb.test VALUES (1);",
			"CALL DOLT_COMMIT('-am', 'inserting into test');",
			"CREATE USER tester@localhost;",
		},
		Assertions: []queries.UserPrivilegeTestAssertion{
			{
				// Without access to the database, dolt_diff should fail with a database access error
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Without access to the database, dolt_diff with dots should fail with a database access error
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~..main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Without access to the database, dolt_diff_stat should fail with a database access error
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_stat('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Without access to the database, dolt_diff_stat with dots should fail with a database access error
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_stat('main~..main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Without access to the database, dolt_diff_summary should fail with a database access error
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_summary('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Without access to the database, dolt_diff_summary with dots should fail with a database access error
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_summary('main~..main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Without access to the database, dolt_patch should fail with a database access error
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_patch('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Without access to the database, dolt_patch with dots should fail with a database access error
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_patch('main~..main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Without access to the database, dolt_log should fail with a database access error
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_log('main');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Grant single-table access to the underlying user table
				User:     "root",
				Host:     "localhost",
				Query:    "GRANT SELECT ON mydb.test TO tester@localhost;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// After granting access to mydb.test, dolt_diff should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff('main~', 'main', 'test');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting access to mydb.test, dolt_diff with dots should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff('main~..main', 'test');",
				Expected: []sql.Row{{1}},
			},
			{
				// With access to the db, but not the table, dolt_diff should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~', 'main', 'test2');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, but not the table, dolt_diff with dots should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~..main', 'test2');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, but not the table, dolt_diff_stat should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_stat('main~', 'main', 'test2');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, but not the table, dolt_diff_stat with dots should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_stat('main~...main', 'test2');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, dolt_diff_stat should fail for all tables if no access any of tables
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_stat('main~', 'main');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, dolt_diff_stat with dots should fail for all tables if no access any of tables
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_stat('main~...main');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, but not the table, dolt_diff_summary should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_summary('main~', 'main', 'test2');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, but not the table, dolt_diff_summary with dots should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_summary('main~...main', 'test2');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, dolt_diff_summary should fail for all tables if no access any of tables
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_summary('main~', 'main');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, dolt_diff_summary with dots should fail for all tables if no access any of tables
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_summary('main~...main');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, but not the table, dolt_patch should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_patch('main~', 'main', 'test2');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, but not the table, dolt_patch with dots should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_patch('main~...main', 'test2');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, dolt_patch should fail for all tables if no access any of tables
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_patch('main~', 'main');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// With access to the db, dolt_patch with dots should fail for all tables if no access any of tables
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_patch('main~...main');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				// Revoke select on mydb.test
				User:     "root",
				Host:     "localhost",
				Query:    "REVOKE SELECT ON mydb.test from tester@localhost;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// After revoking access, dolt_diff should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// After revoking access, dolt_diff with dots should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~..main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Grant multi-table access for all of mydb
				User:     "root",
				Host:     "localhost",
				Query:    "GRANT SELECT ON mydb.* to tester@localhost;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// After granting access to the entire db, dolt_diff should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff('main~', 'main', 'test');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting access to the entire db, dolt_diff should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff('main~..main', 'test');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting access to the entire db, dolt_diff_stat should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff_stat('main~', 'main');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting access to the entire db, dolt_diff_stat with dots should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff_stat('main~...main');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting access to the entire db, dolt_diff_summary should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff_summary('main~', 'main');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting access to the entire db, dolt_diff_summary with dots should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff_summary('main~...main');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting access to the entire db, dolt_patch should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_patch('main~', 'main');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting access to the entire db, dolt_patch with dots should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_patch('main~...main');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting access to the entire db, dolt_log should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_log('main');",
				Expected: []sql.Row{{4}},
			},
			{
				// Revoke multi-table access
				User:     "root",
				Host:     "localhost",
				Query:    "REVOKE SELECT ON mydb.* from tester@localhost;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// After revoking access, dolt_diff should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// After revoking access, dolt_diff with dots should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~...main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// After revoking access, dolt_diff_stat should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_stat('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// After revoking access, dolt_diff_summary should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff_summary('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// After revoking access, dolt_patch should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_patch('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// After revoking access, dolt_log should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_log('main');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// After revoking access, dolt_schema_diff should fail against table 'test'
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_schema_diff('HEAD^','HEAD','test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// After revoking access, dolt_schema_diff should fail against the entire db
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_schema_diff('HEAD^','HEAD');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// Grant global access to *.*
				User:     "root",
				Host:     "localhost",
				Query:    "GRANT SELECT ON *.* to tester@localhost;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// After granting global access to *.*, dolt_diff should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff('main~', 'main', 'test');",
				Expected: []sql.Row{{1}},
			},
			{
				// After granting global access to *.*, dolt_diff should work
				User:     "tester",
				Host:     "localhost",
				Query:    "SELECT COUNT(*) FROM dolt_diff('main~...main', 'test');",
				Expected: []sql.Row{{1}},
			},
			{
				// Revoke global access
				User:     "root",
				Host:     "localhost",
				Query:    "REVOKE ALL ON *.* from tester@localhost;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// After revoking global access, dolt_diff should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~', 'main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
			{
				// After revoking global access, dolt_diff with dots should fail
				User:        "tester",
				Host:        "localhost",
				Query:       "SELECT * FROM dolt_diff('main~..main', 'test');",
				ExpectedErr: sql.ErrDatabaseAccessDeniedForUser,
			},
		},
	},
}

// BrokenHistorySystemTableScriptTests contains tests that work for non-prepared, but don't work
// for prepared queries.
var BrokenHistorySystemTableScriptTests = []queries.ScriptTest{
	{
		Name: "dolt_history table with AS OF",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int, c2 varchar(20));",
			"call dolt_add('-A');",
			"call dolt_commit('-m', 'creating table t');",
			"insert into t values (1, 2, '3'), (4, 5, '6');",
			"call dolt_commit('-am', 'added values');",
			"insert into t values (11, 22, '3'), (44, 55, '6');",
			"call dolt_commit('-am', 'added values again');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select message from dolt_log AS OF 'head^';",
				Expected: []sql.Row{
					{"added values"},
					{"creating table t"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
		},
	},
}

var BranchesSystemTableTests = []queries.ScriptTest{
	{
		Name: "dolt_branches basic usage",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT name, latest_committer, latest_commit_message FROM dolt_branches;",
				Expected: []sql.Row{{"main", "root", "checkpoint enginetest database mydb"}},
			},
			{
				Query:    "CALL dolt_branch('branch1');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL dolt_commit('--allow-empty', '-m', 'empty commit');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query: "SELECT name, latest_committer, latest_commit_message FROM dolt_branches ORDER by name;",
				Expected: []sql.Row{
					{"branch1", "root", "checkpoint enginetest database mydb"},
					{"main", "root", "empty commit"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9712
		Name: "User-created FKs to dolt_branches system table",
		SetUpScript: []string{
			"CALL dolt_branch('branch1');",
			"CREATE TABLE ext_branch_metadata(branch_name varchar(300) primary key, owner varchar(255), CONSTRAINT fk_branch_metadata_branch FOREIGN KEY (branch_name) REFERENCES dolt_branches(name));",
			"INSERT INTO ext_branch_metadata VALUES ('branch1', 'Jason');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * FROM ext_branch_metadata;",
				Expected: []sql.Row{{"branch1", "Jason"}},
			},
			{
				Query:       "INSERT INTO ext_branch_metadata VALUES ('not-a-branch', 'Foo');",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				Query:    "SELECT * FROM ext_branch_metadata;",
				Expected: []sql.Row{{"branch1", "Jason"}},
			},
		},
	},
	{
		Name: "indexes cannot be created on dolt_branches",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CREATE INDEX idx_dolt_branches_latest_committer ON dolt_branches(latest_commit_date);",
				ExpectedErrStr: "the table is not indexable",
			},
		},
	},
	{
		Name: "foreign keys referencing dolt_branches cannot use referential actions",
		SetUpScript: []string{
			"CREATE TABLE ext_branch_metadata(branch_name varchar(300) primary key, owner varchar(255));",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "ALTER TABLE ext_branch_metadata ADD CONSTRAINT fk123 FOREIGN KEY (branch_name) REFERENCES dolt_branches(name) ON DELETE CASCADE;",
				ExpectedErrStr: "foreign keys referencing Dolt system tables do not support referential actions",
			},
			{
				Query:          "ALTER TABLE ext_branch_metadata ADD CONSTRAINT fk123 FOREIGN KEY (branch_name) REFERENCES dolt_branches(name) ON UPDATE CASCADE;",
				ExpectedErrStr: "foreign keys referencing Dolt system tables do not support referential actions",
			},
			{
				Query:          "ALTER TABLE ext_branch_metadata ADD CONSTRAINT fk123 FOREIGN KEY (branch_name) REFERENCES dolt_branches(name) ON DELETE RESTRICT;",
				ExpectedErrStr: "foreign keys referencing Dolt system tables do not support referential actions",
			},
			{
				Query:          "ALTER TABLE ext_branch_metadata ADD CONSTRAINT fk123 FOREIGN KEY (branch_name) REFERENCES dolt_branches(name) ON UPDATE RESTRICT;",
				ExpectedErrStr: "foreign keys referencing Dolt system tables do not support referential actions",
			},
			{
				// Explicitly using "NO ACTION" is allowed
				Query:    "ALTER TABLE ext_branch_metadata ADD CONSTRAINT fk123 FOREIGN KEY (branch_name) REFERENCES dolt_branches(name) ON DELETE NO ACTION ON UPDATE NO ACTION;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
		},
	},
	{
		Name: "dolt_branches.name index",
		SetUpScript: []string{
			"CALL dolt_branch('branch1');",
			"CALL dolt_branch('branch2');",
			"CALL dolt_branch('branch3');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:           "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name = 'branch1';",
				Expected:        []sql.Row{{"branch1", "root", "root@localhost"}},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query: "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name > 'branch1';",
				Expected: []sql.Row{
					{"branch2", "root", "root@localhost"},
					{"branch3", "root", "root@localhost"},
					{"main", "root", "root@localhost"},
				},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query: "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name >= 'branch2';",
				Expected: []sql.Row{
					{"branch2", "root", "root@localhost"},
					{"branch3", "root", "root@localhost"},
					{"main", "root", "root@localhost"},
				},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query: "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name < 'branch2';",
				Expected: []sql.Row{
					{"branch1", "root", "root@localhost"},
				},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query: "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name <= 'branch2';",
				Expected: []sql.Row{
					{"branch1", "root", "root@localhost"},
					{"branch2", "root", "root@localhost"},
				},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query: "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name <= 'branch3' and name > 'branch1';",
				Expected: []sql.Row{
					{"branch2", "root", "root@localhost"},
					{"branch3", "root", "root@localhost"},
				},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query: "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name <= 'branch2' and name >= 'branch2';",
				Expected: []sql.Row{
					{"branch2", "root", "root@localhost"},
				},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query:           "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name < 'branch3' and name > 'branch2';",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query: "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name > 'branch2';",
				Expected: []sql.Row{
					{"branch3", "root", "root@localhost"},
					{"main", "root", "root@localhost"},
				},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query: "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name <= 'branch3' and name > 'branch1' and name > 'branch2';",
				Expected: []sql.Row{
					{"branch3", "root", "root@localhost"},
				},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query:           "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name <= 'branch1' and name > 'branch3';",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query: "SELECT name, latest_committer, latest_committer_email FROM dolt_branches where name <= 'branch1' or name > 'branch3';",
				Expected: []sql.Row{
					{"branch1", "root", "root@localhost"},
					{"main", "root", "root@localhost"},
				},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
		},
	},
	{
		Name: "dolt_branches latest_committer column when unset reflects --author",
		SetUpScript: []string{
			"CALL DOLT_CHECKOUT('-b', 'feature');",
			"CREATE TABLE t (pk INT PRIMARY KEY);",
			"CALL DOLT_COMMIT('-Am', 'author commit', '--author', 'Test Author <author@example.com>');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT latest_committer, latest_committer_email, latest_author, latest_author_email FROM dolt_branches WHERE name = 'feature';",
				Expected: []sql.Row{{"Test Author", "author@example.com", "Test Author", "author@example.com"}},
			},
		},
	},
	{
		Name: "dolt_branches default commit populates committer and author from session identity",
		SetUpScript: []string{
			"CALL DOLT_CHECKOUT('-b', 'feature');",
			"CREATE TABLE t (pk INT PRIMARY KEY);",
			"CALL DOLT_COMMIT('-Am', 'session commit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT latest_committer, latest_committer_email, latest_author, latest_author_email FROM dolt_branches WHERE name = 'feature';",
				Expected: []sql.Row{{"root", "root@localhost", "root", "root@localhost"}},
			},
		},
	},
	{
		Name: "dolt_branches schema exposes split committer and author columns",
		SetUpScript: []string{
			"CREATE TABLE t (pk INT PRIMARY KEY);",
			"CALL DOLT_COMMIT('-Am', 'init');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "DESCRIBE dolt_branches;",
				Expected: []sql.Row{
					{"name", "text", "NO", "PRI", nil, ""},
					{"hash", "text", "NO", "", nil, ""},
					{"latest_committer", "text", "YES", "", nil, ""},
					{"latest_committer_email", "text", "YES", "", nil, ""},
					{"latest_commit_date", "datetime(3)", "YES", "", nil, ""},
					{"latest_commit_message", "text", "YES", "", nil, ""},
					{"remote", "text", "YES", "", nil, ""},
					{"branch", "text", "YES", "", nil, ""},
					{"dirty", "tinyint(1)", "YES", "", nil, ""},
					{"latest_author", "text", "YES", "", nil, ""},
					{"latest_author_email", "text", "YES", "", nil, ""},
					{"latest_author_date", "datetime(3)", "YES", "", nil, ""},
				},
			},
		},
	},
}

var DoltCheckoutScripts = []queries.ScriptTest{
	{
		Name: "dolt_checkout changes working set",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b2');",
			"call dolt_branch('b3');",
			"insert into t values (1, 1);",
			"call dolt_commit('-Am', 'added values on main');",
			"call dolt_checkout('b2');",
			"insert into t values (2, 2);",
			"call dolt_commit('-am', 'added values on b2');",
			"call dolt_checkout('b3');",
			"insert into t values (3, 3);",
			"call dolt_commit('-am', 'added values on b3');",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:            "call dolt_checkout('b2');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:            "call dolt_checkout('b3');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b3"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{3, 3}},
			},
			{
				Query:            "call dolt_checkout('main');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name: "dolt_checkout with new branch",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"insert into t values (1, 1);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_checkout('-b', 'b2');",
			"insert into t values (2, 2);",
			"call dolt_commit('-am', 'added values on b2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:            "call dolt_checkout('main');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:            "call dolt_checkout('b2');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:    "select * from t order by 1;",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
		},
	},
	{
		Name: "dolt_checkout with new branch forcefully",
		SetUpScript: []string{
			"create table t (s varchar(5) primary key);",
			"insert into t values ('foo');",
			"call dolt_commit('-Am', 'commit main~2');", // will be main~2
			"insert into t values ('bar');",
			"call dolt_commit('-Am', 'commit main~1');", // will be main~1
			"insert into t values ('baz');",
			"call dolt_commit('-Am', 'commit main');", // will be main~1
			"call dolt_branch('testbr', 'main~1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call dolt_checkout('-B', 'testbr', 'main~2');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"testbr"}},
			},
			{
				Query:    "select * from t order by s;",
				Expected: []sql.Row{{"foo"}},
			},
			{
				Query:            "call dolt_checkout('main');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t order by s;",
				Expected: []sql.Row{{"bar"}, {"baz"}, {"foo"}},
			},
			{
				Query:            "call dolt_checkout('-B', 'testbr', 'main~1');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"testbr"}},
			},
			{
				Query:    "select * from t order by s;",
				Expected: []sql.Row{{"bar"}, {"foo"}},
			},
		},
	},
	{
		Name: "dolt_checkout with new branch forcefully with dirty working set",
		SetUpScript: []string{
			"create table t (s varchar(5) primary key);",
			"insert into t values ('foo');",
			"call dolt_commit('-Am', 'commit main~2');", // will be main~2
			"insert into t values ('bar');",
			"call dolt_commit('-Am', 'commit main~1');", // will be main~1
			"insert into t values ('baz');",
			"call dolt_commit('-Am', 'commit main');", // will be main~1
			"call dolt_checkout('-b', 'testbr', 'main~1');",
			"insert into t values ('qux');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"testbr"}},
			},
			{
				Query:    "select * from t order by s;",
				Expected: []sql.Row{{"bar"}, {"foo"}, {"qux"}}, // Dirty working set
			},
			{
				Query:            "call dolt_checkout('main');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from t order by s;",
				Expected: []sql.Row{{"bar"}, {"baz"}, {"foo"}},
			},
			{
				Query:            "call dolt_checkout('-B', 'testbr', 'main~1');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"testbr"}},
			},
			{
				Query:    "select * from t order by s;",
				Expected: []sql.Row{{"bar"}, {"foo"}}, // Dirty working set was forcefully overwritten
			},
		},
	},
	{
		Name: "dolt_checkout mixed with USE statements",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b2');",
			"call dolt_branch('b3');",
			"insert into t values (1, 1);",
			"call dolt_commit('-Am', 'added values on main');",
			"call dolt_checkout('b2');",
			"insert into t values (2, 2);",
			"call dolt_commit('-am', 'added values on b2');",
			"call dolt_checkout('b3');",
			"insert into t values (3, 3);",
			"call dolt_commit('-am', 'added values on b3');",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:            "use `mydb/b2`;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:            "use `mydb/b3`;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b3"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{3, 3}},
			},
			{
				Query:            "use `mydb/main`",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:            "use `mydb`",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:            "call dolt_checkout('b2');",
				SkipResultsCheck: true,
			},
			{
				Query:            "use `mydb/b3`",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b3"}},
			},
			// Since b2 was the last branch checked out with dolt_checkout, it's what mydb resolves to
			{
				Query:            "use `mydb`",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{2, 2}},
			},
		},
	},
	{
		Name: "dolt_checkout and base name resolution",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b2');",
			"call dolt_branch('b3');",
			"insert into t values (1, 1);",
			"call dolt_commit('-Am', 'added values on main');",
			"call dolt_checkout('b2');",
			"insert into t values (2, 2);",
			"call dolt_commit('-am', 'added values on b2');",
			"call dolt_checkout('b3');",
			"insert into t values (3, 3);",
			"call dolt_commit('-am', 'added values on b3');",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:            "use `mydb/b2`;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:    "select * from mydb.t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:            "use `mydb/b3`;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b3"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{3, 3}},
			},
			{
				Query:    "select * from mydb.t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "select * from `mydb/b2`.t;",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:            "use `mydb/main`",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "select * from mydb.t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "select * from `mydb/b3`.t;",
				Expected: []sql.Row{{3, 3}},
			},
			{
				Query:            "use `mydb`",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "select * from `mydb/main`.t;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:            "call dolt_checkout('b2');",
				SkipResultsCheck: true,
			},
			{
				Query:            "use `mydb/b3`",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b3"}},
			},
			// Since b2 was the last branch checked out with dolt_checkout, it's what mydb resolves to
			{
				Query:    "select * from `mydb`.t;",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:            "use `mydb`",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{2, 2}},
			},
		},
	},
	{
		Name: "dolt_checkout and base name resolution for commit",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b2');",
			"call dolt_branch('b3');",
			"insert into t values (1, 1);",
			"call dolt_commit('-Am', 'added values on main');",
			"call dolt_checkout('b2');",
			"insert into t values (2, 2);",
			"call dolt_commit('-am', 'added values on b2');",
			"call dolt_checkout('b3');",
			"insert into t values (3, 3);",
			"call dolt_commit('-am', 'added values on b3');",
			"call dolt_checkout('b2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call dolt_checkout('b2');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},

			{
				Query:            "use `mydb/main`",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "insert into t values (4, 4);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from t order by 1;",
				Expected: []sql.Row{{1, 1}, {4, 4}},
			},
			{
				Query:    "select * from `mydb/main`.t order by 1;",
				Expected: []sql.Row{{1, 1}, {4, 4}},
			},
			{
				Query:    "select * from `mydb/b2`.t order by 1;",
				Expected: []sql.Row{{2, 2}},
			},
		},
	},
	{
		Name: "branch last checked out is deleted",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b2');",
			"call dolt_branch('b3');",
			"insert into t values (1, 1);",
			"call dolt_commit('-Am', 'added values on main');",
			"call dolt_checkout('b2');",
			"insert into t values (2, 2);",
			"call dolt_commit('-am', 'added values on b2');",
			"call dolt_checkout('b3');",
			"insert into t values (3, 3);",
			"call dolt_commit('-am', 'added values on b3');",
			"call dolt_checkout('b2');",
			"use mydb/main",
			"call dolt_branch('-df', 'b2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "insert into t values (4, 4);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from t order by 1;",
				Expected: []sql.Row{{1, 1}, {4, 4}},
			},
			{
				Query:    "select * from `mydb/main`.t order by 1;",
				Expected: []sql.Row{{1, 1}, {4, 4}},
			},
			{
				Query:          "select * from `mydb/b2`.t order by 1;",
				ExpectedErrStr: "database not found: mydb/b2",
			},
		},
	},
	{
		Name: "Using non-existent refs",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"insert into t values (1, 1);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b1');",
			"call dolt_tag('tag1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "use mydb/b1",
				Expected: []sql.Row{},
			},
			{
				Query:          "use mydb/b2",
				ExpectedErrStr: "database not found: mydb/b2",
			},
			{
				Query:    "use mydb/tag1",
				Expected: []sql.Row{},
			},
			{
				Query:          "use mydb/tag2",
				ExpectedErrStr: "database not found: mydb/tag2",
			},
			{
				Query:          "use mydb/h4jks5lomp9u41r6902knn0pfr7lsgth",
				ExpectedErrStr: "database not found: mydb/h4jks5lomp9u41r6902knn0pfr7lsgth",
			},
			{
				Query:          "select * from `mydb/b2`.t;",
				ExpectedErrStr: "database not found: mydb/b2",
			},
			{
				Query:          "select * from `mydb/tag2`.t",
				ExpectedErrStr: "database not found: mydb/tag2",
			},
			{
				Query:          "select * from `mydb/h4jks5lomp9u41r6902knn0pfr7lsgth`.t",
				ExpectedErrStr: "database not found: mydb/h4jks5lomp9u41r6902knn0pfr7lsgth",
			},
		},
	},
	{
		Name: "Checkout tables from commit",
		SetUpScript: []string{
			"create table t1 (a int primary key, b int);",
			"create table t2 (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating tables');",
			"call dolt_tag('tag1');",
			"insert into t1 values (1, 1);",
			"insert into t2 values (2, 2);",
			"call dolt_commit('-Am', 'one row in each table');",
			"call dolt_branch('b1');",
			"insert into t1 values (3, 3);",
			"insert into t2 values (4, 4);",
			"call dolt_commit('-Am', 'two rows in each table');",
			"insert into t1 values (5, 5);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "call dolt_checkout('HEAD~', '--', 't1')",
				Expected: []sql.Row{
					{0, ""},
				},
			},
			{
				Query: "select * from t1 order by 1",
				Expected: []sql.Row{
					{1, 1},
				},
			},
			{
				Query: "select * from t2 order by 1",
				Expected: []sql.Row{
					{2, 2},
					{4, 4},
				},
			},
			{
				Query: "select * from dolt_status",
				Expected: []sql.Row{
					{"t1", byte(1), "modified"},
				},
			},
			{
				Query: "call dolt_reset('--hard')",
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query: "call dolt_checkout('HEAD~', '--', 't2')",
				Expected: []sql.Row{
					{0, ""},
				},
			},
			{
				Query: "select * from t1 order by 1",
				Expected: []sql.Row{
					{1, 1},
					{3, 3},
				},
			},
			{
				Query: "select * from t2 order by 1",
				Expected: []sql.Row{
					{2, 2},
				},
			},
			{
				Query: "select * from dolt_status",
				Expected: []sql.Row{
					{"t2", byte(1), "modified"},
				},
			},
			{
				Query: "call dolt_reset('--hard')",
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query: "call dolt_checkout('b1', 't2', 't1')",
				Expected: []sql.Row{
					{0, ""},
				},
			},
			{
				Query: "select * from t1 order by 1",
				Expected: []sql.Row{
					{1, 1},
				},
			},
			{
				Query: "select * from t2 order by 1",
				Expected: []sql.Row{
					{2, 2},
				},
			},
			{
				Query: "call dolt_reset('--hard')",
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query: "call dolt_checkout('tag1', '.')",
				Expected: []sql.Row{
					{0, ""},
				},
			},
			{
				Query:    "select * from t1 order by 1",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from t2 order by 1",
				Expected: []sql.Row{},
			},
			{
				Query: "select * from dolt_status",
				Expected: []sql.Row{
					{"t1", byte(1), "modified"},
					{"t2", byte(1), "modified"},
				},
			},
			{
				Query: "call dolt_reset('--hard')",
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query:    "SET @commit1 = (select commit_hash from dolt_log order by date desc limit 1);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "call dolt_checkout(@commit1, 't1')",
				Expected: []sql.Row{
					{0, ""},
				},
			},
			{
				Query: "select * from t1 order by 1",
				Expected: []sql.Row{
					{1, 1},
					{3, 3},
				},
			},
			{
				Query: "call dolt_reset('--hard')",
				Expected: []sql.Row{
					{0},
				},
			},
			{
				Query:          "call dolt_checkout('nosuchbranch', 't1')",
				ExpectedErrStr: "branch not found: nosuchbranch",
			},
			{
				Query:          "call dolt_checkout('HEAD', 't3')",
				ExpectedErrStr: "tablespec 't3' did not match any table(s) known to dolt",
			},
		},
	},
	{
		Name: "dolt_checkout with tracking branch and table with same name",
		SetUpScript: []string{
			"call dolt_remote('add','origin','file://../remote-repo-483');",
			"create table feature (id int primary key, value int);",
			"insert into feature values (1, 100);",
			"call dolt_add('.');",
			"call dolt_commit('-m', 'Add feature table');",
			"call dolt_checkout('-b', 'feature');",
			"insert into feature values (2, 200);",
			"call dolt_add('.');",
			"call dolt_commit('-m', 'Add row to feature table');",
			"call dolt_push('origin', 'feature');",
			"call dolt_checkout('main');",
			"update feature set value = 101 where id = 1;",
			"call dolt_branch('-D', 'feature');", // remove local branch to force remote tracking branch ambiguity
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_checkout('--', 'feature');",
				Expected: []sql.Row{{0, ""}},
			},
			{
				Query:    "select * from feature order by id;",
				Expected: []sql.Row{{1, 100}},
			},
			{
				Query:          "call dolt_checkout('feature')",
				ExpectedErrStr: "'feature' could be both a local table and a tracking branch.\nPlease use -- to disambiguate.",
			},
			{
				Query:    "call dolt_checkout('feature', '--');",
				Expected: []sql.Row{{0, "Switched to branch 'feature'\nbranch 'feature' set up to track 'origin/feature'."}},
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"feature"}},
			},
			{
				Query:    "select * from feature order by id;",
				Expected: []sql.Row{{1, 100}, {2, 200}},
			},
		},
	},
	{
		Name: "dolt_checkout multiple tables with one missing",
		SetUpScript: []string{
			"create table t1 (pk int primary key, c int);",
			"call dolt_commit('-Am', 'created table');",
			"insert into t1 values (1,1);",
			"call dolt_commit('-am', 'add row');",
			"insert into t1 values (2,2);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_checkout('t1', 'missing');",
				ExpectedErrStr: "error: tablespec 'missing' did not match any table(s) known to dolt",
			},
			{
				Query:    "select * from t1 order by 1;",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:          "call dolt_checkout('t1', 'missing', 'missing2');",
				ExpectedErrStr: "error: tablespec 'missing' did not match any table(s) known to dolt\nerror: tablespec 'missing2' did not match any table(s) known to dolt",
			},
			{
				Query:          "call dolt_checkout('--', 'missing', 't1', 'missing2');",
				ExpectedErrStr: "error: tablespec 'missing' did not match any table(s) known to dolt\nerror: tablespec 'missing2' did not match any table(s) known to dolt",
			},
		},
	},
	{
		Name: "dolt_checkout --no-overwrite-ignore aborts when ignored table would be overwritten",
		SetUpScript: []string{
			"create table ignored_tbl (pk int primary key, val int);",
			"insert into ignored_tbl values (1, 100);",
			"insert into dolt_ignore values ('ignored_tbl', true);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'add ignored table and ignore pattern on main', '--force');",
			"call dolt_checkout('-b', 'other');",
			"insert into ignored_tbl values (2, 200);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'modify ignored table on other branch', '--force');",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "call dolt_checkout('--no-overwrite-ignore', 'other');",
				ExpectedErr: actions.ErrCheckoutWouldOverwriteIgnoredTables,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
		},
	},
	{
		Name: "dolt_checkout --overwrite-ignore allows checkout when ignored table would be overwritten",
		SetUpScript: []string{
			"create table ignored_tbl (pk int primary key, val int);",
			"insert into ignored_tbl values (1, 100);",
			"insert into dolt_ignore values ('ignored_tbl', true);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'add ignored table and ignore pattern on main', '--force');",
			"call dolt_checkout('-b', 'other');",
			"insert into ignored_tbl values (2, 200);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'modify ignored table on other branch', '--force');",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call dolt_checkout('--overwrite-ignore', 'other');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"other"}},
			},
		},
	},
	{
		Name: "dolt_checkout -b with --no-overwrite-ignore aborts when ignored table differs at start point",
		SetUpScript: []string{
			"create table ignored_tbl (pk int primary key, val int);",
			"insert into ignored_tbl values (1, 100);",
			"insert into dolt_ignore values ('ignored_tbl', true);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'add ignored table on main', '--force');",
			"insert into ignored_tbl values (2, 200);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'modify ignored table', '--force');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "call dolt_checkout('-b', 'newbranch', '--no-overwrite-ignore', 'HEAD~1');",
				ExpectedErr: actions.ErrCheckoutWouldOverwriteIgnoredTables,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
		},
	},
	{
		Name: "dolt_checkout -b with --overwrite-ignore succeeds when ignored table differs at start point",
		SetUpScript: []string{
			"create table ignored_tbl (pk int primary key, val int);",
			"insert into ignored_tbl values (1, 100);",
			"insert into dolt_ignore values ('ignored_tbl', true);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'add ignored table on main', '--force');",
			"insert into ignored_tbl values (2, 200);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'modify ignored table', '--force');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call dolt_checkout('-b', 'newbranch', '--overwrite-ignore', 'HEAD~1');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"newbranch"}},
			},
		},
	},
	{
		Name: "dolt_checkout default behavior overwrites ignored tables",
		SetUpScript: []string{
			"create table ignored_tbl (pk int primary key, val int);",
			"insert into ignored_tbl values (1, 100);",
			"insert into dolt_ignore values ('ignored_tbl', true);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'add ignored table and ignore pattern on main', '--force');",
			"call dolt_checkout('-b', 'other');",
			"insert into ignored_tbl values (2, 200);",
			"call dolt_add('-A', '--force');",
			"call dolt_commit('-m', 'modify ignored table on other branch', '--force');",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call dolt_checkout('other');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"other"}},
			},
		},
	},
	{
		Name: "dolt_checkout('.') preserves untracked tables",
		SetUpScript: []string{
			"create table tracked (pk int primary key);",
			"call dolt_commit('-Am', 'add tracked');",
			"insert into tracked values (1);",
			"create table untracked (pk int primary key);",
			"insert into untracked values (9);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_checkout('.');",
				Expected: []sql.Row{{0, ""}},
			},
			{
				Query:    "select * from tracked;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from untracked;",
				Expected: []sql.Row{{9}},
			},
		},
	},
	{
		Name: "dolt_checkout('.') preserves ignored tables",
		SetUpScript: []string{
			"insert into dolt_ignore values ('private_*', true);",
			"call dolt_commit('-Am', 'commit ignore rule');",
			"create table mytable (pk int primary key, val int);",
			"insert into mytable values (1, 10);",
			"call dolt_commit('-Am', 'add mytable');",
			"create table private_data (pk int primary key, secret varchar(100));",
			"insert into private_data values (1, 'secret');",
			"insert into mytable values (2, 20);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_checkout('.');",
				Expected: []sql.Row{{0, ""}},
			},
			{
				Query:    "select pk, secret from private_data;",
				Expected: []sql.Row{{1, "secret"}},
			},
			{
				Query:    "select * from mytable;",
				Expected: []sql.Row{{1, 10}},
			},
		},
	},
	{
		Name: "dolt_checkout('HEAD', table) does not stage other ignored tables",
		SetUpScript: []string{
			"insert into dolt_ignore values ('private_*', true);",
			"call dolt_commit('-Am', 'commit ignore rule');",
			"create table mytable (pk int primary key, val int);",
			"insert into mytable values (1, 10);",
			"call dolt_commit('-Am', 'add mytable');",
			"create table private_data (pk int primary key, secret varchar(100));",
			"insert into private_data values (1, 'secret');",
			"update mytable set val = 99 where pk = 1;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_checkout('HEAD', 'mytable');",
				Expected: []sql.Row{{0, ""}},
			},
			{
				Query:    "select * from mytable;",
				Expected: []sql.Row{{1, 10}},
			},
			{
				Query: "select staged from dolt_status where table_name = 'private_data';",
				// Empty result confirms private_data was not staged as a side effect of the
				// checkout that named only mytable.
				Expected: []sql.Row{},
			},
			{
				Query:    "select pk, secret from private_data;",
				Expected: []sql.Row{{1, "secret"}},
			},
		},
	},
	{
		Name: "dolt_checkout --move rebinds a staged foreign key to a renamed index",
		SetUpScript: []string{
			"create table parent (pk int primary key, v int, key v_idx (v));",
			"insert into parent values (1, 1);",
			"call dolt_commit('-Am', 'create parent');",
			"call dolt_checkout('-b', 'other');",
			"alter table parent rename index v_idx to n_idx;",
			"call dolt_commit('-Am', 'rename parent index');",
			"call dolt_checkout('main');",
			"create table child (id int primary key, v int, constraint cfk foreign key (v) references parent (v));",
			"call dolt_add('child');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call dolt_checkout('--move', 'other');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"other"}},
			},
			{
				// Commit the transferred staged root without re-staging the working root.
				Query:            "call dolt_commit('-m', 'commit staged child');",
				SkipResultsCheck: true,
			},
			{
				Query:            "insert into child values (1, 1);",
				SkipResultsCheck: true,
			},
			{
				Query:       "insert into child values (2, 2);",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "dolt_checkout --move preserves a staged foreign key when the parent VARCHAR is widened",
		SetUpScript: []string{
			"create table parent (pk int primary key, v varchar(10) collate utf8mb4_0900_ai_ci, key v_idx (v));",
			"insert into parent values (1, 'present');",
			"call dolt_commit('-Am', 'create parent');",
			"call dolt_checkout('-b', 'other');",
			"alter table parent modify column v varchar(20) collate utf8mb4_0900_ai_ci;",
			"call dolt_commit('-Am', 'widen parent column');",
			"call dolt_checkout('main');",
			"create table child (id int primary key, v varchar(10) collate utf8mb4_0900_ai_ci, constraint cfk foreign key (v) references parent (v));",
			"insert into child values (1, 'present');",
			"call dolt_add('child');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call dolt_checkout('--move', 'other');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"other"}},
			},
			{
				Query:       "insert into child values (2, 'missing');",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				Query:            "call dolt_commit('-m', 'commit staged child');",
				SkipResultsCheck: true,
			},
			{
				// A new branch starts with the root committed from staging.
				Query:            "call dolt_checkout('-b', 'verify_staged');",
				SkipResultsCheck: true,
			},
			{
				Query:       "insert into child values (2, 'missing');",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
		},
	},
	{
		Dialect: "mysql",
		Name:    "dolt_checkout --move --force preserves a foreign key when the parent VARCHAR is widened",
		SetUpScript: []string{
			"create table parent (pk int primary key, v varchar(10) collate utf8mb4_0900_ai_ci, key v_idx (v));",
			"insert into parent values (1, 'present');",
			"call dolt_commit('-Am', 'create parent');",
			"call dolt_checkout('-b', 'other');",
			"alter table parent modify column v varchar(20) collate utf8mb4_0900_ai_ci;",
			"call dolt_commit('-Am', 'widen parent column');",
			"call dolt_checkout('main');",
			"create table child (id int primary key, v varchar(10) collate utf8mb4_0900_ai_ci, constraint cfk foreign key (v) references parent (v));",
			"insert into child values (1, 'present');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call dolt_checkout('--move', '--force', 'other');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"other"}},
			},
			{
				Query:       "insert into child values (2, 'missing');",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
		},
	},
	{
		Name: "dolt_checkout --move refuses a foreign key when the parent was dropped",
		SetUpScript: []string{
			"create table parent (pk int primary key, v int, key v_idx (v));",
			"insert into parent values (1, 1);",
			"call dolt_commit('-Am', 'create parent');",
			"call dolt_checkout('-b', 'other');",
			"drop table parent;",
			"call dolt_commit('-Am', 'drop parent');",
			"call dolt_checkout('main');",
			"create table child (id int primary key, v int, constraint cfk foreign key (v) references parent (v));",
			"insert into child values (1, 1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_checkout('--move', 'other');",
				ExpectedErrStr: "Your local changes to the following tables would be overwritten by checkout:\n\tchild\nPlease commit your changes or stash them before you switch branches.\nAborting",
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from child;",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name: "dolt_checkout --move refuses a staged foreign key when the parent column type changed",
		SetUpScript: []string{
			"create table parent (pk int primary key, v int, key v_idx (v));",
			"insert into parent values (1, 1);",
			"call dolt_commit('-Am', 'create parent');",
			"call dolt_checkout('-b', 'other');",
			"alter table parent modify column v varchar(10);",
			"call dolt_commit('-Am', 'change parent column type');",
			"call dolt_checkout('main');",
			"create table child (id int primary key, v int, constraint cfk foreign key (v) references parent (v));",
			"insert into child values (1, 1);",
			"call dolt_add('child');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_checkout('--move', 'other');",
				ExpectedErrStr: "Your local changes to the following tables would be overwritten by checkout:\n\tchild\nPlease commit your changes or stash them before you switch branches.\nAborting",
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:            "call dolt_commit('-m', 'commit unchanged staged child');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from child;",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name: "dolt_checkout --move refuses to leave unresolved conflicts, even when they could be committed",
		SetUpScript: []string{
			"create table inventory (sku int primary key, amount int);",
			"insert into inventory values (7, 100);",
			"call dolt_commit('-Am', 'create inventory');",
			"call dolt_branch('restock');",
			"update inventory set amount = 80;",
			"call dolt_commit('-am', 'sold some');",
			"call dolt_checkout('restock');",
			"update inventory set amount = 150;",
			"call dolt_commit('-am', 'restocked');",
			"call dolt_checkout('main');",
			"set @@dolt_force_transaction_commit = 1;",
			"call dolt_merge('restock');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "call dolt_checkout('--move', 'restock');",
				ExpectedErr: actions.ErrCheckoutDuringUnresolvedMerge,
			},
			{
				Query:       "call dolt_checkout('--move', '-b', 'fresh');",
				ExpectedErr: actions.ErrCheckoutDuringUnresolvedMerge,
			},
			{
				Query:    "select name from dolt_branches order by name;",
				Expected: []sql.Row{{"main"}, {"restock"}},
			},
			{
				Query:    "select active_branch(), is_merging from dolt_merge_status;",
				Expected: []sql.Row{{"main", true}},
			},
			{
				// Without --move the working set stays where it is, so nothing is at risk
				Query:            "call dolt_checkout('restock');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch(), is_merging from dolt_merge_status;",
				Expected: []sql.Row{{"restock", false}},
			},
		},
	},
}

var DoltCheckoutReadOnlyScripts = []queries.ScriptTest{
	{
		Name: "dolt checkout -b returns an error for read-only databases",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_checkout('-b', 'newBranch');",
				ExpectedErrStr: "unable to create new branch in a read-only database",
			},
		},
	},
	{
		Name: "dolt checkout -B returns an error for read-only databases",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_checkout('-B', 'newBranch');",
				ExpectedErrStr: "unable to create new branch in a read-only database",
			},
		},
	},
}

var DoltInfoSchemaScripts = []queries.ScriptTest{
	{
		Name: "info_schema changes with dolt_checkout",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b2');",
			"call dolt_branch('b3');",
			"call dolt_checkout('b2');",
			"alter table t add column c int;",
			"call dolt_commit('-am', 'added column c on branch b2');",
			"call dolt_checkout('b3');",
			"alter table t add column d int;",
			"call dolt_commit('-am', 'added column d on branch b3');",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'mydb' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}},
			},
			{
				Query:            "call dolt_checkout('b2');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'mydb' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}, {"c"}},
			},
			{
				Query:            "call dolt_checkout('b3');",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b3"}},
			},
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'mydb' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}, {"d"}},
			},
		},
	},
	{
		Name: "info_schema does not change with USE",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b2');",
			"call dolt_branch('b3');",
			"alter table `mydb/b2`.t add column c int;",
			"alter table `mydb/b3`.t add column d int;",
			"use mydb/main;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "/* main */ select column_name from information_schema.columns where table_schema = 'mydb' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}},
			},
			{
				Query:            "use mydb/b2;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:    "/* b2 */ select column_name from information_schema.columns where table_schema = 'mydb' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}},
			},
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'mydb/b2' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}, {"c"}},
			},
			{
				Query:            "use mydb/b3;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b3"}},
			},
			{
				Query:    "/* b3 */ select column_name from information_schema.columns where table_schema = 'mydb' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}},
			},
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'mydb/b3' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}, {"d"}},
			},
		},
	},
	{
		Name: "info_schema when checked out branch was deleted",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b2');",
			"alter table `mydb/b2`.t add column c int;",
			"call dolt_branch('b3');",
			"call dolt_checkout('b3')",
			"use mydb/main;",
			"call dolt_branch('-df', 'b3')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "/* main */ select column_name from information_schema.columns where table_schema = 'mydb' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}},
			},
			{
				Query:            "use mydb/b2;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"b2"}},
			},
			{
				Query:    "/* b2 */ select column_name from information_schema.columns where table_schema = 'mydb' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}},
			},
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'mydb/b2' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}, {"c"}},
			},
			{
				Query:    "select count(*) from information_schema.columns where table_schema = 'mydb/b3' and table_name = 't' order by 1;",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "info_schema with detached HEAD",
		SetUpScript: []string{
			"create table t (a int primary key, b int);",
			"call dolt_commit('-Am', 'creating table t');",
			"call dolt_branch('b2');",
			"call dolt_branch('b3');",
			"call dolt_checkout('b2');",
			"alter table t add column c int;",
			"call dolt_commit('-am', 'added column c on branch b2');",
			"call dolt_tag('t2')",
			"call dolt_checkout('b3');",
			"alter table t add column d int;",
			"call dolt_commit('-am', 'added column d on branch b3');",
			"call dolt_tag('t3')",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'mydb' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}},
			},
			{
				Query:            "use mydb/t2;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'mydb/t2' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}, {"c"}},
			},
			{
				Query:            "use mydb/t3;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch();",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:    "select column_name from information_schema.columns where table_schema = 'mydb/t3' and table_name = 't' order by 1;",
				Expected: []sql.Row{{"a"}, {"b"}, {"d"}},
			},
		},
	},
}

var DoltBranchScripts = []queries.ScriptTest{
	{
		Name: "Create branches from HEAD with dolt_branch procedure",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL DOLT_BRANCH('myNewBranch1')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT COUNT(*) FROM DOLT_BRANCHES WHERE NAME='myNewBranch1';",
				Expected: []sql.Row{{1}},
			},
			{
				// Trying to recreate that branch fails without the force flag
				Query:          "CALL DOLT_BRANCH('myNewBranch1')",
				ExpectedErrStr: "fatal: A branch named 'myNewBranch1' already exists.",
			},
			{
				Query:    "CALL DOLT_BRANCH('-f', 'myNewBranch1')",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "Create branches from HEAD fails when using a non-branch revision",
		SetUpScript: []string{
			"use `mydb/main~`",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL DOLT_BRANCH('myNewBranch1')",
				ExpectedErrStr: "fatal: Unexpected error creating branch 'myNewBranch1' : this operation is not supported while in a detached head state",
			},
		},
	},
	{
		Name: "Rename branches with dolt_branch procedure",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL DOLT_BRANCH('myNewBranch1')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_BRANCH('myNewBranch2')",
				Expected: []sql.Row{{0}},
			},
			{
				// Renaming to an existing name fails without the force flag
				Query:          "CALL DOLT_BRANCH('-m', 'myNewBranch1', 'myNewBranch2')",
				ExpectedErrStr: "fatal: A branch named 'myNewBranch2' already exists.",
			},
			{
				Query:    "CALL DOLT_BRANCH('-mf', 'myNewBranch1', 'myNewBranch2')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_BRANCH('-m', 'myNewBranch2', 'myNewBranch3')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "CALL DOLT_BRANCH('-m', 'myNewBranch3', 'HEAD')",
				ExpectedErrStr: "not a valid user branch name",
			},
		},
	},
	{
		Name: "Copy branches from other branches using dolt_branch procedure",
		SetUpScript: []string{
			"CALL DOLT_BRANCH('myNewBranch1')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL DOLT_BRANCH('-c')",
				ExpectedErrStr: "error: invalid usage",
			},
			{
				Query:          "CALL DOLT_BRANCH('-c', 'myNewBranch1')",
				ExpectedErrStr: "error: invalid usage",
			},
			{
				Query:          "CALL DOLT_BRANCH('-c', 'myNewBranch2')",
				ExpectedErrStr: "error: invalid usage",
			},
			{
				Query:          "CALL DOLT_BRANCH('-c', '', '')",
				ExpectedErrStr: "error: cannot branch empty string",
			},
			{
				Query:    "CALL DOLT_BRANCH('-c', 'myNewBranch1', 'myNewBranch2')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT COUNT(*) FROM DOLT_BRANCHES WHERE NAME='myNewBranch2';",
				Expected: []sql.Row{{1}},
			},
			{
				Query:          "CALL DOLT_BRANCH('-c', 'myNewBranch1', 'myNewBranch2')",
				ExpectedErrStr: "fatal: A branch named 'myNewBranch2' already exists.",
			},
			{
				Query:    "CALL DOLT_BRANCH('-cf', 'myNewBranch1', 'myNewBranch2')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "CALL DOLT_BRANCH('-c', 'myNewBranch1', 'HEAD')",
				ExpectedErrStr: "fatal: 'HEAD' is not a valid branch name.",
			},
		},
	},
	{
		Name: "Delete branches with dolt_branch procedure",
		SetUpScript: []string{
			"CALL DOLT_BRANCH('myNewBranch1')",
			"CALL DOLT_BRANCH('myNewBranch2')",
			"CALL DOLT_BRANCH('myNewBranch3')",
			"CALL DOLT_BRANCH('myNewBranchWithCommit')",
			"CALL DOLT_CHECKOUT('myNewBranchWithCommit')",
			"CALL DOLT_COMMIT('--allow-empty', '-am', 'empty commit')",
			"CALL DOLT_CHECKOUT('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL DOLT_BRANCH('-d')",
				ExpectedErrStr: "error: invalid usage",
			},
			{
				Query:          "CALL DOLT_BRANCH('-d', '')",
				ExpectedErrStr: "error: cannot branch empty string",
			},
			{
				Query:          "CALL DOLT_BRANCH('-d', 'branchDoesNotExist')",
				ExpectedErrStr: "branch not found",
			},
			{
				Query:    "CALL DOLT_BRANCH('-d', 'myNewBranch1')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT COUNT(*) FROM DOLT_BRANCHES WHERE NAME='myNewBranch1'",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_BRANCH('-d', 'myNewBranch2', 'myNewBranch3')",
				Expected: []sql.Row{{0}},
			},
			{
				// Trying to delete a branch with unpushed changes fails without force option
				Query:          "CALL DOLT_BRANCH('-d', 'myNewBranchWithCommit')",
				ExpectedErrStr: "branch 'myNewBranchWithCommit' is not fully merged",
			},
			{
				Query:    "CALL DOLT_BRANCH('-df', 'myNewBranchWithCommit')",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "Create branch from startpoint",
		SetUpScript: []string{
			"create table a (x int)",
			"call dolt_add('.')",
			"SET @commit1 = '';",
			"CALL DOLT_COMMIT_HASH_OUT(@commit1, '-am', 'add table a');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "show tables",
				Expected: []sql.Row{{"a"}},
			},
			{
				Query:    "CALL DOLT_CHECKOUT('-b', 'newBranch', 'head~1')",
				Expected: []sql.Row{{0, "Switched to branch 'newBranch'"}},
			},
			{
				Query:    "show tables",
				Expected: []sql.Row{},
			},
			{
				Query:    "CALL DOLT_CHECKOUT('-b', 'newBranch2', @commit1)",
				Expected: []sql.Row{{0, "Switched to branch 'newBranch2'"}},
			},
			{
				Query:    "show tables",
				Expected: []sql.Row{{"a"}},
			},
			{
				Query:          "CALL DOLT_CHECKOUT('-b', 'otherBranch', 'unknownCommit')",
				ExpectedErrStr: "fatal: 'unknownCommit' is not a commit and a branch 'otherBranch' cannot be created from it",
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/6001
		Name: "-- allows escaping arg parsing to create/delete branch names that look like flags",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from dolt_branches where name='-b';",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "call dolt_branch('--', '-b');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from dolt_branches where name='-b';",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "call dolt_branch('-d', '-f', '--', '-b');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from dolt_branches where name='-b';",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "Join same table at two commits",
		SetUpScript: []string{
			"create table t (i int);",
			"insert into t values (1);",
			"call dolt_add('t');",
			"call dolt_commit('-m', 'add t');",
			"call dolt_branch('b1');",
			"insert into t values (2);",
			"call dolt_add('t');",
			"call dolt_commit('-m', 'insert into t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from `mydb/b1`.t join t",
				Expected: []sql.Row{{1, 1}, {1, 2}},
			},
			{
				Query:    "select * from `mydb/b1`.t join `mydb/main`.t",
				Expected: []sql.Row{{1, 1}, {1, 2}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11270
		Name: "a branch name differing from an existing one only by case is rejected",
		SetUpScript: []string{
			"create table t (a int primary key);",
			"insert into t values (1);",
			"call dolt_commit('-Am', 'init');",
			"call dolt_branch('br');",
			"call dolt_branch('feature');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_branch('BR');",
				ExpectedErrStr: "fatal: A branch named 'br' already exists.",
			},
			{
				Query:          "call dolt_branch('-f', 'BR');",
				ExpectedErrStr: "fatal: A branch named 'br' already exists.",
			},
			{
				Query:          "call dolt_checkout('-b', 'BR');",
				ExpectedErrStr: "fatal: A branch named 'br' already exists.",
			},
			{
				Query:          "call dolt_branch('-c', 'br', 'BR');",
				ExpectedErrStr: "fatal: A branch named 'br' already exists.",
			},
			{
				Query:          "call dolt_branch('-m', 'feature', 'BR');",
				ExpectedErrStr: "fatal: A branch named 'br' already exists.",
			},
			{
				Query:          "call dolt_branch('-cf', 'feature', 'BR');",
				ExpectedErrStr: "fatal: A branch named 'br' already exists.",
			},
			{
				Query:          "call dolt_branch('-mf', 'feature', 'BR');",
				ExpectedErrStr: "fatal: A branch named 'br' already exists.",
			},
			{
				Query:          "call dolt_branch('br');",
				ExpectedErrStr: "fatal: A branch named 'br' already exists.",
			},
			{
				Query:    "select count(*) from dolt_branches where name = 'br' or name = 'BR';",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11270
		Name: "the case collision guard allows same-case reset and case-only rename",
		SetUpScript: []string{
			"create table t (a int primary key);",
			"insert into t values (1);",
			"call dolt_commit('-Am', 'init');",
			"call dolt_branch('br');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into t values (2);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "call dolt_commit('-Am', 'second');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "call dolt_branch('-f', 'br');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select a from `mydb/br`.t order by a;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "call dolt_branch('-c', 'br', 'brcopy');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "call dolt_branch('-m', 'br', 'BR');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from dolt_branches where name = 'br';",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from dolt_branches where name = 'BR';",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11270
		Name: "renaming a branch to its own name preserves the branch and its data",
		SetUpScript: []string{
			"create table t (a int primary key);",
			"insert into t values (1);",
			"call dolt_commit('-Am', 'init');",
			"call dolt_branch('feature');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_branch('-m', 'feature', 'feature');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "call dolt_branch('-mf', 'feature', 'feature');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "call dolt_branch('-m', 'nosuch', 'nosuch');",
				ExpectedErrStr: "branch not found",
			},
			{
				Query:    "call dolt_checkout('feature');",
				Expected: []sql.Row{{0, "Switched to branch 'feature'"}},
			},
			{
				Query:    "call dolt_branch('-m', 'feature', 'feature');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from dolt_branches where name = 'feature';",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select a from t;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "dolt_branch --orphan creates a parentless commit with the start point's contents",
		SetUpScript: []string{
			"create table t (pk int primary key);",
			"insert into t values (1);",
			"call dolt_commit('-Am', 'c1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_branch('--orphan', 'orph');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from dolt_log('orph');",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select message like 'Initialize orphan branch orph from %' from dolt_log('orph');",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select pk from t as of 'orph';",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select * from dolt_merge_bases('main', 'orph');",
				Expected: []sql.Row{},
			},
			{
				Query:    "select dolt_merge_base('main', 'orph');",
				Expected: []sql.Row{{nil}},
			},
			{
				Query:          "call dolt_branch('--orphan', 'orph');",
				ExpectedErrStr: "fatal: A branch named 'orph' already exists.",
			},
			{
				Query:    "call dolt_branch('--orphan', '-f', 'orph', 'HEAD~1');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "show tables as of 'orph';",
				Expected: []sql.Row{},
				Dialect:  "mysql",
			},
			{
				Query:    "call dolt_checkout('orph');",
				Expected: []sql.Row{{0, "Switched to branch 'orph'"}},
			},
			{
				Query:    "call dolt_commit('--amend', '-m', 'renamed');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "select message from dolt_log;",
				Expected: []sql.Row{{"renamed"}},
			},
		},
	},
	{
		Name: "dolt_branch --orphan of the initial commit does not reuse its hash",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_branch('--orphan', 'alt_root', 'HEAD');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from dolt_log('alt_root') where commit_hash in (select commit_hash from dolt_log('main'));",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "dolt_branch --orphan uses the session committer",
		SetUpScript: []string{
			"set @@dolt_committer_name = 'Expected Committer';",
			"set @@dolt_committer_email = 'committer@example.com';",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_branch('--orphan', 'orph');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select committer, email from dolt_log('orph');",
				Expected: []sql.Row{{"Expected Committer", "committer@example.com"}},
			},
		},
	},
	{
		Name: "dolt_rebase refuses to rebase an orphan branch onto an unrelated history",
		SetUpScript: []string{
			"create table t (pk int primary key);",
			"insert into t values (1);",
			"call dolt_commit('-Am', 'main c1');",
			"call dolt_branch('--orphan', 'solo');",
			"call dolt_branch('--orphan', 'orph');",
			"call dolt_checkout('orph');",
			"insert into t values (2);",
			"call dolt_commit('-am', 'orph c1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_rebase('main');",
				ExpectedErrStr: "cannot rebase branch 'orph' onto 'main': no common ancestor",
			},
			{
				Query:          "call dolt_rebase('-i', 'main');",
				ExpectedErrStr: "cannot rebase branch 'orph' onto 'main': no common ancestor",
			},
			{
				Query:    "select count(*) from dolt_branches where name like 'dolt_rebase_%';",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from dolt_log;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select message from dolt_log limit 1;",
				Expected: []sql.Row{{"orph c1"}},
			},
			{
				Query:    "call dolt_checkout('solo');",
				Expected: []sql.Row{{0, "Switched to branch 'solo'"}},
			},
			{
				Query:          "call dolt_rebase('main');",
				ExpectedErrStr: "cannot rebase branch 'solo' onto 'main': no common ancestor",
			},
		},
	},
	{
		Name: "dolt_cherry_pick from an orphan branch",
		SetUpScript: []string{
			"create table t (pk int primary key);",
			"insert into t values (1);",
			"call dolt_commit('-Am', 'main c1');",
			"call dolt_branch('--orphan', 'orph');",
			"call dolt_checkout('orph');",
			"create table o (pk int primary key);",
			"insert into o values (10);",
			"call dolt_commit('-Am', 'orph c1');",
			"call dolt_checkout('main');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_cherry_pick('orph');",
				Expected: []sql.Row{{doltCommit, 0, 0, 0}},
			},
			{
				Query:    "select pk from o;",
				Expected: []sql.Row{{10}},
			},
			{
				Query:    "select pk from t;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:          "call dolt_cherry_pick('orph~1');",
				ExpectedErrStr: "cherry-picking a commit without parents is not supported",
			},
		},
	},
	{
		Name: "dolt_branch --orphan argument errors",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_branch('--orphan');",
				ExpectedErrStr: "error: invalid usage",
			},
			{
				Query:          "call dolt_branch('--orphan', 'a', 'b', 'c');",
				ExpectedErrStr: "error: invalid usage",
			},
			{
				Query:          "call dolt_branch('--orphan', '-c', 'main', 'copy');",
				ExpectedErrStr: "--orphan cannot be used with --copy",
			},
			{
				Query:          "call dolt_branch('--orphan', '-t', 'tracked', 'main');",
				ExpectedErrStr: "--orphan cannot be used with --track",
			},
			{
				Query:          "call dolt_branch('--orphan', 'orph', 'nosuch');",
				ExpectedErrStr: "fatal: 'nosuch' is not a commit and a branch 'orph' cannot be created from it",
			},
			{
				Query:          "call dolt_branch('--orphan', 'HEAD');",
				ExpectedErrStr: "fatal: 'HEAD' is an invalid branch name.",
			},
			{
				Query:    "select count(*) from dolt_branches;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "dolt_branch refuses names longer than the ref name limit",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_branch(repeat('a', 1024));",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "call dolt_branch(repeat('b', 1025));",
				ExpectedErrStr: "fatal: '" + strings.Repeat("b", 1025) + "' is an invalid branch name.",
			},
			{
				Query:          "call dolt_branch(repeat('c', 32768));",
				ExpectedErrStr: "fatal: '" + strings.Repeat("c", 32768) + "' is an invalid branch name.",
			},
			{
				Query:          "call dolt_branch('--orphan', repeat('d', 1025));",
				ExpectedErrStr: "fatal: '" + strings.Repeat("d", 1025) + "' is an invalid branch name.",
			},
			{
				Query:          "call dolt_branch('-c', 'main', repeat('e', 1025));",
				ExpectedErrStr: "fatal: '" + strings.Repeat("e", 1025) + "' is not a valid branch name.",
			},
			{
				Query:          "call dolt_branch('-m', repeat('a', 1024), repeat('f', 1025));",
				ExpectedErrStr: doltdb.ErrInvBranchName.Error(),
			},
			{
				Query:    "select length(name) from dolt_branches order by 1;",
				Expected: []sql.Row{{4}, {1024}},
			},
		},
	},
}

var DoltResetTestScripts = []queries.ScriptTest{
	{
		Name: "CALL DOLT_RESET('--hard') should reset the merge state after uncommitted merge",
		SetUpScript: []string{
			"CREATE TABLE test1 (pk int NOT NULL, c1 int, c2 int, PRIMARY KEY (pk));",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test1 values (0,1,1);",
			"CALL DOLT_COMMIT('-am', 'added table')",

			"CALL DOLT_CHECKOUT('-b', 'merge_branch');",
			"UPDATE test1 set c1 = 2;",
			"CALL DOLT_COMMIT('-am', 'update pk 0 = 2,1 to test1');",

			"CALL DOLT_CHECKOUT('main');",
			"UPDATE test1 set c2 = 2;",
			"CALL DOLT_COMMIT('-am', 'update pk 0 = 1,2 to test1');",

			"CALL DOLT_MERGE('merge_branch');",

			"CALL DOLT_RESET('--hard');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL DOLT_MERGE('--abort')",
				ExpectedErrStr: "fatal: There is no merge to abort",
			},
		},
	},
	{
		Name: "CALL DOLT_RESET('--hard') should reset the merge state after conflicting merge",
		SetUpScript: []string{
			"SET dolt_allow_commit_conflicts = on",
			"CREATE TABLE test1 (pk int NOT NULL, c1 int, c2 int, PRIMARY KEY (pk));",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test1 values (0,1,1);",
			"CALL DOLT_COMMIT('-am', 'added table')",

			"CALL DOLT_CHECKOUT('-b', 'merge_branch');",
			"UPDATE test1 set c1 = 2, c2 = 2;",
			"CALL DOLT_COMMIT('-am', 'update pk 0 = 2,2 to test1');",

			"CALL DOLT_CHECKOUT('main');",
			"UPDATE test1 set c1 = 3, c2 = 3;",
			"CALL DOLT_COMMIT('-am', 'update pk 0 = 3,3 to test1');",

			"CALL DOLT_MERGE('merge_branch');",
			"CALL DOLT_RESET('--hard');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL DOLT_MERGE('--abort')",
				ExpectedErrStr: "fatal: There is no merge to abort",
			},
		},
	},
	{
		Name: "dolt_reset('--hard') commits the active SQL transaction",
		SetUpScript: []string{
			"create table t (pk int primary key);",
			"insert into t values (1), (2);",
			"call dolt_commit('-Am', 'creating table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "call dolt_reset('--hard', 'HEAD~');",
				Expected: []sql.Row{{0}},
			},
			{
				// dolt_status should be empty after a hard reset
				Query:    "select * from dolt_status",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "dolt_reset('--soft') commits the active SQL transaction",
		SetUpScript: []string{
			"create table t (pk int primary key);",
			"insert into t values (1), (2);",
			"call dolt_commit('-Am', 'creating table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "call dolt_reset('--soft', 'HEAD~');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "select * from dolt_status",
				// The index is left untouched by --soft, so table t is still staged against the
				// new HEAD which no longer contains it. See https://git-scm.com/docs/git-reset.
				Expected: []sql.Row{{"t", byte(1), "new table"}},
			},
		},
	},
	{
		Name: "dolt_reset() commits the active SQL transaction",
		SetUpScript: []string{
			"create table t (pk int primary key);",
			"insert into t values (1), (2);",
			"call dolt_commit('-Am', 'creating table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "call dolt_reset('HEAD~');",
				Expected: []sql.Row{{0}},
			},
			{
				// dolt_status should only show the unstaged table t being added
				Query:    "select * from dolt_status",
				Expected: []sql.Row{{"t", byte(0), "new table"}},
			},
		},
	},
	{
		// See https://git-scm.com/docs/git-reset
		Name: "dolt_reset(rev) moves HEAD, resets the index, and leaves the working tree alone",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY KEY, v int);",
			"INSERT INTO t VALUES (1, 10);",
			"call dolt_commit('-Am', 'c1');",
			"INSERT INTO t VALUES (2, 20);",
			"call dolt_commit('-am', 'c2');",
			"INSERT INTO t VALUES (3, 30);",
			"call dolt_add('.');",
			"INSERT INTO t VALUES (4, 40);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_reset('HEAD~');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "SELECT pk, v FROM t AS OF STAGED ORDER BY pk",
				// Index resets to the new HEAD which only has pk=1.
				Expected: []sql.Row{{1, 10}},
			},
			{
				Query: "SELECT pk, v FROM t ORDER BY pk",
				// Working tree is preserved across the reset, including the staged pk=3 and
				// the unstaged pk=4 from before the reset.
				Expected: []sql.Row{{1, 10}, {2, 20}, {3, 30}, {4, 40}},
			},
		},
	},
	{
		// See https://git-scm.com/docs/git-reset
		Name: "dolt_reset('--soft', rev) leaves staged tables untouched",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY KEY, v int);",
			"INSERT INTO t VALUES (1, 10);",
			"call dolt_commit('-Am', 'c1');",
			"INSERT INTO t VALUES (2, 20);",
			"call dolt_commit('-am', 'c2');",
			"INSERT INTO t VALUES (3, 30);",
			"call dolt_add('.');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_reset('--soft', 'HEAD~');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT pk FROM t AS OF STAGED ORDER BY pk",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "SELECT pk FROM t ORDER BY pk",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query: "SELECT * FROM dolt_status",
				// The byte indicates whether the table is staged (1) or unstaged (0).
				Expected: []sql.Row{{"t", byte(1), "modified"}},
			},
		},
	},
	{
		Name: "dolt_reset('--hard') preserves ignored tables when ignore rule is committed",
		SetUpScript: []string{
			"insert into dolt_ignore values ('private_data', true);",
			"call dolt_commit('-Am', 'add ignore rule');",
			"create table mytable (pk int primary key, val int);",
			"insert into mytable values (1, 10);",
			"call dolt_commit('-Am', 'add mytable');",
			"create table private_data (pk int primary key, secret varchar(100));",
			"insert into private_data values (1, 'secret');",
			"insert into mytable values (2, 20);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_reset('--hard');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select pk, secret from private_data;",
				Expected: []sql.Row{{1, "secret"}},
			},
			{
				Query:    "select * from mytable;",
				Expected: []sql.Row{{1, 10}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/13099
		// Uses MySQL-specific foreign_key_checks, dolt_ignore, and key_column_usage.referenced_table_name.
		Dialect: "mysql",
		Name:    "dolt_reset('--hard') keeps the foreign keys of untracked and ignored tables",
		SetUpScript: []string{
			"create table nonlocal_parent (pk int primary key);",
			"call dolt_commit('-Am', 'create nonlocal parent');",
			"call dolt_branch('other');",
			"drop table nonlocal_parent;",
			"insert into dolt_nonlocal_tables (table_name, target_ref, options) values ('nonlocal_parent', 'other', 'immediate');",
			"insert into dolt_ignore values ('ignored_%', true);",
			"create table parent (id int primary key, a int, b int, key ab (a, b));",
			"insert into parent values (1, 10, 100);",
			"create table CaseParent (id int primary key);",
			"insert into CaseParent values (1);",
			"call dolt_commit('-Am', 'create parent');",
			"alter table parent rename column id to new_id;",
			"rename table CaseParent to tmp_case_parent;",
			"rename table tmp_case_parent to caseparent;",
			"create table untracked_child (pk int primary key, constraint nonlocal_fk foreign key (pk) references nonlocal_parent (pk));",
			"create table ignored_child (p int primary key, a int, b int, c int, constraint pk_fk foreign key (p) references parent (new_id), " +
				"constraint index_fk foreign key (a, b) references parent (a, b), constraint case_fk foreign key (c) references caseparent (id));",
			"set foreign_key_checks = 0;",
			"create table unresolved_child (p int primary key, constraint unresolved_fk foreign key (p) references late_parent (pk));",
			"create table late_parent (pk int primary key);",
			"set foreign_key_checks = 1;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_reset('--hard');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "select constraint_name, column_name, referenced_column_name from information_schema.key_column_usage where referenced_table_name is not null order by 1, 2;",
				Expected: []sql.Row{
					{"case_fk", "c", "id"},
					{"index_fk", "a", "a"},
					{"index_fk", "b", "b"},
					{"nonlocal_fk", "pk", "pk"},
					{"pk_fk", "p", "id"},
					{"unresolved_fk", "p", "pk"},
				},
			},
			{
				Query:       "insert into ignored_child values (1, 10, 100, 2);",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				Query:    "insert into ignored_child values (1, 10, 100, 1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:       "insert into ignored_child values (2, 10, 100, 1);",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				Query:       "insert into untracked_child values (1);",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
		},
	},
	{
		// Uses MySQL-specific prefix/fulltext index syntax and per-table index names.
		Dialect: "mysql",
		Name:    "dolt_reset('--hard') drops foreign keys that the reset tables no longer support",
		SetUpScript: []string{
			"create table retyped (pk int primary key, v int, key v_idx (v));",
			"create table reindexed (pk int primary key, v int, w int, key idx (w));",
			"create table reordered (pk int primary key, a int, b int, key ab (b, a));",
			"create table prefixed (pk int primary key, v varchar(20), key idx (v(5)));",
			"create table fulltexted (pk int primary key, v varchar(20), fulltext key idx (v));",
			"create table tracked (pk int primary key, constraint taken foreign key (pk) references retyped (pk));",
			"call dolt_commit('-Am', 'create parents');",
			"alter table tracked drop foreign key taken;",
			"alter table retyped modify column v bigint;",
			"alter table reindexed drop index idx, add index idx (v);",
			"alter table reordered drop index ab, add index ab (a, b);",
			"alter table prefixed drop index idx, add index idx (v);",
			"alter table fulltexted drop index idx, add index idx (v);",
			"create table staged (pk int primary key);",
			"call dolt_add('staged');",
			"create table child (pk int primary key, a bigint, b int, c int, oa int, ob int, pv varchar(20), fv varchar(20), " +
				"constraint taken foreign key (pk) references retyped (pk), foreign key (a) references retyped (v), foreign key (b) references reindexed (v), foreign key (c) references staged (pk), " +
				"foreign key (oa, ob) references reordered (a, b), foreign key (pv) references prefixed (v), foreign key (fv) references fulltexted (v));",
			"call dolt_reset('--hard');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select constraint_name, table_name from information_schema.referential_constraints;",
				Expected: []sql.Row{{"taken", "tracked"}},
			},
			{
				Query:    "insert into child values (1, 2, 3, 4, 5, 6, 'abcdef', 'hello');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
		},
	},
	{
		// Uses MySQL-specific ALTER TABLE ADD/RENAME INDEX syntax and per-table index names.
		Dialect: "mysql",
		Name:    "dolt_reset('--hard') keeps foreign keys that any index of the reset tables supports",
		SetUpScript: []string{
			"create table both_orders (pk int primary key, a int, b int, key ab (a, b), key ba (b, a));",
			"create table one_order (pk int primary key, a int, b int, key ab (a, b));",
			"create table renamed (pk int primary key, v int, key v_idx (v));",
			"insert into both_orders values (1, 1, 2);",
			"insert into renamed values (1, 3);",
			"call dolt_commit('-Am', 'create parents');",
			"alter table one_order add index ba (b, a);",
			"alter table renamed rename index v_idx to a_idx;",
			"create table child (pk int primary key, b int, a int, v int, constraint kept_order foreign key (b, a) references both_orders (b, a), " +
				"constraint lost_order foreign key (b, a) references one_order (b, a), constraint kept_rename foreign key (v) references renamed (v));",
			"call dolt_reset('--hard');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select constraint_name from information_schema.referential_constraints order by 1;",
				Expected: []sql.Row{{"kept_order"}, {"kept_rename"}},
			},
			{
				Query:    "insert into child values (1, 2, 1, 3);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:       "insert into child values (2, 1, 2, 3);",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				Query:       "insert into child values (2, 2, 1, 4);",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				// Committing fails if a foreign key uses an index that doesn't exist.
				Query:            "call dolt_commit('-Am', 'create child');",
				SkipResultsCheck: true,
			},
		},
	},
}

func gcSetup() []string {
	queries := []string{
		"create table t (pk int primary key);",
		"call dolt_commit('-Am', 'create table');",
	}
	for i := 0; i < 250; i++ {
		queries = append(
			queries,
			fmt.Sprintf("INSERT INTO t VALUES (%d);", i),
			fmt.Sprintf("CALL DOLT_COMMIT('-am', 'added pk %d')", i),
		)
	}
	return queries
}

var DoltGC = []queries.ScriptTest{
	{
		Name:        "base case: gc",
		SetUpScript: gcSetup(),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL DOLT_GC(null);",
				ExpectedErrStr: "error: gc does not take positional arguments, but found 1: ",
			},
			{
				Query:          "CALL DOLT_GC('bad', '--shallow');",
				ExpectedErrStr: "error: gc does not take positional arguments, but found 1: bad",
			},
			{
				Query:    "CALL DOLT_GC('--shallow');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_GC();",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "CALL DOLT_GC();",
				ExpectedErrStr: "no changes since last gc",
			},
		},
	},
}

var LogTableFunctionScriptTests = []queries.ScriptTest{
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
				Query:       "SELECT * from dolt_log(null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(null, null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(null, '--not', null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(@Commit1, '--not', null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(@Commit1, '--min-parents', null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(@Commit1, '--min-parents', 123);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(123, @Commit1);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(@Commit1, 123);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(@Commit1, '--not', 123);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log('main..branch1', @Commit1);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log('^main..branch1');",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log('^main...branch1');",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(@Commit1, 'main..branch1');",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log(@Commit1, 'main...branch1');",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log('main..branch1', '--not', @Commit1);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log('main...branch1', '--not', @Commit1);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log('main', '--not', '^branch1');",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log('main', '--not', 'main..branch1');",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:          "SELECT * from dolt_log('fake-branch');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_log('^fake-branch', 'main');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_log('fake-branch', '^main');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_log('main..fake-branch');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:          "SELECT * from dolt_log('main', '--not', 'fake-branch');",
				ExpectedErrStr: "branch not found: fake-branch",
			},
			{
				Query:       "SELECT * from dolt_log(concat('fake', '-', 'branch'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_log(hashof('main'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_log(@Commit3, '--not', hashof('main'));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query:       "SELECT * from dolt_log(@Commit1, LOWER(@Commit2));",
				ExpectedErr: dtablefunctions.ErrInvalidNonLiteralArgument,
			},
			{
				Query: "SELECT parents from dolt_log();",
				// Without --parents the parents column is part of the schema and reads as NULL for every row.
				Expected: []sql.Row{{nil}, {nil}, {nil}},
			},
			{
				Query: "SELECT parents = @Commit1 from dolt_log('--parents') WHERE commit_hash = @Commit2;",
				// With --parents the parents column carries the parent hashes joined by ", ".
				Expected: []sql.Row{{true}},
			},
			{
				Query:       "SELECT * from dolt_log('--decorate', 'invalid');",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log('--decorate', 123);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query:       "SELECT * from dolt_log('--decorate', null);",
				ExpectedErr: sql.ErrInvalidArgumentDetails,
			},
			{
				Query: "SELECT refs from dolt_log();",
				// refs is always populated; only the head commit carries a ref name, others read as empty.
				Expected: []sql.Row{{"HEAD -> main"}, {""}, {""}},
			},
			{
				Query: "SELECT refs from dolt_log('--decorate', 'no') WHERE commit_hash = @Commit2;",
				// --decorate=no zeros the refs column even for the head commit.
				Expected: []sql.Row{{""}},
			},
			{
				Query: "SELECT refs from dolt_log('--decorate', 'auto') WHERE commit_hash = @Commit2;",
				// auto has no defined meaning in SQL contexts; the server warns and downgrades to short.
				Expected:                        []sql.Row{{"HEAD -> main"}},
				ExpectedWarning:                 mysql.ERWarnDeprecatedSyntax,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "--decorate=auto has no defined meaning",
			},
		},
	},
	{
		Name: "basic case with one revision",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",

			"call dolt_checkout('-b', 'new-branch')",
			"insert into t values (3, 'three', 'four');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting into t again');",
			"call dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT message from dolt_log();",
				Expected: []sql.Row{
					{"inserting into t"},
					{"creating table t"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT message from dolt_log('main');",
				Expected: []sql.Row{
					{"inserting into t"},
					{"creating table t"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT message from dolt_log(@Commit1);",
				Expected: []sql.Row{
					{"creating table t"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT message from dolt_log(@Commit2);",
				Expected: []sql.Row{
					{"inserting into t"},
					{"creating table t"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT message from dolt_log(@Commit3);",
				Expected: []sql.Row{
					{"inserting into t again"},
					{"inserting into t"},
					{"creating table t"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT message from dolt_log('new-branch');",
				Expected: []sql.Row{
					{"inserting into t again"},
					{"inserting into t"},
					{"creating table t"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT message from dolt_log('main^');",
				Expected: []sql.Row{
					{"creating table t"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT message from dolt_log('main') join dolt_diff(@Commit1, @Commit2, 't') where commit_hash = to_commit;",
				Expected: []sql.Row{
					{"inserting into t"},
					{"inserting into t"},
				},
			},
		},
	},
	{
		Name: "basic case with more than one revision or revision range",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t 2');",

			"call dolt_checkout('-b', 'new-branch');",
			"insert into t values (3, 'three', 'four');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting into t 3');",
			"insert into t values (4, 'four', 'five');",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting into t 4');",

			"call dolt_checkout('main');",
			"insert into t values (5, 'five', 'six');",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'inserting into t 5');",
		},
		/* Commit graph:
		          3 - 4 (new-branch)
		         /
		0 - 1 - 2 - 5 (main)
		*/
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT count(*) from dolt_log('^main', 'new-branch');",
				Expected: []sql.Row{{2}}, // 4, 3
			},
			{
				Query:    "SELECT count(*) from dolt_log('main..new-branch');",
				Expected: []sql.Row{{2}}, // 4, 3
			},
			{
				Query:    "SELECT count(*) from dolt_log('main...new-branch');",
				Expected: []sql.Row{{3}}, // 5, 4, 3
			},
			{
				Query:    "SELECT count(*) from dolt_log('new-branch', '--not', 'main');",
				Expected: []sql.Row{{2}}, // 4, 3
			},
			{
				Query:    "SELECT count(*) from dolt_log('new-branch', '^main');",
				Expected: []sql.Row{{2}}, // 4, 3
			},
			{
				Query:    "SELECT count(*) from dolt_log('^new-branch', 'main');",
				Expected: []sql.Row{{1}}, // 5
			},
			{
				Query:    "SELECT count(*) from dolt_log('main', '--not', 'new-branch');",
				Expected: []sql.Row{{1}}, // 5
			},
			{
				Query:    "SELECT count(*) from dolt_log('^main', 'main');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('main..main');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('main...main');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('main', '--not', 'main');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('^main~', 'main');",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('^main^', 'main');",
				Expected: []sql.Row{{1}}, // 5
			},
			{
				Query:    "SELECT count(*) from dolt_log('^main', 'main^');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('^main', @Commit3);",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('^new-branch', @Commit5);",
				Expected: []sql.Row{{1}}, // 5
			},
			{
				Query:    "SELECT count(*) from dolt_log(@Commit3, '--not', @Commit2);",
				Expected: []sql.Row{{1}}, // 3
			},
			{
				Query:    "SELECT count(*) from dolt_log(@Commit4, '--not', @Commit2);",
				Expected: []sql.Row{{2}}, // 4, 3
			},
			{
				Query:    "SELECT count(*) from dolt_log('^main', '^new-branch');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('^main', '--not', 'new-branch');",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "basic case with one revision, row content",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t');",

			"call dolt_checkout('-b', 'new-branch')",
			"insert into t values (3, 'three', 'four');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting into t again', '--author', 'John Doe <johndoe@example.com>');",
			"call dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT commit_hash = @Commit2, commit_hash = @Commit1, committer, email, message from dolt_log();",
				Expected: []sql.Row{
					{true, false, "root", "root@localhost", "inserting into t"},
					{false, true, "root", "root@localhost", "creating table t"},
					{false, false, "billy bob", "bigbillieb@fake.horse", "Initialize data repository"},
				},
			},
			{
				Query:    "SELECT commit_hash = @Commit2, committer, email, message from dolt_log('main') limit 1;",
				Expected: []sql.Row{{true, "root", "root@localhost", "inserting into t"}},
			},
			{
				Query:    "SELECT commit_hash = @Commit3, committer, email, author, author_email, message from dolt_log('new-branch') limit 1;",
				Expected: []sql.Row{{true, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t again"}},
			},
			{
				Query:    "SELECT commit_hash = @Commit1, committer, email, message from dolt_log(@Commit1) limit 1;",
				Expected: []sql.Row{{true, "root", "root@localhost", "creating table t"}},
			},
		},
	},
	{
		Name: "basic case with more than one revision or revision range, row content",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 varchar(20), c2 varchar(20));",
			"call dolt_add('.');",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"insert into t values(1, 'one', 'two'), (2, 'two', 'three');",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting into t 2');",

			"call dolt_checkout('-b', 'new-branch');",
			"insert into t values (3, 'three', 'four');",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting into t 3', '--author', 'John Doe <johndoe@example.com>');",
			"insert into t values (4, 'four', 'five');",
			"set @Commit4 = '';",
			"call dolt_commit_hash_out(@Commit4, '-am', 'inserting into t 4', '--author', 'John Doe <johndoe@example.com>');",

			"call dolt_checkout('main');",
			"insert into t values (5, 'five', 'six');",
			"set @Commit5 = '';",
			"call dolt_commit_hash_out(@Commit5, '-am', 'inserting into t 5');",
		},
		/* Commit graph:
		          3 - 4 (new-branch)
		         /
		0 - 1 - 2 - 5 (main)
		*/
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT commit_hash = @Commit4, commit_hash = @Commit3, committer, email, author, author_email, message from dolt_log('^main', 'new-branch');",
				Expected: []sql.Row{
					{true, false, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 4"},
					{false, true, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 3"},
				},
			},
			{
				Query: "SELECT commit_hash = @Commit4, commit_hash = @Commit3, committer, email, author, author_email, message from dolt_log('main..new-branch');",
				Expected: []sql.Row{
					{true, false, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 4"},
					{false, true, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 3"},
				},
			},
			{
				Query: "SELECT commit_hash = @Commit5, commit_hash = @Commit4, commit_hash = @Commit3, committer, email, author, author_email, message from dolt_log('main...new-branch');",
				Expected: []sql.Row{
					{true, false, false, "root", "root@localhost", "root", "root@localhost", "inserting into t 5"},
					{false, true, false, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 4"},
					{false, false, true, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 3"},
				},
			},
			{
				Query: "SELECT commit_hash = @Commit4, commit_hash = @Commit3, committer, email, author, author_email, message from dolt_log('new-branch', '--not', 'main');",
				Expected: []sql.Row{
					{true, false, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 4"},
					{false, true, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 3"},
				},
			},
			{
				Query: "SELECT commit_hash = @Commit4, commit_hash = @Commit3, committer, email, author, author_email, message from dolt_log('new-branch', '^main');",
				Expected: []sql.Row{
					{true, false, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 4"},
					{false, true, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 3"},
				},
			},
			{
				Query:    "SELECT commit_hash = @Commit5, committer, email, message from dolt_log('^new-branch', 'main');",
				Expected: []sql.Row{{true, "root", "root@localhost", "inserting into t 5"}},
			},
			{
				Query:    "SELECT * from dolt_log('^main', 'main');",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT commit_hash = @Commit5, committer, email, message from dolt_log('^main~', 'main');",
				Expected: []sql.Row{{true, "root", "root@localhost", "inserting into t 5"}},
			},
			{
				Query:    "SELECT commit_hash = @Commit5, committer, email, message from dolt_log( 'main', '--not', 'main~');",
				Expected: []sql.Row{{true, "root", "root@localhost", "inserting into t 5"}},
			},
			{
				Query:    "SELECT commit_hash = @Commit3, committer, email, author, author_email, message from dolt_log('^main', @Commit3);",
				Expected: []sql.Row{{true, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 3"}},
			},
			{
				Query:    "SELECT commit_hash = @Commit3, committer, email, author, author_email, message from dolt_log(@Commit3, '--not', @Commit2);",
				Expected: []sql.Row{{true, "John Doe", "johndoe@example.com", "John Doe", "johndoe@example.com", "inserting into t 3"}},
			},
			{
				Query:    "SELECT commit_hash = @Commit5, committer, email, message from dolt_log('^new-branch', @Commit5);",
				Expected: []sql.Row{{true, "root", "root@localhost", "inserting into t 5"}},
			},
			{
				Query:    "SELECT commit_hash = @Commit5, committer, email, message from dolt_log(@Commit5, '--not', @Commit4);",
				Expected: []sql.Row{{true, "root", "root@localhost", "inserting into t 5"}},
			},
		},
	},
	{
		Name: "multiple revisions",
		SetUpScript: []string{
			"create table t (pk int primary key);",
			"call dolt_add('.')",
			"call dolt_commit('-m', 'commit 1 MAIN [1M]')",
			"call dolt_commit('--allow-empty', '-m', 'commit 2 MAIN [2M]')",
			"call dolt_tag('tagM')",
			"call dolt_checkout('-b', 'branchA')",
			"call dolt_commit('--allow-empty', '-m', 'commit 1 BRANCHA [1A]')",
			"call dolt_commit('--allow-empty', '-m', 'commit 2 BRANCHA [2A]')",
			"call dolt_checkout('-b', 'branchB')",
			"call dolt_commit('--allow-empty', '-m', 'commit 1 BRANCHB [1B]')",
			"call dolt_checkout('branchA')",
			"call dolt_commit('--allow-empty', '-m', 'commit 3 BRANCHA [3A]')",
			"call dolt_checkout('main')",
			"call dolt_commit('--allow-empty', '-m', 'commit 3 AFTER [3M]')",
		},
		/*

			                         1B (branchB)
			                        /
			                  1A - 2A - 3A (branchA)
			                 /
			 (init) - 1M - 2M - 3M (main)
					     (tagM)

		*/
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select message from dolt_log('branchB', 'branchA');",
				Expected: []sql.Row{
					{"commit 3 BRANCHA [3A]"},
					{"commit 1 BRANCHB [1B]"},
					{"commit 2 BRANCHA [2A]"},
					{"commit 1 BRANCHA [1A]"},
					{"commit 2 MAIN [2M]"},
					{"commit 1 MAIN [1M]"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "select message from dolt_log('main', 'branchA');",
				Expected: []sql.Row{
					{"commit 3 BRANCHA [3A]"},
					{"commit 2 BRANCHA [2A]"},
					{"commit 3 AFTER [3M]"},
					{"commit 1 BRANCHA [1A]"},
					{"commit 2 MAIN [2M]"},
					{"commit 1 MAIN [1M]"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "select message from dolt_log('main', 'branchB', 'branchA');",
				Expected: []sql.Row{
					{"commit 3 BRANCHA [3A]"},
					{"commit 1 BRANCHB [1B]"},
					{"commit 2 BRANCHA [2A]"},
					{"commit 3 AFTER [3M]"},
					{"commit 1 BRANCHA [1A]"},
					{"commit 2 MAIN [2M]"},
					{"commit 1 MAIN [1M]"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "select message from dolt_log('branchB', 'main', '^branchA');",
				Expected: []sql.Row{
					{"commit 1 BRANCHB [1B]"},
					{"commit 3 AFTER [3M]"},
				},
			},
			{
				Query: "select message from dolt_log('branchB', 'main', '--not', 'branchA');",
				Expected: []sql.Row{
					{"commit 1 BRANCHB [1B]"},
					{"commit 3 AFTER [3M]"},
				},
			},
			{
				Query: "select message from dolt_log('branchB', 'main', '^branchA', '^main');",
				Expected: []sql.Row{
					{"commit 1 BRANCHB [1B]"},
				},
			},
			{
				Query: "select message from dolt_log('tagM..branchB');",
				Expected: []sql.Row{
					{"commit 1 BRANCHB [1B]"},
					{"commit 2 BRANCHA [2A]"},
					{"commit 1 BRANCHA [1A]"},
				},
			},
			{
				Query: "select message from dolt_log('HEAD..branchB');",
				Expected: []sql.Row{
					{"commit 1 BRANCHB [1B]"},
					{"commit 2 BRANCHA [2A]"},
					{"commit 1 BRANCHA [1A]"},
				},
			},
		},
	},
	{
		Name: "table names given",
		SetUpScript: []string{
			"create table test (pk int PRIMARY KEY)",
			"call dolt_add('.')",
			"call dolt_commit('-m', 'created table test [1M]')",
			"create table test2 (pk int PRIMARY KEY)",
			"call dolt_add('.')",
			"call dolt_commit('-m', 'created table test2 [2M]')",
			"call dolt_checkout('-b', 'test-branch')",
			"insert into test values (0)",
			"call dolt_add('.')",
			"call dolt_commit('-m', 'inserted 0 into test [1TB]')",
			"create table test3 (pk int PRIMARY KEY)",
			"call dolt_add('.')",
			"call dolt_commit('-m', 'created table test3 [2TB]')",
			"call dolt_checkout('main')",
			"insert into test values (1)",
			"call dolt_add('.')",
			"call dolt_commit('-m', 'inserted 1 into test [3M]')",
			"call dolt_merge('test-branch', '-m', 'merged test-branch [4M]')",
			"drop table test3",
			"call dolt_add('.')",
			"call dolt_commit('-m', 'dropped table test3 [5M]')",
			"insert into test values (2)",
			"call dolt_add('.')",
			"call dolt_commit('-m', 'inserted 2 into test [6M]')",
		},
		/*

		                  1TB - 2TB     (test-branch)
		                 /         \
		 (init) - 1M - 2M  -  3M - 4M - 5M - 6M (main)

		*/
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select message from dolt_log('--tables', 'test');",
				Expected: []sql.Row{
					{"inserted 2 into test [6M]"},
					{"merged test-branch [4M]"},
					{"inserted 1 into test [3M]"},
					{"inserted 0 into test [1TB]"},
					{"created table test [1M]"},
				},
			},
			{
				Query: "select message from dolt_log('--tables', 'test2');",
				Expected: []sql.Row{
					{"created table test2 [2M]"},
				},
			},
			{
				Query: "select message from dolt_log('--tables', 'test3')",
				Expected: []sql.Row{
					{"dropped table test3 [5M]"},
					{"created table test3 [2TB]"},
				},
			},
			{
				Query: "select message from dolt_log('--tables', 'test,test2');",
				Expected: []sql.Row{
					{"inserted 2 into test [6M]"},
					{"merged test-branch [4M]"},
					{"inserted 1 into test [3M]"},
					{"inserted 0 into test [1TB]"},
					{"created table test2 [2M]"},
					{"created table test [1M]"},
				},
			},
			{
				Query: "select message from dolt_log('test-branch', '--tables', 'test');",
				Expected: []sql.Row{
					{"inserted 0 into test [1TB]"},
					{"created table test [1M]"},
				},
			},
		},
	},
	{
		Name: "min parents, merges, show parents, decorate",
		SetUpScript: []string{
			"create table t (pk int primary key, c1 int);",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'creating table t');",

			"call dolt_checkout('-b', 'branch1')",
			"insert into t values(0,0);",
			"set @Commit2 = '';",
			"call dolt_commit_hash_out(@Commit2, '-am', 'inserting 0,0');",

			"call dolt_checkout('main')",
			"call dolt_checkout('-b', 'branch2')",
			"insert into t values(1,1);",
			"set @Commit3 = '';",
			"call dolt_commit_hash_out(@Commit3, '-am', 'inserting 1,1');",

			"call dolt_checkout('main')",
			"call dolt_merge('branch1')", // fast-forward merge
			"call dolt_merge('branch2')", // actual merge with commit
			"call dolt_tag('v1')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT committer, email, message from dolt_log('--merges');",
				Expected: []sql.Row{{"root", "root@localhost", "Merge branch 'branch2' into main"}},
			},
			{
				Query:    "SELECT committer, email, message from dolt_log('--min-parents', '2');",
				Expected: []sql.Row{{"root", "root@localhost", "Merge branch 'branch2' into main"}},
			},
			{
				Query:    "SELECT committer, email, message from dolt_log('main', '--min-parents', '2');",
				Expected: []sql.Row{{"root", "root@localhost", "Merge branch 'branch2' into main"}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('main');",
				Expected: []sql.Row{{5}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('main', '--min-parents', '1');", // Should show everything except first commit
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('main', '--min-parents', '1', '--merges');", // --merges overrides --min-parents
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "SELECT committer, email, message from dolt_log('branch1..main', '--min-parents', '2');",
				Expected: []sql.Row{{"root", "root@localhost", "Merge branch 'branch2' into main"}},
			},
			{
				Query:    "SELECT count(*) from dolt_log('--min-parents', '5');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT message, SUBSTRING_INDEX(parents, ', ', 1) = @Commit2, SUBSTRING_INDEX(parents, ', ', -1) = @Commit3 from dolt_log('main', '--parents', '--merges');",
				Expected: []sql.Row{{"Merge branch 'branch2' into main", true, true}}, // shows two parents for merge commit
			},
			{
				Query: "SELECT parents IS NULL from dolt_log('main', '--merges') LIMIT 1;",
				// Without --parents the parents column reads as NULL for every row.
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "SELECT commit_hash = @Commit3, parents = @Commit1 from dolt_log('branch2', '--parents') LIMIT 1;", // shows one parent for non-merge commit
				Expected: []sql.Row{{true, true}},
			},
			{
				Query:    "SELECT message, SUBSTRING_INDEX(parents, ', ', 1) = @Commit2, SUBSTRING_INDEX(parents, ', ', -1) = @Commit3 from dolt_log('branch1..main', '--parents', '--merges') LIMIT 1;",
				Expected: []sql.Row{{"Merge branch 'branch2' into main", true, true}},
			},
			{
				Query:    "SELECT commit_hash = @Commit2, parents = @Commit1 from dolt_log('branch2..branch1', '--parents') LIMIT 1;",
				Expected: []sql.Row{{true, true}},
			},
			{
				Query:    "SELECT refs from dolt_log('--decorate', 'short') LIMIT 1;",
				Expected: []sql.Row{{"HEAD -> main, tag: v1"}},
			},
			{
				Query:    "SELECT refs from dolt_log('--decorate', 'full') LIMIT 1;",
				Expected: []sql.Row{{"HEAD -> refs/heads/main, tag: refs/tags/v1"}},
			},
			{
				Query:    "SELECT commit_hash = @Commit2, parents = @Commit1, refs from dolt_log('branch2..branch1', '--parents', '--decorate', 'short') LIMIT 1;",
				Expected: []sql.Row{{true, true, "HEAD -> branch1"}},
			},
		},
	},
	{
		Name: "commit_order column in dolt_log system table and function",
		SetUpScript: []string{
			"create table t (pk int primary key);",
			"call dolt_add('.')",
			"set @Commit1 = '';",
			"set @FeatureCommit = '';",
			"set @MainCommit = '';",
			"call dolt_commit_hash_out(@Commit1, '-am', 'commit 1');",
			"call dolt_commit('--allow-empty', '-m', 'commit 2');",
			"call dolt_checkout('-b', 'feature');",
			"call dolt_commit_hash_out(@FeatureCommit, '--allow-empty', '-m', 'feature commit');",
			"call dolt_checkout('main');",
			"call dolt_commit_hash_out(@MainCommit, '--allow-empty', '-m', 'main commit');",
			"call dolt_merge('feature', '-m', 'merge feature');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "describe dolt_log;",
				Expected: []sql.Row{
					{"commit_hash", "text", "NO", "PRI", nil, ""},
					{"committer", "text", "NO", "", nil, ""},
					{"email", "text", "NO", "", nil, ""},
					{"date", "datetime(3)", "NO", "", nil, ""},
					{"message", "text", "NO", "", nil, ""},
					{"commit_order", "bigint unsigned", "NO", "", nil, ""},
					{"parents", "text", "YES", "", nil, ""},
					{"refs", "text", "NO", "", nil, ""},
					{"signature", "text", "YES", "", nil, ""},
					{"author", "text", "NO", "", nil, ""},
					{"author_email", "text", "NO", "", nil, ""},
					{"author_date", "datetime(3)", "NO", "", nil, ""},
				},
			},
			{
				Query: "select commit_order from dolt_log where message = 'commit 1';",
				Expected: []sql.Row{
					{uint64(2)},
				},
			},
			{
				Query: "select refs from dolt_log where message = 'commit 1';",
				// Non-head commits have no ref pointing at them, so refs reads as the empty string.
				Expected: []sql.Row{{""}},
			},
			{
				Query: "select refs from dolt_log where commit_order = (select max(commit_order) from dolt_log);",
				// The newest commit by commit_order is the HEAD of main, so refs carries its short name.
				Expected: []sql.Row{{"HEAD -> main"}},
			},
			{
				Query: "select parents = concat(@MainCommit, ', ', @FeatureCommit) from dolt_log where message = 'merge feature';",
				// The merge commit carries both parent hashes joined by ", " in commit order: main first, then feature.
				Expected: []sql.Row{{true}},
			},
			{
				Query: "select signature from dolt_log where message = 'commit 1';",
				// Unsigned commits return an empty string in the signature column when projected.
				Expected: []sql.Row{{""}},
			},
			{
				Query: "select commit_order from dolt_log() where message = 'commit 1';",
				Expected: []sql.Row{
					{uint64(2)},
				},
			},
			{
				Query: "select (select commit_order from dolt_log where message = 'commit 1') = (select commit_order from dolt_log() where message = 'commit 1') as same_order;",
				Expected: []sql.Row{
					{true},
				},
			},
			{
				Query: "select count(distinct commit_order) = 5 as has_five_orders from dolt_log;",
				Expected: []sql.Row{
					{true},
				},
			},
			// Test that commits on parallel branches can have the same commit_order (height)
			{
				Query: "select count(*) from (select commit_order, count(*) as cnt from dolt_log group by commit_order having cnt > 1) as duplicate_orders;",
				Expected: []sql.Row{
					{1}, // feature and main commits should have same order
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/9762
		Name: "dolt_log function in detached head state",
		SetUpScript: []string{
			"CREATE TABLE test_table (id INT PRIMARY KEY, name VARCHAR(50));",
			"CALL dolt_commit('-Am', 'create table');",
			"CALL dolt_tag('mytag');",
			"INSERT INTO test_table VALUES (1, 'test');",
			"CALL dolt_commit('-Am', 'add data');",
			"CALL dolt_tag('v2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "USE mydb/mytag;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_log('mytag');",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "USE mydb/v2;",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_log('v2');",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "SELECT message FROM dolt_log('mytag') ORDER BY commit_order;",
				Expected: []sql.Row{{"Initialize data repository"}, {"create table"}},
			},
		},
	},
	{
		Name: "dolt_log --all includes every ref",
		SetUpScript: []string{
			"call dolt_commit('--allow-empty', '-m', 'on main');",
			"call dolt_checkout('-b', 'feature');",
			"call dolt_commit('--allow-empty', '-m', 'on feature');",
			"call dolt_checkout('-b', 'other', 'main');",
			"call dolt_commit('--allow-empty', '-m', 'on other');",
			"call dolt_checkout('-b', 'doomed', 'main');",
			"call dolt_commit('--allow-empty', '-m', 'only tagged');",
			"call dolt_tag('tagged');",
			"call dolt_checkout('main');",
			"call dolt_branch('-D', 'doomed');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select message from dolt_log() order by message;",
				Expected: []sql.Row{{"Initialize data repository"}, {"on main"}},
			},
			{
				Query:    "select message from dolt_log('--all') order by message;",
				Expected: []sql.Row{{"Initialize data repository"}, {"on feature"}, {"on main"}, {"on other"}, {"only tagged"}},
			},
			{
				Query:    "select refs from dolt_log('--all') where message = 'on main';",
				Expected: []sql.Row{{"HEAD -> main"}},
			},
			{
				Query:    "select message from dolt_log('--all', 'feature') order by message;",
				Expected: []sql.Row{{"Initialize data repository"}, {"on feature"}, {"on main"}, {"on other"}, {"only tagged"}},
			},
			{
				Query:    "select message from dolt_log('--all', '--not', 'main') order by message;",
				Expected: []sql.Row{{"on feature"}, {"on other"}, {"only tagged"}},
			},
			{
				Query:    "select message from dolt_log('--all', '^feature') order by message;",
				Expected: []sql.Row{{"on other"}, {"only tagged"}},
			},
			{
				Query:    "select message from dolt_log('--all', 'main..feature') order by message;",
				Expected: []sql.Row{{"on feature"}, {"on other"}, {"only tagged"}},
			},
			{
				Query:    "select message from dolt_log('--all', 'feature..main') order by message;",
				Expected: []sql.Row{{"on other"}, {"only tagged"}},
			},
			{
				Query:    "select message from dolt_log('--all', 'feature...main') order by message;",
				Expected: []sql.Row{{"on feature"}, {"on other"}, {"only tagged"}},
			},
			{
				Query:    "select message from dolt_log('--all', '--tables', 'nonexistent');",
				Expected: []sql.Row{},
			},
			{
				Query:    "use `mydb/tagged`;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select message from dolt_log('--all') order by message;",
				Expected: []sql.Row{{"Initialize data repository"}, {"on feature"}, {"on main"}, {"on other"}, {"only tagged"}},
			},
		},
	},
	{
		Name: "dolt_log with non-literal arguments",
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
				Query: "SELECT dl1.message, dl2.message from dolt_log() dl1 join lateral (select message from dolt_log(dl1.commit_hash)) dl2;",
				Expected: []sql.Row{
					{"inserting into t", "inserting into t"},
					{"inserting into t", "creating table t"},
					{"inserting into t", "Initialize data repository"},
					{"creating table t", "creating table t"},
					{"creating table t", "Initialize data repository"},
					{"Initialize data repository", "Initialize data repository"},
				},
			},
			{
				Query:    "SELECT message from dolt_log() dl1 where exists (select 1 from dolt_log(dl1.commit_hash, '--not', @Commit1));",
				Expected: []sql.Row{{"inserting into t"}},
			},
		},
	},
	{
		Name: "dolt_log shows author and committer columns separately",
		SetUpScript: []string{
			"CREATE TABLE log_author_tbl (pk INT PRIMARY KEY);",
			"CALL DOLT_COMMIT('-Am', 'author commit', '--author', 'Test Author <author@example.com>');",
			// If the committer is set explicitly by the user the --author flag does not affect it.
			"SET dolt_committer_name = 'Committer';",
			"CALL DOLT_COMMIT('--allow-empty', '-m', 'committer name commit', '--author', 'Test Author <author@example.com>');",
			"SET dolt_committer_email = 'committer@example.com';",
			"CALL DOLT_COMMIT('--allow-empty', '-m', 'committer commit', '--author', 'Test Author <author@example.com>');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT committer, email, author, author_email FROM dolt_log ORDER BY date DESC LIMIT 3;",
				Expected: []sql.Row{
					{"Committer", "committer@example.com", "Test Author", "author@example.com"},
					{"Committer", "root@localhost", "Test Author", "author@example.com"},
					{"Test Author", "author@example.com", "Test Author", "author@example.com"},
				},
			},
		},
	},
}

var JsonDiffTableFunctionScriptTests = []queries.ScriptTest{
	{
		Name:        "basic functionality with JSON literals",
		SetUpScript: []string{},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `SELECT * from dolt_json_diff('{"a":1}', '{"a":2}');`,
				Expected: []sql.Row{{"modified", "$.a", types.JSONDocument{Val: 1}, types.JSONDocument{Val: 2}}},
			},
			{
				Query:    `SELECT * from dolt_json_diff('{}', '{"added_key":"added_value"}');`,
				Expected: []sql.Row{{"added", "$.added_key", nil, types.JSONDocument{Val: "added_value"}}},
			},
			{
				Query:    `SELECT * from dolt_json_diff('{"removed_key":true}', '{}');`,
				Expected: []sql.Row{{"removed", "$.removed_key", types.JSONDocument{Val: true}, nil}},
			},
			{
				Query: `SELECT * from dolt_json_diff('{"a":null}', '{"b":null}');`,
				Expected: []sql.Row{
					{"removed", "$.a", types.JSONDocument{Val: nil}, nil},
					{"added", "$.b", nil, types.JSONDocument{Val: nil}},
				},
			},
			{
				Query: `SELECT * from dolt_json_diff('{"a": [0, 1, 2]}', '{"a": [0, 1, 3]}');`,
				Expected: []sql.Row{
					{"modified", "$.a[2]", types.JSONDocument{Val: 2}, types.JSONDocument{Val: 3}},
				},
			},
			{
				Query: `SELECT * from dolt_json_diff('[0, 1, 2]', '[0, 1, 3]');`,
				Expected: []sql.Row{
					{"modified", "$[2]", types.JSONDocument{Val: 2}, types.JSONDocument{Val: 3}},
				},
			},
		},
	},
	{
		Name: "lateral join with small json objects retrieved from tables",
		SetUpScript: []string{
			"CREATE TABLE test_table(pk int primary key, from_json json, to_json json);",
			`INSERT INTO test_table VALUES (0, '{"a":1}', '{"a":2}');`,
			`INSERT INTO test_table VALUES (1, '{"b":3}', '{"c":3}');`,
			`INSERT INTO test_table VALUES (2, '[0, 1, 2]', '[0, 1, 3]');`,
			`INSERT INTO test_table VALUES (3, '{"a": [0, 1, 2]}', '{"a": [0, 1, 3]}');`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `SELECT * FROM dolt_json_diff((select from_json FROM test_table where pk = 0), (select to_json FROM test_table where pk = 0));`,
				Expected: []sql.Row{{"modified", "$.a", types.JSONDocument{Val: 1}, types.JSONDocument{Val: 2}}},
			},
			{
				Query: `SELECT from_json, to_json, diff_type, path, from_value, to_value FROM test_table JOIN LATERAL (SELECT * from dolt_json_diff(from_json, to_json)) sq;`,
				Expected: []sql.Row{
					{
						types.JSONDocument{Val: types.JsonObject{"a": 1}},
						types.JSONDocument{Val: types.JsonObject{"a": 2}},
						"modified",
						"$.a",
						types.JSONDocument{Val: 1},
						types.JSONDocument{Val: 2},
					},
					{
						types.JSONDocument{Val: types.JsonObject{"b": 3}},
						types.JSONDocument{Val: types.JsonObject{"c": 3}},
						"removed",
						"$.b",
						types.JSONDocument{Val: 3},
						nil,
					},
					{
						types.JSONDocument{Val: types.JsonObject{"b": 3}},
						types.JSONDocument{Val: types.JsonObject{"c": 3}},
						"added",
						"$.c",
						nil,
						types.JSONDocument{Val: 3},
					},
					{
						types.JSONDocument{Val: types.JsonArray{0, 1, 2}},
						types.JSONDocument{Val: types.JsonArray{0, 1, 3}},
						"modified",
						"$[2]",
						types.JSONDocument{Val: 2},
						types.JSONDocument{Val: 3},
					},
					{
						types.JSONDocument{Val: types.JsonObject{"a": types.JsonArray{0, 1, 2}}},
						types.JSONDocument{Val: types.JsonObject{"a": types.JsonArray{0, 1, 3}}},
						"modified",
						"$.a[2]",
						types.JSONDocument{Val: 2},
						types.JSONDocument{Val: 3},
					},
				},
			},
		},
	},
}

var BranchStatusTableFunctionScriptTests = []queries.ScriptTest{
	{
		// * anc
		// |\
		// | * b1
		// | |
		// | * b2
		// |
		// * main
		//  \
		//   * b3
		//   |
		//   * b4
		//    \
		//     * b5
		Name: "test dolt_branch_status(...)",
		SetUpScript: []string{
			"call dolt_branch('b1');",

			"call dolt_commit('-m', 'main', '--allow-empty');",

			"call dolt_checkout('b1');",
			"call dolt_commit('-m', 'b1', '--allow-empty');",

			"call dolt_branch('b2');",
			"call dolt_checkout('b2');",
			"call dolt_commit('-m', 'b2', '--allow-empty');",

			"call dolt_checkout('main');",
			"call dolt_branch('b3');",

			"call dolt_checkout('b3');",
			"call dolt_commit('-m', 'b3', '--allow-empty');",

			"call dolt_branch('b4');",
			"call dolt_checkout('b4');",
			"call dolt_commit('-m', 'b4', '--allow-empty');",

			"call dolt_branch('b5');",
			"call dolt_checkout('b5');",
			"call dolt_commit('-m', 'b5', '--allow-empty');",

			"call dolt_tag('t1', 'b1');",
			"call dolt_tag('t2', 'b2');",
			"call dolt_tag('t3', 'b3');",
			"call dolt_tag('t4', 'b4');",
			"call dolt_tag('t5', 'b5');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "select * from dolt_branch_status('main', '');",
				ExpectedErrStr: "string is not a valid branch or hash",
			},
			{
				Query:          "select * from dolt_branch_status('main', 'non-existent-branch');",
				ExpectedErrStr: "branch not found: non-existent-branch",
			},
			{
				Query:       "select * from dolt_branch_status();",
				ExpectedErr: sql.ErrInvalidArgumentNumber,
			},
			{
				Query:    "select * from dolt_branch_status('main');",
				Expected: []sql.Row{},
			},
			{
				Query: "select * from dolt_branch_status('main', 'main', 'b1', 'b2', 'b3', 'b4', 'b5');",
				Expected: []sql.Row{
					{"main", uint64(0), uint64(0)},
					{"b1", uint64(1), uint64(1)},
					{"b2", uint64(2), uint64(1)},
					{"b3", uint64(1), uint64(0)},
					{"b4", uint64(2), uint64(0)},
					{"b5", uint64(3), uint64(0)},
				},
			},
			{
				Query: "select * from dolt_branch_status('main', 't1', 't2', 't3', 't4', 't5');",
				Expected: []sql.Row{
					{"t1", uint64(1), uint64(1)},
					{"t2", uint64(2), uint64(1)},
					{"t3", uint64(1), uint64(0)},
					{"t4", uint64(2), uint64(0)},
					{"t5", uint64(3), uint64(0)},
				},
			},
			{
				Query: "select * from dolt_branch_status('b2', 'b5');",
				Expected: []sql.Row{
					{"b5", uint64(4), uint64(2)},
				},
			},
			{
				Query: "select * from dolt_branch_status('main', 'b5', 'HEAD', 'HEAD~1', 'HEAD~2');",
				Expected: []sql.Row{
					{"b5", uint64(3), uint64(0)},
					{"HEAD", uint64(3), uint64(0)},
					{"HEAD~1", uint64(2), uint64(0)},
					{"HEAD~2", uint64(1), uint64(0)},
				},
			},
			{
				Query: "select commits_ahead, commits_behind from dolt_branch_status('main', dolt_hashof('b5'));",
				Expected: []sql.Row{
					{uint64(3), uint64(0)},
				},
			},
		},
	},
	{
		// * -----------
		// |\            \
		// | * b1c1       * b2c1
		// | |            |
		// | * b2c2 (b1)  * b2c2
		// |              |
		// * m1           * b2c3 (b2)
		// |
		// * m2 (main)
		Name: "test dolt_branch_status with merge",
		SetUpScript: []string{
			"call dolt_branch('b1');",
			"call dolt_branch('b2');",
			"call dolt_commit('-m', 'm1', '--allow-empty');",
			"call dolt_commit('-m', 'm2', '--allow-empty');",

			"call dolt_checkout('b1');",
			"call dolt_commit('-m', 'b1c1', '--allow-empty');",
			"call dolt_commit('-m', 'b1c2', '--allow-empty');",

			"call dolt_checkout('b2');",
			"call dolt_commit('-m', 'b2c1', '--allow-empty');",
			"call dolt_commit('-m', 'b2c2', '--allow-empty');",
			"call dolt_commit('-m', 'b2c3', '--allow-empty');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_branch_status('main', 'b1', 'b2');",
				Expected: []sql.Row{
					{"b1", uint64(2), uint64(2)},
					{"b2", uint64(3), uint64(2)},
				},
			},
			{
				Query: "select * from dolt_branch_status('b1', 'b2');",
				Expected: []sql.Row{
					{"b2", uint64(3), uint64(2)},
				},
			},
			{
				SkipResultsCheck: true,
				Query:            "call dolt_merge('b1')", // merge b1 into b2
			},
			{
				// * ------------
				// |\            \
				// | \            \
				// |  * b1c1       * b2c1
				// |  |            |
				// |  * b2c2 (b1)  * b1c1
				// |               |
				// * m1            * b2c2 (b1)
				// |               |
				// |               * b1c2
				// |               |
				// |               * b2c3
				// |               |
				// |               * merge b1 (b2)
				// * m2 (main)
				Query: "select message from dolt_log;",
				Expected: []sql.Row{
					{"Merge branch 'b1' into b2"},
					{"b2c3"},
					{"b1c2"},
					{"b2c2"},
					{"b1c1"},
					{"b2c1"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "select * from dolt_branch_status('main', 'b1', 'b2');",
				Expected: []sql.Row{
					{"b1", uint64(2), uint64(2)},
					{"b2", uint64(6), uint64(2)},
				},
			},
			{
				Query: "select * from dolt_branch_status('b1', 'b2');",
				Expected: []sql.Row{
					{"b2", uint64(4), uint64(0)},
				},
			},
		},
	},
	{
		//      * anc
		//      |\
		// "C1" * \---- * "C7"
		//      |       |
		// "C2" *       |
		//      |       |
		// "C3" * t1    |
		//      |\      |
		//      | \---- * t2 "M1"
		//      |       |
		// "C4" *       * b1 "C8"
		//      |\     /
		// "C5" * \   /
		//      |   * b2 "M2"
		//      |
		// "C6" * main

		Name: "test dolt_branch_status(...)",
		SetUpScript: []string{
			"call dolt_tag('anc', 'HEAD');",
			"call dolt_branch('b1');",
			"call dolt_commit('-m', 'C1', '--allow-empty');",
			"call dolt_commit('-m', 'C2', '--allow-empty');",
			"call dolt_commit('-m', 'C3', '--allow-empty');",
			"call dolt_tag('t1', 'HEAD');",
			"call dolt_commit('-m', 'C4', '--allow-empty');",
			"call dolt_branch('b2');",
			"call dolt_commit('-m', 'C5', '--allow-empty');",
			"call dolt_commit('-m', 'C6', '--allow-empty');",

			"call dolt_checkout('b1');",
			"call dolt_commit('-m', 'C7', '--allow-empty');",
			"call dolt_merge('t1', '-m', 'M1');",
			"call dolt_tag('t2', 'HEAD');",
			"call dolt_commit('-m', 'C8', '--allow-empty');",

			"call dolt_checkout('b2');",
			"call dolt_merge('b1', '-m', 'M2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_branch_status('main', 'b2');",
				Expected: []sql.Row{
					{"b2", uint64(4), uint64(2)},
				},
			},
			{
				Query: "select * from dolt_branch_status('main', 'b1');",
				Expected: []sql.Row{
					{"b1", uint64(3), uint64(3)},
				},
			},
			{
				Query: "select * from dolt_branch_status('anc', 'b2');",
				Expected: []sql.Row{
					{"b2", uint64(8), uint64(0)},
				},
			},
			{
				Query: "select * from dolt_branch_status('b2', 'anc');",
				Expected: []sql.Row{
					{"anc", uint64(0), uint64(8)},
				},
			},
			{
				Query: "select * from dolt_branch_status('t1', 'anc', 't2','t2~1', 'main', 'b1', 'b2', 'b2^1', 'b2^2' );",
				Expected: []sql.Row{
					{"anc", uint64(0), uint64(3)},
					{"t2", uint64(2), uint64(0)},
					{"t2~1", uint64(1), uint64(3)},
					{"main", uint64(3), uint64(0)},
					{"b1", uint64(3), uint64(0)},
					{"b2", uint64(5), uint64(0)},
					{"b2^1", uint64(1), uint64(0)},
					{"b2^2", uint64(3), uint64(0)},
				},
			},
		},
	},
}

var JsonValueScriptTests = []queries.ScriptTest{
	{
		Name: "create JSON table",
		SetUpScript: []string{
			"create table js (pk int primary key, js json)",
		},
		Query:    "select * from js",
		Expected: []sql.Row{},
	},
	{
		Name: "insert into a JSON table",
		SetUpScript: []string{
			"create table js (pk int primary key, js json)",
			`insert into js values (1, '{"a":1}'), (2, '{"b":2}')`,
		},
		Query: "select * from js",
		Expected: []sql.Row{
			{1, types.MustJSON(`{"a":1}`)},
			{2, types.MustJSON(`{"b":2}`)},
		},
	},
	{
		Name: "update a JSON table",
		SetUpScript: []string{
			"create table js (pk int primary key, js json)",
			`insert into js values (1, '{"a":1}'), (2, '{"b":2}')`,
			`update js set js = '{"c":3}' where pk = 2`,
		},
		Query: "select * from js",
		Expected: []sql.Row{
			{1, types.MustJSON(`{"a":1}`)},
			{2, types.MustJSON(`{"c":3}`)},
		},
	},
	{
		Name: "delete from a JSON table",
		SetUpScript: []string{
			"create table js (pk int primary key, js json)",
			`insert into js values (1, '{"a":1}'), (2, '{"b":2}')`,
			`delete from js where pk = 2`,
		},
		Query: "select * from js",
		Expected: []sql.Row{
			{1, types.MustJSON(`{"a":1}`)},
		},
	},
	{
		Name: "merge a JSON table",
		SetUpScript: []string{
			"create table js (pk int primary key, js json)",
			`insert into js values (1, '{"a":1}'), (2, '{"b":2}')`,
			"call dolt_add('.')",
			"call dolt_commit('-m', 'added a JSON table')",
			"call dolt_checkout('-b', 'other')",
			`update js set js = '{"b":22}' where pk = 2`,
			"call dolt_commit('-am', 'update row pk = 2')",
			"call dolt_checkout('main')",
			`update js set js = '{"a":11}' where pk = 1`,
			"call dolt_commit('-am', 'update row pk = 1')",
			"call dolt_merge('other')",
		},
		Query: "select * from js",
		Expected: []sql.Row{
			{1, types.MustJSON(`{"a":11}`)},
			{2, types.MustJSON(`{"b":22}`)},
		},
	},
}

var LargeJsonObjectScriptTests = []queries.ScriptTest{
	{
		Name: "JSON under max length limit",
		SetUpScript: []string{
			"create table t (j JSON)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `insert into t set j= concat('[', repeat('"word",', 10000000), '"word"]')`,
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
		},
	},
	{
		Name: "JSON over max length limit",
		SetUpScript: []string{
			"create table t (j JSON)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       `insert into t set j= concat('[', repeat('"word",', 50000000), '"word"]')`,
				ExpectedErr: types.ErrLengthTooLarge,
			},
		},
	},
	{
		// JSON chunking can't currently break chunks in a JSON value, so large string values can
		// generate chunks that are larger than typical chunks.
		Name: "JSON with large string (> 1MB)",
		SetUpScript: []string{
			"create table t (pk int primary key, j1 JSON)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    fmt.Sprintf(`insert into t (pk, j1) VALUES (1, '{"large_value": "%s"}');`, generateStringData(1024*1024*3)),
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    `SELECT pk, length(j1->>"$.large_value") from t;`,
				Expected: []sql.Row{{1, 1024 * 1024 * 3}},
			},
		},
	},
}

func init() {
	LargeJsonObjectScriptTests = append(LargeJsonObjectScriptTests, generateLargeJsonRoundTripTests()...)
}

func generateLargeJsonRoundTripTests() []queries.ScriptTest {
	const numRows = 10
	const objSize = 100

	var insertParts []string
	for i := 0; i < numRows; i++ {
		obj := make(map[string]string, objSize)
		for j := 0; j < objSize; j++ {
			obj[fmt.Sprintf("key_%d_%d", i, j)] = fmt.Sprintf("val_%d_%d", i, j)
		}
		bs, _ := json.Marshal(obj)
		insertParts = append(insertParts, fmt.Sprintf("(%d, '%s')", i, string(bs)))
	}

	insertStmt := "insert into js values " + strings.Join(insertParts, ",")

	assertions := make([]queries.ScriptTestAssertion, 0)

	assertions = append(assertions, queries.ScriptTestAssertion{
		Query:    "select count(*) from js",
		Expected: []sql.Row{{numRows}},
	})
	assertions = append(assertions, queries.ScriptTestAssertion{
		Query:    "select pk, json_length(js) from js order by pk limit 3",
		Expected: []sql.Row{{0, objSize}, {1, objSize}, {2, objSize}},
	})

	for i := 0; i < 3; i++ {
		assertions = append(assertions, queries.ScriptTestAssertion{
			Query:    fmt.Sprintf(`select js->>"$.key_%d_0" from js where pk = %d`, i, i),
			Expected: []sql.Row{{fmt.Sprintf("val_%d_0", i)}},
		})
	}

	return []queries.ScriptTest{
		{
			Name: "round-trip large JSON objects",
			SetUpScript: []string{
				"create table js (pk int primary key, js json)",
				insertStmt,
			},
			Assertions: assertions,
		},
	}
}

// generateStringData generates random string data of length |length|. The data is generated
// using UUIDs to avoid data that could be easily compressed.
func generateStringData(length int) string {
	var b strings.Builder
	for length > 0 {
		uuid := uuid.NewString()
		uuid = strings.ReplaceAll(uuid, "-", "")
		b.WriteString(uuid)
		length -= len(uuid)
	}
	return b.String()
}

// JsonAdaptiveEncodingScriptTests exercises the JsonAdaptiveEnc storage path end-to-end.
// New JSON columns use JsonAdaptiveEnc, storing small documents inline in the tuple and
// larger documents out-of-band as raw-byte blobs.
var JsonAdaptiveEncodingScriptTests = []queries.ScriptTest{
	{
		Name: "json adaptive: small document stored inline",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			`insert into t values (1, '{"a":1}'), (2, '{"b":2}')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select pk, j from t order by pk",
				Expected: []sql.Row{{1, types.MustJSON(`{"a":1}`)}, {2, types.MustJSON(`{"b":2}`)}},
			},
		},
	},
	{
		Name: "json adaptive: json_extract on small document",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			`insert into t values (1, '{"name":"alice","age":30}')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `select json_extract(j, '$.name') from t where pk = 1`,
				Expected: []sql.Row{{types.MustJSON(`"alice"`)}},
			},
			{
				Query:    `select json_extract(j, '$.age') from t where pk = 1`,
				Expected: []sql.Row{{types.MustJSON(`30`)}},
			},
		},
	},
	{
		Name: "json adaptive: update and re-read",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			`insert into t values (1, '{"x":1}')`,
			`update t set j = json_set(j, '$.x', 99) where pk = 1`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select j from t where pk = 1",
				Expected: []sql.Row{{types.MustJSON(`{"x":99}`)}},
			},
		},
	},
	{
		Name: "json adaptive: null json values",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			"insert into t values (1, null), (2, 'null')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select pk, j from t order by pk",
				Expected: []sql.Row{{1, nil}, {2, types.MustJSON(`null`)}},
			},
		},
	},
	{
		Name: "json adaptive: large document stored out-of-band",
		SetUpScript: func() []string {
			// Build a JSON object large enough (> 2048 bytes) to be stored out-of-band.
			m := make(map[string]string)
			for i := 0; i < 50; i++ {
				m[fmt.Sprintf("key_%02d", i)] = strings.Repeat("v", 50)
			}
			bs, _ := json.Marshal(m)
			return []string{
				"create table t (pk int primary key, j json)",
				fmt.Sprintf(`insert into t values (1, '%s')`, string(bs)),
			}
		}(),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `select json_extract(j, '$.key_00') from t where pk = 1`,
				Expected: []sql.Row{{types.MustJSON(fmt.Sprintf(`"%s"`, strings.Repeat("v", 50)))}},
			},
			{
				Query:    "select json_length(j) from t where pk = 1",
				Expected: []sql.Row{{50}},
			},
		},
	},
	{
		Name: "json adaptive: delete row with json column",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			`insert into t values (1, '{"a":1}'), (2, '{"b":2}')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "delete from t where pk = 1",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select pk, j from t",
				Expected: []sql.Row{{2, types.MustJSON(`{"b":2}`)}},
			},
		},
	},
	{
		Name: "json adaptive: json array round-trip",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			`insert into t values (1, '[1,2,3]'), (2, '["a","b","c"]')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select pk, j from t order by pk",
				Expected: []sql.Row{{1, types.MustJSON(`[1, 2, 3]`)}, {2, types.MustJSON(`["a", "b", "c"]`)}},
			},
			{
				Query:    `select json_extract(j, '$[1]') from t where pk = 1`,
				Expected: []sql.Row{{types.MustJSON(`2`)}},
			},
		},
	},
	{
		Name: "json adaptive: dolt commit and read-back",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			`insert into t values (1, '{"committed":true}')`,
			"call dolt_add('.')",
			"call dolt_commit('-m', 'add json row')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select j from t where pk = 1",
				Expected: []sql.Row{{types.MustJSON(`{"committed":true}`)}},
			},
		},
	},
	{
		Name: "json adaptive: filter by json_extract",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			`insert into t values (1, '{"status":"active"}'), (2, '{"status":"inactive"}'), (3, '{"status":"active"}')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `select pk from t where json_extract(j, '$.status') = 'active' order by pk`,
				Expected: []sql.Row{{1}, {3}},
			},
		},
	},
	{
		Name: "json adaptive: json_set creates new field",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			`insert into t values (1, '{"a":1}')`,
			`update t set j = json_set(j, '$.b', 2) where pk = 1`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select j from t where pk = 1",
				Expected: []sql.Row{{types.MustJSON(`{"a":1,"b":2}`)}},
			},
		},
	},
	{
		Name: "json adaptive: nested json object",
		SetUpScript: []string{
			"create table t (pk int primary key, j json)",
			`insert into t values (1, '{"outer":{"inner":{"deep":42}}}')`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    `select json_extract(j, '$.outer.inner.deep') from t where pk = 1`,
				Expected: []sql.Row{{types.MustJSON(`42`)}},
			},
		},
	},
	{
		// See https://github.com/tianhuil/dolt-json-bug
		Name:    "json adaptive: large value with control characters round-trips",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table t (id int primary key, j json, txt longtext)",
			"insert into t values (665, json_object('d', repeat(char(11), 665)), repeat(char(11), 665))",
			"insert into t values (666, json_object('d', repeat(char(11), 666)), repeat(char(11), 666))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from t where txt is null",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select char_length(txt) from t where id = 666",
				Expected: []sql.Row{{666}},
			},
			{
				Query:    "select char_length(json_unquote(json_extract(j, '$.d'))) from t where id = 665",
				Expected: []sql.Row{{665}},
			},
			{
				Query:    "select char_length(json_unquote(json_extract(j, '$.d'))) from t where id = 666",
				Expected: []sql.Row{{666}},
			},
		},
	},
	{
		// See https://github.com/tianhuil/dolt-json-bug
		Name:    "json adaptive: json_valid on large longtext without a primary key",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table nopk (txt longtext)",
			"create table withpk (id int auto_increment primary key, txt longtext)",
			"insert into nopk values (json_object('d', repeat('x', 2032)))",
			"insert into nopk values (json_object('d', repeat('x', 2030)))",
			"insert into withpk (txt) values (json_object('d', repeat('x', 2032)))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select json_valid(json_object('d', repeat('x', 2032)))",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select json_valid(txt) from withpk",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select json_valid(txt) from nopk where length(txt) < 2040",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "select json_valid(txt) from nopk where length(txt) >= 2040",
				Expected: []sql.Row{{true}},
			},
		},
	},
	{
		// See https://github.com/tianhuil/dolt-json-bug
		Name:    "json adaptive: html and multibyte characters round-trip out-of-band",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table h (id int primary key, j json)",
			"insert into h values (1, json_object('d', repeat('<>&', 2000)))",
			"insert into h values (2, json_object('d', repeat(convert('😀' using utf8mb4), 2000)))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select char_length(cast(j as char)) from h where id = 1",
				Expected: []sql.Row{{6009}},
			},
			{
				Query:    "select char_length(json_unquote(json_extract(j, '$.d'))) from h where id = 1",
				Expected: []sql.Row{{6000}},
			},
			{
				Query:    "select char_length(cast(j as char)) from h where id = 2",
				Expected: []sql.Row{{2009}},
			},
			{
				Query:    "select char_length(json_unquote(json_extract(j, '$.d'))) from h where id = 2",
				Expected: []sql.Row{{2000}},
			},
		},
	},
	{
		// See https://github.com/tianhuil/dolt-json-bug
		Name:    "json adaptive: json functions read large keyless longtext",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table kt (txt longtext)",
			"insert into kt values (json_object('a', repeat('x', 3000), 'b', 2))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select json_length(txt) from kt",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select json_type(txt) from kt",
				Expected: []sql.Row{{"OBJECT"}},
			},
			{
				Query:    "select json_length(json_keys(txt)) from kt",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select char_length(json_unquote(json_extract(txt, '$.a'))) from kt",
				Expected: []sql.Row{{3000}},
			},
		},
	},
	{
		// See https://github.com/tianhuil/dolt-json-bug
		Name:    "json adaptive: large value with ansi escape sequences round-trips",
		Dialect: "mysql",
		SetUpScript: []string{
			"create table p (id varchar(64) primary key, data json)",
			`insert into p (id, data) select 'big', convert(concat('{"d":"', repeat(concat('Line ', char(92), 'u001b[36;1mcolored', char(92), 'u000b', char(92), 'n'), 200), '"}') using utf8mb4)`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select json_type(data) from p",
				Expected: []sql.Row{{"OBJECT"}},
			},
			{
				Query:    "select length(cast(data as char)) from p",
				Expected: []sql.Row{{6409}},
			},
			{
				Query:    "select char_length(json_unquote(json_extract(data, '$.d'))) from p",
				Expected: []sql.Row{{4200}},
			},
		},
	},
}

var DoltTagTestScripts = []queries.ScriptTest{
	{
		Name: "dolt-tag: refuses names longer than the ref name limit",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL DOLT_TAG(repeat('a', 1024), 'HEAD')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "CALL DOLT_TAG(repeat('b', 1025), 'HEAD')",
				ExpectedErrStr: doltdb.ErrInvTagName.Error(),
			},
			{
				Query:          "CALL DOLT_TAG(repeat('c', 65536), 'HEAD')",
				ExpectedErrStr: doltdb.ErrInvTagName.Error(),
			},
			{
				Query:          "CALL DOLT_TAG(repeat('d', 65537), 'HEAD')",
				ExpectedErrStr: doltdb.ErrInvTagName.Error(),
			},
			{
				Query:    "SELECT length(tag_name) FROM dolt_tags",
				Expected: []sql.Row{{1024}},
			},
		},
	},
	{
		Name: "dolt-tag: SQL create tags",
		SetUpScript: []string{
			"CREATE TABLE test(pk int primary key);",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0),(1),(2);",
			"CALL DOLT_COMMIT('-am','created table test')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL DOLT_TAG('v1', 'HEAD')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:       "CALL DOLT_TAG('v1', 'HEAD')",
				ExpectedErr: actions.ErrTagExists,
			},
			{
				Query:          "CALL DOLT_TAG('v1')",
				ExpectedErrStr: "fatal: A tag named 'v1' already exists.",
			},
			{
				Query:    "SELECT tag_name, IF(CHAR_LENGTH(tag_hash) < 0, NULL, 'not null'), tagger, email, IF(date IS NULL, NULL, 'not null'), message from dolt_tags",
				Expected: []sql.Row{{"v1", "not null", "root", "root@localhost", "not null", ""}},
			},
			{
				Query:    "CALL DOLT_TAG('v2', '-m', 'create tag v2')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "CALL DOLT_TAG('v2', '-m', 'replace tag v2')",
				ExpectedErrStr: "fatal: A tag named 'v2' already exists.",
			},
			{
				Query:    "SELECT tag_name, message from dolt_tags",
				Expected: []sql.Row{{"v1", ""}, {"v2", "create tag v2"}},
			},
		},
	},
	{
		Name: "dolt-tag: SQL delete tags",
		SetUpScript: []string{
			"CREATE TABLE test(pk int primary key);",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0),(1),(2);",
			"CALL DOLT_COMMIT('-am','created table test')",
			"CALL DOLT_TAG('v1', '-m', 'create tag v1')",
			"CALL DOLT_TAG('v2', '-m', 'create tag v2')",
			"CALL DOLT_TAG('v3', '-m', 'create tag v3')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT tag_name, message from dolt_tags",
				Expected: []sql.Row{{"v1", "create tag v1"}, {"v2", "create tag v2"}, {"v3", "create tag v3"}},
			},
			{
				Query:    "CALL DOLT_TAG('-d','v1')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT tag_name, message from dolt_tags",
				Expected: []sql.Row{{"v2", "create tag v2"}, {"v3", "create tag v3"}},
			},
			{
				Query:    "CALL DOLT_TAG('-d','v2','v3')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT tag_name, message from dolt_tags",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "dolt-tag: SQL use a tag as a ref for merge",
		SetUpScript: []string{
			"CREATE TABLE test(pk int primary key);",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0),(1),(2);",
			"CALL DOLT_COMMIT('-am','created table test')",
			"DELETE FROM test WHERE pk = 0",
			"INSERT INTO test VALUES (3)",
			"CALL DOLT_COMMIT('-am','made changes')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL DOLT_TAG('v1','HEAD')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_CHECKOUT('-b','other','HEAD^')",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{
				Query:    "INSERT INTO test VALUES (8), (9)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2}}},
			},
			{
				Query:    "CALL DOLT_COMMIT('-am','made changes in other')",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "CALL DOLT_MERGE('v1')",
				Expected: []sql.Row{{doltCommit, 0, 0, "merge successful"}},
			},
			{
				Query:    "SELECT * FROM test",
				Expected: []sql.Row{{1}, {2}, {3}, {8}, {9}},
			},
		},
	},
	{
		Name: "dolt-tag: case insensitive",
		SetUpScript: []string{
			"CREATE TABLE test(pk int primary key);",
			"CALL DOLT_COMMIT('-Am','created table test');",
			"CALL DOLT_TAG('ABC');",
			"INSERT INTO test VALUES (0),(1),(2);",
			"CALL DOLT_COMMIT('-am','inserted rows into test');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT tag_name FROM dolt_tags",
				Expected: []sql.Row{
					{"ABC"},
				},
			},
			{
				Query: "select * from test;",
				Expected: []sql.Row{
					{0},
					{1},
					{2},
				},
			},
			{
				Query:    "use mydb/abc;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from test;",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "dolt-tag: checkout errors",
		SetUpScript: []string{
			"CREATE TABLE test(pk int primary key);",
			"CALL DOLT_COMMIT('-Am','created table test');",
			"CALL DOLT_TAG('v1');",
			"INSERT INTO test VALUES (0),(1),(2);",
			"CALL DOLT_COMMIT('-am','inserted rows into test');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT tag_name FROM dolt_tags",
				Expected: []sql.Row{
					{"v1"},
				},
			},
			{
				Query: "select * from test;",
				Expected: []sql.Row{
					{0},
					{1},
					{2},
				},
			},
			{
				Query:          "call dolt_checkout('v1');",
				ExpectedErrStr: "dolt does not support a detached head state. To create a branch at this tag, run: \n\tCALL DOLT_CHECKOUT('v1', '-b', <new_branch_name>)",
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11270
		Name: "dolt-tag: a branch and a tag may share a name",
		SetUpScript: []string{
			"CALL DOLT_BRANCH('frombr')",
			"CALL DOLT_TAG('fromtag')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL DOLT_TAG('frombr')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_BRANCH('fromtag')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT (SELECT count(*) FROM dolt_branches WHERE name IN ('frombr', 'fromtag')), (SELECT count(*) FROM dolt_tags WHERE tag_name IN ('frombr', 'fromtag'))",
				Expected: []sql.Row{{2, 2}},
			},
		},
	},
}

var DoltRemoteTestScripts = []queries.ScriptTest{
	{
		Name: "dolt-remote: SQL add remotes",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL DOLT_REMOTE('add','origin','file://../test')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT name, IF(CHAR_LENGTH(url) < 0, NULL, 'not null'), fetch_specs, params FROM DOLT_REMOTES",
				Expected: []sql.Row{{"origin", "not null", types.MustJSON(`["refs/heads/*:refs/remotes/origin/*"]`), types.MustJSON(`{}`)}},
			},
			{
				Query:          "CALL DOLT_REMOTE()",
				ExpectedErrStr: "error: invalid argument, use 'dolt_remotes' system table to list remotes",
			},
			{
				Query:          "CALL DOLT_REMOTE('origin')",
				ExpectedErrStr: "error: invalid argument",
			},
			{
				Query:          "INSERT INTO dolt_remotes (name, url) VALUES ('origin', 'file://../test')",
				ExpectedErrStr: "the dolt_remotes table is read-only; use the dolt_remote stored procedure to edit remotes",
			},
		},
	},
	{
		Name: "dolt-remote: SQL remove remotes",
		SetUpScript: []string{
			"CALL DOLT_REMOTE('add','origin1','file://.')",
			"CALL DOLT_REMOTE('add','origin2','aws://[dynamo_db_table:s3_bucket]/repo_name')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT name, IF(CHAR_LENGTH(url) < 0, NULL, 'not null'), fetch_specs, params FROM DOLT_REMOTES",
				Expected: []sql.Row{
					{"origin1", "not null", types.MustJSON(`["refs/heads/*:refs/remotes/origin1/*"]`), types.MustJSON(`{}`)},
					{"origin2", "not null", types.MustJSON(`["refs/heads/*:refs/remotes/origin2/*"]`), types.MustJSON(`{}`)}},
			},
			{
				Query:    "CALL DOLT_REMOTE('remove','origin2')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT name, IF(CHAR_LENGTH(url) < 0, NULL, 'not null'), fetch_specs, params FROM DOLT_REMOTES",
				Expected: []sql.Row{{"origin1", "not null", types.MustJSON(`["refs/heads/*:refs/remotes/origin1/*"]`), types.MustJSON(`{}`)}},
			},
			// 'origin1' remote must exist in order this error to be returned; otherwise, no error from EOF
			{
				Query:          "DELETE FROM dolt_remotes WHERE name = 'origin1'",
				ExpectedErrStr: "the dolt_remotes table is read-only; use the dolt_remote stored procedure to edit remotes",
			},
		},
	},
	{
		Name: "dolt-remote: multi-repo test",
		SetUpScript: []string{
			"create database one",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "use one;",
				Expected: []sql.Row{},
			},
			{
				Query:    "CALL DOLT_REMOTE('add','test01','file:///foo');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select count(*) from dolt_remotes where name='test01';",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "use mydb;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select count(*) from dolt_remotes where name='test01';",
				Expected: []sql.Row{{0}},
			},
		},
	},
}

var DoltUndropTestScripts = []queries.ScriptTest{
	{
		Name: "dolt-undrop",
		SetUpScript: []string{
			"create database one;",
			"create database two;",
			"use one;",
			"create table t1(pk int primary key);",
			"insert into t1 values(1);",
			"call dolt_commit('-Am', 'creating table t1');",
			"use two;",
			"create table t2(pk int primary key);",
			"insert into t2 values(2);",
			"call dolt_commit('-Am', 'creating table t2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "show databases;",
				Expected: []sql.Row{{"information_schema"}, {"mydb"}, {"mysql"}, {"one"}, {"two"}},
			},
			{
				Query:    "drop database one;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "show databases;",
				Expected: []sql.Row{{"information_schema"}, {"mydb"}, {"mysql"}, {"two"}},
			},
			{
				Query:    "call dolt_undrop('one');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "show databases;",
				Expected: []sql.Row{{"information_schema"}, {"mydb"}, {"mysql"}, {"one"}, {"two"}},
			},
			{
				Query:    "use one;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from one.t1;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select * from two.t2;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "drop database one;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:          "call dolt_undrop;",
				ExpectedErrStr: "no database name specified. available databases that can be undropped: one",
			},
			{
				Query:    "call dolt_purge_dropped_databases;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "show databases;",
				Expected: []sql.Row{{"information_schema"}, {"mydb"}, {"mysql"}, {"two"}},
			},
			{
				Query:          "call dolt_undrop;",
				ExpectedErrStr: "no database name specified. there are no databases currently available to be undropped",
			},
		},
	},
}

var DoltReflogTestScripts = []queries.ScriptTest{
	{
		Name: "dolt_reflog: error cases",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "select * from dolt_reflog('foo', 'bar');",
				ExpectedErrStr: "error: dolt_reflog has too many positional arguments. Expected at most 1, found 2: ['foo' 'bar']",
			},
			{
				Query:          "select * from dolt_reflog(NULL);",
				ExpectedErrStr: "argument (<nil>) is not a string value, but a <nil>",
			},
			{
				Query:          "select * from dolt_reflog(-100);",
				ExpectedErrStr: "argument (-100) is not a string value, but a int8",
			},
		},
	},
	{
		Name: "dolt_reflog: basic cases with no arguments",
		SetUpScript: []string{
			"create table t1(pk int primary key);",
			"call dolt_commit('-Am', 'creating table t1');",

			"insert into t1 values(1);",
			"call dolt_commit('-Am', 'inserting row 1');",
			"call dolt_tag('tag1');",

			"call dolt_checkout('-b', 'branch1');",
			"insert into t1 values(2);",
			"call dolt_commit('-Am', 'inserting row 2');",

			"insert into t1 values(3);",
			"call dolt_commit('-Am', 'inserting row 3');",
			"call dolt_tag('-d', 'tag1');",
			"call dolt_tag('tag1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select ref, commit_hash, commit_message from dolt_reflog();",
				Expected: []sql.Row{
					{"refs/tags/tag1", doltCommit, "inserting row 3"},
					{"refs/heads/branch1", doltCommit, "inserting row 3"},
					{"refs/heads/branch1", doltCommit, "inserting row 2"},
					{"refs/heads/branch1", doltCommit, "inserting row 1"},
					{"refs/tags/tag1", doltCommit, "inserting row 1"},
					{"refs/heads/main", doltCommit, "inserting row 1"},
					{"refs/heads/main", doltCommit, "creating table t1"},
					{"refs/heads/main", doltCommit, "Initialize data repository"},
				},
			},
		},
	},
	{
		Name: "dolt_reflog: basic cases with a ref argument",
		SetUpScript: []string{
			"create table t1(pk int primary key);",
			"call dolt_commit('-Am', 'creating table t1');",

			"insert into t1 values(1);",
			"call dolt_commit('-Am', 'inserting row 1');",
			"call dolt_tag('tag1');",

			"call dolt_checkout('-b', 'branch1');",
			"insert into t1 values(2);",
			"call dolt_commit('-Am', 'inserting row 2');",

			"insert into t1 values(3);",
			"call dolt_commit('-Am', 'inserting row 3');",
			"call dolt_tag('-d', 'tag1');",
			"call dolt_tag('tag1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_reflog('doesNotExist');",
				Expected: []sql.Row{},
			},
			{
				Query: "select ref, commit_hash, commit_message from dolt_reflog('refs/heads/main')",
				Expected: []sql.Row{
					{"refs/heads/main", doltCommit, "inserting row 1"},
					{"refs/heads/main", doltCommit, "creating table t1"},
					{"refs/heads/main", doltCommit, "Initialize data repository"},
				},
			}, {
				// ref is case-insensitive
				Query: "select ref, commit_hash, commit_message from dolt_reflog('reFS/Heads/MaIn')",
				Expected: []sql.Row{
					{"refs/heads/main", doltCommit, "inserting row 1"},
					{"refs/heads/main", doltCommit, "creating table t1"},
					{"refs/heads/main", doltCommit, "Initialize data repository"},
				},
			}, {
				Query: "select ref, commit_hash, commit_message from dolt_reflog('main')",
				Expected: []sql.Row{
					{"refs/heads/main", doltCommit, "inserting row 1"},
					{"refs/heads/main", doltCommit, "creating table t1"},
					{"refs/heads/main", doltCommit, "Initialize data repository"},
				},
			}, {
				// ref is case-insensitive
				Query: "select ref, commit_hash, commit_message from dolt_reflog('MaIN')",
				Expected: []sql.Row{
					{"refs/heads/main", doltCommit, "inserting row 1"},
					{"refs/heads/main", doltCommit, "creating table t1"},
					{"refs/heads/main", doltCommit, "Initialize data repository"},
				},
			}, {
				Query: "select ref, commit_hash, commit_message from dolt_reflog('refs/heads/branch1')",
				Expected: []sql.Row{
					{"refs/heads/branch1", doltCommit, "inserting row 3"},
					{"refs/heads/branch1", doltCommit, "inserting row 2"},
					{"refs/heads/branch1", doltCommit, "inserting row 1"},
				},
			}, {
				Query: "select ref, commit_hash, commit_message from dolt_reflog('branch1')",
				Expected: []sql.Row{
					{"refs/heads/branch1", doltCommit, "inserting row 3"},
					{"refs/heads/branch1", doltCommit, "inserting row 2"},
					{"refs/heads/branch1", doltCommit, "inserting row 1"},
				},
			}, {
				Query: "select ref, commit_hash, commit_message from dolt_reflog('refs/tags/tag1')",
				Expected: []sql.Row{
					{"refs/tags/tag1", doltCommit, "inserting row 3"},
					{"refs/tags/tag1", doltCommit, "inserting row 1"},
				},
			}, {
				// ref is case-insensitive
				Query: "select ref, commit_hash, commit_message from dolt_reflog('Refs/TAGs/taG1')",
				Expected: []sql.Row{
					{"refs/tags/tag1", doltCommit, "inserting row 3"},
					{"refs/tags/tag1", doltCommit, "inserting row 1"},
				},
			}, {
				Query: "select ref, commit_hash, commit_message from dolt_reflog('tag1')",
				Expected: []sql.Row{
					{"refs/tags/tag1", doltCommit, "inserting row 3"},
					{"refs/tags/tag1", doltCommit, "inserting row 1"},
				},
			}, {
				// ref is case-insensitive
				Query: "select ref, commit_hash, commit_message from dolt_reflog('tAG1')",
				Expected: []sql.Row{
					{"refs/tags/tag1", doltCommit, "inserting row 3"},
					{"refs/tags/tag1", doltCommit, "inserting row 1"},
				},
			}, {
				// checkout main, so we can delete branch1
				Query:    "call dolt_checkout('main');",
				Expected: []sql.Row{{0, "Switched to branch 'main'"}},
			}, {
				// delete branch branch1 and make sure we can still query it in reflog
				Query:    "call dolt_branch('-D', 'branch1')",
				Expected: []sql.Row{{0}},
			}, {
				Query: "select ref, commit_hash, commit_message from dolt_reflog('branch1')",
				Expected: []sql.Row{
					{"refs/heads/branch1", doltCommit, "inserting row 3"},
					{"refs/heads/branch1", doltCommit, "inserting row 2"},
					{"refs/heads/branch1", doltCommit, "inserting row 1"},
				},
			}, {
				// delete tag tag1 and make sure we can still query it in reflog
				Query:    "call dolt_tag('-d', 'tag1')",
				Expected: []sql.Row{{0}},
			}, {
				Query: "select ref, commit_hash, commit_message from dolt_reflog('tag1')",
				Expected: []sql.Row{
					{"refs/tags/tag1", doltCommit, "inserting row 3"},
					{"refs/tags/tag1", doltCommit, "inserting row 1"},
				},
			},
		},
	},
	{
		Name: "dolt_reflog: garbage collection with no newgen data",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select ref, commit_hash, commit_message from dolt_reflog('main')",
				Expected: []sql.Row{
					{"refs/heads/main", doltCommit, "Initialize data repository"},
				},
			},
			{
				Query:    "call dolt_gc();",
				Expected: []sql.Row{{0}},
			},
			{
				// Calling dolt_gc() invalidates the session, so we have to ask this assertion to create a new session
				NewSession: true,
				Query:      "select ref, commit_hash, commit_message from dolt_reflog('main')",
				Expected:   []sql.Row{},
			},
		},
	},
	{
		Name: "dolt_reflog: garbage collection with newgen data",
		SetUpScript: []string{
			"create table t1(pk int primary key);",
			"call dolt_commit('-Am', 'creating table t1');",
			"insert into t1 values(1);",
			"call dolt_commit('-Am', 'inserting row 1');",
			"call dolt_tag('tag1');",
			"insert into t1 values(2);",
			"call dolt_commit('-Am', 'inserting row 2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select ref, commit_hash, commit_message from dolt_reflog('main')",
				Expected: []sql.Row{
					{"refs/heads/main", doltCommit, "inserting row 2"},
					{"refs/heads/main", doltCommit, "inserting row 1"},
					{"refs/heads/main", doltCommit, "creating table t1"},
					{"refs/heads/main", doltCommit, "Initialize data repository"},
				},
			},
			{
				Query:    "call dolt_gc();",
				Expected: []sql.Row{{0}},
			},
			{
				// Calling dolt_gc() invalidates the session, so we have to force this test to create a new session
				NewSession: true,
				Query:      "select ref, commit_hash, commit_message from dolt_reflog('main')",
				Expected:   []sql.Row{},
			},
		},
	},
}

// DoltAutoIncrementTests is tests of dolt's global auto increment logic
var DoltAutoIncrementTests = []queries.ScriptTest{
	{
		Name: "insert on different branches",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'empty table')",
			"call dolt_branch('branch1')",
			"call dolt_branch('branch2')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into t (b) values (1), (2)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 1}}},
			},
			{
				Query:    "call dolt_commit('-am', 'two values on main')",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:            "call dolt_checkout('branch1')",
				SkipResultsCheck: true,
			},
			{
				Query:    "insert into t (b) values (3), (4)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 3}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{3, 3},
					{4, 4},
				},
			},
			{
				Query:    "call dolt_commit('-am', 'two values on branch1')",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:            "call dolt_checkout('branch2')",
				SkipResultsCheck: true,
			},
			{
				Query:    "insert into t (b) values (5), (6)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 5}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{5, 5},
					{6, 6},
				},
			},
		},
	},
	{
		Name: "a new auto-increment column starts fresh after removing auto-increment from another column",
		SetUpScript: []string{
			"create table t (id int primary key auto_increment)",
			"insert into t values (10)",
			"alter table t auto_increment = 500",
			"alter table t modify id int not null",
			"alter table t add column seq tinyint unsigned not null auto_increment unique",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into t (id) values (20)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 2}}},
			},
			{
				Query:    "select id, seq from t order by id",
				Expected: []sql.Row{{10, uint64(1)}, {20, uint64(2)}},
			},
		},
	},
	{
		Name: "add an auto-increment column on a branch-qualified table",
		SetUpScript: []string{
			"call dolt_branch('side')",
			"create table `mydb/side`.t (id varchar(8) primary key)",
			"insert into `mydb/side`.t values ('a'), ('b')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "alter table `mydb/side`.t add column row_index int not null auto_increment unique",
				SkipResultsCheck: true,
			},
			{
				Query:    "insert into `mydb/side`.t (id) values ('c')",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 3}}},
			},
			{
				Query:    "select id, row_index from `mydb/side`.t order by id",
				Expected: []sql.Row{{"a", 1}, {"b", 2}, {"c", 3}},
			},
		},
	},
	{
		Name: "drop table",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'empty table')",
			"call dolt_branch('branch1')",
			"call dolt_branch('branch2')",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-am', 'two values on main')",
			"call dolt_checkout('branch1')",
			"insert into t (b) values (3), (4)",
			"call dolt_commit('-am', 'two values on branch1')",
			"call dolt_checkout('branch2')",
			"insert into t (b) values (5), (6)",
			"call dolt_checkout('branch1')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "drop table t",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:            "call dolt_checkout('main')",
				SkipResultsCheck: true,
			},
			{
				// highest value in any branch is 6
				Query:    "insert into t (b) values (7), (8)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 7}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
					{7, 7},
					{8, 8},
				},
			},
			{
				Query:    "drop table t",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:            "call dolt_checkout('branch2')",
				SkipResultsCheck: true,
			},
			{
				// highest value in any branch is still 6 (dropped table above)
				Query:    "insert into t (b) values (7), (8)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 7}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{5, 5},
					{6, 6},
					{7, 7},
					{8, 8},
				},
			},
			{
				Query:    "drop table t",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:            "create table t (a int primary key auto_increment, b int)",
				SkipResultsCheck: true,
			},
			{
				// no value on any branch
				Query:    "insert into t (b) values (1), (2)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 1}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
				},
			},
		},
	},
	{
		Name: "delete all rows in table",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'empty table')",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-am', 'two values on main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "delete from t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:            "alter table t auto_increment = 1",
				SkipResultsCheck: true,
			},
			{
				// empty tables, start at 1
				Query:    "insert into t (b) values (7), (8)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 1}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 7},
					{2, 8},
				},
			},
		},
	},
	{
		Name: "set auto-increment below current max value",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'empty table')",
			"insert into t (b) values (1), (2), (3), (4)",
			"call dolt_commit('-am', 'two values on main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "alter table t auto_increment = 2",
				SkipResultsCheck: true,
			},
			{
				// previous update was ignored
				Query:    "insert into t (b) values (5), (6)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 5}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
					{3, 3},
					{4, 4},
					{5, 5},
					{6, 6},
				},
			},
			{
				Query:    "insert into t (a, b) values (100, 100)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 100}}},
			},
			{
				Query:            "alter table t auto_increment = 50",
				SkipResultsCheck: true,
			},
			{
				// previous update was ignored, value still below max on that table
				Query:    "insert into t (b) values (101)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 101}}},
			},
			{
				Query:    "select * from t where a >= 100 order by a",
				Expected: []sql.Row{{100, 100}, {101, 101}},
			},
		},
	},
	{
		Name: "set auto-increment above current max value",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'empty table')",
			"insert into t (b) values (1), (2), (3), (4)",
			"call dolt_commit('-am', 'two values on main')",
			"call dolt_branch('branch1')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "alter table t auto_increment = 20",
				SkipResultsCheck: true,
			},
			{
				Query:    "insert into `mydb/branch1`.t (b) values (5), (6)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 20}}},
			},
			{
				Query:    "insert into t (b) values (5), (6)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 22}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
					{3, 3},
					{4, 4},
					{22, 5},
					{23, 6},
				},
			},
		},
	},
	{
		Name: "preserve auto-increment when rewriting an empty table",
		SetUpScript: []string{
			"create table t (id int primary key auto_increment, n int)",
			"alter table t auto_increment = 500",
			"alter table t drop column n",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select auto_increment from information_schema.tables where table_schema = database() and table_name = 't'",
				Expected: []sql.Row{{uint64(500)}},
			},
		},
	},
	{
		Name: "preserve auto-increment when rewriting a table with a full-text index",
		SetUpScript: []string{
			"create table t (id int auto_increment primary key, txt text, n int, fulltext index (txt))",
			"insert into t (txt) values ('before')",
			"alter table t auto_increment = 500",
			"alter table t drop column n",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into t (txt) values ('after')",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 500}}},
			},
			{
				Query:    "select id, txt from t order by id",
				Expected: []sql.Row{{1, "before"}, {500, "after"}},
			},
		},
	},
	{
		Name: "delete all rows in table in all branches",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'empty table')",
			"call dolt_branch('branch1')",
			"call dolt_branch('branch2')",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-am', 'two values on main')",
			"call dolt_checkout('branch1')",
			"insert into t (b) values (3), (4)",
			"call dolt_commit('-am', 'two values on branch1')",
			"call dolt_checkout('branch2')",
			"insert into t (b) values (5), (6)",
			"call dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "delete from t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "delete from `mydb/branch1`.t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "delete from `mydb/branch2`.t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:            "alter table `mydb/branch1`.t auto_increment = 1",
				SkipResultsCheck: true,
			},
			{
				Query:            "alter table `mydb/branch2`.t auto_increment = 1",
				SkipResultsCheck: true,
			},
			{
				Query:            "alter table t auto_increment = 1",
				SkipResultsCheck: true,
			},
			{
				// empty tables, start at 1
				Query:    "insert into t (b) values (7), (8)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 1}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 7},
					{2, 8},
				},
			},
		},
	},
	{
		Name: "delete all rows in table in all but one branch",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'empty table')",
			"call dolt_branch('branch1')",
			"call dolt_branch('branch2')",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-am', 'two values on main')",
			"call dolt_checkout('branch1')",
			"insert into t (b) values (3), (4)",
			"call dolt_commit('-am', 'two values on branch1')",
			"call dolt_checkout('branch2')",
			"insert into t (b) values (5), (6)",
			"call dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "delete from t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "delete from `mydb/branch1`.t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "delete from `mydb/branch2`.t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:            "alter table t auto_increment = 1",
				SkipResultsCheck: true,
			},
			{
				Query:            "alter table `mydb/branch2`.t auto_increment = 1",
				SkipResultsCheck: true,
			},
			{
				// empty tables, start at 5 (highest remaining value, update above ignored)
				Query:    "insert into t (b) values (5), (6)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 5}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{5, 5},
					{6, 6},
				},
			},
		},
	},
	{
		Name: "truncate table in all branches",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'empty table')",
			"call dolt_branch('branch1')",
			"call dolt_branch('branch2')",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-am', 'two values on main')",
			"call dolt_checkout('branch1')",
			"insert into t (b) values (3), (4)",
			"call dolt_commit('-am', 'two values on branch1')",
			"call dolt_checkout('branch2')",
			"insert into t (b) values (5), (6)",
			"call dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "truncate t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "truncate `mydb/branch1`.t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "truncate `mydb/branch2`.t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:            "alter table t auto_increment = 1",
				SkipResultsCheck: true,
			},
			{
				// empty tables, start at 1
				Query:    "insert into t (b) values (7), (8)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 1}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 7},
					{2, 8},
				},
			},
		},
	},
	{
		Name: "truncate table",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'empty table')",
			"call dolt_branch('branch1')",
			"call dolt_branch('branch2')",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-am', 'two values on main')",
			"call dolt_checkout('branch1')",
			"insert into t (b) values (3), (4)",
			"call dolt_commit('-am', 'two values on branch1')",
			"call dolt_checkout('branch2')",
			"insert into t (b) values (5), (6)",
			"call dolt_checkout('branch1')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "truncate table t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:            "call dolt_checkout('main')",
				SkipResultsCheck: true,
			},
			{
				// highest value in any branch is 6
				Query:    "insert into t (b) values (7), (8)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 7}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
					{7, 7},
					{8, 8},
				},
			},
			{
				Query:    "truncate table t",
				Expected: []sql.Row{{types.NewOkResult(4)}},
			},
			{
				Query:            "call dolt_checkout('branch2')",
				SkipResultsCheck: true,
			},
			{
				// highest value in any branch is still 6 (truncated table above)
				Query:    "insert into t (b) values (7), (8)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 7}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{5, 5},
					{6, 6},
					{7, 7},
					{8, 8},
				},
			},
			{
				Query:    "truncate table t",
				Expected: []sql.Row{{types.NewOkResult(4)}},
			},
			{
				// no value on any branch
				Query:    "insert into t (b) values (1), (2)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 1}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
				},
			},
		},
	},
	{
		// Dropping the primary key constraint from a table implicitly truncates the table, which resets the
		// auto_increment value for the table to 0. These tests assert that the correct auto_increment value is
		// restored after the drop pk operation.
		Name: "drop auto_increment primary key",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int, key (a))",
			"call dolt_commit('-Am', 'empty table')",
			"call dolt_branch('branch1')",
			"call dolt_branch('branch2')",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-am', 'two values on main')",
			"call dolt_checkout('branch1')",
			"insert into t (b) values (3), (4)",
			"call dolt_commit('-am', 'two values on branch1')",
			"call dolt_checkout('branch2')",
			"insert into t (b) values (5), (6)",
			"call dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "alter table t drop primary key",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// highest value in any branch is 6
				Query:    "insert into t (b) values (7), (8)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 7}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
					{7, 7},
					{8, 8},
				},
			},
			{
				Query:            "call dolt_checkout('branch2')",
				SkipResultsCheck: true,
			},
			{
				Query:    "insert into t (b) values (9), (10)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 9}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{5, 5},
					{6, 6},
					{9, 9},
					{10, 10},
				},
			},
			{
				Query:    "alter table t drop primary key",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "insert into t (b) values (11), (12)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 11}}},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{5, 5},
					{6, 6},
					{9, 9},
					{10, 10},
					{11, 11},
					{12, 12},
				},
			},
		},
	},
	{
		Name: "hard reset dropped table restores auto increment",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-Am', 'initialize table')",
			"drop table t",
			"call dolt_reset('--hard')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into t(b) values (3)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, InsertID: 3}},
				},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
					{3, 3},
				},
			},
		},
	},
	{
		// this behavior aligns with how we treat branches
		Name: "hard reset inserted rows continues auto increment",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-Am', 'initialize table')",
			"insert into t (b) values (3), (4)",
			"call dolt_reset('--hard')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into t(b) values (5)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, InsertID: 5}},
				},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
					{5, 5},
				},
			},
		},
	},
	{
		Name: "hard reset dropped table with branch restores auto increment",
		SetUpScript: []string{
			"create table t (a int primary key auto_increment, b int)",
			"insert into t (b) values (1), (2)",
			"call dolt_commit('-Am', 'initialize table')",
			"call dolt_checkout('-b', 'branch1')",
			"insert into t values (100, 100)",
			"call dolt_commit('-Am', 'other')",
			"call dolt_checkout('main')",
			"drop table t",
			"call dolt_reset('--hard')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into t(b) values (101)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, InsertID: 101}},
				},
			},
			{
				Query: "select * from t order by a",
				Expected: []sql.Row{
					{1, 1},
					{2, 2},
					{101, 101},
				},
			},
		},
	},
	{
		Name: "dolt_pull updates the auto_increment counter",
		SetUpScript: []string{
			"call dolt_remote('add', 'origin', 'file://../remote-ai-pull')",
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_commit('-Am', 'create t')",
			"call dolt_push('origin', 'main')",
			"create database other",
			"use other",
			"call dolt_remote('add', 'origin', 'file://../remote-ai-pull')",
			"call dolt_fetch('origin')",
			"call dolt_reset('--hard', 'origin/main')",
			"insert into t (b) values (1)",
			"call dolt_commit('-am', 'insert into t')",
			"call dolt_push('origin', 'main')",
			"use mydb",
			"call dolt_pull('origin', 'main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into t (b) values (2)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 2}}},
			},
			{
				Query:    "select * from t order by a",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
		},
	},
	{
		Name: "fast-forward dolt_merge of a fetched branch updates the auto_increment counter",
		SetUpScript: []string{
			"call dolt_remote('add', 'origin', 'file://../remote-ai-ff-merge')",
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_commit('-Am', 'create t')",
			"call dolt_push('origin', 'main')",
			"create database other",
			"use other",
			"call dolt_remote('add', 'origin', 'file://../remote-ai-ff-merge')",
			"call dolt_fetch('origin')",
			"call dolt_reset('--hard', 'origin/main')",
			"insert into t (b) values (1)",
			"call dolt_commit('-am', 'insert into t')",
			"call dolt_push('origin', 'main')",
			"use mydb",
			"call dolt_fetch('origin')",
			"call dolt_merge('origin/main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into t (b) values (2)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 2}}},
			},
			{
				Query:    "select * from t order by a",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
		},
	},
	{
		Name: "no-ff dolt_merge of a fetched branch updates the auto_increment counter",
		SetUpScript: []string{
			"call dolt_remote('add', 'origin', 'file://../remote-ai-noff-merge')",
			"create table t (a int primary key auto_increment, b int)",
			"call dolt_commit('-Am', 'create t')",
			"call dolt_push('origin', 'main')",
			"create database other",
			"use other",
			"call dolt_remote('add', 'origin', 'file://../remote-ai-noff-merge')",
			"call dolt_fetch('origin')",
			"call dolt_reset('--hard', 'origin/main')",
			"insert into t (b) values (1)",
			"call dolt_commit('-am', 'insert into t')",
			"call dolt_push('origin', 'main')",
			"use mydb",
			"call dolt_fetch('origin')",
			"call dolt_merge('--no-ff', 'origin/main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into t (b) values (2)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 2}}},
			},
			{
				Query:    "select * from t order by a",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
		},
	},
}

var DoltCommitTests = []queries.ScriptTest{
	{
		Name: "CALL DOLT_COMMIT('-ALL') adds all tables (including new ones) to the commit.",
		SetUpScript: []string{
			"CREATE table t (pk int primary key);",
			"INSERT INTO t VALUES (1);",
			"CALL DOLT_ADD('t');",
			"CALL DOLT_COMMIT('-m', 'add table t');",
			"CALL DOLT_RESET('--hard');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * from t;",
				Expected: []sql.Row{{1}},
			},
			// update a table
			{
				Query:    "DELETE from t where pk = 1;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "CALL DOLT_COMMIT('-ALL', '-m', 'update table terminator');",
				Expected: []sql.Row{{doltCommit}},
			},
			// check last commit
			{
				Query:    "select message from dolt_log limit 1",
				Expected: []sql.Row{{"update table terminator"}},
			},
			// amend last commit
			{
				Query:    "CALL DOLT_COMMIT('-amend', '-m', 'update table t');",
				Expected: []sql.Row{{doltCommit}},
			},
			// check amended commit
			{
				Query:    "SELECT * from t;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select message from dolt_log limit 1",
				Expected: []sql.Row{{"update table t"}},
			},
			{
				Query:    "CALL DOLT_RESET('--hard');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * from t;",
				Expected: []sql.Row{},
			},
			// delete a table
			{
				Query:    "DROP TABLE t;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CALL DOLT_COMMIT('-Am', 'drop table t');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "CALL DOLT_RESET('--hard');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:       "SELECT * from t;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			// create a table
			{
				Query:    "CREATE table t2 (pk int primary key);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "CALL DOLT_COMMIT('-Am', 'add table 21');",
				Expected: []sql.Row{{doltCommit}},
			},
			// amend last commit
			{
				Query:    "CALL DOLT_COMMIT('-amend', '-m', 'add table 2');",
				Expected: []sql.Row{{doltCommit}},
			},
			// check amended commit
			{
				Query:    "select message from dolt_log limit 1",
				Expected: []sql.Row{{"add table 2"}},
			},
			{
				Query:    "CALL DOLT_RESET('--hard');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * from t2;",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "dolt commit works with arguments",
		SetUpScript: []string{
			"CREATE table t (pk int primary key);",
			"INSERT INTO t VALUES (1);",
			"CALL DOLT_ADD('t');",
			"CALL DOLT_COMMIT('-m', concat('author: ','somebody'));",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT message from dolt_log where message = 'author: somebody'",
				Expected: []sql.Row{
					{"author: somebody"},
				},
			},
		},
	},
	{
		Name: "CALL DOLT_COMMIT('-amend') works to update commit message",
		SetUpScript: []string{
			"SET @@AUTOCOMMIT=0;",
			"CREATE TABLE test (id INT PRIMARY KEY );",
			"INSERT INTO test (id) VALUES (2)",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'original commit message');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT  message FROM dolt_log;",
				Expected: []sql.Row{
					{"original commit message"},
					{"author: somebody"},
					{"add table 2"},
					{"drop table t"},
					{"update table t"},
					{"add table t"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
			{
				Query:    "SELECT to_id, from_id, diff_type FROM dolt_diff_tEST;",
				Expected: []sql.Row{{2, nil, "added"}},
			},
			{
				Query:    "CALL DOLT_COMMIT('--amend', '-m', 'amended commit message');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query: "SELECT  message FROM dolt_log;",
				Expected: []sql.Row{
					{"amended commit message"},
					{"author: somebody"},
					{"add table 2"},
					{"drop table t"},
					{"update table t"},
					{"add table t"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
			{
				Query:    "SELECT to_id, from_id, diff_type FROM dolt_diff_test;",
				Expected: []sql.Row{{2, nil, "added"}},
			},
		},
	},
	{
		Name: "CALL DOLT_COMMIT('--amend') works on initial commit",
		SetUpScript: []string{
			"SET @hash = (SELECT commit_hash FROM dolt_log ORDER BY commit_order ASC LIMIT 1);",
			"CALL DOLT_BRANCH('initcommit', @hash);",
			"CALL DOLT_CHECKOUT('initcommit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT COUNT(*) FROM dolt_log;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "CALL DOLT_COMMIT('--amend', '-m', 'amended commit message');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "SELECT message FROM dolt_log;",
				Expected: []sql.Row{{"amended commit message"}},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_log;",
				Expected: []sql.Row{{1}},
			},
			{ // checking double-modification
				Query:    "CALL DOLT_COMMIT('--amend', '-m', 'amended commit message x2');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "SELECT message FROM dolt_log;",
				Expected: []sql.Row{{"amended commit message x2"}},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_log;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "CALL DOLT_COMMIT('-amend') works to add changes to a commit",
		SetUpScript: []string{
			"SET @@AUTOCOMMIT=0;",
			"INSERT INTO test (id) VALUES (3)",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'original commit message for adding changes to a commit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SELECT to_id, from_id, diff_type FROM dolt_diff_test;",
				Expected: []sql.Row{
					{3, nil, "added"},
					{2, nil, "added"},
				},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_status;",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "SELECT message FROM dolt_log;",
				Expected: []sql.Row{
					{"original commit message for adding changes to a commit"},
					{"amended commit message"},
					{"author: somebody"},
					{"add table 2"},
					{"drop table t"},
					{"update table t"},
					{"add table t"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
			{
				Query:    "INSERT INTO test (id) VALUES (4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_status;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "CALL DOLT_ADD('.');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_COMMIT('--amend');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query: "SELECT message FROM dolt_log;",
				Expected: []sql.Row{
					{"original commit message for adding changes to a commit"},
					{"amended commit message"},
					{"author: somebody"},
					{"add table 2"},
					{"drop table t"},
					{"update table t"},
					{"add table t"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT to_id, from_id, diff_type FROM dolt_diff_test;",
				Expected: []sql.Row{
					{4, nil, "added"},
					{3, nil, "added"},
					{2, nil, "added"},
				},
			},
			{
				Query:    "INSERT INTO test (id) VALUES (5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_status;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "CALL DOLT_ADD('.');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_COMMIT('--amend', '-m', 'amended commit with added changes');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "SELECT COUNT(*) FROM dolt_status;",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "SELECT message FROM dolt_log;",
				Expected: []sql.Row{
					{"amended commit with added changes"},
					{"amended commit message"},
					{"author: somebody"},
					{"add table 2"},
					{"drop table t"},
					{"update table t"},
					{"add table t"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT to_id, from_id, diff_type FROM dolt_diff_test;",
				Expected: []sql.Row{
					{5, nil, "added"},
					{4, nil, "added"},
					{3, nil, "added"},
					{2, nil, "added"},
				},
			},
		},
	},
	{
		Name: "CALL DOLT_COMMIT('-amend') works to remove changes from a commit",
		SetUpScript: []string{
			"SET @@AUTOCOMMIT=0;",
			"INSERT INTO test (id) VALUES (6)",
			"INSERT INTO test (id) VALUES (7)",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'original commit message');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * FROM test;",
				Expected: []sql.Row{{2}, {3}, {4}, {5}, {6}, {7}},
			},
			{
				Query: "SELECT to_id, from_id, diff_type FROM dolt_diff_test;",
				Expected: []sql.Row{
					{7, nil, "added"},
					{6, nil, "added"},
					{5, nil, "added"},
					{4, nil, "added"},
					{3, nil, "added"},
					{2, nil, "added"},
				},
			},
			{
				Query:    "DELETE FROM test WHERE id = 6",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "CALL DOLT_ADD('.');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_COMMIT('--amend', '-m', 'amended commit with removed changes');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "SELECT * FROM test;",
				Expected: []sql.Row{{2}, {3}, {4}, {5}, {7}},
			},
			{
				Query: "SELECT message FROM dolt_log;",
				Expected: []sql.Row{
					{"amended commit with removed changes"},
					{"amended commit with added changes"},
					{"amended commit message"},
					{"author: somebody"},
					{"add table 2"},
					{"drop table t"},
					{"update table t"},
					{"add table t"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
			{
				Query: "SELECT to_id, from_id, diff_type FROM dolt_diff_test;",
				Expected: []sql.Row{
					{7, nil, "added"},
					{5, nil, "added"},
					{4, nil, "added"},
					{3, nil, "added"},
					{2, nil, "added"},
				},
			},
		},
	},
	{
		Name: "CALL DOLT_COMMIT('-amend') works to update a merge commit",
		SetUpScript: []string{
			"SET @@AUTOCOMMIT=0;",

			"CREATE TABLE test2 (id INT PRIMARY KEY, id2 INT);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'original table');",

			"CALL DOLT_CHECKOUT('-b','test-branch');",
			"INSERT INTO test2 (id, id2) VALUES (0, 2)",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'conflicting commit message');",

			"CALL DOLT_CHECKOUT('main');",
			"INSERT INTO test2 (id, id2) VALUES (0, 1)",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'original commit message');",

			"CALL DOLT_MERGE('test-branch');",
			"CALL DOLT_CONFLICTS_RESOLVE('--theirs', '.');",
			"CALL DOLT_COMMIT('-m', 'final merge');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL DOLT_COMMIT('--amend', '-m', 'new merge');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query: "SELECT message FROM dolt_log;",
				Expected: []sql.Row{
					{"new merge"},
					{"original commit message"},
					{"conflicting commit message"},
					{"original table"},
					{"amended commit with removed changes"},
					{"amended commit with added changes"},
					{"amended commit message"},
					{"author: somebody"},
					{"add table 2"},
					{"drop table t"},
					{"update table t"},
					{"add table t"},
					{"checkpoint enginetest database mydb"},
					{"Initialize data repository"},
				},
			},
			{
				Query:    "SET @hash=(SELECT commit_hash FROM dolt_log LIMIT 1);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SELECT COUNT(parent_hash) FROM dolt_commit_ancestors WHERE commit_hash= @hash;",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "dolt_commits committer columns when unset reflect --author",
		SetUpScript: []string{
			"CREATE TABLE commits_author_tbl (pk INT PRIMARY KEY);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-m', 'author commit', '--author', 'Test Author <author@example.com>');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT committer, email, author, author_email FROM dolt_commits WHERE message = 'author commit';",
				Expected: []sql.Row{{"Test Author", "author@example.com", "Test Author", "author@example.com"}},
			},
		},
	},
	{
		Name: "DOLT_COMMIT respects foreign_key_checks=0",
		SetUpScript: []string{
			"SET @@foreign_key_checks=0;",
			"CREATE TABLE invalidFK (id int primary key, constraint fk foreign key (id) references invalidTable(id))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL DOLT_COMMIT('-A', '-m', 'Table with foreign key violation');",
				Expected: []sql.Row{{doltCommit}},
			},
		},
	},
	{
		// See https://git-scm.com/docs/git-commit#Documentation/git-commit.txt---amend
		Name: "CALL DOLT_COMMIT with --amend fails while a merge or cherry-pick is in progress",
		SetUpScript: []string{
			"drop table if exists invalidFK",
			"set @@dolt_allow_commit_conflicts = 1",
			"create table amend_merge_t (pk int primary key, c int)",
			"insert into amend_merge_t values (1, 1)",
			"call dolt_commit('-Am', 'base')",
			"call dolt_checkout('-b', 'other')",
			"update amend_merge_t set c = 2 where pk = 1",
			"call dolt_commit('-am', 'other change')",
			"call dolt_checkout('main')",
			"update amend_merge_t set c = 3 where pk = 1",
			"call dolt_commit('-am', 'main change')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_merge('other')",
				Expected: []sql.Row{{"", 0, 1, "conflicts found"}},
			},
			{
				Query:          "call dolt_commit('-a', '--amend', '-m', 'amend during merge')",
				ExpectedErrStr: "you are in the middle of a merge -- cannot amend",
			},
			{
				Query: "select count(*) from dolt_conflicts_amend_merge_t",
				// The merge state and its conflicts are untouched by the rejected amend
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "call dolt_merge('--abort')",
				Expected: []sql.Row{{"", 0, 0, "merge aborted"}},
			},
			{
				Query:    "call dolt_cherry_pick(dolt_hashof('other'))",
				Expected: []sql.Row{{"", 1, 0, 0}},
			},
			{
				Query:          "call dolt_commit('-a', '--amend', '-m', 'amend during cherry-pick')",
				ExpectedErrStr: "you are in the middle of a cherry-pick -- cannot amend",
			},
			{
				Query:    "call dolt_cherry_pick('--abort')",
				Expected: []sql.Row{{"", 0, 0, 0}},
			},
		},
	},
}

var DoltIndexPrefixScripts = []queries.ScriptTest{
	{
		Name: "inline secondary indexes with collation",
		SetUpScript: []string{
			"create table t (i int primary key, v1 varchar(10), v2 varchar(10), unique index (v1(3),v2(5))) collate utf8mb4_0900_ai_ci",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "show create table t",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n  `i` int NOT NULL,\n  `v1` varchar(10),\n  `v2` varchar(10),\n  PRIMARY KEY (`i`),\n  UNIQUE KEY `v1` (`v1`(3),`v2`(5))\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"}},
			},
			{
				Query:    "insert into t values (0, 'a', 'a'), (1, 'ab','ab'), (2, 'abc', 'abc'), (3, 'abcde', 'abcde')",
				Expected: []sql.Row{{types.NewOkResult(4)}},
			},
			{
				Query:       "insert into t values (99, 'ABC', 'ABCDE')",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:          "insert into t values (99, 'ABC', 'ABCDE')",
				ExpectedErrStr: "duplicate unique key given: [ABC,ABCDE]",
			},
			{
				Query:       "insert into t values (99, 'ABC123', 'ABCDE123')",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:          "insert into t values (99, 'ABC123', 'ABCDE123')",
				ExpectedErrStr: "duplicate unique key given: [ABC,ABCDE]",
			},
			{
				Query: "select * from t where v1 = 'A'",
				Expected: []sql.Row{
					{0, "a", "a"},
				},
			},
			{
				Query: "select * from t where v1 = 'ABC'",
				Expected: []sql.Row{
					{2, "abc", "abc"},
				},
			},
			{
				Query:    "select * from t where v1 = 'ABCD'",
				Expected: []sql.Row{},
			},
			{
				Query: "select * from t where v1 > 'A' and v1 < 'ABCDE'",
				Expected: []sql.Row{
					{1, "ab", "ab"},
					{2, "abc", "abc"},
				},
			},
			{
				Query: "select * from t where v1 > 'A' and v2 < 'ABCDE'",
				Expected: []sql.Row{
					{1, "ab", "ab"},
					{2, "abc", "abc"},
				},
			},
			{
				Query: "update t set v1 = concat(v1, 'Z') where v1 >= 'A'",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 4, InsertID: 0, Info: plan.UpdateInfo{Matched: 4, Updated: 4}}},
				},
			},
			{
				Query: "select * from t",
				Expected: []sql.Row{
					{0, "aZ", "a"},
					{1, "abZ", "ab"},
					{2, "abcZ", "abc"},
					{3, "abcdeZ", "abcde"},
				},
			},
			{
				Query: "delete from t where v1 >= 'A'",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 4}},
				},
			},
			{
				Query:    "select * from t",
				Expected: []sql.Row{},
			},
		},
	},
	// TODO: these should eventually go in GMS, but it doesn't currently support index rewrite on column modify
	{
		Name: "drop prefix lengths when modifying column to non string type",
		SetUpScript: []string{
			"create table t (j varchar(100), index (j(10)))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "alter table t modify column j int",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "show create table t",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n  `j` int,\n  KEY `j` (`j`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "drop prefix length when modifying columns to invalid string type",
		SetUpScript: []string{
			"create table t (j varchar(100), index (j(10)))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "alter table t modify column j varchar(2)",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "show create table t",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n  `j` varchar(2),\n  KEY `j` (`j`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "preserve prefix length when modifying column to valid string type",
		SetUpScript: []string{
			"create table t (j varchar(100), index (j(10)))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "alter table t modify column j varchar(200)",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "show create table t",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n  `j` varchar(200),\n  KEY `j` (`j`(10))\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "preserve prefix lengths when there are other unchanged prefix lengths",
		SetUpScript: []string{
			"create table t (i varchar(100), j varchar(100), index (i(10), j(10)))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "alter table t modify column j int",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "show create table t",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n  `i` varchar(100),\n  `j` int,\n  KEY `i` (`i`(10),`j`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "prefix length too long",
		SetUpScript: []string{
			"create table t (i blob, index(i(3072)))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "alter table t modify column i text",
				ExpectedErr: sql.ErrKeyTooLong,
			},
		},
	},
	{
		Name: "text and blob key errors",
		SetUpScript: []string{
			"create table t (t text, b blob, unique(t(4)), unique(b));",
			"insert into t values ('hello', 'goodbye');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "insert into t values('hello123', 'something different');",
				ExpectedErrStr: "duplicate unique key given: [hell]",
			},
			{
				Query:          "insert into t values('something different', 'goodbye');",
				ExpectedErrStr: "duplicate unique key given: [goodbye]",
			},
		},
	},
	{
		// Geometry columns in non-spatial indexes are stored as lossy spatial cells, much like prefix indexes
		// https://github.com/dolthub/dolt/issues/12622
		Name: "geometry columns in non-spatial indexes",
		SetUpScript: []string{
			"create table poly (id int primary key, g polygon not null, key (g))",
			"insert into poly values (1, ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))')), (2, ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 0))')), (3, ST_GeomFromText('POLYGON((-1 -1,1 0,1 1,-1 -1))')), (4, ST_GeomFromText('POLYGON((0 0,1 1,0 1,0 0))'))",
			"create table line (id int primary key, g linestring not null, key (g))",
			"insert into line values (1, ST_GeomFromText('LINESTRING(0 0,1 1)')), (2, ST_GeomFromText('LINESTRING(0 0,2 2)')), (3, ST_GeomFromText('LINESTRING(-1 -1,1 1)'))",
			"create table pt (id int primary key, g point, x int, key (g, x))",
			"insert into pt values (1, point(0,0), 1), (2, point(1,1), 2), (3, point(-1,5), 3), (4, point(0,0), 4), (5, null, 5)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select count(*) from poly where g < ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))')",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select id from poly where g < ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))') order by id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select id from poly where g <= ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))') order by id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select id from poly where g > ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))') order by id",
				Expected: []sql.Row{{3}, {4}},
			},
			{
				Query:    "select id from poly where g = ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))')",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select ST_AsText(g) from poly where g = ST_GeomFromText('POLYGON((0 0,1 1,0 1,0 0))')",
				Expected: []sql.Row{{"POLYGON((0 0,1 1,0 1,0 0))"}},
			},
			{
				Query:    "select id from poly where g in (ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))'), ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 0))')) order by id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				// polygons 1 and 4 share a bounding box, so they are stored as the same cell
				Query:    "select id from poly where g in (ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))'), ST_GeomFromText('POLYGON((0 0,1 1,0 1,0 0))')) order by id",
				Expected: []sql.Row{{1}, {4}},
			},
			{
				Query:    "select id from poly where g <> ST_GeomFromText('POLYGON((0 0,1 0,1 1,0 0))') order by id",
				Expected: []sql.Row{{2}, {3}, {4}},
			},
			{
				Query:    "select id from poly order by g",
				Expected: []sql.Row{{2}, {1}, {4}, {3}},
			},
			{
				Query:    "select count(*) from line where g < ST_GeomFromText('LINESTRING(0 0,1 1)')",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select id from line where g >= ST_GeomFromText('LINESTRING(0 0,1 1)') order by id",
				Expected: []sql.Row{{1}, {3}},
			},
			{
				Query:    "select id from line where g = ST_GeomFromText('LINESTRING(0 0,1 1)')",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select id from pt where g > point(0,0) order by id",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:    "select id from pt where g = point(0,0) and x > 1",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "select id from pt where g is null",
				Expected: []sql.Row{{5}},
			},
		},
	},
	{
		Name: "prefix index lookups with ranges that share a prefix",
		SetUpScript: []string{
			"create table t (id int primary key, s varchar(10), index (s(2)))",
			"insert into t values (1, 'abc'), (2, 'abd'), (3, 'abe'), (4, 'ab'), (5, 'b'), (6, 'xyz'), (7, null)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select id from t where s = 'abc' or s = 'abd' order by id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select count(*) from t where s = 'abc' or s = 'abd'",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select count(*) from t where s in ('abc', 'abd', 'abe', 'xyz')",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "select id from t where s < 'abc' or s > 'abd' order by id",
				Expected: []sql.Row{{3}, {4}, {5}, {6}},
			},
			{
				Query:    "select id from t where s > 'abc' order by id",
				Expected: []sql.Row{{2}, {3}, {5}, {6}},
			},
			{
				Query:    "select id from t where s > 'ab' order by id",
				Expected: []sql.Row{{1}, {2}, {3}, {5}, {6}},
			},
			{
				Query:    "select id from t where (s > 'ab' and s < 'abd') or s = 'abe' order by id",
				Expected: []sql.Row{{1}, {3}},
			},
			{
				Query:    "select id from t where s >= 'abd' order by id",
				Expected: []sql.Row{{2}, {3}, {5}, {6}},
			},
			{
				Query:    "select id from t where s < 'abd' order by id",
				Expected: []sql.Row{{1}, {4}},
			},
			{
				Query:    "select id from t where s > 'abc' and s < 'abe' order by id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select id from t where s between 'abc' and 'abd' or s between 'abe' and 'b' order by id",
				Expected: []sql.Row{{1}, {2}, {3}, {5}},
			},
			{
				Query:    "select id from t where s = 'abc' or s = 'abd' or s is null order by id",
				Expected: []sql.Row{{1}, {2}, {7}},
			},
			{
				Query:    "select id from t where s in ('abc', 'abd', 'abe') order by s desc",
				Expected: []sql.Row{{3}, {2}, {1}},
			},
		},
	},
	{
		Name: "prefix index lookups on temporary tables with ranges that share a prefix",
		SetUpScript: []string{
			"create temporary table t (id int primary key, s varchar(10), index (s(2)))",
			"insert into t values (1, 'abc'), (2, 'abd'), (3, 'abe'), (4, 'ab'), (5, 'b'), (6, 'xyz'), (7, null)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select id from t where s = 'abc' or s = 'abd' order by id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select count(*) from t where s = 'abc' or s = 'abd'",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select count(*) from t where s in ('abc', 'abd', 'abe', 'xyz')",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "select id from t where s < 'abc' or s > 'abd' order by id",
				Expected: []sql.Row{{3}, {4}, {5}, {6}},
			},
			{
				Query:    "select id from t where s > 'abc' order by id",
				Expected: []sql.Row{{2}, {3}, {5}, {6}},
			},
			{
				Query:    "select id from t where s > 'ab' order by id",
				Expected: []sql.Row{{1}, {2}, {3}, {5}, {6}},
			},
			{
				Query:    "select id from t where (s > 'ab' and s < 'abd') or s = 'abe' order by id",
				Expected: []sql.Row{{1}, {3}},
			},
			{
				Query:    "select id from t where s >= 'abd' order by id",
				Expected: []sql.Row{{2}, {3}, {5}, {6}},
			},
			{
				Query:    "select id from t where s < 'abd' order by id",
				Expected: []sql.Row{{1}, {4}},
			},
			{
				Query:    "select id from t where s > 'abc' and s < 'abe' order by id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select id from t where s between 'abc' and 'abd' or s between 'abe' and 'b' order by id",
				Expected: []sql.Row{{1}, {2}, {3}, {5}},
			},
			{
				Query:    "select id from t where s = 'abc' or s = 'abd' or s is null order by id",
				Expected: []sql.Row{{1}, {2}, {7}},
			},
			{
				Query:    "select id from t where s in ('abc', 'abd', 'abe') order by s desc",
				Expected: []sql.Row{{3}, {2}, {1}},
			},
		},
	},
	{
		Name: "case insensitive prefix index lookups with ranges that share a prefix",
		SetUpScript: []string{
			"create table t (id int primary key, s varchar(10) collate utf8mb4_0900_ai_ci, index (s(2)))",
			"insert into t values (1, 'abc'), (2, 'abd'), (3, 'abe'), (4, 'ab'), (5, 'b'), (6, 'xyz'), (7, null)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select id from t where s = 'abc' or s = 'abd' order by id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select count(*) from t where s = 'abc' or s = 'abd'",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select count(*) from t where s in ('abc', 'abd', 'abe', 'xyz')",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "select id from t where s < 'abc' or s > 'abd' order by id",
				Expected: []sql.Row{{3}, {4}, {5}, {6}},
			},
			{
				Query:    "select id from t where s > 'abc' order by id",
				Expected: []sql.Row{{2}, {3}, {5}, {6}},
			},
			{
				Query:    "select id from t where s > 'ab' order by id",
				Expected: []sql.Row{{1}, {2}, {3}, {5}, {6}},
			},
			{
				Query:    "select id from t where (s > 'ab' and s < 'abd') or s = 'abe' order by id",
				Expected: []sql.Row{{1}, {3}},
			},
			{
				Query:    "select id from t where s >= 'abd' order by id",
				Expected: []sql.Row{{2}, {3}, {5}, {6}},
			},
			{
				Query:    "select id from t where s < 'abd' order by id",
				Expected: []sql.Row{{1}, {4}},
			},
			{
				Query:    "select id from t where s > 'abc' and s < 'abe' order by id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select id from t where s between 'abc' and 'abd' or s between 'abe' and 'b' order by id",
				Expected: []sql.Row{{1}, {2}, {3}, {5}},
			},
			{
				Query:    "select id from t where s = 'abc' or s = 'abd' or s is null order by id",
				Expected: []sql.Row{{1}, {2}, {7}},
			},
			{
				Query:    "select id from t where s in ('abc', 'abd', 'abe') order by s desc",
				Expected: []sql.Row{{3}, {2}, {1}},
			},
		},
	},
	{
		Name: "binary prefix index lookups with bounds that fill the prefix",
		SetUpScript: []string{
			"create table t (id int primary key, s varbinary(10), index (s(2)))",
			"insert into t values (1, 'aa'), (2, 'ab'), (3, 'abb'), (4, 'abc'), (5, 'b'), (6, null)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select id from t where s < 'ab' order by id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select id from t where s <= 'ab' order by id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select id from t where s < 'abc' order by id",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "select id from t where s > 'ab' order by id",
				Expected: []sql.Row{{3}, {4}, {5}},
			},
			{
				Query:    "select id from t where s < 'ab' or s = 'abc' order by id",
				Expected: []sql.Row{{1}, {4}},
			},
			{
				Query:    "select id from t where s < 'ab' or s > 'ab' order by id",
				Expected: []sql.Row{{1}, {3}, {4}, {5}},
			},
		},
	},
	{
		Name: "multi-byte prefix index lookups with ranges that share a prefix",
		SetUpScript: []string{
			"create table t (id int primary key, s varchar(10), index (s(1)))",
			"insert into t values (1, '\u00e9a'), (2, '\u00e9b'), (3, '\u00e8a'), (4, 'e')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select id from t where s = '\u00e9a' or s = '\u00e9b' order by id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select id from t where s > '\u00e9a' order by id",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "select id from t where s < '\u00e9a' order by id",
				Expected: []sql.Row{{3}, {4}},
			},
		},
	},
	{
		Name: "multi-column prefix index lookups with ranges that share a prefix",
		SetUpScript: []string{
			"create table t (id int primary key, a int, s varchar(10), index (a, s(2)))",
			"insert into t values (1, 1, 'abc'), (2, 1, 'abd'), (3, 2, 'abc'), (4, 2, 'abd'), (5, 1, 'b')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select id from t where a = 1 and (s = 'abc' or s = 'abd') order by id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select id from t where (a = 1 and s = 'abc') or (a = 2 and s = 'abd') order by id",
				Expected: []sql.Row{{1}, {4}},
			},
			{
				Query:    "select id from t where a in (1, 2) and s > 'abc' order by id",
				Expected: []sql.Row{{2}, {4}, {5}},
			},
			{
				Query:    "select id from t where a in (1, 2) and s in ('abc', 'abd') order by id",
				Expected: []sql.Row{{1}, {2}, {3}, {4}},
			},
		},
	},
}

// DoltCallAsOf are tests of using CALL ... AS OF using commits
var DoltCallAsOf = []queries.ScriptTest{
	{
		Name: "Database syntax properly handles inter-CALL communication",
		SetUpScript: []string{
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE str VARCHAR(20);
    CALL p2(str);
	SET str = CONCAT('a', str);
    SELECT str;
END`,
			`CREATE PROCEDURE p2(OUT param VARCHAR(20))
BEGIN
	SET param = 'b';
END`,
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'First procedures');",
			"CALL DOLT_BRANCH('p12');",
			"DROP PROCEDURE p1;",
			"DROP PROCEDURE p2;",
			`CREATE PROCEDURE p1()
BEGIN
	DECLARE str VARCHAR(20);
    CALL p2(str);
	SET str = CONCAT('c', str);
    SELECT str;
END`,
			`CREATE PROCEDURE p2(OUT param VARCHAR(20))
BEGIN
	SET param = 'd';
END`,
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'Second procedures');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL p1();",
				Expected: []sql.Row{{"cd"}},
			},
			{
				Query:    "CALL `mydb/main`.p1();",
				Expected: []sql.Row{{"cd"}},
			},
			{
				Query:    "CALL `mydb/p12`.p1();",
				Expected: []sql.Row{{"ab"}},
			},
		},
	},
	{
		Name: "CALL ... AS OF references historic data through nested calls",
		SetUpScript: []string{
			"CREATE TABLE test (v1 BIGINT);",
			"INSERT INTO test VALUES (1);",
			`CREATE PROCEDURE p1()
BEGIN
	CALL p2();
END`,
			`CREATE PROCEDURE p2()
BEGIN
	SELECT * FROM test;
END`,
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
			"UPDATE test SET v1 = 2;",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
			"UPDATE test SET v1 = 3;",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
			"UPDATE test SET v1 = 4;",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL p1();",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "CALL p1() AS OF 'HEAD';",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "CALL p1() AS OF 'HEAD~1';",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "CALL p1() AS OF 'HEAD~2';",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "CALL p1() AS OF 'HEAD~3';",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "CALL ... AS OF doesn't overwrite nested CALL ... AS OF",
		SetUpScript: []string{
			"CREATE TABLE myhistorytable (pk BIGINT PRIMARY KEY, s TEXT);",
			"INSERT INTO myhistorytable VALUES (1, 'first row, 1'), (2, 'second row, 1'), (3, 'third row, 1');",
			"CREATE PROCEDURE p1() BEGIN CALL p2(); END",
			"CREATE PROCEDURE p1a() BEGIN CALL p2() AS OF 'HEAD~2'; END",
			"CREATE PROCEDURE p1b() BEGIN CALL p2a(); END",
			"CREATE PROCEDURE p2() BEGIN SELECT * FROM myhistorytable; END",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
			"DELETE FROM myhistorytable;",
			"INSERT INTO myhistorytable VALUES (1, 'first row, 2'), (2, 'second row, 2'), (3, 'third row, 2');",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
			"DROP TABLE myhistorytable;",
			"CREATE TABLE myhistorytable (pk BIGINT PRIMARY KEY, s TEXT, c TEXT);",
			"INSERT INTO myhistorytable VALUES (1, 'first row, 3', '1'), (2, 'second row, 3', '2'), (3, 'third row, 3', '3');",
			"CREATE PROCEDURE p2a() BEGIN SELECT * FROM myhistorytable AS OF 'HEAD~1'; END",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "CALL p1();",
				Expected: []sql.Row{
					{int64(1), "first row, 3", "1"},
					{int64(2), "second row, 3", "2"},
					{int64(3), "third row, 3", "3"},
				},
			},
			{
				Query: "CALL p1a();",
				Expected: []sql.Row{
					{int64(1), "first row, 1"},
					{int64(2), "second row, 1"},
					{int64(3), "third row, 1"},
				},
			},
			{
				Query: "CALL p1b();",
				Expected: []sql.Row{
					{int64(1), "first row, 2"},
					{int64(2), "second row, 2"},
					{int64(3), "third row, 2"},
				},
			},
			{
				Query: "CALL p2();",
				Expected: []sql.Row{
					{int64(1), "first row, 3", "1"},
					{int64(2), "second row, 3", "2"},
					{int64(3), "third row, 3", "3"},
				},
			},
			{
				Query: "CALL p2a();",
				Expected: []sql.Row{
					{int64(1), "first row, 2"},
					{int64(2), "second row, 2"},
					{int64(3), "third row, 2"},
				},
			},
			{
				Query: "CALL p1() AS OF 'HEAD~2';",
				Expected: []sql.Row{
					{int64(1), "first row, 1"},
					{int64(2), "second row, 1"},
					{int64(3), "third row, 1"},
				},
			},
			{
				Query: "CALL p1a() AS OF 'HEAD';",
				Expected: []sql.Row{
					{int64(1), "first row, 1"},
					{int64(2), "second row, 1"},
					{int64(3), "third row, 1"},
				},
			},
			{
				Query: "CALL p1b() AS OF 'HEAD';",
				Expected: []sql.Row{
					{int64(1), "first row, 2"},
					{int64(2), "second row, 2"},
					{int64(3), "third row, 2"},
				},
			},
			{
				Query: "CALL p2() AS OF 'HEAD~2';",
				Expected: []sql.Row{
					{int64(1), "first row, 1"},
					{int64(2), "second row, 1"},
					{int64(3), "third row, 1"},
				},
			},
			{
				Query: "CALL p2a() AS OF 'HEAD';",
				Expected: []sql.Row{
					{int64(1), "first row, 2"},
					{int64(2), "second row, 2"},
					{int64(3), "third row, 2"},
				},
			},
		},
	},
	{
		Name: "CALL ... AS OF errors if attempting to modify a table",
		SetUpScript: []string{
			"CREATE TABLE test (v1 BIGINT);",
			"INSERT INTO test VALUES (2);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
			`CREATE PROCEDURE p1()
BEGIN
	UPDATE test SET v1 = v1 * 2;
END`,
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT * FROM test;",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "CALL p1();",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "SELECT * FROM test;",
				Expected: []sql.Row{{4}},
			},
			{
				Query:       "CALL p1() AS OF 'HEAD~1';",
				ExpectedErr: sql.ErrProcedureCallAsOfReadOnly,
			},
		},
	},
	{
		Name: "Database syntax propagates to inner calls",
		SetUpScript: []string{
			"CALL DOLT_CHECKOUT('main');",
			`CREATE PROCEDURE p4()
BEGIN
	CALL p5();
END`,
			`CREATE PROCEDURE p5()
BEGIN
	SELECT 3;
END`,
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
			"CALL DOLT_BRANCH('p45');",
			"DROP PROCEDURE p4;",
			"DROP PROCEDURE p5;",
			`CREATE PROCEDURE p4()
BEGIN
	CALL p5();
END`,
			`CREATE PROCEDURE p5()
BEGIN
	SELECT 4;
END`,
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL p4();",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "CALL p5();",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "CALL `mydb/main`.p4();",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "CALL `mydb/main`.p5();",
				Expected: []sql.Row{{4}},
			},
			{
				Query:    "CALL `mydb/p45`.p4();",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "CALL `mydb/p45`.p5();",
				Expected: []sql.Row{{3}},
			},
		},
	},
	{
		Name: "Database syntax with AS OF",
		SetUpScript: []string{
			"CREATE TABLE test (v1 BIGINT);",
			"INSERT INTO test VALUES (2);",
			`CREATE PROCEDURE p1()
BEGIN
	SELECT v1 * 10 FROM test;
END`,
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
			"CALL DOLT_BRANCH('other');",
			"DROP PROCEDURE p1;",
			`CREATE PROCEDURE p1()
BEGIN
	SELECT v1 * 100 FROM test;
END`,
			"UPDATE test SET v1 = 3;",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit message');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL p1();",
				Expected: []sql.Row{{300}},
			},
			{
				Query:    "CALL `mydb/main`.p1();",
				Expected: []sql.Row{{300}},
			},
			{
				Query:    "CALL `mydb/other`.p1();",
				Expected: []sql.Row{{30}},
			},
			{
				Query:    "CALL p1() AS OF 'HEAD';",
				Expected: []sql.Row{{300}},
			},
			{
				Query:    "CALL `mydb/main`.p1() AS OF 'HEAD';",
				Expected: []sql.Row{{300}},
			},
			{
				Query:    "CALL `mydb/other`.p1() AS OF 'HEAD';",
				Expected: []sql.Row{{30}},
			},
			{
				Query:    "CALL p1() AS OF 'HEAD~1';",
				Expected: []sql.Row{{200}},
			},
			{
				Query:    "CALL `mydb/main`.p1() AS OF 'HEAD~1';",
				Expected: []sql.Row{{200}},
			},
			{
				Query:    "CALL `mydb/other`.p1() AS OF 'HEAD~1';",
				Expected: []sql.Row{{20}},
			},
		},
	},
}

var DoltSystemVariables = []queries.ScriptTest{
	{
		Name: "DOLT_SHOW_SYSTEM_TABLES",
		SetUpScript: []string{
			"CREATE TABLE test (pk int PRIMARY KEY);",
			"SET @@DOLT_SHOW_SYSTEM_TABLES=1",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SHOW TABLES;",
				Expected: []sql.Row{
					{"dolt_backups"},
					{"dolt_branch_activity"},
					{"dolt_branches"},
					{"dolt_commit_ancestors"},
					{"dolt_commit_diff_test"},
					{"dolt_commits"},
					{"dolt_conflicts"},
					{"dolt_conflicts_test"},
					{"dolt_constraint_violations"},
					{"dolt_constraint_violations_test"},
					{"dolt_diff_test"},
					{"dolt_help"},
					{"dolt_history_test"},
					{"dolt_log"},
					{"dolt_remote_branches"},
					{"dolt_remotes"},
					{"dolt_stashes"},
					{"dolt_status"},
					{"dolt_status_ignored"},
					{"dolt_workspace_test"},
					{"test"},
				},
			},
		},
	},
	{
		Name: "transactions cannot be disabled",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "SET @@dolt_transactions_disabled=1",
				ExpectedErr: sql.ErrUnknownSystemVariable,
			},
			{
				Query:       "SELECT @@dolt_transactions_disabled",
				ExpectedErr: sql.ErrUnknownSystemVariable,
			},
		},
	},
	{
		Name: "unsupported transaction isolation level warnings",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SELECT @@transaction_isolation, @@tx_isolation",
				Expected: []sql.Row{{"REPEATABLE-READ", "REPEATABLE-READ"}},
			},
			{
				Query:                           "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE",
				Expected:                        []sql.Row{{types.NewOkResult(0)}},
				ExpectedWarning:                 mysql.ERNotSupportedYet,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "not supported",
			},
			{
				Query:    "SELECT @@transaction_isolation, @@tx_isolation",
				Expected: []sql.Row{{"SERIALIZABLE", "SERIALIZABLE"}},
			},
			{
				Query:                           "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
				Expected:                        []sql.Row{{types.NewOkResult(0)}},
				ExpectedWarning:                 mysql.ERNotSupportedYet,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "not supported",
			},
			{
				Query:    "SELECT @@transaction_isolation, @@tx_isolation",
				Expected: []sql.Row{{"READ-COMMITTED", "READ-COMMITTED"}},
			},
			{
				Query:                           "SET SESSION TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
				Expected:                        []sql.Row{{types.NewOkResult(0)}},
				ExpectedWarning:                 mysql.ERNotSupportedYet,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "not supported",
			},
			{
				Query:    "SELECT @@transaction_isolation, @@tx_isolation",
				Expected: []sql.Row{{"READ-UNCOMMITTED", "READ-UNCOMMITTED"}},
			},
			{
				Query:    "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SHOW WARNINGS",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT @@transaction_isolation, @@tx_isolation",
				Expected: []sql.Row{{"REPEATABLE-READ", "REPEATABLE-READ"}},
			},
			{
				Query:                           "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
				Expected:                        []sql.Row{{types.NewOkResult(0)}},
				ExpectedWarning:                 mysql.ERNotSupportedYet,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "not supported",
			},
			{
				Query:                           "SET @@session.tx_isolation = 'READ-COMMITTED'",
				Expected:                        []sql.Row{{types.NewOkResult(0)}},
				ExpectedWarning:                 mysql.ERNotSupportedYet,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "not supported",
			},
			{
				Query:    "SELECT @@transaction_isolation, @@tx_isolation",
				Expected: []sql.Row{{"READ-COMMITTED", "READ-COMMITTED"}},
			},
			{
				Query:                           "SET @@session.transaction_isolation = 3",
				Expected:                        []sql.Row{{types.NewOkResult(0)}},
				ExpectedWarning:                 mysql.ERNotSupportedYet,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "not supported",
			},
			{
				Query:                           "SET GLOBAL TRANSACTION ISOLATION LEVEL SERIALIZABLE",
				Expected:                        []sql.Row{{types.NewOkResult(0)}},
				ExpectedWarning:                 mysql.ERNotSupportedYet,
				ExpectedWarningsCount:           1,
				ExpectedWarningMessageSubstring: "not supported",
			},
			{
				Query:    "SELECT @@global.transaction_isolation, @@global.tx_isolation",
				Expected: []sql.Row{{"SERIALIZABLE", "SERIALIZABLE"}},
			},
			{
				Query:    "SET GLOBAL TRANSACTION ISOLATION LEVEL REPEATABLE READ",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SHOW WARNINGS",
				Expected: []sql.Row{},
			},
			{
				Query:    "SET @@session.transaction_isolation = DEFAULT",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "SHOW WARNINGS",
				Expected: []sql.Row{},
			},
			{
				Query:    "SELECT @@transaction_isolation, @@tx_isolation",
				Expected: []sql.Row{{"REPEATABLE-READ", "REPEATABLE-READ"}},
			},
		},
	},
}
