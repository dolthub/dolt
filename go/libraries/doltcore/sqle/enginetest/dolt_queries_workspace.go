// Copyright 2024 Dolthub, Inc.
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
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var DoltWorkspaceScriptTests = []queries.ScriptTest{
	{
		Name: "dolt_workspace_* empty table",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table t');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_workspace_tbl",
				Expected: []sql.Row{},
			},
			{
				Query: "describe dolt_workspace_tbl",
				Expected: []sql.Row{
					{"id", "bigint unsigned", "NO", "PRI", nil, ""},
					{"staged", "tinyint(1)", "NO", "", nil, ""},
					{"diff_type", "varchar(1023)", "NO", "", nil, ""},
					{"to_pk", "int", "YES", "", nil, ""},
					{"to_val", "int", "YES", "", nil, ""},
					{"from_pk", "int", "YES", "", nil, ""},
					{"from_val", "int", "YES", "", nil, ""},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* multiple edits of a single row",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table t');",

			"insert into tbl values (42,42);",
			"insert into tbl values (43,43);",
			"call dolt_commit('-am', 'inserting 2 rows at HEAD');",

			"update tbl set val=51 where pk=42;",
			"call dolt_add('tbl');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 42, 51, 42, 42},
				},
			},
			{
				Query: "describe dolt_workspace_tbl",
				Expected: []sql.Row{
					{"id", "bigint unsigned", "NO", "PRI", nil, ""},
					{"staged", "tinyint(1)", "NO", "", nil, ""},
					{"diff_type", "varchar(1023)", "NO", "", nil, ""},
					{"to_pk", "int", "YES", "", nil, ""},
					{"to_val", "int", "YES", "", nil, ""},
					{"from_pk", "int", "YES", "", nil, ""},
					{"from_val", "int", "YES", "", nil, ""},
				},
			},
			{
				// Test case-insensitive table name
				Query: "select * from dolt_workspace_TBL",
				Expected: []sql.Row{
					{0, true, "modified", 42, 51, 42, 42},
				},
			},
			{
				Query: "update tbl set val= 108 where pk = 42;",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 42, 51, 42, 42},
					{1, false, "modified", 42, 108, 42, 51},
				},
			},
			{
				Query: "call dolt_add('tbl');",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 42, 108, 42, 42},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* single unstaged row",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table t');",

			"insert into tbl values (42,42);",
			"insert into tbl values (43,43);",
			"call dolt_commit('-am', 'inserting 2 rows at HEAD');",

			"update tbl set val=51 where pk=42;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "modified", 42, 51, 42, 42},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* inserted row",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table t');",

			"insert into tbl values (42,42);",
			"insert into tbl values (43,43);",
			"call dolt_commit('-am', 'inserting 2 rows at HEAD');",
			"insert into tbl values (44,44);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "added", 44, 44, nil, nil},
				},
			},
			{
				Query: "call dolt_add('tbl');",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 44, 44, nil, nil},
				},
			},
			{
				Query: "update tbl set val = 108 where pk = 44;",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 44, 44, nil, nil},
					{1, false, "modified", 44, 108, 44, 44},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* deleted row",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table t');",

			"insert into tbl values (42,42);",
			"insert into tbl values (43,43);",
			"call dolt_commit('-am', 'inserting 2 rows at HEAD');",
			"delete from tbl where pk = 42;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "removed", nil, nil, 42, 42},
				},
			},
			{
				Query: "call dolt_add('tbl');",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", nil, nil, 42, 42},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* clean workspace",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table t');",

			"insert into tbl values (42,42);",
			"insert into tbl values (43,43);",
			"call dolt_commit('-am', 'inserting 2 rows at HEAD');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "select * from dolt_workspace_tbl",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from dolt_workspace_unknowntable",
				Expected: []sql.Row{},
			},
		},
	},

	{
		Name: "dolt_workspace_* created table",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"insert into tbl values (42,42);",
			"insert into tbl values (43,43);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "added", 42, 42, nil, nil},
					{1, false, "added", 43, 43, nil, nil},
				},
			},
			{
				Query: "call dolt_add('tbl');",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 42, 42, nil, nil},
					{1, true, "added", 43, 43, nil, nil},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* dropped table",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table t');",

			"insert into tbl values (42,42);",
			"insert into tbl values (43,43);",
			"call dolt_commit('-am', 'inserting rows 3 rows at HEAD');",
			"drop table tbl",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "removed", nil, nil, 42, 42},
					{1, false, "removed", nil, nil, 43, 43},
				},
			},
			{
				Query: "call dolt_add('tbl');",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", nil, nil, 42, 42},
					{1, true, "removed", nil, nil, 43, 43},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* keyless table",
		SetUpScript: []string{
			"create table tbl (x int, y int);",
			"insert into tbl values (42,42);",
			"insert into tbl values (42,42);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "added", 42, 42, nil, nil},
					{1, false, "added", 42, 42, nil, nil},
				},
			},

			{
				Query: "call dolt_add('tbl');",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 42, 42, nil, nil},
					{1, true, "added", 42, 42, nil, nil},
				},
			},
			{
				Query: "insert into tbl values (42,42);",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 42, 42, nil, nil},
					{1, true, "added", 42, 42, nil, nil},
					{2, false, "added", 42, 42, nil, nil},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* schema change",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table t');",

			"insert into tbl values (42,42);",
			"insert into tbl values (43,43);",
			"call dolt_commit('-am', 'inserting rows 3 rows at HEAD');",

			"update tbl set val=51 where pk=42;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "modified", 42, 51, 42, 42},
				},
			},

			{
				Query: "ALTER TABLE tbl ADD COLUMN newcol CHAR(36)",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "modified", 42, 51, nil, 42, 42},
				},
			},
			{
				Query: "call dolt_add('tbl')",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 42, 51, nil, 42, 42},
				},
			},
			/* Three schemas are possible by having a schema change staged then altering the schema again.
			   Currently, it's unclear if/how dolt_workspace_* can/should present this since it's all about data changes, not schema changes.
				{
					Query: "ALTER TABLE tbl ADD COLUMN newcol2 float",
				},
				{
					Query: "select * from dolt_workspace_tbl",
					Expected: []sql.Row{
						{0, true, "modified", 42, 51, nil, 42, 42},
					},
				},
				{
					Query: "update tbl set val=59 where pk=42",
				},
				{
					Query: "select * from dolt_workspace_tbl",
					Expected: []sql.Row{
						{0, true, "modified", 42, 51, nil, 42, 42},
						{1, false, "modified", 42, 59, nil, nil, 42, 42}, //
					},
				},
			*/
		},
	},
	{
		Name: "dolt_workspace_* prevent illegal updates",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"insert into tbl values (42,42);",
			"call dolt_commit('-Am', 'creating table tbl');",
			"update tbl set val=51 where pk=42;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "update dolt_workspace_tbl set to_val = 108 where id = 0;",
				ExpectedErrStr: "only update of column 'staged' is allowed",
			},
		},
	},
	{
		Name: "dolt_workspace_* modifies promote to staging",
		SetUpScript: []string{
			"create table tbl (pk int primary key, x int, y int);",
			"insert into tbl values (41,42,43);",
			"insert into tbl values (50,51,52);",
			"call dolt_commit('-Am', 'creating table tbl');",
			"update tbl set x=23",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "modified", 41, 23, 43, 41, 42, 43},
					{1, false, "modified", 50, 23, 52, 50, 51, 52},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = true where to_pk = 41;",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 41, 23, 43, 41, 42, 43},
					{1, false, "modified", 50, 23, 52, 50, 51, 52},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = 1 where staged = 0;",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 41, 23, 43, 41, 42, 43},
					{1, true, "modified", 50, 23, 52, 50, 51, 52},
				},
			},
			{
				Query: "update tbl set y=81",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 41, 23, 43, 41, 42, 43},
					{1, true, "modified", 50, 23, 52, 50, 51, 52},
					{2, false, "modified", 41, 23, 81, 41, 23, 43},
					{3, false, "modified", 50, 23, 81, 50, 23, 52},
				},
			},
			{
				Query:           "select sum(y) from tbl AS OF STAGED",
				ExpectedColumns: sql.Schema{{Name: "sum(y)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{"95"},
				},
			},
			{
				Query:           "select sum(y) from tbl AS OF WORKING",
				ExpectedColumns: sql.Schema{{Name: "sum(y)", Type: types.MustCreateColumnDecimalType(32, 0)}},
				Expected: []sql.Row{
					{"162"},
				},
			},
			{
				// add everything.
				Query: "update dolt_workspace_tbl set staged = 1",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 41, 23, 81, 41, 42, 43},
					{1, true, "modified", 50, 23, 81, 50, 51, 52},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* inserts promote to staging",
		SetUpScript: []string{
			"create table tbl (pk int primary key, x int, y int);",
			"call dolt_commit('-Am', 'creating table tbl');",
			"insert into tbl values (41,42,43);",
			"insert into tbl values (50,51,52);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "added", 41, 42, 43, nil, nil, nil},
					{1, false, "added", 50, 51, 52, nil, nil, nil},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = true where to_pk = 41;",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 41, 42, 43, nil, nil, nil},
					{1, false, "added", 50, 51, 52, nil, nil, nil},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = 1 where staged = 0;",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 41, 42, 43, nil, nil, nil},
					{1, true, "added", 50, 51, 52, nil, nil, nil},
				},
			},
			{
				Query: "update tbl set x=81",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 41, 42, 43, nil, nil, nil},
					{1, true, "added", 50, 51, 52, nil, nil, nil},
					{2, false, "modified", 41, 81, 43, 41, 42, 43},
					{3, false, "modified", 50, 81, 52, 50, 51, 52},
				},
			},
			{
				// add everything.
				Query: "update dolt_workspace_tbl set staged = 1",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 41, 81, 43, nil, nil, nil},
					{1, true, "added", 50, 81, 52, nil, nil, nil},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* deletes promote to staging",
		SetUpScript: []string{
			"create table tbl (pk int primary key);",
			"insert into tbl values (41);",
			"insert into tbl values (50);",
			"call dolt_commit('-Am', 'creating table tbl');",
			"delete from tbl",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "removed", nil, 41},
					{1, false, "removed", nil, 50},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = true where id = 0;",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", nil, 41},
					{1, false, "removed", nil, 50},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = 1 where staged = 0;",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", nil, 41},
					{1, true, "removed", nil, 50},
				},
			},
			{
				Query: "insert into tbl values (41);",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", nil, 41},
					{1, true, "removed", nil, 50},
					{2, false, "added", 41, nil},
				},
			},
			{
				// add everything. Insert of 41 should negate the staged remove.
				Query: "update dolt_workspace_tbl set staged = 1",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", nil, 50},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* modifies downgrade from staging",
		SetUpScript: []string{
			"create table tbl (pk int primary key, v char(36));",
			"insert into tbl values (42, UUID());",
			"insert into tbl values (23, UUID());",
			"call dolt_commit('-Am', 'creating table tbl');",
			"update tbl set v = UUID();",
			"call dolt_add('tbl')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select id, staged, diff_type, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 23},
					{1, true, "modified", 42},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = false where id = 0",
			},
			{
				Query: "select id, staged, diff_type, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 42},
					{1, false, "modified", 23},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = 0 where staged = TRUE",
			},
			{
				Query: "select id, staged, diff_type, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "modified", 23},
					{1, false, "modified", 42},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* inserts downgrade from staging",
		SetUpScript: []string{
			"create table tbl (pk int primary key, v char(36));",
			"call dolt_commit('-Am', 'creating table tbl');",
			"insert into tbl values (42, UUID());",
			"insert into tbl values (23, UUID());",
			"call dolt_add('tbl')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select id, staged, diff_type, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 23},
					{1, true, "added", 42},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = false where id = 0",
			},
			{
				Query: "select id, staged, diff_type, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 42},
					{1, false, "added", 23},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = 0 where staged = TRUE",
			},
			{
				Query: "select id, staged, diff_type, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "added", 23},
					{1, false, "added", 42},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* deletes downgrade from staging",
		SetUpScript: []string{
			"create table tbl (pk int primary key, v char(36));",
			"insert into tbl values (42, UUID());",
			"insert into tbl values (23, UUID());",
			"call dolt_commit('-Am', 'creating table tbl');",
			"delete from tbl",
			"call dolt_add('tbl')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select id, staged, diff_type, from_pk, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", 23, nil},
					{1, true, "removed", 42, nil},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = false where from_pk = 23",
			},
			{
				Query: "select id, staged, diff_type, from_pk, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", 42, nil},
					{1, false, "removed", 23, nil},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = FALSE", // Unstage everything.
			},
			{
				Query: "select id, staged, diff_type, from_pk, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "removed", 23, nil},
					{1, false, "removed", 42, nil},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* complicated mixed updates",
		SetUpScript: []string{
			"create table tbl (pk int primary key, v char(36));",
			"insert into tbl values (42, UUID());",
			"insert into tbl values (23, UUID());",
			"call dolt_commit('-Am', 'creating table tbl');",
			"update tbl set v = UUID() where pk = 42;",
			"delete from tbl where pk = 23;",
			"call dolt_add('tbl')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select id, staged, diff_type, from_pk, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", 23, nil},
					{1, true, "modified", 42, 42},
				},
			},
			{
				Query: "update tbl set v = UUID() where pk = 42",
			},
			{
				Query: "select id, staged, diff_type, from_pk, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", 23, nil},
					{1, true, "modified", 42, 42},
					{2, false, "modified", 42, 42},
				},
			},
			{
				Query: "insert into tbl values (23, UUID())",
			},
			{
				Query: "select id, staged, diff_type, from_pk, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", 23, nil},
					{1, true, "modified", 42, 42},
					{2, false, "added", nil, 23},
					{3, false, "modified", 42, 42},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = 1 where id = 2",
			},
			{
				Query: "select id, staged, diff_type, from_pk, to_pk from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 23, 23},
					{1, true, "modified", 42, 42},
					{2, false, "modified", 42, 42},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* downgrades keep working changes",
		SetUpScript: []string{
			`create table tbl (pk int primary key, v varchar(20))`,
			`insert into tbl values (42, "inserted")`,
			`call dolt_commit('-Am', 'creating table tbl')`,
			`update tbl set v = "staged"`,
			`call dolt_add('tbl')`,
			`update tbl set v = "working"`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "modified", 42, "staged", 42, "inserted"},
					{1, false, "modified", 42, "working", 42, "staged"},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = false where id = 0",
			},
			{
				// Removing the staged row should not affect the working row's final value, but it will change the from_ value.
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "modified", 42, "working", 42, "inserted"},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* keyless tables",
		SetUpScript: []string{
			"create table tbl (val int);",
			"insert into tbl values (42);",
			"insert into tbl values (42);",
			"insert into tbl values (42);",
			"insert into tbl values (51);",
			"insert into tbl values (51);",
			"call dolt_commit('-Am', 'creating table tbl')",
			"update tbl set val=51 where val=42 limit 1",
			"call dolt_add('tbl')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 51, nil},
					{1, true, "removed", nil, 42},
				},
			},
			{
				Query: "select val, count(*) as num from tbl AS OF STAGED  group by val order by val",
				Expected: []sql.Row{
					{42, 2},
					{51, 3},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = false where id = 0",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", nil, 42},
					{1, false, "added", 51, nil},
				},
			},
			{
				Query: "update tbl set val=23",
			},
			{
				Query: "select val, count(*) as num from tbl AS OF STAGED  group by val order by val",
				Expected: []sql.Row{
					{42, 2},
					{51, 2},
				},
			},
			{
				Query: "select val, count(*) as num from tbl AS OF WORKING group by val order by val",
				Expected: []sql.Row{
					{23, 5},
				},
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "removed", nil, 42},
					{1, false, "added", 23, nil},
					{2, false, "added", 23, nil},
					{3, false, "added", 23, nil},
					{4, false, "added", 23, nil},
					{5, false, "added", 23, nil},
					{6, false, "removed", nil, 51},
					{7, false, "removed", nil, 51},
					{8, false, "removed", nil, 42},
					{9, false, "removed", nil, 42},
				},
			},
			{
				Query: "update dolt_workspace_tbl set staged = true where id % 2 = 0",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 23, nil},
					{1, true, "added", 23, nil},
					{2, true, "removed", nil, 51},
					{3, true, "removed", nil, 42},
					{4, true, "removed", nil, 42},
					{5, false, "added", 23, nil},
					{6, false, "added", 23, nil},
					{7, false, "added", 23, nil},
					{8, false, "removed", nil, 51},
					{9, false, "removed", nil, 42},
				},
			},
			{
				Query: "select val, count(*) as num from tbl AS OF STAGED  group by val order by val",
				Expected: []sql.Row{
					{23, 2},
					{42, 1},
					{51, 1},
				},
			},
			{
				Query: "select val, count(*) as num from tbl AS OF WORKING group by val order by val",
				Expected: []sql.Row{
					{23, 5},
				},
			},
		},
	},

	{
		Name: "dolt_workspace_* delete forbidden on staged rows",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table t');",
			"insert into tbl values (42,42);",
			"insert into tbl values (43,43);",
			"call dolt_add('tbl');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 42, 42, nil, nil},
					{1, true, "added", 43, 43, nil, nil},
				},
			},
			{
				Query:          "delete from dolt_workspace_tbl where id = 0;",
				ExpectedErrStr: "cannot delete staged rows from workspace",
			},
			{
				Query: "update dolt_workspace_tbl set staged = false where to_pk = 42;",
			},
			{
				Query: "delete from dolt_workspace_tbl where to_pk = 42;",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, true, "added", 43, 43, nil, nil},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* delete from workspace to restore deleted row",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"insert into tbl values (42,42)",
			"insert into tbl values (43,43)",
			"call dolt_add('tbl');",
			"call dolt_commit('-Am', 'creating table tbl')",
			"delete from tbl",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "delete from dolt_workspace_tbl where id = 0",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "removed", nil, nil, 43, 43},
				},
			},
			{
				Query: "select * from tbl",
				Expected: []sql.Row{
					{42, 42},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* delete from workspace to remove new row",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"call dolt_commit('-Am', 'creating table tbl')",
			"insert into tbl values (42,42)",
			"insert into tbl values (43,43)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "delete from dolt_workspace_tbl where to_pk = 42",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "added", 43, 43, nil, nil},
				},
			},
			{
				Query: "select * from tbl",
				Expected: []sql.Row{
					{43, 43},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* delete from workspace to revert and update",
		SetUpScript: []string{
			"create table tbl (pk int primary key, val int);",
			"insert into tbl values (42,42)",
			"insert into tbl values (43,43)",
			"call dolt_commit('-Am', 'creating table tbl')",
			"update tbl set val=val*2",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "modified", 42, 84, 42, 42},
					{1, false, "modified", 43, 86, 43, 43},
				},
			},
			{
				Query: "delete from dolt_workspace_tbl where to_pk = 42",
			},
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "modified", 43, 86, 43, 43},
				},
			},
			{
				Query: "select * from tbl",
				Expected: []sql.Row{
					{42, 42}, // 42 is unchanged.
					{43, 86},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* schema change partial staging unstaging",
		SetUpScript: []string{
			"create table tbl (x int primary key, y int)",
			"insert into tbl values (42,42)",
			"insert into tbl values (23,23)",
			"call dolt_commit('-Am', 'creating table tbl')",
			"alter table tbl add column why varchar(16)",
			"update tbl set why = 'fourty two' where x = 42",
			"update tbl set why = 'twenty three' where x = 23",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_tbl",
				Expected: []sql.Row{
					{0, false, "modified", 23, 23, "twenty three", 23, 23},
					{1, false, "modified", 42, 42, "fourty two", 42, 42},
				},
			},
			{
				// TODO: This seems reasonable, but is difficult with current code structure. We'd need to intercept the
				//       query earlier to determine that the user just wants to reset the table.
				Query:          "delete from dolt_workspace_tbl",
				ExpectedErrStr: "dolt_workspace_tbl table is not modifiable due to schema change",
			},
			{
				// TODO: We could support this... see above. This is basically a `dolt add tbl`
				Query:          "update dolt_workspace_tbl set staged = true",
				ExpectedErrStr: "dolt_workspace_tbl table is not modifiable due to schema change",
			},
			{
				Query:          "delete from dolt_workspace_tbl where id = 0",
				ExpectedErrStr: "dolt_workspace_tbl table is not modifiable due to schema change",
			},
			{
				Query:          "update dolt_workspace_tbl set staged = true where id = 0",
				ExpectedErrStr: "dolt_workspace_tbl table is not modifiable due to schema change",
			},
		},
	},
	{
		Name: "dolt_workspace_* stage individual rows from new table",
		SetUpScript: []string{
			"create table new_tbl (pk int primary key, val int);",
			"insert into new_tbl values (1, 100);",
			"insert into new_tbl values (2, 200);",
			"insert into new_tbl values (3, 300);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// Verify initial state - all rows unstaged
				Query: "select * from dolt_workspace_new_tbl",
				Expected: []sql.Row{
					{0, false, "added", 1, 100, nil, nil},
					{1, false, "added", 2, 200, nil, nil},
					{2, false, "added", 3, 300, nil, nil},
				},
			},
			{
				// Stage first row only - this should create empty table in staging first
				Query: "UPDATE dolt_workspace_new_tbl SET staged = TRUE WHERE id = 0",
			},
			{
				// Verify first row is staged, others are not
				Query: "select * from dolt_workspace_new_tbl",
				Expected: []sql.Row{
					{0, true, "added", 1, 100, nil, nil},
					{1, false, "added", 2, 200, nil, nil},
					{2, false, "added", 3, 300, nil, nil},
				},
			},
			{
				// Stage another row
				Query: "UPDATE dolt_workspace_new_tbl SET staged = TRUE WHERE id = 2",
			},
			{
				// Verify two rows are now staged
				// Note: staged rows come first, then unstaged, each sorted by their row values
				Query: "select * from dolt_workspace_new_tbl",
				Expected: []sql.Row{
					{0, true, "added", 1, 100, nil, nil},
					{1, true, "added", 3, 300, nil, nil},
					{2, false, "added", 2, 200, nil, nil},
				},
			},
		},
	},
	{
		Name: "dolt_workspace_* stage all rows from new table at once",
		SetUpScript: []string{
			"create table bulk_tbl (pk int primary key, name varchar(32));",
			"insert into bulk_tbl values (1, 'alice'), (2, 'bob');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_workspace_bulk_tbl",
				Expected: []sql.Row{
					{0, false, "added", 1, "alice", nil, nil},
					{1, false, "added", 2, "bob", nil, nil},
				},
			},
			{
				// Stage all rows at once
				Query: "UPDATE dolt_workspace_bulk_tbl SET staged = TRUE",
			},
			{
				Query: "select * from dolt_workspace_bulk_tbl",
				Expected: []sql.Row{
					{0, true, "added", 1, "alice", nil, nil},
					{1, true, "added", 2, "bob", nil, nil},
				},
			},
		},
	},
	{
		// Regression for #11112.
		Name: "dolt_workspace_* delete restricted by foreign key",
		SetUpScript: []string{
			"create table lists (id int primary key, name varchar(100));",
			"create table list_entries (id int primary key, list_id int not null, content varchar(255), foreign key (list_id) references lists(id));",
			"call dolt_commit('-Am', 'schema');",
			"insert into lists values (1, 'list_1');",
			"insert into list_entries values (1, 1, 'entry_1'), (2, 1, 'entry_2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:       "delete from dolt_workspace_lists where to_id = 1",
				ExpectedErr: sql.ErrForeignKeyParentViolation,
			},
			{
				Query:    "select id from lists order by id",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select id, list_id from list_entries order by id",
				Expected: []sql.Row{{1, 1}, {2, 1}},
			},
		},
	},
	{
		Name: "dolt_workspace_* delete cascades through foreign key",
		SetUpScript: []string{
			"create table lists (id int primary key, name varchar(100));",
			"create table list_entries (id int primary key, list_id int not null, content varchar(255), foreign key (list_id) references lists(id) on delete cascade);",
			"call dolt_commit('-Am', 'schema');",
			"insert into lists values (1, 'list_1');",
			"insert into list_entries values (1, 1, 'entry_1'), (2, 1, 'entry_2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "delete from dolt_workspace_lists where to_id = 1",
			},
			{
				Query:    "select id from lists order by id",
				Expected: []sql.Row{},
			},
			{
				Query:    "select id from list_entries order by id",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11195.
		Name: "dolt_workspace_* stage a delete and insert that reuse a unique key",
		SetUpScript: []string{
			"create table t (id int primary key, u int, unique index ix (u));",
			"call dolt_commit('-Am', 'creating table t');",
			"insert into t values (5, 10);",
			"call dolt_commit('-am', 'insert row with u=10');",
			"delete from t where id = 5;",
			"insert into t values (1, 10);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "update dolt_workspace_t set staged = 1 where diff_type = 'added'",
				// Staging only the added row leaves both the old and the new u=10 row in staging.
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query: "select diff_type, staged from dolt_workspace_t order by diff_type",
				// The failed staging must not stage anything.
				Expected: []sql.Row{{"added", false}, {"removed", false}},
			},
			{
				Query:    "select id, u from t as of 'STAGED'",
				Expected: []sql.Row{{5, 10}},
			},
			{
				Query:    "update dolt_workspace_t set staged = 1",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, Info: plan.UpdateInfo{Matched: 2, Updated: 2}}}},
			},
			{
				Query:    "select id, u from t as of 'STAGED'",
				Expected: []sql.Row{{1, 10}},
			},
			{
				Query: "select id from t as of 'STAGED' where u = 10",
				// A lookup through the unique index must find the staged row, proving the index is consistent.
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11195.
		Name: "dolt_workspace_* stage a delete and insert that reuse a composite unique key",
		SetUpScript: []string{
			"create table foo (id varchar(36) primary key);",
			"create table bar (id varchar(36) primary key, foo_id varchar(36) not null, sequence int, " +
				"foreign key (foo_id) references foo(id) on delete cascade on update cascade, " +
				"unique index idx_foo_id_sequence (foo_id, sequence));",
			"call dolt_commit('-Am', 'creating tables foo and bar');",
			"insert into foo values ('f1');",
			"insert into bar values ('b1', 'f1', 10);",
			"call dolt_commit('-am', 'insert foo and bar with sequence 10');",
			"delete from bar where id = 'b1';",
			"insert into bar values ('b2', 'f1', 10);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "update dolt_workspace_bar set staged = 1",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, Info: plan.UpdateInfo{Matched: 2, Updated: 2}}}},
			},
			{
				Query:    "select id, sequence from bar as of 'STAGED'",
				Expected: []sql.Row{{"b2", 10}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11195.
		Name: "dolt_workspace_* stage two modifies that swap a unique key",
		SetUpScript: []string{
			"create table t (id int primary key, u int, unique index ix (u));",
			"call dolt_commit('-Am', 'creating table t');",
			"insert into t values (1, 10), (2, 20);",
			"call dolt_commit('-am', 'insert two rows');",
			"update t set u = 99 where id = 1;",
			"update t set u = 10 where id = 2;",
			"update t set u = 20 where id = 1;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "update dolt_workspace_t set staged = 1",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, Info: plan.UpdateInfo{Matched: 2, Updated: 2}}}},
			},
			{
				Query:    "select id, u from t as of 'STAGED' order by id",
				Expected: []sql.Row{{1, 20}, {2, 10}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11195.
		Name: "dolt_workspace_* keyless table stage a delete and insert that reuse a unique key",
		SetUpScript: []string{
			"create table t (a int, u int, unique index ix (u));",
			"call dolt_commit('-Am', 'creating keyless table t');",
			"insert into t values (1, 10);",
			"call dolt_commit('-am', 'insert row with u=10');",
			"delete from t where a = 1;",
			"insert into t values (2, 10);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "update dolt_workspace_t set staged = 1 where diff_type = 'added'",
				// Staging only the added row leaves both the old and the new u=10 row in staging.
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query: "select diff_type, staged from dolt_workspace_t order by diff_type",
				// The failed staging must not stage anything.
				Expected: []sql.Row{{"added", false}, {"removed", false}},
			},
			{
				Query:    "select a, u from t as of 'STAGED'",
				Expected: []sql.Row{{1, 10}},
			},
			{
				Query:    "update dolt_workspace_t set staged = 1",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, Info: plan.UpdateInfo{Matched: 2, Updated: 2}}}},
			},
			{
				Query:    "select a, u from t as of 'STAGED'",
				Expected: []sql.Row{{2, 10}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11195.
		Name: "dolt_workspace_* stage a modify that leaves the unique key untouched",
		SetUpScript: []string{
			"create table t (id int primary key, u int, v int, unique index ix (u));",
			"call dolt_commit('-Am', 'creating table t');",
			"insert into t values (1, 10, 100), (2, 20, 200);",
			"call dolt_commit('-am', 'insert two rows');",
			"update t set v = 101 where id = 1;",
			"delete from t where id = 2;",
			"insert into t values (3, 20, 300);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "update dolt_workspace_t set staged = 1",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}}},
			},
			{
				Query:    "select id, u, v from t as of 'STAGED' order by id",
				Expected: []sql.Row{{1, 10, 101}, {3, 20, 300}},
			},
		},
	},
	{
		// See https://github.com/dolthub/dolt/issues/11195.
		Name: "dolt_workspace_* stage rows that share a null unique key",
		SetUpScript: []string{
			"create table t (id int primary key, u int, unique index ix (u));",
			"call dolt_commit('-Am', 'creating table t');",
			"insert into t values (1, 10);",
			"call dolt_commit('-am', 'insert row with u=10');",
			"update t set u = null where id = 1;",
			"insert into t values (2, null);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "update dolt_workspace_t set staged = 1",
				// NULLs do not collide under a unique index.
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, Info: plan.UpdateInfo{Matched: 2, Updated: 2}}}},
			},
			{
				Query:    "select id, u from t as of 'STAGED' order by id",
				Expected: []sql.Row{{1, nil}, {2, nil}},
			},
		},
	},
}
