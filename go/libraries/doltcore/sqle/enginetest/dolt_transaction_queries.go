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
	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
)

// insertManyRowsThenDuplicateKey inserts 100k new rows into t, then fails on a primary key that is already present.
const insertManyRowsThenDuplicateKey = `insert into t (a, b)
	select 200000 + d1.n + 10*d2.n + 100*d3.n + 1000*d4.n + 10000*d5.n, 'w'
	from d d1, d d2, d d3, d d4, d d5
	union all select 1, 'dup'`

var DoltTransactionTests = []queries.TransactionTest{
	{
		Name: "a failed first write to dolt_ignore doesn't create it",
		SetUpScript: []string{
			"create table t (id int primary key)",
			"call dolt_commit('-Am', 'init')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "/* client a */ start transaction",
			},
			{
				Query:       "/* client a */ insert into dolt_ignore values ('a', true), ('a', false)",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "/* client a */ insert into t values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select table_name from dolt_status order by 1",
				Expected: []sql.Row{{"t"}},
			},
			{
				Query:    "/* client a */ insert into dolt_ignore values ('a', true)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select table_name from dolt_status order by 1",
				Expected: []sql.Row{{"dolt_ignore"}, {"t"}},
			},
			{
				Query: "/* client a */ commit",
			},
		},
	},
	{
		Name: "duplicate inserts, autocommit on",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:       "/* client b */ insert into t values (2, 2)",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
		},
	},
	{
		Name: "duplicate inserts, autocommit off",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ insert into t values (2, 2)",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent insert of the same key, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "duplicate inserts, autocommit off, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "conflicting inserts",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ insert into t values (2, 3)",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent insert of the same key, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{ // client b gets a rollback after failed commit, so gets a new tx
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:          "/* client b */ insert into t values (2, 3)",
				ExpectedErrStr: "duplicate primary key given: [2]",
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "conflicting inserts, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t values (2, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:          "/* client b */ commit",
				ExpectedErrStr: sql.ErrLockDeadlock.New(dsess.ErrRetryTransaction.Error()).Error(),
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{ // client b gets a rollback after failed commit, so gets a new tx
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:          "/* client b */ insert into t values (2, 3)",
				ExpectedErrStr: "duplicate primary key given: [2]",
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "duplicate updates, autocommit on",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "/* client a */ update t set y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 1,
					},
				}}},
			},
			{
				Query: "/* client b */ update t set y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(0),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 0,
					},
				}}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 2}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 2}, {2, 2}},
			},
		},
	},
	{
		Name: "duplicate updates, autocommit off",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 1,
					},
				}}},
			},
			{
				Query:            "/* client b */ update t set y = 2",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent update, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 2}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 2}, {2, 2}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "duplicate updates, autocommit off, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 1,
					},
				}}},
			},
			{
				Query: "/* client b */ update t set y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 2}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 2}, {2, 2}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "conflicting updates",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 3",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(2),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 2,
					},
				}}},
			},
			{
				Query:            "/* client b */ update t set y = 4",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent update, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 3}, {2, 3}},
			},
			{ // client b got rolled back when its commit failed, so it sees the same values as client a
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 3}, {2, 3}},
			},
			{
				Query:    "/* client b */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 3}, {2, 3}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "conflicting updates, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 3",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(2),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 2,
					},
				}}},
			},
			{
				Query: "/* client b */ update t set y = 4",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(2),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 2,
					},
				}}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:          "/* client b */ commit",
				ExpectedErrStr: sql.ErrLockDeadlock.New(dsess.ErrRetryTransaction.Error()).Error(),
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 3}, {2, 3}},
			},
			{ // client b got rolled back when its commit failed, so it sees the same values as client a
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 3}, {2, 3}},
			},
			{
				Query:    "/* client b */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 3}, {2, 3}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "non overlapping updates (diff rows)",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 3 where x = 1",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query: "/* client b */ update t set y = 4 where x = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 3}, {2, 4}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 3}, {2, 4}},
			},
		},
	},
	{
		Name: "non overlapping updates (diff cols)",
		SetUpScript: []string{
			"create table t (x int primary key, y int, z int)",
			"insert into t values (1, 1, 1), (2, 2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 1,
					},
				}}},
			},
			{
				Query:            "/* client b */ update t set z = 3",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent update, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 2, 1}, {2, 2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 2, 1}, {2, 2, 2}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "non overlapping updates (diff cols), row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (x int primary key, y int, z int)",
			"insert into t values (1, 1, 1), (2, 2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 1,
					},
				}}},
			},
			{
				Query: "/* client b */ update t set z = 3",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(2),
					Info: plan.UpdateInfo{
						Matched: 2,
						Updated: 2,
					},
				}}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 2, 3}, {2, 2, 3}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 2, 3}, {2, 2, 3}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "duplicate deletes, autocommit on",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ delete from t where y = 2",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ delete from t where y = 2",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name: "duplicate deletes, autocommit off",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ delete from t where y = 2",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ delete from t where y = 2",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent delete, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "duplicate deletes, autocommit off, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ delete from t where y = 2",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ delete from t where y = 2",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "non overlapping deletes",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2), (3, 3)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ delete from t where y = 2",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ delete from t where y = 3",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name: "conflicting delete and update",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 3 where y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:            "/* client b */ delete from t where y = 2",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent update, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 3}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 3}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "conflicting delete and update, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 3 where y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "/* client b */ delete from t where y = 2",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:          "/* client b */ commit",
				ExpectedErrStr: sql.ErrLockDeadlock.New(dsess.ErrRetryTransaction.Error()).Error(),
			},
			{
				Query:    "/* client b */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 3}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 3}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "delete in one client, insert into another",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ delete from t where y = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ delete from t",
				ExpectedBlocking: true,
				Expected:         []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ insert into t values (1,1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "delete in one client, insert into another, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ delete from t where y = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ delete from t",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client b */ insert into t values (1,1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "multiple client edit session",
		SetUpScript: []string{
			"create table t (x int primary key, y int, z int)",
			"insert into t values (1, 1, 1), (2, 2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client c */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 3 where y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "/* client b */ delete from t where y = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client c */ update t set z = 4 where y = 2",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent update, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 2}},
			},
			{
				Query:    "/* client c */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 2}},
			},
			{
				Query:    "/* client c */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 2}},
			},
			{
				Query:    "/* client c */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 2}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "multiple client edit session, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (x int primary key, y int, z int)",
			"insert into t values (1, 1, 1), (2, 2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client c */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update t set y = 3 where y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "/* client b */ delete from t where y = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "/* client c */ update t set z = 4 where y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 2}},
			},
			{
				Query:    "/* client c */ select * from t order by x",
				Expected: []sql.Row{{1, 1, 1}, {2, 2, 4}},
			},
			{
				Query:    "/* client c */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 4}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 4}},
			},
			{
				Query:    "/* client c */ select * from t order by x",
				Expected: []sql.Row{{2, 3, 4}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "edits from different clients to table with out of order primary key set",
		SetUpScript: []string{
			"create table test (x int, y int, z int, primary key(z, y))",
			"insert into test values (1, 1, 1), (2, 2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update test set y = 3 where y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:          "/* client b */ update test set y = 5 where y = 2",
				ExpectedErrStr: "serialization failure: could not serialize access due to concurrent update, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from test order by x",
				Expected: []sql.Row{{1, 1, 1}, {2, 3, 2}},
			},
			{
				Query:    "/* client b */ select * from test order by x",
				Expected: []sql.Row{{1, 1, 1}, {2, 3, 2}},
			},
			{
				Query:       "/* client b */ insert into test values (4,3,2)",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "edits from different clients to table with out of order primary key set, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table test (x int, y int, z int, primary key(z, y))",
			"insert into test values (1, 1, 1), (2, 2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ update test set y = 3 where y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query: "/* client b */ update test set y = 5 where y = 2",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: uint64(1),
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from test order by x",
				Expected: []sql.Row{{1, 1, 1}, {2, 3, 2}, {2, 5, 2}},
			},
			{
				Query:    "/* client b */ select * from test order by x",
				Expected: []sql.Row{{1, 1, 1}, {2, 3, 2}, {2, 5, 2}},
			},
			{
				Query:       "/* client b */ insert into test values (4,3,2)",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/7956
		Name: "Merge unresolved FKs after resolved FKs were committed",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ SET @@foreign_key_checks=0;",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ SET @@autocommit=0;",
				SkipResultsCheck: true,
			},
			{
				// Create a table for the FK to reference
				Query:    "/* client a */ CREATE TABLE ref (id varchar(100) PRIMARY KEY, status int);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// Create a table with an FK
				Query:    "/* client a */ CREATE TABLE t (id int, ref_id varchar(100), FOREIGN KEY (ref_id) REFERENCES ref(id));",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				// Turn @@foreign_key_checks back on in client a
				Query:    "/* client a */ SET @@foreign_key_checks=1;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// Reference the table with an unresolved FK, so that it gets loaded and resolved
				Query:    "/* client a */ UPDATE t SET ref_id = 42 where ref_id > 100000;",
				Expected: []sql.Row{{types.OkResult{Info: plan.UpdateInfo{}}}},
			},
			{
				// Make any change in client b's session
				Query:    "/* client b */ create table foo (i int);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				// Client a still has an unresolved FK at this point
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				// Assert that client a can see the schema with the foreign key constraints still present
				Query:    "/* client a */ show create table t;",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n  `id` int,\n  `ref_id` varchar(100),\n  KEY `ref_id` (`ref_id`),\n  CONSTRAINT `t_ibfk_1` FOREIGN KEY (`ref_id`) REFERENCES `ref` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
			{
				// Assert that client b can see the schema with the foreign key constraints still present
				Query:    "/* client b */ show create table t;",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n  `id` int,\n  `ref_id` varchar(100),\n  KEY `ref_id` (`ref_id`),\n  CONSTRAINT `t_ibfk_1` FOREIGN KEY (`ref_id`) REFERENCES `ref` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name:        "TRANSACTION ISOLATION READ-COMMITTED does not break AUTOCOMMIT=OFF",
		SetUpScript: []string{},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ set session transaction isolation level read committed",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set autocommit = off",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select @@transaction_isolation, @@autocommit",
				Expected: []sql.Row{{"READ-COMMITTED", 0}},
			},
			{
				Query:            "/* client a */ savepoint abc",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ release savepoint abc",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "non-ff commit merge with multiple indexes on a column",
		SetUpScript: []string{
			"create table t1 (pk int primary key, val int)",
			"create index i1 on t1 (val)",
			"alter table t1 add unique key u1 (val)",
			"insert into t1 values (1, 1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = off",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ set autocommit = off",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ insert into t1 values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t1 values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select * from t1 order by pk",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
		},
	},
	{
		// Regression test: a database created by one session after another session's transaction has already begun
		// must still be usable in that already-open transaction. The transaction's start-point snapshot is taken when
		// it begins and does not include the later-created database, so resolving it used to fail with
		// "could not resolve initial root for database newdb". We now lazily register the database into the
		// transaction on first reference (see DoltSession.addDB / DoltTransaction.AddDb). This reproduces the race hit
		// when many databases are created concurrently and then queried concurrently across sessions.
		Name:        "database created by another session is usable in an already-open transaction",
		SetUpScript: []string{},
		Assertions: []queries.ScriptTestAssertion{
			{
				// client a opens a transaction; its snapshot predates newdb's existence
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				// client b creates and populates newdb, registering it in the shared provider
				Query:            "/* client b */ create database newdb",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ use newdb",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ create table t (x int primary key)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ insert into t values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// client a references newdb inside its already-open transaction; previously errored on initial root
				Query:            "/* client a */ use newdb",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		// The failing statement writes more edits than a table writer buffers, so part of it is flushed.
		Name: "failed statement that flushed is rolled back",
		SetUpScript: []string{
			"create table d (n int primary key)",
			"insert into d values (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)",
			"create table t (a int primary key, b varchar(10), key ib (b))",
			"insert into t values (1, 'base')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ " + insertManyRowsThenDuplicateKey,
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "/* client a */ insert into t values (3, 'x')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select count(*) from t",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "/* client b */ select a, b from t order by a",
				Expected: []sql.Row{{1, "base"}, {3, "x"}},
			},
			{
				// served by the secondary index
				Query:    "/* client b */ select count(*) from t where b >= ''",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "/* client b */ select count(*) from t where b = 'w'",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		// The failing statement writes more edits than a table writer buffers, so part of it is flushed.
		Name: "failed statement that flushed is rolled back, autocommit off",
		SetUpScript: []string{
			"create table d (n int primary key)",
			"insert into d values (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)",
			"create table t (a int primary key, b varchar(10), key ib (b))",
			"insert into t values (1, 'base')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = 0",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ " + insertManyRowsThenDuplicateKey,
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "/* client a */ insert into t values (3, 'x')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select count(*) from t",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "/* client b */ select a, b from t order by a",
				Expected: []sql.Row{{1, "base"}, {3, "x"}},
			},
			{
				// served by the secondary index
				Query:    "/* client b */ select count(*) from t where b >= ''",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "/* client b */ select count(*) from t where b = 'w'",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		// Edits from completed statements are materialized into the working set lazily, when the session reads it.
		Name: "edits from earlier statements are visible later in the transaction",
		SetUpScript: []string{
			"create table t (x int primary key, y int, key (y))",
			"insert into t values (1, 1)",
			"call dolt_commit('-Am', 'create t')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = 0",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ update t set y = 10 where x = 1",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "/* client a */ insert into t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from t where y = 10",
				Expected: []sql.Row{{1, 10}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 10}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ insert into t values (4, 4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select table_name, staged, status from dolt_status",
				Expected: []sql.Row{{"t", byte(0), "modified"}},
			},
			{
				Query:    "/* client a */ select to_x, diff_type from dolt_diff_t where to_commit = 'WORKING' order by to_x",
				Expected: []sql.Row{{1, "modified"}, {2, "added"}, {3, "added"}, {4, "added"}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client a */ insert into t values (5, 5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 10}, {2, 2}, {3, 3}, {4, 4}, {5, 5}},
			},
		},
	},
	{
		Name: "a failed statement discards only its own edits",
		SetUpScript: []string{
			"create table t (x int primary key, y int, unique key (y))",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = 0",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ insert into t values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:       "/* client a */ insert into t values (2, 2), (3, 1)",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:    "/* client a */ insert into t values (4, 4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:       "/* client a */ insert into t values (5, 5), (4, 6)",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {4, 4}},
			},
		},
	},
	{
		Name: "a failed statement with many edits discards only its own edits",
		SetUpScript: []string{
			"create table digits (d int primary key)",
			"insert into digits values (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)",
			"create table t (x int primary key)",
			"insert into t values (-1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = 0",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ insert into t values (-2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// enough rows to flush pending edits within the statement before it fails
				Query:       "/* client a */ insert into t select a.d + b.d*10 + c.d*100 + d.d*1000 + e.d*10000 from digits a, digits b, digits c, digits d, digits e union all select -1",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "/* client a */ insert into t values (-3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select count(*) from t",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{-3}, {-2}, {-1}},
			},
		},
	},
	{
		Name: "rollback and savepoints discard pending edits",
		SetUpScript: []string{
			"create table t (x int primary key auto_increment, y int)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = 0",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ insert into t (y) values (1)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 1}}},
			},
			{
				Query:    "/* client a */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t (y) values (2)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 2}}},
			},
			{
				Query:    "/* client a */ savepoint s1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t (y) values (3)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 3}}},
			},
			{
				Query:    "/* client a */ rollback to savepoint s1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t (y) values (4)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 4}}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}},
			},
		},
	},
	{
		// Edits are only materialized into the working set when the transaction commits, or when a query reads the whole
		// working set. Until then, reads of edited tables are served from the edits themselves.
		Name: "reads of pending edits don't materialize them",
		SetUpScript: []string{
			"create table t (x int primary key, y int, z varchar(20), key (y), unique key (z))",
			"create table k (a int, b int, key (b))",
			"create table p (id int primary key)",
			"create table c (id int primary key, pid int, foreign key (pid) references p(id) on delete cascade)",
			"create table ai (id int primary key auto_increment, v int)",
			"create table log (msg varchar(50))",
			"create trigger trg after insert on ai for each row insert into log values (concat('ai ', new.v))",
			"insert into t values (1, 1, 'one'), (5, 5, 'five')",
			"insert into p values (1)",
			"call dolt_commit('-Am', 'init')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = 0",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ set @working = @@mydb_working",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2, 'two'), (3, 3, 'three')",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client a */ insert into k values (2, 2), (2, 2), (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "/* client a */ insert into p values (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into c values (1, 2), (2, 1)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client a */ update t set y = 10 where x = 1",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "/* client a */ delete from t where y = 5",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ update t set z = 'uno' where z = 'one'",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				// joins
				Query:    "/* client a */ select t.x, k.a from t join k on t.y = k.b order by t.x, k.a",
				Expected: []sql.Row{{2, 2}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ select /*+ LOOKUP_JOIN(c, p) */ c.id, p.id from c join p on c.pid = p.id order by c.id",
				Expected: []sql.Row{{1, 2}, {2, 1}},
			},
			{
				Query:    "/* client a */ select /*+ MERGE_JOIN(c, p) */ c.id, p.id from c join p on c.pid = p.id order by c.id",
				Expected: []sql.Row{{1, 2}, {2, 1}},
			},
			{
				// table scans, and primary and secondary index lookups
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 10, "uno"}, {2, 2, "two"}, {3, 3, "three"}},
			},
			{
				Query:    "/* client a */ select * from t where x = 2",
				Expected: []sql.Row{{2, 2, "two"}},
			},
			{
				Query:    "/* client a */ select * from t where x > 1 order by x desc",
				Expected: []sql.Row{{3, 3, "three"}, {2, 2, "two"}},
			},
			{
				Query:    "/* client a */ select y from t where y >= 3 order by y",
				Expected: []sql.Row{{3}, {10}},
			},
			{
				Query:    "/* client a */ select x, z from t where y = 10",
				Expected: []sql.Row{{1, "uno"}},
			},
			{
				Query:    "/* client a */ select x from t where z = 'uno'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ select x from t where z = 'one'",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select x from t where y = 5",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select y from t order by y desc limit 1",
				Expected: []sql.Row{{10}},
			},
			{
				Query:    "/* client a */ select count(*) from t",
				Expected: []sql.Row{{3}},
			},
			{
				// keyless tables
				Query:    "/* client a */ select * from k order by a, b",
				Expected: []sql.Row{{2, 2}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ select a from k where b = 2",
				Expected: []sql.Row{{2}, {2}},
			},
			{
				Query:    "/* client a */ delete from k where b = 3",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select count(*) from k",
				Expected: []sql.Row{{2}},
			},
			{
				// constraints are checked against pending edits
				Query:       "/* client a */ insert into t values (4, 4, 'two')",
				ExpectedErr: sql.ErrUniqueKeyViolation,
			},
			{
				Query:       "/* client a */ insert into t values (2, 4, 'four')",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:       "/* client a */ insert into c values (3, 3)",
				ExpectedErr: sql.ErrForeignKeyChildViolation,
			},
			{
				Query:    "/* client a */ delete from p where id = 2",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from c",
				Expected: []sql.Row{{2, 1}},
			},
			{
				// a statement reads the tables it writes as of its start
				Query:    "/* client a */ insert into t select x + 10, y + 10, concat(z, '!') from t",
				Expected: []sql.Row{{types.NewOkResult(3)}},
			},
			{
				Query:    "/* client a */ select x from t order by x",
				Expected: []sql.Row{{1}, {2}, {3}, {11}, {12}, {13}},
			},
			{
				Query:    "/* client a */ update t set y = y + 1 where x > 10",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 3, Info: plan.UpdateInfo{Matched: 3, Updated: 3}}}},
			},
			{
				Query:    "/* client a */ select sum(y) from t",
				Expected: []sql.Row{{float64(10 + 2 + 3 + 21 + 13 + 14)}},
			},
			{
				Query:    "/* client a */ select @@mydb_working = @working",
				Expected: []sql.Row{{true}},
			},
			{
				// triggers and auto increment. Statements that fire triggers create a savepoint, which materializes
				// pending edits.
				Query:    "/* client a */ insert into ai (v) values (7), (8)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 2, InsertID: 1}}},
			},
			{
				Query:    "/* client a */ insert into ai (v) values (9)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 3}}},
			},
			{
				Query:    "/* client a */ select * from ai order by id",
				Expected: []sql.Row{{1, 7}, {2, 8}, {3, 9}},
			},
			{
				Query:    "/* client a */ select * from log order by msg",
				Expected: []sql.Row{{"ai 7"}, {"ai 8"}, {"ai 9"}},
			},
			{
				Query:    "/* client a */ set @working = @@mydb_working",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1, "one"}, {5, 5, "five"}},
			},
			{
				// system tables computed from the working set materialize it
				Query:    "/* client a */ select table_name, status from dolt_status order by table_name",
				Expected: []sql.Row{{"ai", "modified"}, {"c", "modified"}, {"k", "modified"}, {"log", "modified"}, {"t", "modified"}},
			},
			{
				Query:    "/* client a */ select @@mydb_working = @working",
				Expected: []sql.Row{{false}},
			},
			{
				Query:    "/* client a */ set @working = @@mydb_working",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ insert into t values (20, 20, 'twenty')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select count(*) from t where y = 20",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ select @@mydb_working = @working",
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select x, y, z from t order by x",
				Expected: []sql.Row{{1, 10, "uno"}, {2, 2, "two"}, {3, 3, "three"}, {11, 21, "uno!"}, {12, 13, "two!"}, {13, 14, "three!"}, {20, 20, "twenty"}},
			},
			{
				Query:    "/* client b */ select count(*) from k",
				Expected: []sql.Row{{2}},
			},
		},
	},
	{
		Name: "savepoints and rollbacks with pending edits",
		SetUpScript: []string{
			"create table t (x int primary key, y int, key (y))",
			"create table log (msg varchar(50) primary key)",
			"create table k (a int, b int, key (b))",
			"create table u (id int primary key)",
			"create trigger trg after insert on t for each row insert into log values (concat('t ', new.y))",
			"insert into t values (1, 1)",
			"call dolt_commit('-Am', 'init')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = 0",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into k values (1, 1), (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				// the trigger fails, so the statement is rolled back to the savepoint made for it
				Query:       "/* client a */ insert into t values (3, 3), (4, 2)",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client a */ select * from log order by msg",
				Expected: []sql.Row{{"t 1"}, {"t 2"}},
			},
			{
				Query:    "/* client a */ insert into t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from t where y = 3",
				Expected: []sql.Row{{3, 3}},
			},
			{
				Query:    "/* client a */ savepoint s1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (5, 5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ delete from k where b = 1",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client a */ insert into k values (9, 9)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ rollback to savepoint s1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ select * from k",
				Expected: []sql.Row{{1, 1}, {1, 1}},
			},
			{
				Query:    "/* client a */ select * from log order by msg",
				Expected: []sql.Row{{"t 1"}, {"t 2"}, {"t 3"}},
			},
			{
				// edits materialized by a system table read after a savepoint are rolled back too
				Query:    "/* client a */ savepoint s2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (6, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select count(*) from dolt_status",
				Expected: []sql.Row{{3}},
			},
			{
				Query:    "/* client a */ insert into t values (7, 7)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ rollback to savepoint s2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select x from t order by x",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:    "/* client a */ select x from t where y > 2",
				Expected: []sql.Row{{3}},
			},
			{
				// as are tables first edited after a savepoint
				Query:    "/* client a */ savepoint s3",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into u values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into t values (8, 8)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select count(*) from u",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ rollback to savepoint s3",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select count(*) from u",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ insert into t values (9, 9)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {9, 9}},
			},
			{
				Query:    "/* client b */ select * from log order by msg",
				Expected: []sql.Row{{"t 1"}, {"t 2"}, {"t 3"}, {"t 9"}},
			},
			{
				Query:    "/* client b */ select * from k",
				Expected: []sql.Row{{1, 1}, {1, 1}},
			},
			{
				Query:    "/* client b */ select count(*) from u",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "commit changes to another branch after it's deleted",
		SetUpScript: []string{
			"create table t (pk int primary key)",
			"insert into t values (1)",
			"call dolt_commit('-Am', 'init')",
			"call dolt_branch('feature')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into `mydb/feature`.t values (3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ call dolt_branch('-d', 'feature')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "/* client a */ commit",
				ExpectedErrStr: "branch not found: cannot commit changes to deleted branch 'feature'",
			},
			{
				// The whole transaction rolled back, including its changes to main
				Query:    "/* client a */ select * from t",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client b */ select * from t",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client b */ select name from dolt_branches",
				Expected: []sql.Row{{"main"}},
			},
		},
	},
	{
		Name: "commit changes to the checked out branch after it's deleted",
		SetUpScript: []string{
			"create table t (pk int primary key)",
			"insert into t values (1)",
			"call dolt_commit('-Am', 'init')",
			"call dolt_branch('feature')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ call dolt_checkout('feature')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ call dolt_branch('-D', 'feature')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "/* client a */ commit",
				ExpectedErrStr: "branch not found: cannot commit changes to deleted branch 'feature'",
			},
			{
				Query:    "/* client b */ select name from dolt_branches",
				Expected: []sql.Row{{"main"}},
			},
		},
	},
	{
		Name: "commit changes to a branch after it's renamed",
		SetUpScript: []string{
			"create table t (pk int primary key)",
			"insert into t values (1)",
			"call dolt_commit('-Am', 'init')",
			"call dolt_branch('feature')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into `mydb/feature`.t values (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ call dolt_branch('-m', 'feature', 'renamed')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "/* client a */ commit",
				ExpectedErrStr: "branch not found: cannot commit changes to deleted branch 'feature'",
			},
			{
				Query:    "/* client b */ select * from `mydb/renamed`.t",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "delete a branch with uncommitted changes in the same session",
		SetUpScript: []string{
			"create table t (pk int primary key)",
			"insert into t values (1)",
			"call dolt_commit('-Am', 'init')",
			"call dolt_branch('feature')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into `mydb/feature`.t values (3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ call dolt_branch('-D', 'feature')",
				Expected: []sql.Row{{0}},
			},
			{
				// The changes to the deleted branch are discarded with it
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by pk",
				Expected: []sql.Row{{1}, {2}},
			},
		},
	},
	{
		Name: "dolt_commit changes to a branch after it's deleted",
		SetUpScript: []string{
			"create table t (pk int primary key)",
			"insert into t values (1)",
			"call dolt_commit('-Am', 'init')",
			"call dolt_branch('feature')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into `mydb/feature`.t values (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ call dolt_branch('-d', 'feature')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "/* client a */ call dolt_commit('--branch', 'feature', '-am', 'feature commit')",
				ExpectedErrStr: "branch not found",
			},
			{
				Query:          "/* client a */ commit",
				ExpectedErrStr: "branch not found: cannot commit changes to deleted branch 'feature'",
			},
			{
				Query:    "/* client b */ select name from dolt_branches",
				Expected: []sql.Row{{"main"}},
			},
		},
	},
}

var DoltConflictHandlingTests = []queries.TransactionTest{
	{
		Name: "default behavior (rollback on commit conflict)",
		SetUpScript: []string{
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'initial table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into test values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ insert into test values (1, 2)",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent insert of the same key, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{ // no conflicts, transaction got rolled back
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 1}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "default behavior (rollback on commit conflict), row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'initial table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into test values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into test values (1, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:          "/* client b */ commit",
				ExpectedErrStr: sql.ErrLockDeadlock.New(dsess.ErrRetryTransaction.Error()).Error(),
			},
			{ // no conflicts, transaction got rolled back
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 1}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "allow commit conflicts on, conflict on transaction commit",
		SetUpScript: []string{
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'initial table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off, dolt_allow_commit_conflicts = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ set autocommit = off, dolt_allow_commit_conflicts = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into test values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ insert into test values (1, 2)",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent insert of the same key, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{ // We see the merge value from a's commit here because we were rolled back and a new transaction begun
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 1}},
			},
			{ // no conflicts, transaction got rolled back
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "allow commit conflicts on, conflict on transaction commit, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'initial table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off, dolt_allow_commit_conflicts = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ set autocommit = off, dolt_allow_commit_conflicts = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into test values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into test values (1, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:          "/* client b */ commit",
				ExpectedErrStr: sql.ErrLockDeadlock.New(dsess.ErrRetryTransaction.Error()).Error(),
			},
			{ // We see the merge value from a's commit here because we were rolled back and a new transaction begun
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 1}},
			},
			{ // no conflicts, transaction got rolled back
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{0}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "force commit on, conflict on transaction commit (same as dolt_allow_commit_conflicts)",
		SetUpScript: []string{
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'initial table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off, dolt_force_transaction_commit = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ set autocommit = off, dolt_force_transaction_commit = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into test values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ insert into test values (1, 2)",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent insert of the same key, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{ // We see the merge value from a's commit here because we were rolled back and a new transaction begun
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 1}},
			},
			{ // no conflicts, transaction got rolled back
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "force commit on, conflict on transaction commit (same as dolt_allow_commit_conflicts), row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'initial table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off, dolt_force_transaction_commit = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ set autocommit = off, dolt_force_transaction_commit = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into test values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into test values (1, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:          "/* client b */ commit",
				ExpectedErrStr: sql.ErrLockDeadlock.New(dsess.ErrRetryTransaction.Error()).Error(),
			},
			{ // We see the merge value from a's commit here because we were rolled back and a new transaction begun
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 1}},
			},
			{ // no conflicts, transaction got rolled back
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{0}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "allow commit conflicts on, conflict on dolt_merge",
		SetUpScript: []string{
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'initial table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off, dolt_allow_commit_conflicts = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ set autocommit = off, dolt_allow_commit_conflicts = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into test values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ call dolt_checkout('-b', 'new-branch')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ call dolt_commit('-am', 'commit on main')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ insert into test values (1, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ call dolt_commit('-am', 'commit on new-branch')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select * from dolt_preview_merge_conflicts_summary('new-branch', 'main')",
				Expected: []sql.Row{{"test", uint64(1), uint64(0)}},
			},
			{
				Query:    "/* client b */ call dolt_merge('main')",
				Expected: []sql.Row{{"", 0, 1, "conflicts found"}},
			},
			{
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 2}},
			},
			{ // no error because of our session settings
				// TODO: we should also be able to commit this if the other client made a compatible change
				//  (has the same merge conflicts we do), but that's an error right now
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{ // TODO: it should be possible to do this without specifying a literal in the subselect, but it's not working
				Query: "/* client b */ update test t set val = (select their_val from dolt_conflicts_test where our_pk = 1) where pk = 1",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "/* client b */ delete from dolt_conflicts_test",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 1}},
			},
			{
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "force commit on, conflict on dolt_merge (same as dolt_allow_commit_conflicts)",
		SetUpScript: []string{
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'initial table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off, dolt_force_transaction_commit = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ set autocommit = off, dolt_force_transaction_commit = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into test values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ call dolt_checkout('-b', 'new-branch')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ call dolt_commit('-am', 'commit on main')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ insert into test values (1, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ call dolt_commit('-am', 'commit on new-branch')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select * from dolt_preview_merge_conflicts_summary('new-branch', 'main')",
				Expected: []sql.Row{{"test", uint64(1), uint64(0)}},
			},
			{
				Query:    "/* client b */ call dolt_merge('main')",
				Expected: []sql.Row{{"", 0, 1, "conflicts found"}},
			},
			{
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 2}},
			},
			{ // no error because of our session settings
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{ // TODO: it should be possible to do this without specifying a literal in the subselect, but it's not working
				Query: "/* client b */ update test t set val = (select their_val from dolt_conflicts_test where our_pk = 1) where pk = 1",
				Expected: []sql.Row{{types.OkResult{
					RowsAffected: 1,
					Info: plan.UpdateInfo{
						Matched: 1,
						Updated: 1,
					},
				}}},
			},
			{
				Query:    "/* client b */ delete from dolt_conflicts_test",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 1}},
			},
			{
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "allow commit conflicts off, conflict on dolt_merge",
		SetUpScript: []string{
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'initial table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into test values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ call dolt_checkout('-b', 'new-branch')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ call dolt_commit('-am', 'commit on main')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ insert into test values (1, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client b */ call dolt_commit('-am', 'commit on new-branch')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select * from dolt_preview_merge_conflicts_summary('new-branch', 'main')",
				Expected: []sql.Row{{"test", uint64(1), uint64(0)}},
			},
			{
				Query:    "/* client b */ call dolt_merge('main')",
				Expected: []sql.Row{{"", 0, 1, "conflicts found"}},
			},
			{
				Query:    "/* client b */ select count(*) from dolt_conflicts",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 2}},
			},
			{
				Query:    "/* client b */ insert into test values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:          "/* client b */ commit",
				ExpectedErrStr: dsess.ErrUnresolvedConflictsCommit.Error(),
			},
			{ // our transaction got rolled back, so we lose the above insert
				Query:    "/* client b */ select * from test order by 1",
				Expected: []sql.Row{{0, 0}, {1, 2}},
			},
		},
	},
	{
		Name: "pre-existing conflicts from a DOLT_MERGE allow non-conflicting concurrent writes",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY KEY, col1 int);",
			"CALL DOLT_ADD('.')",
			"CALL DOLT_COMMIT('-am', 'create table');",

			"CALL DOLT_CHECKOUT('-b', 'right');",
			"INSERT INTO t values (1, 100);",
			"CALL DOLT_COMMIT('-am', 'right edit');",

			"CALL DOLT_CHECKOUT('main');",
			"INSERT INTO t VALUES (1, 200);",
			"CALL DOLT_COMMIT('-am', 'left edit');",

			"SET dolt_allow_commit_conflicts = on;",
			"CALL DOLT_MERGE('right');",
			"SET dolt_allow_commit_conflicts = off;",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ SET @@autocommit=0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ SET @@autocommit=0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ SELECT base_pk, base_col1, our_pk, our_col1, their_pk, their_col1 from dolt_conflicts_t;",
				Expected: []sql.Row{{nil, nil, 1, 200, 1, 100}},
			},
			{
				Query:    "/* client b */ SELECT base_pk, base_col1, our_pk, our_col1, their_pk, their_col1 from dolt_conflicts_t;",
				Expected: []sql.Row{{nil, nil, 1, 200, 1, 100}},
			},
			// Non-conflicting concurrent inserts succeed without introducing new conflicts.
			{
				Query:    "/* client a */ INSERT into t VALUES (2, 2);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ INSERT into t VALUES (3, 3);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ SELECT * FROM t ORDER BY pk;",
				Expected: []sql.Row{{1, 200}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client b */ SELECT base_pk, base_col1, our_pk, our_col1, their_pk, their_col1 from dolt_conflicts_t;",
				Expected: []sql.Row{{nil, nil, 1, 200, 1, 100}},
			},
			// A concurrent write that introduces a NEW conflict must still be rejected.
			{
				Query:    "/* client a */ INSERT into t VALUES (4, 40);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ INSERT into t VALUES (4, 41);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:          "/* client b */ COMMIT;",
				ExpectedErrStr: sql.ErrLockDeadlock.New(dsess.ErrRetryTransaction.Error()).Error(),
			},
		},
	},
	{
		Name: "pre-existing data conflicts allow subsequent non-conflicting transactions but reject new conflicts",
		SetUpScript: []string{
			"CREATE TABLE t1 (pk int PRIMARY KEY, v int);",
			"CREATE TABLE t2 (pk int PRIMARY KEY, v int);",
			"CREATE TABLE t3 (pk int PRIMARY KEY, v int);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-am', 'init');",

			"CALL DOLT_CHECKOUT('-b', 'b1');",
			"INSERT INTO t1 VALUES (1, 10);",
			"CALL DOLT_COMMIT('-am', 'b1 edit');",

			"CALL DOLT_CHECKOUT('main');",
			"CALL DOLT_CHECKOUT('-b', 'b2');",
			"INSERT INTO t3 VALUES (1, 30);",
			"CALL DOLT_COMMIT('-am', 'b2 edit');",

			"CALL DOLT_CHECKOUT('main');",
			"INSERT INTO t1 VALUES (1, 20);",
			"INSERT INTO t3 VALUES (1, 40);",
			"CALL DOLT_COMMIT('-am', 'main edits');",

			"SET dolt_allow_commit_conflicts = on;",
			"CALL DOLT_MERGE('b1');",
			"SET dolt_allow_commit_conflicts = off;",
		},
		Assertions: []queries.ScriptTestAssertion{
			// Writing to an unrelated table succeeds with dolt_allow_commit_conflicts = off.
			{
				Query:    "/* client a */ INSERT INTO t2 VALUES (1, 100);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			// Writing a non-conflicting row to the conflicted table succeeds and keeps the conflict.
			{
				Query:    "/* client a */ INSERT INTO t1 VALUES (2, 200);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ SELECT count(*) FROM dolt_conflicts_t1;",
				Expected: []sql.Row{{1}},
			},
			// Force-committing persists the pre-existing conflict in HEAD (and sets dolt_force_transaction_commit = 1).
			{
				Query:            "/* client a */ CALL DOLT_COMMIT('-Am', 'force commit with conflict', '--force');",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ SET dolt_force_transaction_commit = off;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			// Subsequent dolt_commit without --force succeeds for an unrelated table change.
			{
				Query:    "/* client a */ INSERT INTO t2 VALUES (2, 200);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client a */ CALL DOLT_COMMIT('-Am', 'unrelated commit');",
				SkipResultsCheck: true,
			},
			// Introducing a NEW conflict in t3 is still rejected when dolt_allow_commit_conflicts = off.
			{
				Query:          "/* client a */ CALL DOLT_MERGE('b2');",
				ExpectedErrStr: dsess.ErrUnresolvedConflictsAutoCommit.Error(),
			},
			{
				Query:    "/* client a */ SELECT count(*) FROM dolt_conflicts_t3;",
				Expected: []sql.Row{{0}},
			},
			// Pre-existing conflict in t1 is still intact.
			{
				Query:    "/* client a */ SELECT count(*) FROM dolt_conflicts_t1;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "pre-existing constraint violations allow subsequent commits but reject newly introduced violations",
		SetUpScript: []string{
			"CREATE TABLE parent (pk int PRIMARY KEY);",
			"CREATE TABLE child (pk int PRIMARY KEY, parent_pk int, FOREIGN KEY (parent_pk) REFERENCES parent(pk));",
			"CREATE TABLE other (pk int PRIMARY KEY, v int);",
			"INSERT INTO parent VALUES (1), (2);",
			"CALL DOLT_ADD('.');",
			"CALL DOLT_COMMIT('-am', 'init');",

			"CALL DOLT_CHECKOUT('-b', 'b1');",
			"INSERT INTO child VALUES (1, 1);",
			"CALL DOLT_COMMIT('-am', 'add child 1');",

			"CALL DOLT_CHECKOUT('main');",
			"CALL DOLT_CHECKOUT('-b', 'b2');",
			"INSERT INTO child VALUES (2, 2);",
			"CALL DOLT_COMMIT('-am', 'add child 2');",

			"CALL DOLT_CHECKOUT('main');",
			"DELETE FROM parent WHERE pk IN (1, 2);",
			"CALL DOLT_COMMIT('-am', 'delete parents');",

			"SET dolt_force_transaction_commit = on;",
			"CALL DOLT_MERGE('b1');",
			"CALL DOLT_COMMIT('-Am', 'commit initial cv', '--force');",
			"SET dolt_force_transaction_commit = off;",
		},
		Assertions: []queries.ScriptTestAssertion{
			// Unrelated table write and dolt_commit succeed with dolt_force_transaction_commit = off.
			{
				Query:    "/* client a */ INSERT INTO other VALUES (1, 10);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client a */ CALL DOLT_COMMIT('-Am', 'unrelated change');",
				SkipResultsCheck: true,
			},
			// Pre-existing CV is preserved.
			{
				Query:    "/* client a */ SELECT count(*) FROM dolt_constraint_violations_child;",
				Expected: []sql.Row{{1}},
			},
			// Introducing a NEW constraint violation via merge is rejected.
			{
				Query: "/* client a */ CALL DOLT_MERGE('b2');",
				ExpectedErrStr: dsess.ErrUnresolvedConstraintViolationsCommit.Error() + dsess.ConstraintViolationsListPrefix +
					"\nType: Foreign Key Constraint Violation\n" +
					"\tForeignKey: child_ibfk_1,\n" +
					"\tTable: child,\n" +
					"\tReferencedTable: parent,\n" +
					"\tIndex: parent_pk,\n" +
					"\tReferencedIndex:  (2 row(s))",
			},
			// Transaction was rolled back, so only the pre-existing CV remains.
			{
				Query:    "/* client a */ SELECT count(*) FROM dolt_constraint_violations_child;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "transaction conflicts follows first-write-wins (a commits first)",
		SetUpScript: []string{
			"CREATE table t (pk int PRIMARY KEY, col1 int, INDEX col1_idx (col1));",
			"CREATE table keyless (col1 int);",
			"INSERT INTO t VALUES (1, 1);",
			"INSERT INTO keyless VALUES (1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ UPDATE t SET col1 = -100 where pk = 1;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:            "/* client b */ UPDATE t SET col1 = 100 where pk = 1;",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent update, try restarting transaction.",
			},
			{
				Query:    "/* client a */ INSERT into KEYLESS VALUES (1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ INSERT into KEYLESS VALUES (1), (1);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client b */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ SELECT * from t;",
				Expected: []sql.Row{{1, -100}},
			},
			{
				Query:    "/* client b */ SELECT * from keyless;",
				Expected: []sql.Row{{1}, {1}, {1}, {1}},
			},
			{
				Query:    "/* client b */ SELECT * from t where col1 = -100;",
				Expected: []sql.Row{{1, -100}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "transaction conflicts follows first-write-wins (a commits first), row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"CREATE table t (pk int PRIMARY KEY, col1 int, INDEX col1_idx (col1));",
			"CREATE table keyless (col1 int);",
			"INSERT INTO t VALUES (1, 1);",
			"INSERT INTO keyless VALUES (1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ UPDATE t SET col1 = -100 where pk = 1;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "/* client b */ UPDATE t SET col1 = 100 where pk = 1;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "/* client a */ INSERT into KEYLESS VALUES (1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ INSERT into KEYLESS VALUES (1), (1);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:       "/* client b */ COMMIT;",
				ExpectedErr: sql.ErrLockDeadlock,
			},
			{
				Query:    "/* client b */ SELECT * from t;",
				Expected: []sql.Row{{1, -100}},
			},
			{
				Query:    "/* client b */ SELECT * from keyless;",
				Expected: []sql.Row{{1}, {1}},
			},
			{
				Query:    "/* client b */ SELECT * from t where col1 = -100;",
				Expected: []sql.Row{{1, -100}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "transaction conflicts follows first-write-wins (b commits first)",
		SetUpScript: []string{
			"CREATE table t (pk int PRIMARY KEY, col1 int, INDEX col1_idx (col1));",
			"CREATE table keyless (col1 int);",
			"INSERT INTO t VALUES (1, 1);",
			"INSERT INTO keyless VALUES (1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ UPDATE t SET col1 = -100 where pk = 1;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:            "/* client b */ UPDATE t SET col1 = 100 where pk = 1;",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent update, try restarting transaction.",
			},
			{
				Query:    "/* client a */ INSERT into KEYLESS VALUES (1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ INSERT into KEYLESS VALUES (1), (1);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client b */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ SELECT * from t;",
				Expected: []sql.Row{{1, -100}},
			},
			{
				Query:    "/* client b */ SELECT * from keyless;",
				Expected: []sql.Row{{1}, {1}, {1}, {1}},
			},
			{
				Query:    "/* client b */ SELECT * from t where col1 = 100;",
				Expected: []sql.Row{},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "transaction conflicts follows first-write-wins (b commits first), row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"CREATE table t (pk int PRIMARY KEY, col1 int, INDEX col1_idx (col1));",
			"CREATE table keyless (col1 int);",
			"INSERT INTO t VALUES (1, 1);",
			"INSERT INTO keyless VALUES (1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ UPDATE t SET col1 = -100 where pk = 1;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "/* client b */ UPDATE t SET col1 = 100 where pk = 1;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "/* client a */ INSERT into KEYLESS VALUES (1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ INSERT into KEYLESS VALUES (1), (1);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client b */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:       "/* client a */ COMMIT;",
				ExpectedErr: sql.ErrLockDeadlock,
			},
			{
				Query:    "/* client b */ SELECT * from t;",
				Expected: []sql.Row{{1, 100}},
			},
			{
				Query:    "/* client b */ SELECT * from keyless;",
				Expected: []sql.Row{{1}, {1}, {1}},
			},
			{
				Query:    "/* client b */ SELECT * from t where col1 = 100;",
				Expected: []sql.Row{{1, 100}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
}

var DoltStoredProcedureTransactionTests = []queries.TransactionTest{
	{
		Name: "committed conflicts are seen by other sessions",
		SetUpScript: []string{
			"CREATE TABLE test (pk int primary key, val int)",
			"CALL DOLT_ADD('.')",
			"INSERT INTO test VALUES (0, 0)",
			"CALL DOLT_COMMIT('-a', '-m', 'Step 1');",
			"CALL DOLT_CHECKOUT('-b', 'feature-branch')",
			"INSERT INTO test VALUES (1, 1);",
			"UPDATE test SET val=1000 WHERE pk=0;",
			"CALL DOLT_COMMIT('-a', '-m', 'this is a normal commit');",
			"CALL DOLT_CHECKOUT('main');",
			"UPDATE test SET val=1001 WHERE pk=0;",
			"CALL DOLT_COMMIT('-a', '-m', 'update a value');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from dolt_preview_merge_conflicts_summary('main', 'feature-branch')",
				Expected: []sql.Row{{"test", uint64(1), uint64(0)}},
			},
			{
				Query:    "/* client a */ select * from dolt_preview_merge_conflicts_summary('main', 'feature-branch')",
				Expected: []sql.Row{{"test", uint64(1), uint64(0)}},
			},
			{
				Query:    "/* client a */ CALL DOLT_MERGE('feature-branch')",
				Expected: []sql.Row{{"", 0, 1, "conflicts found"}},
			},
			{
				Query:    "/* client a */ SELECT count(*) from dolt_conflicts_test",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client b */ SELECT count(*) from dolt_conflicts_test",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ set dolt_allow_commit_conflicts = 1",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ SELECT count(*) from dolt_conflicts_test",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ CALL DOLT_MERGE('--abort')",
				Expected: []sql.Row{{"", 0, 0, "merge aborted"}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ SET @@dolt_allow_commit_conflicts = 0",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ select * from dolt_preview_merge_conflicts_summary('main', 'feature-branch')",
				Expected: []sql.Row{{"test", uint64(1), uint64(0)}},
			},
			{
				Query:          "/* client a */ CALL DOLT_MERGE('feature-branch')",
				ExpectedErrStr: dsess.ErrUnresolvedConflictsAutoCommit.Error(),
			},
			{ // client rolled back on merge with conflicts
				Query:    "/* client a */ SELECT count(*) from dolt_conflicts_test",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ SELECT count(*) from dolt_conflicts_test",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "dolt_commit with one table, no merge conflict, no unstaged changes",
		SetUpScript: []string{
			"create table users (id int primary key, name varchar(32))",
			"insert into users values (1, 'tim'), (2, 'jim')",
			"call dolt_commit('-A', '-m', 'initial commit')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ update users set name = 'tim2' where name = 'tim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ update users set name = 'jim2' where name = 'jim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ call dolt_commit('-A', '-m', 'update tim')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_commit('-A', '-m', 'update jim')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select count(*) from dolt_status", // clean working set
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client b */ select count(*) from dolt_status", // clean working set
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ select * from users order by id",
				Expected: []sql.Row{{1, "tim2"}, {2, "jim2"}},
			},
			{
				Query:    "/* client b */ select * from users order by id",
				Expected: []sql.Row{{1, "tim2"}, {2, "jim2"}},
			},
		},
	},
	{
		Name: "mix of dolt_commit and normal commit",
		SetUpScript: []string{
			"create table users (id int primary key, name varchar(32))",
			"insert into users values (1, 'tim'), (2, 'jim')",
			"call dolt_commit('-A', '-m', 'initial commit')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ update users set name = 'tim2' where name = 'tim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ update users set name = 'jim2' where name = 'jim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_commit('-A', '-m', 'update jim')",
				SkipResultsCheck: true,
			},
			{
				// dirty working set: client a's changes were not committed to head
				Query:    "/* client a */ select * from dolt_status",
				Expected: []sql.Row{{"users", byte(0), "modified"}},
			},
			{
				// dirty working set: client a's changes were not committed to head, but are visible to client b
				Query:    "/* client b */ select * from dolt_status",
				Expected: []sql.Row{{"users", byte(0), "modified"}},
			},
			{
				Query:    "/* client a */ select * from users order by id",
				Expected: []sql.Row{{1, "tim2"}, {2, "jim2"}},
			},
			{
				Query:    "/* client b */ select * from users order by id",
				Expected: []sql.Row{{1, "tim2"}, {2, "jim2"}},
			},
			{
				// changes from client a are in the working set, but not in HEAD
				Query: "/* client a */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'WORKING', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim", "tim2"},
				},
			},
			{
				Query: "/* client b */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'WORKING', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim", "tim2"},
				},
			},
		},
	},
	{
		Name: "staged change in working set",
		SetUpScript: []string{
			"create table users (id int primary key, name varchar(32))",
			"insert into users values (1, 'tim'), (2, 'jim')",
			"call dolt_commit('-A', '-m', 'initial commit')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ update users set name = 'tim2' where name = 'tim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ update users set name = 'jim2' where name = 'jim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ call dolt_add('users')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_add('users')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from users order by id",
				Expected: []sql.Row{{1, "tim2"}, {2, "jim2"}},
			},
			{
				Query:    "/* client b */ select * from users order by id",
				Expected: []sql.Row{{1, "tim2"}, {2, "jim2"}},
			},
			{
				// dirty working set: modifications are staged
				Query: "/* client a */ select * from dolt_status",
				Expected: []sql.Row{
					{"users", byte(1), "modified"},
				},
			},
			{
				// dirty working set: modifications are staged
				Query: "/* client b */ select * from dolt_status",
				Expected: []sql.Row{
					{"users", byte(1), "modified"},
				},
			},
			{
				// staged changes include changes from both A and B
				Query: "/* client a */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'STAGED', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim", "tim2"},
					{2, 2, "jim", "jim2"},
				},
			},
			{
				// staged changes include changes from both A and B
				Query: "/* client a */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'STAGED', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim", "tim2"},
					{2, 2, "jim", "jim2"},
				},
			},
		},
	},
	{
		Name: "staged and unstaged changes in working set",
		SetUpScript: []string{
			"create table users (id int primary key, name varchar(32))",
			"insert into users values (1, 'tim'), (2, 'jim')",
			"call dolt_commit('-A', '-m', 'initial commit')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ update users set name = 'tim2' where name = 'tim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ update users set name = 'jim2' where name = 'jim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ call dolt_add('users')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_add('users')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ update users set name = 'tim3' where name = 'tim2'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ update users set name = 'jim3' where name = 'jim2'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from users order by id",
				Expected: []sql.Row{{1, "tim3"}, {2, "jim3"}},
			},
			{
				Query:    "/* client b */ select * from users order by id",
				Expected: []sql.Row{{1, "tim3"}, {2, "jim3"}},
			},
			{
				// dirty working set: modifications are staged and unstaged
				Query: "/* client a */ select * from dolt_status",
				Expected: []sql.Row{
					{"users", byte(1), "modified"},
					{"users", byte(0), "modified"},
				},
			},
			{
				// dirty working set: modifications are staged and unstaged
				Query: "/* client b */ select * from dolt_status",
				Expected: []sql.Row{
					{"users", byte(1), "modified"},
					{"users", byte(0), "modified"},
				},
			},
			{
				// staged changes include changes from both A and B at staged revision of data
				Query: "/* client a */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'STAGED', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim", "tim2"},
					{2, 2, "jim", "jim2"},
				},
			},
			{
				// staged changes include changes from both A and B at staged revision of data
				Query: "/* client a */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'STAGED', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim", "tim2"},
					{2, 2, "jim", "jim2"},
				},
			},
			{
				// working changes include changes from both A and B at working revision of data
				Query: "/* client a */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'WORKING', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim", "tim3"},
					{2, 2, "jim", "jim3"},
				},
			},
			{
				// working changes include changes from both A and B at working revision of data
				Query: "/* client a */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'WORKING', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim", "tim3"},
					{2, 2, "jim", "jim3"},
				},
			},
			{
				Query: "/* client a */ select from_id, to_id, from_name, to_name from dolt_diff('STAGED', 'WORKING', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim2", "tim3"},
					{2, 2, "jim2", "jim3"},
				},
			},
			{
				Query: "/* client a */ select from_id, to_id, from_name, to_name from dolt_diff('STAGED', 'WORKING', 'users') order by from_id, to_id",
				Expected: []sql.Row{
					{1, 1, "tim2", "tim3"},
					{2, 2, "jim2", "jim3"},
				},
			},
		},
	},
	{
		Name: "staged changes in working set, dolt_add and dolt_commit on top of it",
		SetUpScript: []string{
			"create table users (id int primary key, name varchar(32))",
			"insert into users values (1, 'tim'), (2, 'jim')",
			"call dolt_commit('-A', '-m', 'initial commit')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ update users set name = 'tim2' where name = 'tim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ update users set name = 'jim2' where name = 'jim'",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ call dolt_add('users')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_add('users')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select * from users order by id",
				Expected: []sql.Row{{1, "tim"}, {2, "jim2"}},
			},
			{
				Query:            "/* client b */ call dolt_commit('-m', 'jim2 commit')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select * from users order by id",
				Expected: []sql.Row{{1, "tim2"}, {2, "jim2"}},
			},
			{
				Query:    "/* client b */ select * from users as of 'HEAD' order by id",
				Expected: []sql.Row{{1, "tim2"}, {2, "jim2"}},
			},
			{
				Query:    "/* client b */ select * from dolt_status",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'STAGED', 'users') order by from_id, to_id",
				Expected: []sql.Row{},
			},
			{
				// staged changes include changes from both A and B at staged revision of data
				Query:    "/* client b */ select from_id, to_id, from_name, to_name from dolt_diff('HEAD', 'WORKING', 'users') order by from_id, to_id",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "call dolt_commit commits staged stuff, merges with working set and branch head",
		SetUpScript: []string{
			"create table t1 (id int primary key, val int)",
			"create table t2 (id int primary key, val int)",
			"insert into t1 values (1, 1), (2, 2)",
			"insert into t2 values (1, 1), (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ call dolt_add('t1')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:            "/* client a */ call dolt_commit('-m', 'initial commit of t1')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t1 values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t1 values (4, 4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into t2 values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t2 values (4, 4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ call dolt_add('t1')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client b */ call dolt_add('t1')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ insert into t1 values (5, 5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t1 values (6, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client c */ insert into t2 values (6, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client a */ call dolt_commit('-m', 'add 3 to t1')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t2 order by id asc",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {6, 6}},
			},
			{
				Query:    "/* client a */ select * from t1 order by id asc",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {5, 5}},
			},
			{
				Query:    "/* client a */ select * from t1 as of 'HEAD' order by id asc",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:            "/* client b */ call dolt_commit('-m', 'add 4 to t1')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select * from t2 order by id asc",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}, {6, 6}},
			},
			{
				Query:    "/* client b */ select * from t1 order by id asc",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5}, {6, 6}},
			},
			{
				Query:    "/* client b */ select * from t1 as of 'HEAD' order by id asc",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}},
			},
			{
				// working set has t2 new, t1 modified, nothing staged
				Query: "/* client a */ select * from dolt_status",
				Expected: []sql.Row{
					{"t2", byte(0), "new table"},
					{"t1", byte(0), "modified"},
				},
			},
			{
				// working set has t2 new, t1 modified, nothing staged
				Query: "/* client b */ select * from dolt_status",
				Expected: []sql.Row{
					{"t2", byte(0), "new table"},
					{"t1", byte(0), "modified"},
				},
			},
			{
				// client a has a stale view of t1 from before the commit, so it's missing the row with 4 in its session's working set
				Query: "/* client a */ select from_id, to_id, from_val, to_val from dolt_diff('HEAD', 'WORKING', 't1') order by from_id",
				Expected: []sql.Row{
					{nil, 5, nil, 5},
					{4, nil, 4, nil},
				},
			},
			{
				Query: "/* client b */ select from_id, to_id, from_val, to_val from dolt_diff('HEAD', 'WORKING', 't1') order by from_id",
				Expected: []sql.Row{
					{nil, 5, nil, 5},
					{nil, 6, nil, 6},
				},
			},
		},
	},
	// See https://github.com/dolthub/dolt/issues/9072
	{
		Name: "amend commit in transaction fails when another client merges into the branch",
		SetUpScript: []string{
			"create table test (pk int primary key, val varchar(30))",
			"call dolt_add('.')",
			"insert into test values (1, 'initial'), (2, 'second')",
			"call dolt_commit('-a', '-m', 'initial commit')",
			"call dolt_checkout('-b', 'side')",
			"insert into test values (100, 'side work')",
			"call dolt_commit('-a', '-m', 'side work')",
			"call dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ update test set val = 'stale change' where pk = 1",
				Expected: []sql.Row{{queries.NewUpdateResult(1, 1)}},
			},
			{
				Query:            "/* client b */ call dolt_merge('--no-ff', 'side')",
				ExpectedBlocking: true,
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select hashof('HEAD') = hashof('main')",
				Expected: []sql.Row{{true}},
			},
			{
				Query:            "/* client a */ call dolt_commit('-a', '--amend', '-m', 'stale amend')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ select message from dolt_log limit 1",
				// The merge commit survives as the branch head
				Expected: []sql.Row{{"Merge branch 'side' into main"}},
			},
			{
				Query:    "/* client a */ select count(*) from dolt_log where message = 'stale amend'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ select val from test where pk = 1",
				Expected: []sql.Row{{"stale change"}},
			},
			{
				Query:    "/* client a */ select val from test where pk = 100",
				Expected: []sql.Row{{"side work"}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "amend commit in transaction fails when another client merges into the branch, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table test (pk int primary key, val varchar(30))",
			"call dolt_add('.')",
			"insert into test values (1, 'initial'), (2, 'second')",
			"call dolt_commit('-a', '-m', 'initial commit')",
			"call dolt_checkout('-b', 'side')",
			"insert into test values (100, 'side work')",
			"call dolt_commit('-a', '-m', 'side work')",
			"call dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ update test set val = 'stale change' where pk = 1",
				Expected: []sql.Row{{queries.NewUpdateResult(1, 1)}},
			},
			{
				Query:    "/* client b */ call dolt_merge('--no-ff', 'side')",
				Expected: []sql.Row{{doltCommit, 0, 0, "merge successful"}},
			},
			{
				Query: "/* client a */ select hashof('HEAD') = hashof('main')",
				// The transaction still sees its snapshot head even though the branch ref has moved
				Expected: []sql.Row{{false}},
			},
			{
				Query:       "/* client a */ call dolt_commit('-a', '--amend', '-m', 'stale amend')",
				ExpectedErr: sql.ErrLockDeadlock,
			},
			{
				Query:    "/* client a */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client a */ select message from dolt_log limit 1",
				// The merge commit survives as the branch head
				Expected: []sql.Row{{"Merge branch 'side' into main"}},
			},
			{
				Query:    "/* client a */ select count(*) from dolt_log where message = 'stale amend'",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ select val from test where pk = 1",
				Expected: []sql.Row{{"initial"}},
			},
			{
				Query:    "/* client a */ select val from test where pk = 100",
				Expected: []sql.Row{{"side work"}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "amend commit in transaction fails when another client moves the branch head",
		SetUpScript: []string{
			"create table test (pk int primary key, val varchar(30))",
			"call dolt_add('.')",
			"insert into test values (1, 'initial'), (2, 'second')",
			"call dolt_commit('-a', '-m', 'initial commit')",
		},
		Assertions: []queries.ScriptTestAssertion{
			// Another client moves the head with a plain commit
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ update test set val = 'stale change' where pk = 1",
				Expected: []sql.Row{{queries.NewUpdateResult(1, 1)}},
			},
			{
				Query:    "/* client b */ insert into test values (3, 'concurrent row')",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ call dolt_commit('-a', '-m', 'concurrent commit')",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query: "/* client a */ select hashof('HEAD') = hashof('main')",
				// The transaction still sees its snapshot head even though the branch ref has moved
				Expected: []sql.Row{{false}},
			},
			{
				Query:       "/* client a */ call dolt_commit('-a', '--amend', '-m', 'stale amend')",
				ExpectedErr: sql.ErrLockDeadlock,
			},
			// Another client moves the head with a commit that leaves the root data identical
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ update test set val = 'stale change' where pk = 1",
				Expected: []sql.Row{{queries.NewUpdateResult(1, 1)}},
			},
			{
				Query:    "/* client b */ call dolt_commit('--allow-empty', '-m', 'empty head move')",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:       "/* client a */ call dolt_commit('-a', '--amend', '-m', 'stale amend')",
				ExpectedErr: sql.ErrLockDeadlock,
			},
			// Another client amends the head first, touching only rows this transaction never changed
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ update test set val = 'stale change' where pk = 1",
				Expected: []sql.Row{{queries.NewUpdateResult(1, 1)}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ update test set val = 'concurrent amend' where pk = 2",
				Expected: []sql.Row{{queries.NewUpdateResult(1, 1)}},
			},
			{
				Query: "/* client b */ call dolt_commit('-a', '--amend', '-m', 'concurrent amend')",
				// This amend is legal because the branch head has not moved since client b began
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:       "/* client a */ call dolt_commit('-a', '--amend', '-m', 'stale amend')",
				ExpectedErr: sql.ErrLockDeadlock,
			},
			{
				Query:    "/* client a */ rollback",
				Expected: []sql.Row{},
			},
			// Every rejected amend left the branch history untouched
			{
				Query:    "/* client a */ select message from dolt_log limit 1",
				Expected: []sql.Row{{"concurrent amend"}},
			},
			{
				Query:    "/* client a */ select count(*) from dolt_log where message = 'stale amend'",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "/* client a */ select count(*) from dolt_log where message = 'empty head move'",
				// Client b's legal amend replaced the empty commit
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ select val from test where pk = 1",
				Expected: []sql.Row{{"initial"}},
			},
			{
				Query:    "/* client a */ select val from test where pk = 2",
				Expected: []sql.Row{{"concurrent amend"}},
			},
		},
	},
	{
		Name: "amend commit tolerates ignored table changes from both clients",
		SetUpScript: []string{
			"create table test (pk int primary key, val varchar(30))",
			"insert into dolt_ignore values ('ignored_*', 1)",
			"create table ignored_t (pk int primary key)",
			"insert into test values (1, 'initial')",
			"call dolt_commit('-Am', 'initial commit')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ update test set val = 'amend me' where pk = 1",
				Expected: []sql.Row{{queries.NewUpdateResult(1, 1)}},
			},
			{
				Query:    "/* client a */ insert into ignored_t values (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ create table ignored_a (pk int primary key)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ insert into ignored_t values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ create table ignored_b (pk int primary key)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "/* client a */ select hashof('HEAD') = hashof('main')",
				// Client b's ignored table writes created no commit, so the branch head has not moved
				Expected: []sql.Row{{true}},
			},
			{
				Query:    "/* client a */ call dolt_commit('-a', '--amend', '-m', 'amended')",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				Query:    "/* client a */ select message from dolt_log limit 1",
				Expected: []sql.Row{{"amended"}},
			},
			{
				Query: "/* client a */ select pk from ignored_t order by pk",
				// Both clients' uncommitted ignored table rows survive the amend
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query: "/* client a */ select val from test as of hashof('HEAD')",
				// The amended commit contains the staged data, not only the new message
				Expected: []sql.Row{{"amend me"}},
			},
			{
				Query: "/* client a */ select table_name from dolt_status_ignored where ignored = 1 order by table_name",
				// Both clients' new ignored tables and the shared one remain classified as ignored
				Expected: []sql.Row{{"ignored_a"}, {"ignored_b"}, {"ignored_t"}},
			},
			{
				Query: "/* client a */ select count(*) from dolt_status",
				// The ignored table leaves nothing to commit
				Expected: []sql.Row{{0}},
			},
			{
				Query: "/* client a */ show tables as of hashof('HEAD')",
				// The ignored table is not part of the amended commit
				Expected: []sql.Row{{"test"}},
			},
		},
	},
}

var DoltConstraintViolationTransactionTests = []queries.TransactionTest{
	{
		Name: "Constraint violations created by concurrent writes should cause a rollback",
		SetUpScript: []string{
			"CREATE table parent (pk int PRIMARY KEY);",
			"CREATE table child (pk int PRIMARY KEY, parent_fk int, FOREIGN KEY (parent_fk) REFERENCES parent (pk));",
			"INSERT into parent VALUES (1);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ SET @@autocommit=0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ SET @@autocommit=0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ START TRANSACTION;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ START TRANSACTION;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ DELETE FROM parent where pk = 1;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ INSERT INTO child VALUES (1, 1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client b */ COMMIT;",
				ExpectedErrStr: dsess.ErrUnresolvedConstraintViolationsCommit.Error() + dsess.ConstraintViolationsListPrefix +
					"\nType: Foreign Key Constraint Violation\n" +
					"\tForeignKey: child_ibfk_1,\n" +
					"\tTable: child,\n" +
					"\tReferencedTable: parent,\n" +
					"\tIndex: parent_fk,\n" +
					"\tReferencedIndex: ",
			},
			{
				Query:          "/* client b */ INSERT INTO child VALUES (1, 1);",
				ExpectedErrStr: "cannot add or update a child row - Foreign key violation on fk: `child_ibfk_1`, table: `child`, referenced table: `parent`, key: `[1]`",
			},
		},
	},
	{
		Name: "Constraint violations created by DOLT_MERGE should cause a roll back",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY KEY, col1 int UNIQUE);",
			"CALL DOLT_ADD('.')",
			"CALL DOLT_COMMIT('-am', 'create table');",

			"CALL DOLT_CHECKOUT('-b', 'right');",
			"INSERT INTO t values (2, 1);",
			"CALL DOLT_COMMIT('-am', 'right edit');",

			"CALL DOLT_CHECKOUT('main');",
			"INSERT INTO t VALUES (1, 1);",
			"CALL DOLT_COMMIT('-am', 'left edit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "/* client a */ CALL DOLT_MERGE('right');",
				ExpectedErrStr: dsess.ErrUnresolvedConstraintViolationsCommit.Error() + dsess.ConstraintViolationsListPrefix +
					"\nType: Unique Key Constraint Violation,\n" +
					"\tName: col1,\n" +
					"\tColumns: [col1] (2 row(s))",
			},
			{
				Query:    "/* client a */ SELECT * from DOLT_CONSTRAINT_VIOLATIONS;",
				Expected: []sql.Row{},
			},
			{
				Query:          "/* client a */ CALL DOLT_MERGE('--abort');",
				ExpectedErrStr: "fatal: There is no merge to abort",
			},
		},
	},
	{
		Name: "a transaction commit that is a fast-forward produces no constraint violations",
		SetUpScript: []string{
			"CREATE TABLE parent (pk BIGINT PRIMARY KEY, v1 BIGINT, INDEX(v1));",
			"CREATE TABLE child (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"CALL DOLT_ADD('.')",
			"INSERT INTO parent VALUES (10, 1), (20, 2);",
			"INSERT INTO child VALUES (1, 1), (2, 2);",
			"ALTER TABLE child ADD CONSTRAINT fk_name FOREIGN KEY (v1) REFERENCES parent (v1);",
			"CALL DOLT_COMMIT('-am', 'MC1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ SET FOREIGN_KEY_CHECKS = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ START TRANSACTION;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ DELETE FROM PARENT where v1 = 2;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "a transaction commit that is a three-way merge produces constraint violations",
		SetUpScript: []string{
			"CREATE TABLE parent (pk BIGINT PRIMARY KEY, v1 BIGINT, INDEX(v1));",
			"CREATE TABLE child (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"CALL DOLT_ADD('.')",
			"INSERT INTO parent VALUES (10, 1), (20, 2);",
			"INSERT INTO child VALUES (1, 1), (2, 2);",
			"ALTER TABLE child ADD CONSTRAINT fk_name FOREIGN KEY (v1) REFERENCES parent (v1);",
			"CALL DOLT_COMMIT('-am', 'MC1');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ SET FOREIGN_KEY_CHECKS = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ START TRANSACTION;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ START TRANSACTION;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ DELETE FROM PARENT where v1 = 2;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ INSERT INTO parent VALUES (30, 3);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query: "/* client b */ COMMIT;",
				ExpectedErrStr: dsess.ErrUnresolvedConstraintViolationsCommit.Error() + dsess.ConstraintViolationsListPrefix +
					"\nType: Foreign Key Constraint Violation\n" +
					"\tForeignKey: fk_name,\n" +
					"\tTable: child,\n" +
					"\tReferencedTable: parent,\n" +
					"\tIndex: fk_name,\n" +
					"\tReferencedIndex: v1",
			},
		},
	},
	{
		Name: "an update that changes a unique key frees the old key for an insert in the same transaction",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY KEY, col1 int UNIQUE);",
			"INSERT INTO t VALUES (1, 5);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ START TRANSACTION;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ START TRANSACTION;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ INSERT INTO t VALUES (3, 9);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ UPDATE t SET col1 = 6 WHERE pk = 1;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:    "/* client b */ INSERT INTO t VALUES (2, 5);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY pk;",
				Expected: []sql.Row{{1, 6}, {2, 5}, {3, 9}},
			},
		},
	},
	{
		Name: "a row inserted on the old schema takes the default of a new column in a unique key",
		SetUpScript: []string{
			"CREATE TABLE t (pk int PRIMARY KEY, col1 int);",
			"INSERT INTO t VALUES (1, 5);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client b */ START TRANSACTION;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ INSERT INTO t VALUES (2, 5);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// DDL commits implicitly
				Query:            "/* client a */ ALTER TABLE t ADD COLUMN col2 int DEFAULT 10, ADD UNIQUE KEY u (col1, col2);",
				ExpectedBlocking: true,
				ExpectedErrStr:   "Committing this transaction resulted in a working set with constraint violations, transaction rolled back. This constraint violation may be the result of a previous merge or the result of transaction sequencing. Constraint violations from a merge can be resolved using the dolt_constraint_violations table before committing the transaction. To allow transactions to be committed with constraint violations from a merge or transaction sequencing set @@dolt_force_transaction_commit=1.\nConstraint violations: \nType: Unique Key Constraint Violation,\n\tName: u,\n\tColumns: [col1 col2] (2 row(s))",
			},
			{
				Query:    "/* client b */ COMMIT;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY pk;",
				Expected: []sql.Row{{1, 5}, {2, 5}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "a row inserted on the old schema takes the default of a new column in a unique key, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"CREATE TABLE t (pk int PRIMARY KEY, col1 int);",
			"INSERT INTO t VALUES (1, 5);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client b */ START TRANSACTION;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ INSERT INTO t VALUES (2, 5);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// DDL commits implicitly
				Query:    "/* client a */ ALTER TABLE t ADD COLUMN col2 int DEFAULT 10, ADD UNIQUE KEY u (col1, col2);",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query: "/* client b */ COMMIT;",
				ExpectedErrStr: dsess.ErrUnresolvedConstraintViolationsCommit.Error() + dsess.ConstraintViolationsListPrefix +
					"\nType: Unique Key Constraint Violation,\n" +
					"\tName: u,\n" +
					"\tColumns: [col1 col2] (2 row(s))",
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY pk;",
				Expected: []sql.Row{{1, 5, 10}},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	//	{
	//		Name:        "Run GC concurrently with other transactions",
	//		SetUpScript: gcSetup(),
	//		Assertions: []queries.ScriptTestAssertion{
	//			{
	//				Query:    "/* client a */ SELECT count(*) FROM t;",
	//				Expected: []sql.Row{{250}},
	//			},
	//			{
	//				Query:    "/* client a */ START TRANSACTION",
	//				Expected: []sql.Row{},
	//			},
	//			{
	//				Query:    "/* client b */ START TRANSACTION",
	//				Expected: []sql.Row{},
	//			},
	//			{
	//				Query:    "/* client a */ CALL DOLT_GC();",
	//				Expected: []sql.Row{{1}},
	//			},
	//			{
	//				Query:    "/* client b */ INSERT into t VALUES (300);",
	//				Expected: []sql.Row{{types.NewOkResult(1)}},
	//			},
	//			{
	//				Query:    "/* client a */ COMMIT;",
	//				Expected: []sql.Row{},
	//			},
	//			{
	//				Query:    "/* client b */ COMMIT;",
	//				Expected: []sql.Row{},
	//			},
	//			{
	//				Query:    "/* client a */ SELECT count(*) FROM t;",
	//				Expected: []sql.Row{{251}},
	//			},
	//			{
	//				Query:    "/* client b */ SELECT count(*) FROM t;",
	//				Expected: []sql.Row{{251}},
	//			},
	//		},
	//	},
}

var BranchIsolationTests = []queries.TransactionTest{
	{
		Name: "clients can't see changes on other branch working sets made since transaction start",
		SetUpScript: []string{
			"create table t1 (a int)",
			"insert into t1 values (1)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_checkout('b1')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ insert into t1 values (2)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t1 order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ select * from t1 as of 'b1' order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ select * from `mydb/b1`.t1 order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t1 order by a",
				Expected: []sql.Row{{1}},
			},
			{
				// This query specifies the branch HEAD commit, which hasn't changed
				Query:    "/* client a */ select * from t1 as of 'b1' order by a",
				Expected: []sql.Row{{1}},
			},
			{
				// This query specifies the working set of that branch, which has changed
				Query:    "/* client a */ select * from `mydb/b1`.t1 order by a",
				Expected: []sql.Row{{1}, {2}},
			},
		},
	},
	{
		Name: "atomic writes to three branches merge concurrent working sets",
		SetUpScript: []string{
			"create table t (pk int primary key, v int)",
			"insert into t values (1, 0)",
			"call dolt_commit('-Am', 'setup')",
			"call dolt_branch('b1')",
			"call dolt_branch('b2')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/main`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/b1`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/b2`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ insert into `mydb/main`.t values (3, 30)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ insert into `mydb/b1`.t values (3, 30)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ insert into `mydb/b2`.t values (3, 30)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ commit",
				SkipResultsCheck: true,
			},
			{
				Query: "/* client a */ select * from `mydb/b1`.t order by pk",
				Expected: []sql.Row{
					{1, 0},
					{2, 20},
				},
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query: "/* client a */ select * from `mydb/main`.t order by pk",
				Expected: []sql.Row{
					{1, 0},
					{2, 20},
					{3, 30},
				},
			},
			{
				Query: "/* client a */ select * from `mydb/b1`.t order by pk",
				Expected: []sql.Row{
					{1, 0},
					{2, 20},
					{3, 30},
				},
			},
			{
				Query: "/* client a */ select * from `mydb/b2`.t order by pk",
				Expected: []sql.Row{
					{1, 0},
					{2, 20},
					{3, 30},
				},
			},
			{
				Query: "/* client a */ select * from t as of 'HEAD'",
				Expected: []sql.Row{
					{1, 0},
				},
			},
		},
	},
	{
		Name: "conflict on one branch rolls back every branch",
		SetUpScript: []string{
			"create table t (pk int primary key, v int)",
			"insert into t values (1, 0)",
			"call dolt_commit('-Am', 'setup')",
			"call dolt_branch('b1')",
			"call dolt_branch('b2')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/b1`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/b2`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ update t set v = 10 where pk = 1",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ update t set v = 20 where pk = 1",
				ExpectedBlocking: true,
				ExpectedErrStr:   "serialization failure: could not serialize access due to concurrent update, try restarting transaction.",
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:            "/* client b */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select * from `mydb/b1`.t",
				Expected: []sql.Row{{1, 0}, {2, 20}},
			},
			{
				Query:    "/* client b */ select * from `mydb/b2`.t",
				Expected: []sql.Row{{1, 0}, {2, 20}},
			},
			{
				Query:    "/* client a */ select * from t",
				Expected: []sql.Row{{1, 10}},
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "conflict on one branch rolls back every branch, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create table t (pk int primary key, v int)",
			"insert into t values (1, 0)",
			"call dolt_commit('-Am', 'setup')",
			"call dolt_branch('b1')",
			"call dolt_branch('b2')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/b1`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/b2`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ update t set v = 10 where pk = 1",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ update t set v = 20 where pk = 1",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ commit",
				ExpectedErr: sql.ErrLockDeadlock,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query: "/* client b */ select * from `mydb/b1`.t",
				Expected: []sql.Row{
					{1, 0},
				},
			},
			{
				Query: "/* client b */ select * from `mydb/b2`.t",
				Expected: []sql.Row{
					{1, 0},
				},
			},
			{
				Query: "/* client a */ select * from t",
				Expected: []sql.Row{
					{1, 20},
				},
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "rollback discards all dirty branch working sets",
		SetUpScript: []string{
			"create table t (pk int primary key, v int)",
			"insert into t values (1, 0)",
			"call dolt_commit('-Am', 'setup')",
			"call dolt_branch('b1')",
			"call dolt_branch('b2')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/main`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/b1`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into `mydb/b2`.t values (2, 20)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ rollback",
				SkipResultsCheck: true,
			},
			{
				Query: "/* client b */ select * from `mydb/main`.t",
				Expected: []sql.Row{
					{1, 0},
				},
			},
			{
				Query: "/* client b */ select * from `mydb/b1`.t",
				Expected: []sql.Row{
					{1, 0},
				},
			},
			{
				Query: "/* client b */ select * from `mydb/b2`.t",
				Expected: []sql.Row{
					{1, 0},
				},
			},
		},
	},
	{
		Name: "clients can't see changes on other branch heads made since transaction start",
		SetUpScript: []string{
			"create table t1 (a int)",
			"insert into t1 values (1)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_checkout('b1')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ insert into t1 values (2)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_commit('-am', 'new row')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t1 order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ select * from t1 as of 'b1' order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ select * from `mydb/b1`.t1 order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t1 order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ select * from t1 as of 'b1' order by a",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "/* client a */ select * from `mydb/b1`.t1 order by a",
				Expected: []sql.Row{{1}, {2}},
			},
		},
	},
	{
		Name: "dolt_branches table has consistent view",
		SetUpScript: []string{
			"create table t1 (a int)",
			"insert into t1 values (1)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_branch('-d', 'b1')",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ call dolt_branch('b2')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select name from dolt_branches order by 1",
				Expected: []sql.Row{{"b2"}, {"main"}},
			},
			{
				Query:            "/* client b */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select name from dolt_branches order by 1",
				Expected: []sql.Row{{"b1"}, {"main"}},
			},
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select name from dolt_branches order by 1",
				Expected: []sql.Row{{"b2"}, {"main"}},
			},
		},
	},
	{
		Name: "dolt_tags name index uses transaction snapshot",
		SetUpScript: []string{"call dolt_commit('--allow-empty','-m','original')",
			"call dolt_tag('alpha')",
			"call dolt_tag('beta')",
			"create table wanted (name varchar(100))",
			"insert into wanted values ('alpha'),('beta'),('gamma'),('delta')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ call dolt_tag('-d','beta')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client b */ call dolt_tag('gamma')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:           "/* client a */ select tag_name from dolt_tags where tag_name = 'beta'",
				Expected:        []sql.Row{{"beta"}},
				ExpectedIndexes: []string{"dolt_tags_name_idx"},
			},
			{
				Query:           "/* client a */ select tag_name from dolt_tags where tag_name = 'gamma'",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"dolt_tags_name_idx"},
			},
			{
				Query:           "/* client a */ select tag_name from dolt_tags where tag_name between 'alpha' and 'gamma' order by tag_name",
				Expected:        []sql.Row{{"alpha"}, {"beta"}},
				ExpectedIndexes: []string{"dolt_tags_name_idx"},
			},
			{
				Query:           "/* client b */ select tag_name from dolt_tags where tag_name between 'alpha' and 'gamma' order by tag_name",
				Expected:        []sql.Row{{"alpha"}, {"gamma"}},
				ExpectedIndexes: []string{"dolt_tags_name_idx"},
			},
			{
				Query:           "/* client a */ select /*+ LOOKUP_JOIN(w, r) */ r.tag_name from wanted w join dolt_tags r on w.name=r.tag_name order by r.tag_name",
				Expected:        []sql.Row{{"alpha"}, {"beta"}},
				ExpectedIndexes: []string{"dolt_tags_name_idx"},
			},
			{
				Query:    "/* client a */ select tag_name from dolt_tags ignore index (dolt_tags_name_idx) order by tag_name",
				Expected: []sql.Row{{"alpha"}, {"beta"}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:           "/* client a */ select tag_name from dolt_tags where tag_name in ('alpha','beta','gamma') order by tag_name",
				Expected:        []sql.Row{{"alpha"}, {"gamma"}},
				ExpectedIndexes: []string{"dolt_tags_name_idx"},
			},
			{
				Query:    "/* client a */ call dolt_tag('-d','gamma')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ call dolt_tag('delta')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:           "/* client b */ select tag_name from dolt_tags where tag_name between 'alpha' and 'gamma' order by tag_name desc",
				Expected:        []sql.Row{{"gamma"}, {"alpha"}},
				ExpectedIndexes: []string{"dolt_tags_name_idx"},
			},
			{
				Query:    "/* client b */ select tag_name from dolt_tags ignore index (dolt_tags_name_idx) order by tag_name",
				Expected: []sql.Row{{"alpha"}, {"gamma"}},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:           "/* client b */ select tag_name from dolt_tags where tag_name in ('alpha','beta','gamma','delta') order by tag_name",
				Expected:        []sql.Row{{"alpha"}, {"delta"}},
				ExpectedIndexes: []string{"dolt_tags_name_idx"},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12553
		Name: "dolt_tag changes are visible to dolt_tags in the same transaction",
		SetUpScript: []string{
			"call dolt_commit('--allow-empty','-m','original')",
			"call dolt_tag('alpha')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select tag_name from dolt_tags order by tag_name",
				Expected: []sql.Row{{"alpha"}},
			},
			{
				Query:    "/* client a */ call dolt_tag('beta')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:           "/* client a */ select tag_name from dolt_tags where tag_name = 'beta'",
				Expected:        []sql.Row{{"beta"}},
				ExpectedIndexes: []string{"dolt_tags_name_idx"},
			},
			{
				Query:    "/* client a */ call dolt_tag('-d','alpha')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ select tag_name from dolt_tags order by tag_name",
				Expected: []sql.Row{{"beta"}},
			},
			{
				Query:    "/* client b */ select tag_name from dolt_tags order by tag_name",
				Expected: []sql.Row{{"beta"}},
			},
		},
	},

	{
		Name: "dolt_branches name index uses transaction snapshot",
		SetUpScript: []string{"call dolt_commit('--allow-empty','-m','original')",
			"call dolt_branch('alpha')",
			"call dolt_branch('beta')",
			"create table wanted (name varchar(100))",
			"insert into wanted values ('alpha'),('beta'),('gamma'),('delta')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ call dolt_branch('-d','beta')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client b */ call dolt_branch('gamma')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:           "/* client a */ select name from dolt_branches where name = 'beta'",
				Expected:        []sql.Row{{"beta"}},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query:           "/* client a */ select name from dolt_branches where name = 'gamma'",
				Expected:        []sql.Row{},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query:           "/* client a */ select name from dolt_branches where name between 'alpha' and 'gamma' order by name",
				Expected:        []sql.Row{{"alpha"}, {"beta"}},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query:           "/* client b */ select name from dolt_branches where name between 'alpha' and 'gamma' order by name",
				Expected:        []sql.Row{{"alpha"}, {"gamma"}},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query:           "/* client a */ select /*+ LOOKUP_JOIN(w, r) */ r.name from wanted w join dolt_branches r on w.name=r.name order by r.name",
				Expected:        []sql.Row{{"alpha"}, {"beta"}},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query:    "/* client a */ select name from dolt_branches ignore index (dolt_branches_name_idx) order by name",
				Expected: []sql.Row{{"alpha"}, {"beta"}, {"main"}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:           "/* client a */ select name from dolt_branches where name in ('alpha','beta','gamma') order by name",
				Expected:        []sql.Row{{"alpha"}, {"gamma"}},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query:    "/* client a */ call dolt_branch('-d','gamma')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ call dolt_branch('delta')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:           "/* client b */ select name from dolt_branches where name between 'alpha' and 'gamma' order by name desc",
				Expected:        []sql.Row{{"gamma"}, {"alpha"}},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
			{
				Query:    "/* client b */ select name from dolt_branches ignore index (dolt_branches_name_idx) order by name",
				Expected: []sql.Row{{"alpha"}, {"gamma"}, {"main"}},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:           "/* client b */ select name from dolt_branches where name in ('alpha','beta','gamma','delta') order by name",
				Expected:        []sql.Row{{"alpha"}, {"delta"}},
				ExpectedIndexes: []string{"dolt_branches_name_idx"},
			},
		},
	},
	{
		Name: "checked out branch deleted by another session",
		SetUpScript: []string{
			"create table t (pk int primary key)",
			"insert into t values (1)",
			"call dolt_commit('-Am', 'init')",
			"call dolt_branch('feature')",
			"call dolt_branch('other')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ call dolt_checkout('feature')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ call dolt_branch('-D', 'feature')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "/* client a */ select * from t",
				ExpectedErrStr: "branch 'feature' checked out in this session no longer exists in database 'mydb'; use dolt_checkout() to check out another branch",
			},
			{
				Query:          "/* client a */ insert into t values (2)",
				ExpectedErrStr: "branch 'feature' checked out in this session no longer exists in database 'mydb'; use dolt_checkout() to check out another branch",
			},
			{
				Query:          "/* client a */ use mydb",
				ExpectedErrStr: "branch 'feature' checked out in this session no longer exists in database 'mydb'; use dolt_checkout() to check out another branch",
			},
			{
				Query:          "/* client a */ call dolt_checkout('-b', 'newbranch')",
				ExpectedErrStr: "branch 'feature' checked out in this session no longer exists in database 'mydb'; use dolt_checkout() to check out another branch; only an existing branch can be checked out until then",
			},
			{
				Query:          "/* client a */ call dolt_checkout('nonexistent')",
				ExpectedErrStr: "branch not found: nonexistent",
			},
			{
				Query:    "/* client a */ call dolt_checkout('other')",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{
				Query:    "/* client a */ select active_branch()",
				Expected: []sql.Row{{"other"}},
			},
			{
				Query:    "/* client a */ insert into t values (2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ select * from `mydb/other`.t order by pk",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "/* client a */ use mydb",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "checked out branch deleted and recreated by another session",
		SetUpScript: []string{
			"create table t (pk int primary key)",
			"insert into t values (1)",
			"call dolt_commit('-Am', 'init')",
			"call dolt_branch('feature')",
			"insert into t values (2)",
			"call dolt_commit('-am', 'second')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "/* client a */ call dolt_checkout('feature')",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ call dolt_branch('-D', 'feature')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:          "/* client a */ select * from t",
				ExpectedErrStr: "branch 'feature' checked out in this session no longer exists in database 'mydb'; use dolt_checkout() to check out another branch",
			},
			{
				Query:    "/* client b */ call dolt_branch('feature', 'main')",
				Expected: []sql.Row{{0}},
			},
			{
				// Like a dropped database that's created again, the session picks up the new branch
				Query:    "/* client a */ select * from t order by pk",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "/* client a */ select active_branch()",
				Expected: []sql.Row{{"feature"}},
			},
		},
	},
}

var MultiDbTransactionTests = []queries.ScriptTest{
	{
		Name: "committing to another branch",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into `mydb/b1`.t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into `mydb/b1`.t1 values (2)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query: "select * from `mydb/b1`.t1 order by a",
				Expected: []sql.Row{
					{1}, {2},
				},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_checkout('b1')",
				SkipResultsCheck: true,
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{1}, {2},
				},
			},
		},
	},
	{
		Name: "committing to another branch with autocommit",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = on", // unnecessary but make it explicit
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into `mydb/b1`.t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_checkout('b1')",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "committing to another branch with dolt_transaction_commit",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = 0",
			"set dolt_transaction_commit = on",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into `mydb/b1`.t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into `mydb/b1`.t1 values (2)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query: "select * from `mydb/b1`.t1 order by a",
				Expected: []sql.Row{
					{1}, {2},
				},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from `mydb/b1`.t1 as of 'HEAD' order by a",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select count(*) from `mydb/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select count(*) from `mydb/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select * from `mydb/main`.t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:    "use mydb/b1",
				Expected: []sql.Row{},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query: "select * from `mydb/b1`.t1 order by a",
				Expected: []sql.Row{
					{1}, {2},
				},
			},
			{
				Query:    "select * from `mydb/main`.t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{1}, {2},
				},
			},
		},
	},
	{
		Name: "committing to another branch with dolt_commit",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = off",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into `mydb/b1`.t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:          "call dolt_commit('-am', 'changes on b1')",
				ExpectedErrStr: "nothing to commit",
			},
			{
				Query:    "use mydb/b1",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_commit('-am', 'other changes on b1')",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select message from dolt_log order by date desc limit 1",
				Expected: []sql.Row{{"other changes on b1"}},
			},
		},
	},
	{
		Name: "committing to another branch with autocommit and dolt_transaction_commit",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = on", // unnecessary but make it explicit
			"set dolt_transaction_commit = on",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into `mydb/b1`.t1 values (1)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from `mydb/b1`.t1 as of 'HEAD' order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select count(*) from `mydb/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select count(*) from `mydb/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "use mydb/b1",
				Expected: []sql.Row{},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{1},
				},
			},
		},
	},
	{
		Name: "active_branch with dolt_checkout and use",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into `mydb/b1`.t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into `mydb/b1`.t1 values (2)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_checkout('b1')",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch()",
				Expected: []sql.Row{{"b1"}},
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{1}, {2},
				},
			},
			{
				Query:            "call dolt_checkout('main')",
				SkipResultsCheck: true,
			},
			{
				Query:    "select active_branch()",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:    "use `mydb/b1`",
				Expected: []sql.Row{},
			},
			{
				Query:    "select active_branch()",
				Expected: []sql.Row{{"b1"}},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "use mydb",
				Expected: []sql.Row{},
			},
			{
				Query:    "select active_branch()",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_checkout('b1')",
				SkipResultsCheck: true,
			},
			{
				Query: "select * from t1 order by a",
				Expected: []sql.Row{
					{1}, {2},
				},
			},
		},
	},
	{
		Name: "committing to another database",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"create database db1",
			"use db1",
			"create table t1 (a int)",
			"use mydb",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into db1.t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into db1.t1 values (2)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from db1.t1 order by a",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from db1.t1 order by a",
				Expected: []sql.Row{{1}, {2}},
			},
		},
	},
	{
		Name: "committing to another database with dolt_commit",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"create database db1",
			"use db1",
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"use mydb/b1",
			"set autocommit = off",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into `db1/b1`.t1 values (1)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:          "call dolt_commit('-am', 'changes on b1')",
				ExpectedErrStr: "nothing to commit",
			},
			{
				Query:    "use db1/b1",
				Expected: []sql.Row{},
			},
			{
				Query:            "call dolt_commit('-am', 'other changes on b1')",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select message from dolt_log order by date desc limit 1",
				Expected: []sql.Row{{"other changes on b1"}},
			},
		},
	},
	{
		Name: "empty dolt_commit with automatic commits and another dirty database",
		SetUpScript: []string{
			"create database db1",
			"create table db1.t1 (a int)",
			"use db1",
			"call dolt_commit('-Am', 'new table')",
			"call dolt_branch('b1')",
			"use mydb",
			"set autocommit = off",
			"set dolt_transaction_commit = on",
			"insert into `db1/b1`.t1 values (1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_commit('-am', 'no changes here')",
				ExpectedErrStr: "nothing to commit",
			},
			{
				Query:    "select * from `db1/b1`.t1 as of 'HEAD'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select count(*) from `db1/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:          "call dolt_commit('-am', 'still no changes')",
				ExpectedErrStr: "nothing to commit",
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select count(*) from `db1/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "committing to another branch on another database",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"create database db1",
			"use db1",
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"use mydb",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into `db1/b1`.t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into `db1/b1`.t1 values (2)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from db1.t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from `db1/b1`.t1 order by a",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from db1.t1 order by a",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from `db1/b1`.t1 order by a",
				Expected: []sql.Row{{1}, {2}},
			},
		},
	},
	{
		Name: "committing to another branch on another database with dolt_transaction_commit and autocommit",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"create database db1",
			"use db1",
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"use mydb/b1",
			"set autocommit = 1",
			"set dolt_transaction_commit = 1",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "insert into `db1/b1`.t1 values (1)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "select * from `db1/b1`.t1 as of 'HEAD' order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select count(*) from `db1/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select count(*) from `db1/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "committing to another branch on another database with dolt_transaction_commit, no autocommit",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"create database db1",
			"use db1",
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"commit",
			"use mydb/b1",
			"set autocommit = off",
			"set dolt_transaction_commit = 1",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into `db1/b1`.t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select * from `db1/b1`.t1 as of 'HEAD' order by a",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select count(*) from `db1/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "select count(*) from `db1/b1`.dolt_log where message = 'Transaction commit'",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "committing to more than one branch at a time",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into `mydb/b1`.t1 values (2)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "commit", Expected: []sql.Row{},
			},
			{
				Query: "select * from `mydb/main`.t1",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: "select * from `mydb/b1`.t1",
				Expected: []sql.Row{
					{2},
				},
			},
		},
	},
	{
		Name: "committing to more than one branch at a time with checkout",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"call dolt_branch('b1')",
			"set autocommit = 0",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:            "call dolt_checkout('b1')",
				SkipResultsCheck: true,
			},
			{
				Query: "insert into t1 values (2)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "commit", Expected: []sql.Row{},
			},
			{
				Query: "select * from `mydb/main`.t1",
				Expected: []sql.Row{
					{1},
				},
			},
			{
				Query: "select * from `mydb/b1`.t1",
				Expected: []sql.Row{
					{2},
				},
			},
		},
	},
	{
		Name: "committing to more than one database at a time",
		SetUpScript: []string{
			"create table t1 (a int)",
			"call dolt_add('.')",
			"call dolt_commit('-am', 'new table')",
			"create database db2",
			"set autocommit = 0",
			"create table db2.t1 (a int)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "insert into t1 values (1)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query: "insert into db2.t1 values (2)",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1}},
				},
			},
			{
				Query:          "commit",
				ExpectedErrStr: "Cannot atomically commit changes to more than one database",
			},
		},
	},
}

var MultiDbSavepointTests = []queries.TransactionTest{
	{
		Name: "rollback to savepoint with multiple databases edited",
		SetUpScript: []string{
			"create database db1",
			"create database db2",
			"create table db1.t (x int primary key, y int)",
			"insert into db1.t values (1, 1)",
			"create table db2.t (x int primary key, y int)",
			"insert into db2.t values (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db1.t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into db2.t values (4, 4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db1.t values (5, 5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db2.t values (6, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ savepoint spb1",
				Expected: []sql.Row{},
			},
			{
				Query:            "/* client a */ insert into db1.t values (5, 5)",
				ExpectedBlocking: true,
				Expected:         []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db1.t values (7, 7)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db2.t values (8, 8)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ savepoint spb2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ insert into db1.t values (9, 9)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db2.t values (10, 10)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}, {7, 7}, {9, 9}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}, {8, 8}, {10, 10}},
			},
			{
				Query:    "/* client b */ rollback to spB2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}, {7, 7}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}, {8, 8}},
			},
			{
				Query:    "/* client b */ rollback to Spb2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}, {7, 7}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}, {8, 8}},
			},
			{
				Query:    "/* client b */ rollback to SPb1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}},
			},
			{
				Query:       "/* client b */ rollback to spb2",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:    "/* client b */ rollback to spB1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}},
			},
			{
				Query:    "/* client b */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db2.t values (6, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db1.t values (7, 7)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into db2.t values (8, 8)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}, {7, 7}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}, {6, 6}, {8, 8}},
			},
			{
				Query:    "/* client a */ rollback to SPA2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}, {6, 6}},
			},
			{
				Query:    "/* client a */ rollback to sPa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}, {6, 6}},
			},
			{
				Query:    "/* client a */ rollback to spA1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}},
			},
			{
				Query:       "/* client a */ rollback to spa2",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:    "/* client a */ rollback to Spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}},
			},
			{
				Query:    "/* client a */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:       "/* client a */ rollback to spa1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:       "/* client b */ rollback to spb1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
		},
	},
	{
		// The script above with row-level locking off: no statement waits for another, and conflicting changes
		// are found when the later transaction commits.
		Name: "rollback to savepoint with multiple databases edited, row-level locking off",
		SetUpScript: []string{
			"set @@global.dolt_row_level_locking = 0",
			"create database db1",
			"create database db2",
			"create table db1.t (x int primary key, y int)",
			"insert into db1.t values (1, 1)",
			"create table db2.t (x int primary key, y int)",
			"insert into db2.t values (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db1.t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into db2.t values (4, 4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db1.t values (5, 5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db2.t values (6, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ savepoint spb1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db1.t values (5, 5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into db2.t values (6, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db1.t values (7, 7)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db2.t values (8, 8)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ savepoint spb2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db1.t values (7, 7)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into db2.t values (8, 8)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db1.t values (9, 9)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into db2.t values (10, 10)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}, {7, 7}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}, {6, 6}, {8, 8}},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}, {7, 7}, {9, 9}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}, {8, 8}, {10, 10}},
			},
			{
				Query:    "/* client a */ rollback to SPA2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback to spB2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}, {6, 6}},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}, {7, 7}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}, {8, 8}},
			},
			{
				Query:    "/* client a */ rollback to sPa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback to Spb2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}, {6, 6}},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}, {7, 7}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}, {8, 8}},
			},
			{
				Query:    "/* client a */ rollback to spA1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback to SPb1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}},
			},
			{
				Query:       "/* client a */ rollback to spa2",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:       "/* client b */ rollback to spb2",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:    "/* client a */ rollback to Spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback to spB1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {5, 5}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {6, 6}},
			},
			{
				Query:    "/* client a */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:    "/* client b */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client b */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}},
			},
			{
				Query:       "/* client a */ rollback to spa1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:       "/* client b */ rollback to spb1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:            "/* client a */ set @@global.dolt_row_level_locking = 1",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "overwrite savepoint with multiple dbs edited",
		SetUpScript: []string{
			"create database db1",
			"create database db2",
			"create table db1.t (x int primary key, y int)",
			"insert into db1.t values (1, 1)",
			"create table db2.t (x int primary key, y int)",
			"insert into db2.t values (2, 2)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db1.t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into db2.t values (4, 4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db1.t values (5, 5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into db2.t values (6, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db1.t values (7, 7)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into db2.t values (8, 8)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint SPA1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into db1.t values (9, 9)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ insert into db2.t values (10, 10)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}, {7, 7}, {9, 9}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}, {6, 6}, {8, 8}, {10, 10}},
			},
			{
				Query:    "/* client a */ rollback to Spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}, {7, 7}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}, {6, 6}, {8, 8}},
			},
			{
				Query:    "/* client a */ rollback to spa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from db1.t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}},
			},
			{
				Query:    "/* client a */ select * from db2.t order by x",
				Expected: []sql.Row{{2, 2}, {4, 4}, {6, 6}},
			},
			{
				Query:       "/* client a */ rollback to spa1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:       "/* client a */ release savepoint spa1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
		},
	},
}

var AutoIncrementTransactionTests = []queries.TransactionTest{
	{
		Name: "a delete that matches no rows doesn't write the table",
		SetUpScript: []string{
			"create table t (id int primary key auto_increment)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "/* client a */ start transaction",
			},
			{
				Query:    "/* client a */ insert into t values ()",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0x1, InsertID: 0x1}}},
			},
			{
				Query:    "/* client b */ insert into t values ()",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0x1, InsertID: 0x2}}},
			},
			{
				Query:    "/* client a */ set @h = dolt_hashof_table('t')",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ delete from t where id = 100",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ select dolt_hashof_table('t') = @h",
				Expected: []sql.Row{{true}},
			},
		},
	},
	{
		Name: "two auto increment values in two transactions",
		SetUpScript: []string{
			"create table t (x int primary key auto_increment, y text)",
			"insert into t (y) values ('abc123')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "/* client a */ start transaction",
			},
			{
				Query: "/* client b */ start transaction",
			},
			{
				Query:    "/* client a */ insert into t (y) values ('client a')",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0x1, InsertID: 0x2}}},
			},
			{
				Query:    "/* client b */ insert into t (y) values ('client b')",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0x1, InsertID: 0x3}}},
			},
			{
				Query: "/* client a */ commit",
			},
			{
				Query: "/* client b */ commit",
			},
			{
				Query: "/* client a */ select * from t order by x",
				Expected: []sql.Row{
					{1, "abc123"},
					{2, "client a"},
					{3, "client b"},
				},
			},
		},
	},
}
