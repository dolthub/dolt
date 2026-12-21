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
)

// DoltDiffPlanTests are tests that check our query plans for various operations on the dolt diff system tables
var DoltDiffPlanTests = []queries.QueryPlanTest{
	{
		// See https://github.com/dolthub/dolt/issues/11159 and https://github.com/dolthub/dolt/issues/12989
		// A lookup on to_commit and the primary key reads only the listed commits and only that key within each.
		Query: `select * from dolt_diff_one_pk where to_commit='abc' and to_pk=1`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_one_pk.to_commit = 'abc') AND (dolt_diff_one_pk.to_pk = 1))\n" +
			" └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"     ├─ index: [dolt_diff_one_pk.to_commit,dolt_diff_one_pk.to_pk]\n" +
			"     └─ filters: [{[abc, abc], [1, 1]}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_one_pk where to_commit in ('abc', 'def', 'ghi', 'jkl', 'mno') and to_pk=1`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_one_pk.to_commit HASH IN ('abc', 'def', 'ghi', 'jkl', 'mno')) AND (dolt_diff_one_pk.to_pk = 1))\n" +
			" └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"     ├─ index: [dolt_diff_one_pk.to_commit,dolt_diff_one_pk.to_pk]\n" +
			"     └─ filters: [{[def, def], [1, 1]}, {[ghi, ghi], [1, 1]}, {[jkl, jkl], [1, 1]}, {[mno, mno], [1, 1]}, {[abc, abc], [1, 1]}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_one_pk where to_commit='abc' and to_pk in (1, 1000)`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_one_pk.to_commit = 'abc') AND (dolt_diff_one_pk.to_pk HASH IN (1, 1000)))\n" +
			" └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"     ├─ index: [dolt_diff_one_pk.to_commit,dolt_diff_one_pk.to_pk]\n" +
			"     └─ filters: [{[abc, abc], [1000, 1000]}, {[abc, abc], [1, 1]}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_one_pk where from_commit='abc' and from_pk=1`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_one_pk.from_commit = 'abc') AND (dolt_diff_one_pk.from_pk = 1))\n" +
			" └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"     ├─ index: [dolt_diff_one_pk.from_commit,dolt_diff_one_pk.from_pk]\n" +
			"     └─ filters: [{[abc, abc], [1, 1]}]\n" +
			"",
	},
	{
		// Every column of a composite primary key, or a prefix of them, can be used with the commit.
		Query: `select * from dolt_diff_two_pk where to_commit in ('abc', 'def') and to_pk1=1 and to_pk2=2`,
		ExpectedPlan: "Filter\n" +
			" ├─ (((dolt_diff_two_pk.to_commit HASH IN ('abc', 'def')) AND (dolt_diff_two_pk.to_pk1 = 1)) AND (dolt_diff_two_pk.to_pk2 = 2))\n" +
			" └─ IndexedTableAccess(dolt_diff_two_pk)\n" +
			"     ├─ index: [dolt_diff_two_pk.to_commit,dolt_diff_two_pk.to_pk1,dolt_diff_two_pk.to_pk2]\n" +
			"     └─ filters: [{[def, def], [1, 1], [2, 2]}, {[abc, abc], [1, 1], [2, 2]}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_two_pk where to_commit='abc' and to_pk1 in (1, 2)`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_two_pk.to_commit = 'abc') AND (dolt_diff_two_pk.to_pk1 HASH IN (1, 2)))\n" +
			" └─ IndexedTableAccess(dolt_diff_two_pk)\n" +
			"     ├─ index: [dolt_diff_two_pk.to_commit,dolt_diff_two_pk.to_pk1,dolt_diff_two_pk.to_pk2]\n" +
			"     └─ filters: [{[abc, abc], [2, 2], [NULL, ∞)}, {[abc, abc], [1, 1], [NULL, ∞)}]\n" +
			"",
	},
	{
		// The commit and the primary key are on different sides of the diff, so the commit and primary key index
		// does not apply.
		Query: `select * from dolt_diff_one_pk where from_commit in ('abc', 'def') and to_pk=1`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_one_pk.from_commit HASH IN ('abc', 'def')) AND (dolt_diff_one_pk.to_pk = 1))\n" +
			" └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"     ├─ index: [dolt_diff_one_pk.to_pk]\n" +
			"     └─ filters: [{[1, 1]}]\n" +
			"",
	},
	{
		// The diff table does not know its alias, so filters through an alias are left to index costing.
		Query: `select * from dolt_diff_one_pk d where d.to_commit='abc' and d.to_pk=1`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((d.to_commit = 'abc') AND (d.to_pk = 1))\n" +
			" └─ TableAlias(d)\n" +
			"     └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"         ├─ index: [dolt_diff_one_pk.to_pk]\n" +
			"         └─ filters: [{[1, 1]}]\n" +
			"",
	},
	{
		// The to_pks index is declared unique so that a join on the primary key uses a lookup join.
		Query: `select o.pk, d.to_c1 from one_pk o join dolt_diff_one_pk d on d.to_pk = o.pk where o.pk in (1, 2)`,
		ExpectedPlan: "Project\n" +
			" ├─ columns: [o.pk, d.to_c1]\n" +
			" └─ LookupJoin\n" +
			"     ├─ TableAlias(o)\n" +
			"     │   └─ IndexedTableAccess(one_pk)\n" +
			"     │       ├─ index: [one_pk.pk]\n" +
			"     │       ├─ filters: [{[1, 1]}, {[2, 2]}]\n" +
			"     │       └─ columns: [pk]\n" +
			"     └─ TableAlias(d)\n" +
			"         └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"             ├─ index: [dolt_diff_one_pk.to_pk]\n" +
			"             └─ keys: o.pk\n" +
			"",
	},
	{
		Query: `select a.to_pk from dolt_diff_one_pk a join dolt_diff_one_pk b on a.from_commit = b.from_commit`,
		// A non-unique from_commit index can match many rows per key, so the planner chooses a hash join over a lookup join.
		ExpectedPlan: "Project\n" +
			" ├─ columns: [a.to_pk]\n" +
			" └─ HashJoin\n" +
			"     ├─ (a.from_commit = b.from_commit)\n" +
			"     ├─ TableAlias(a)\n" +
			"     │   └─ Table\n" +
			"     │       └─ name: dolt_diff_one_pk\n" +
			"     └─ HashLookup\n" +
			"         ├─ left-key: (a.from_commit)\n" +
			"         ├─ right-key: (b.from_commit)\n" +
			"         └─ TableAlias(b)\n" +
			"             └─ Table\n" +
			"                 └─ name: dolt_diff_one_pk\n" +
			"",
	},
	{
		// The commit and primary key indexes support only single commits, so a range of commits is a table scan.
		Query: `select * from dolt_diff_one_pk where to_commit < 'abc'`,
		ExpectedPlan: "Filter\n" +
			" ├─ (dolt_diff_one_pk.to_commit < 'abc')\n" +
			" └─ Table\n" +
			"     └─ name: dolt_diff_one_pk\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_one_pk where from_commit IS NULL`,
		ExpectedPlan: "Filter\n" +
			" ├─ dolt_diff_one_pk.from_commit IS NULL\n" +
			" └─ Table\n" +
			"     └─ name: dolt_diff_one_pk\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_one_pk where to_commit >= 'abc' and to_pk=1`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_one_pk.to_commit >= 'abc') AND (dolt_diff_one_pk.to_pk = 1))\n" +
			" └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"     ├─ index: [dolt_diff_one_pk.to_pk]\n" +
			"     └─ filters: [{[1, 1]}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_one_pk where to_pk=1`,
		ExpectedPlan: "Filter\n" +
			" ├─ (dolt_diff_one_pk.to_pk = 1)\n" +
			" └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"     ├─ index: [dolt_diff_one_pk.to_pk]\n" +
			"     └─ filters: [{[1, 1]}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_one_pk where to_pk>=10 and to_pk<=100`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_one_pk.to_pk >= 10) AND (dolt_diff_one_pk.to_pk <= 100))\n" +
			" └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"     ├─ index: [dolt_diff_one_pk.to_pk]\n" +
			"     └─ filters: [{[10, 100]}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_one_pk where from_pk>=10 and from_pk<=100`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_one_pk.from_pk >= 10) AND (dolt_diff_one_pk.from_pk <= 100))\n" +
			" └─ IndexedTableAccess(dolt_diff_one_pk)\n" +
			"     ├─ index: [dolt_diff_one_pk.from_pk]\n" +
			"     └─ filters: [{[10, 100]}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_two_pk where to_pk1=1`,
		ExpectedPlan: "Filter\n" +
			" ├─ (dolt_diff_two_pk.to_pk1 = 1)\n" +
			" └─ IndexedTableAccess(dolt_diff_two_pk)\n" +
			"     ├─ index: [dolt_diff_two_pk.to_pk1,dolt_diff_two_pk.to_pk2]\n" +
			"     └─ filters: [{[1, 1], [NULL, ∞)}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_two_pk where to_pk1=1 and to_pk2=2`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_two_pk.to_pk1 = 1) AND (dolt_diff_two_pk.to_pk2 = 2))\n" +
			" └─ IndexedTableAccess(dolt_diff_two_pk)\n" +
			"     ├─ index: [dolt_diff_two_pk.to_pk1,dolt_diff_two_pk.to_pk2]\n" +
			"     └─ filters: [{[1, 1], [2, 2]}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_two_pk where to_pk1 < 1 and to_pk2 > 10`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_two_pk.to_pk1 < 1) AND (dolt_diff_two_pk.to_pk2 > 10))\n" +
			" └─ IndexedTableAccess(dolt_diff_two_pk)\n" +
			"     ├─ index: [dolt_diff_two_pk.to_pk1,dolt_diff_two_pk.to_pk2]\n" +
			"     └─ filters: [{(NULL, 1), (10, ∞)}]\n" +
			"",
	},
	{
		Query: `select * from dolt_diff_two_pk where from_pk1 < 1 and from_pk2 = 10`,
		ExpectedPlan: "Filter\n" +
			" ├─ ((dolt_diff_two_pk.from_pk1 < 1) AND (dolt_diff_two_pk.from_pk2 = 10))\n" +
			" └─ IndexedTableAccess(dolt_diff_two_pk)\n" +
			"     ├─ index: [dolt_diff_two_pk.from_pk1,dolt_diff_two_pk.from_pk2]\n" +
			"     └─ filters: [{(NULL, 1), [10, 10]}]\n" +
			"",
	},
}

var DoltCommitPlanTests = []queries.QueryPlanTest{
	{
		Query: "select * from dolt_log order by commit_hash;",
		ExpectedPlan: "Sort(dolt_log.commit_hash ASC)\n" +
			" └─ Table\n" +
			"     ├─ name: dolt_log\n" +
			"     └─ columns: [commit_hash committer email date message commit_order parents refs signature author author_email author_date]\n" +
			"",
	},
	{
		Query: "select message from dolt_log;",
		ExpectedPlan: "Table\n" +
			" ├─ name: dolt_log\n" +
			" └─ columns: [message]\n" +
			"",
	},
	{
		Query: "select * from dolt_diff order by commit_hash;",
		ExpectedPlan: "Sort(dolt_diff.commit_hash ASC)\n" +
			" └─ Table\n" +
			"     └─ name: dolt_diff\n" +
			"",
	},
	{
		Query: "select * from dolt_commits order by commit_hash;",
		ExpectedPlan: "Sort(dolt_commits.commit_hash ASC)\n" +
			" └─ Table\n" +
			"     └─ name: dolt_commits\n" +
			"",
	},
	{
		Query: "select * from dolt_commit_ancestors order by commit_hash;",
		ExpectedPlan: "Sort(dolt_commit_ancestors.commit_hash ASC)\n" +
			" └─ Table\n" +
			"     └─ name: dolt_commit_ancestors\n" +
			"",
	},
}
