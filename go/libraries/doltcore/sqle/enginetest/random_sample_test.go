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
	"fmt"
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/enginetest"
	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestDoltRandomSample(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11900
	var b strings.Builder
	b.WriteString("INSERT INTO t VALUES ")
	for i := 1; i <= 100; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d, 'val-%d')", i, i)
	}

	scripts := []queries.ScriptTest{
		{
			Name: "primary key table uses random sample plan",
			SetUpScript: []string{
				"CREATE TABLE t (id INT PRIMARY KEY, val VARCHAR(32))",
				b.String(),
			},
			Assertions: []queries.ScriptTestAssertion{
				{
					Query:    "EXPLAIN FORMAT=tree SELECT id, val FROM t ORDER BY RAND() LIMIT 5",
					Expected: []sql.Row{{"RandomSample(t, PRIMARY, 5)"}},
				},
				{
					Query:    "SELECT COUNT(DISTINCT id), COUNT(*) FROM (SELECT id, val FROM t ORDER BY RAND() LIMIT 5) s",
					Expected: []sql.Row{{int64(5), int64(5)}},
				},
				{
					Query: "EXPLAIN FORMAT=tree SELECT a.id, a.val FROM t AS a ORDER BY RAND() LIMIT 5",
					Expected: []sql.Row{
						{"TableAlias(a)"},
						{" └─ RandomSample(t, PRIMARY, 5)"},
					},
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
			Name: "keyless table keeps topn plan",
			SetUpScript: []string{
				"CREATE TABLE kl (id INT, val VARCHAR(32))",
				"INSERT INTO kl VALUES (1, 'a'), (2, 'b'), (3, 'c')",
			},
			Assertions: []queries.ScriptTestAssertion{
				{
					Query: "EXPLAIN FORMAT=tree SELECT id FROM kl ORDER BY RAND() LIMIT 1",
					Expected: []sql.Row{
						{"TopN(Limit: [1]; rand() ASC)"},
						{" └─ Table"},
						{"     ├─ name: kl"},
						{"     └─ columns: [id]"},
					},
				},
				{
					Query:    "SELECT COUNT(*) FROM (SELECT id FROM kl ORDER BY RAND() LIMIT 1) s",
					Expected: []sql.Row{{int64(1)}},
				},
			},
		},
		{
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
	}

	for _, script := range scripts {
		t.Run(script.Name, func(t *testing.T) {
			h := newDoltHarness(t)
			defer h.Close()
			enginetest.TestScript(t, h, script)
		})
	}
}
