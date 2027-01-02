// Copyright 2025 Dolthub, Inc.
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

package statspro

import (
	"context"
	"fmt"
	"io"
	"log"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	gms "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/gcctx"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/writer"
)

func TestScheduleLoop(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)

	{
		// add more data
		b := strings.Repeat("b", 100)
		require.NoError(t, executeQuery(ctx, sqlEng, "create table ab (a int primary key, b varchar(100), key (b,a))"))
		abIns := strings.Builder{}
		abIns.WriteString("insert into ab values")
		for i := range 200 {
			if i > 0 {
				abIns.WriteString(", ")
			}
			abIns.WriteString(fmt.Sprintf("(%d, '%s')", i, b))
		}
		require.NoError(t, executeQuery(ctx, sqlEng, abIns.String()))

		require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_restart()"))
		require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_wait()"))
		require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_stop()"))

		// 4 old + 2*7 new ab
		kv := sc.kv.(*memStats)
		require.Equal(t, 18, len(kv.buckets))
		require.Equal(t, 4, len(kv.bounds))
		require.Equal(t, 4, len(kv.templates))
		require.Equal(t, 2, len(sc.Stats.stats))
		stat := sc.Stats.stats[tableIndexesKey{"mydb", "main", "ab", ""}]
		require.Equal(t, 3, len(stat))
		require.Equal(t, 0, len(stat[0].Hist))
		require.Equal(t, 7, len(stat[1].Hist))
		require.Equal(t, 7, len(stat[2].Hist))
	}

	require.NoError(t, executeQuery(ctx, sqlEng, "drop table xy"))

	//doGcCycle(t, ctx, sc)
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_restart()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_gc()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_wait()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_stop()"))

	kv := sc.kv.(*memStats)
	require.Equal(t, 14, len(kv.buckets))
	require.Equal(t, 2, len(kv.bounds))
	require.Equal(t, 2, len(kv.templates))
	require.Equal(t, 1, len(sc.Stats.stats))
	stat := sc.Stats.stats[tableIndexesKey{"mydb", "main", "ab", ""}]
	require.Equal(t, 3, len(stat))
	require.Equal(t, 0, len(stat[0].Hist))
	require.Equal(t, 7, len(stat[1].Hist))
	require.Equal(t, 7, len(stat[1].Hist))
}

func TestAnalyze(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)

	require.NoError(t, executeQuery(ctx, sqlEng, "insert into xy values (-1,-1)"))

	//require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_restart()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "analyze table xy"))
	//require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_wait()"))
	//require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_stop()"))

	si, err := sc.Info(ctx)
	require.NoError(t, err)
	kv := sc.kv.(*memStats)
	require.Equal(t, 0, si.GcCnt)
	require.Equal(t, 1, si.DbCnt)
	require.Equal(t, false, si.Active)
	require.Equal(t, 6, len(kv.buckets))
	require.Equal(t, 4, len(kv.bounds))
	require.Equal(t, 2, len(kv.templates))
	require.Equal(t, 1, len(sc.Stats.stats))
	for _, tableStats := range sc.Stats.stats {
		require.Equal(t, 3, len(tableStats))
	}
}

// TestAnalyzeRevisionQualifiedTable verifies that ANALYZE TABLE on a revision-qualified table updates the statistics
// of that revision rather than those of the session's current branch.
func TestAnalyzeRevisionQualifiedTable(t *testing.T) {
	for _, name := range []string{"mydb/feature", "mydb@feature", "mydb/feat/x", "mydb@feat/x"} {
		t.Run(name, func(t *testing.T) {
			threads := sql.NewBackgroundThreads()
			defer threads.Shutdown()
			ctx, sqlEng, sc := defaultSetup(t, threads, true, false)

			_, branch := doltdb.SplitRevisionDbName(name)
			require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_commit('-Am', 'setup')"))
			require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_branch('"+branch+"')"))
			require.NoError(t, executeQuery(ctx, sqlEng, "insert into `mydb/"+branch+"`.xy values (1000, 1000)"))
			rows, err := executeQueryResults(ctx, sqlEng, "select count(*) from `mydb/"+branch+"`.xy")
			require.NoError(t, err)
			branchRowCnt := uint64(rows[0][0].(int64))

			require.NoError(t, executeQuery(ctx, sqlEng, "analyze table `"+name+"`.xy"))

			sc.mu.Lock()
			branchStats := sc.Stats.stats[tableIndexesKey{"mydb", branch, "xy", ""}]
			sc.mu.Unlock()
			require.NotEmpty(t, branchStats)
			require.Equal(t, branchRowCnt, branchStats[0].RowCnt)
		})
	}
}

// TestCommitHashRevisionUsesDefaultBranchStats verifies that a commit hash revision database, which has no statistics
// of its own, uses those of the default branch.
func TestCommitHashRevisionUsesDefaultBranchStats(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)

	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_commit('-Am', 'setup')"))
	rows, err := executeQueryResults(ctx, sqlEng, "select dolt_hashof('main')")
	require.NoError(t, err)
	revDbName := "mydb/" + rows[0][0].(string)

	require.NoError(t, runQueries(ctx, sqlEng,
		"insert into xy values (1000, 1000)",
		"call dolt_commit('-Am', 'diverge')",
		"call dolt_stats_restart()",
		"call dolt_stats_wait()",
		"call dolt_stats_stop()",
	))

	revDb, err := dsess.DSessFromSess(ctx.Session).Provider().Database(ctx, revDbName)
	require.NoError(t, err)
	revTable, ok, err := revDb.GetTableInsensitive(ctx, "xy")
	require.NoError(t, err)
	require.True(t, ok)

	rowCnt, err := sc.RowCount(ctx, "", revDbName, revTable)
	require.NoError(t, err)
	require.Equal(t, uint64(501), rowCnt)
	tableStats, err := sc.GetTableStats(ctx, "", revDbName, revTable)
	require.NoError(t, err)
	require.Len(t, tableStats, 3)
	primary, ok := sc.GetStats(ctx, sql.NewStatQualifier(revDbName, "", "xy", "primary"), nil)
	require.True(t, ok)
	require.Equal(t, uint64(501), primary.RowCount())
}

// TestAnalyzeTableResultsNotOverwrittenByWorker verifies that ANALYZE TABLE
// results are not overwritten by a background statistics worker that began
// computing on an earlier table state.
func TestAnalyzeTableResultsNotOverwrittenByWorker(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()

	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)

	genStart := sc.genCnt.Load()
	staleStats, err := sc.newStatsForRoot(ctx, nil, true, false)
	require.NoError(t, err)
	require.NotEmpty(t, staleStats.stats, "stale stats should not be empty")

	require.NoError(t, executeQuery(ctx, sqlEng, "insert into xy values (500, 500)"))
	require.NoError(t, executeQuery(ctx, sqlEng, "analyze table xy"))

	xyKey := tableIndexesKey{"mydb", "main", "xy", ""}
	correctStats := sc.Stats.stats[xyKey]
	require.NotEmpty(t, correctStats, "ANALYZE TABLE should produce stats for xy")
	correctRowCnt := correctStats[0].RowCnt
	require.Equal(t, uint64(501), correctRowCnt, "ANALYZE TABLE should count all 501 rows")

	swapped, err := sc.trySwapStats(ctx, genStart, staleStats, nil)
	require.NoError(t, err)
	require.False(t, swapped, "a background worker that started before ANALYZE TABLE must not overwrite the results")

	afterStats := sc.Stats.stats[xyKey]
	require.NotEmpty(t, afterStats, "stats must not be cleared after a background worker runs")
	require.Equal(t, correctRowCnt, afterStats[0].RowCnt, "ANALYZE TABLE row count must not be changed by a background worker")
}

func TestModifyColumn(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = false
	{
		runBlock(t, ctx, sqlEng, "alter table xy modify column y bigint")

		kv := sc.kv.(*memStats)
		require.Equal(t, 10, len(kv.buckets))
		require.Equal(t, 4, len(kv.bounds))
		require.Equal(t, 4, len(kv.templates))
		require.Equal(t, 1, len(sc.Stats.stats))
		stat := sc.Stats.stats[tableIndexesKey{"mydb", "main", "xy", ""}]
		require.Equal(t, 0, len(stat[0].Hist))
		require.Equal(t, 4, len(stat[1].Hist))
		require.Equal(t, 2, len(stat[2].Hist))

		runBlock(t, ctx, sqlEng, "call dolt_stats_gc()")
		require.Equal(t, 6, sc.Len())
	}
}

func TestAddColumn(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = false

	runBlock(t, ctx, sqlEng,
		"alter table xy add column z int",
	)

	kv := sc.kv.(*memStats)
	require.Equal(t, 4, len(kv.buckets))
	require.Equal(t, 2, len(kv.bounds))
	require.Equal(t, 4, len(kv.templates)) // +2 for new schema
	require.Equal(t, 1, len(sc.Stats.stats))
	stat := sc.Stats.stats[tableIndexesKey{"mydb", "main", "xy", ""}]
	require.Equal(t, 0, len(stat[0].Hist))
	require.Equal(t, 2, len(stat[1].Hist))
	require.Equal(t, 2, len(stat[2].Hist))
}

func TestDropIndex(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = false

	runBlock(t, ctx, sqlEng,
		"alter table xy drop index y",
	)

	kv := sc.kv.(*memStats)
	require.Equal(t, 4, len(kv.buckets))
	require.Equal(t, 2, len(kv.bounds))
	require.Equal(t, 3, len(kv.templates))
	require.Equal(t, 1, len(sc.Stats.stats))
	stat := sc.Stats.stats[tableIndexesKey{"mydb", "main", "xy", ""}]
	require.Equal(t, 2, len(stat))
	require.Equal(t, 0, len(stat[0].Hist))
	require.Equal(t, 2, len(stat[1].Hist))

	runBlock(t, ctx, sqlEng, "call dolt_stats_gc()")

	kv = sc.kv.(*memStats)
	require.Equal(t, 2, len(kv.buckets))
	require.Equal(t, 1, len(kv.bounds))
	require.Equal(t, 1, len(kv.templates))
	require.Equal(t, 1, len(sc.Stats.stats))
	stat = sc.Stats.stats[tableIndexesKey{"mydb", "main", "xy", ""}]
	require.Equal(t, 2, len(stat))
	require.Equal(t, 0, len(stat[0].Hist))
	require.Equal(t, 2, len(stat[1].Hist))
}

func TestDropTable(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = false

	runBlock(t, ctx, sqlEng,
		"create table ab (a int primary key, b int)",
		"insert into ab values (0,0)",
		"drop table xy",
	)

	kv := sc.kv.(*memStats)
	require.Equal(t, 5, len(kv.buckets))
	require.Equal(t, 3, len(kv.bounds))
	require.Equal(t, 3, len(kv.templates))
	require.Equal(t, 1, len(sc.Stats.stats))
	stat := sc.Stats.stats[tableIndexesKey{"mydb", "main", "ab", ""}]
	require.Equal(t, 2, len(stat))
	require.Equal(t, 0, len(stat[0].Hist))
	require.Equal(t, 1, len(stat[1].Hist))

	runBlock(t, ctx, sqlEng, "call dolt_stats_gc()")

	kv = sc.kv.(*memStats)
	require.Equal(t, 1, len(kv.buckets))
	require.Equal(t, 1, len(kv.bounds))
	require.Equal(t, 1, len(kv.templates))
	require.Equal(t, 1, len(sc.Stats.stats))
	stat = sc.Stats.stats[tableIndexesKey{"mydb", "main", "ab", ""}]
	require.Equal(t, 2, len(stat))
	require.Equal(t, 0, len(stat[0].Hist))
	require.Equal(t, 1, len(stat[1].Hist))
}

func TestDeleteAboveBoundary(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = false

	runBlock(t, ctx, sqlEng,
		"alter table xy drop index y",
		"delete from xy where x > 498",
		"call dolt_stats_wait()",
	)

	kv := sc.kv.(*memStats)
	require.Equal(t, 5, len(kv.buckets)) // 1 for new chunk
	require.Equal(t, 2, len(kv.bounds))
	require.Equal(t, 3, len(kv.templates)) // +1 for schema change
	require.Equal(t, 1, len(sc.Stats.stats))
	stat := sc.Stats.stats[tableIndexesKey{db: "mydb", branch: "main", table: "xy"}]
	require.Equal(t, 0, len(stat[0].Hist))
	require.Equal(t, 2, len(stat[1].Hist))

	runBlock(t, ctx, sqlEng, "call dolt_stats_gc()")

	require.Equal(t, 2, sc.Len())
}

func TestDeleteBelowBoundary(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = false

	runBlock(t, ctx, sqlEng,
		"alter table xy drop index y",
		"delete from xy where x > 410",
		"call dolt_stats_wait()",
	)

	kv := sc.kv.(*memStats)

	require.Equal(t, 5, len(kv.buckets)) // +1 rewrite partial chunk
	require.Equal(t, 3, len(kv.bounds))  // +1 rewrite first chunk
	require.Equal(t, 3, len(kv.templates))
	require.Equal(t, 1, len(sc.Stats.stats))
	stat := sc.Stats.stats[tableIndexesKey{db: "mydb", branch: "main", table: "xy"}]
	require.Equal(t, 0, len(stat[0].Hist))
	require.Equal(t, 1, len(stat[1].Hist))

	runBlock(t, ctx, sqlEng, "call dolt_stats_gc()")

	require.Equal(t, 1, sc.Len())

}

func TestDeleteOnBoundary(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = false

	runBlock(t, ctx, sqlEng,
		"alter table xy drop index y",
		// PRIMARY boundary chunk -> rewrite y_idx's second
		"delete from xy where x > 414",
	)

	kv := sc.kv.(*memStats)
	require.Equal(t, 4, len(kv.buckets))
	require.Equal(t, 2, len(kv.bounds))
	require.Equal(t, 3, len(kv.templates)) // +1 schema change
	require.Equal(t, 1, len(sc.Stats.stats))
	stat := sc.Stats.stats[tableIndexesKey{db: "mydb", branch: "main", table: "xy"}]
	require.Equal(t, 0, len(stat[0].Hist))
	require.Equal(t, 1, len(stat[1].Hist))

	runBlock(t, ctx, sqlEng, "call dolt_stats_gc()")

	require.Equal(t, 1, sc.Len())
}

func TestAddDropDatabases(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = false

	{
		runBlock(t, ctx, sqlEng,
			"create database otherdb",
			"use otherdb",
			"create table t (i int primary key)",
			"insert into t values (0), (1)",
			"call dolt_stats_wait()",
		)

		// xy and t
		kv := sc.kv.(*memStats)
		require.Equal(t, 5, len(kv.buckets))
		require.Equal(t, 3, len(kv.bounds))
		require.Equal(t, 3, len(kv.templates))
		require.Equal(t, 2, len(sc.Stats.stats))
		stat := sc.Stats.stats[tableIndexesKey{db: "otherdb", branch: "main", table: "t"}]
		require.Equal(t, 2, len(stat))
	}

	{
		runBlock(t, ctx, sqlEng, "drop database otherdb")
		_, ok := sc.Stats.stats[tableIndexesKey{db: "otherdb", branch: "main", table: "t"}]
		require.False(t, ok)
	}
}

func TestGC(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)

	{
		runBlock(t, ctx, sqlEng,
			"create database otherdb",
			"use otherdb",
			"create table t (i int primary key)",
			"insert into t values (0), (1)",

			"create database thirddb",
			"use thirddb",
			"create table s (i int primary key, j int, key (j))",
			"insert into s values (0,0), (1,1), (2,2)",
		)

		kv := sc.kv.(*memStats)
		require.Equal(t, 3, sc.Stats.DbCnt)

		runBlock(t, ctx, sqlEng,
			"drop database otherdb",
			"alter table s drop index j",
			"call dolt_stats_gc()",
		)

		// test for cleanup
		require.Equal(t, sc.Stats.DbCnt, 2)

		kv = sc.kv.(*memStats)
		require.Equal(t, 5, len(kv.buckets))
		require.Equal(t, 3, len(kv.bounds))
		require.Equal(t, 3, len(kv.templates))
		require.Equal(t, 2, len(sc.Stats.stats))
	}
}

func TestBranches(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = true
	{
		runBlock(t, ctx, sqlEng,
			"call dolt_commit('-Am', 'add xy')",
			"create database otherdb",
			"use otherdb",
			"create table t (i int primary key)",
			"insert into t values (0), (1)",
			"call dolt_commit('-Am', 'add t')",

			"create database thirddb",
			"use thirddb",
			"create table s (i int primary key, j int, key (j))",
			"insert into s values (0,0), (1,1), (2,2)",
			"call dolt_commit('-Am', 'add s')",
		)

		require.Equal(t, sc.Stats.DbCnt, 3)

		stat, ok := sc.Stats.stats[tableIndexesKey{"otherdb", "feat2", "t", ""}]
		require.False(t, ok)
		stat, ok = sc.Stats.stats[tableIndexesKey{"otherdb", "feat3", "t", ""}]
		require.False(t, ok)
		stat, ok = sc.Stats.stats[tableIndexesKey{"otherdb", "main", "t", ""}]
		require.Equal(t, 2, len(stat))
		stat = sc.Stats.stats[tableIndexesKey{"thirddb", "main", "s", ""}]
		require.Equal(t, 3, len(stat))

		runBlock(t, ctx, sqlEng,
			"use mydb",
			"call dolt_checkout('-b', 'feat1')",

			"use otherdb",
			"call dolt_checkout('-b', 'feat2')",
			"insert into t values (2), (3)",
			"call dolt_commit('-Am', 'insert into t')",
			"call dolt_checkout('-b', 'feat3')",
			"drop table t",
			"call dolt_commit('-Am', 'drop t')",

			"use thirddb",
			"call dolt_checkout('-b', 'feat1')",
			"alter table s drop index j",
			"call dolt_commit('-Am', 'drop index j')",
		)
		// mydb: main, feat1
		// otherdb: main, feat2, feat3
		// thirddb: main, feat1
		require.Equal(t, sc.Stats.DbCnt, 7)

		stat, ok = sc.Stats.stats[tableIndexesKey{"mydb", "feat1", "xy", ""}]
		require.True(t, ok)
		require.Equal(t, 3, len(stat))
		stat, ok = sc.Stats.stats[tableIndexesKey{"otherdb", "feat2", "t", ""}]
		require.True(t, ok)
		require.Equal(t, 2, len(stat))
		stat, ok = sc.Stats.stats[tableIndexesKey{"otherdb", "feat3", "t", ""}]
		require.False(t, ok)
		stat, ok = sc.Stats.stats[tableIndexesKey{"thirddb", "feat1", "s", ""}]
		require.True(t, ok)
		require.Equal(t, 2, len(stat))

		// mydb: 4 shared
		// otherdb: 1 + 1
		// thirddb: 2 + shared
		kv := sc.kv.(*memStats)
		require.Equal(t, 4+2+2, len(kv.buckets))
		require.Equal(t, 2+(1+1)+2, len(kv.bounds))
		require.Equal(t, 2+1+(2+1), len(kv.templates))
		require.Equal(t, 7-1, len(sc.Stats.stats))

		runBlock(t, ctx, sqlEng,
			"drop database otherdb",
		)
		// mydb: main, feat1
		// thirddb: main, feat1
		require.Equal(t, 4, sc.Stats.DbCnt)

		stat, ok = sc.Stats.stats[tableIndexesKey{"otherdb", "feat2", "t", ""}]
		require.False(t, ok)
		stat, ok = sc.Stats.stats[tableIndexesKey{"otherdb", "main", "t", ""}]
		require.False(t, ok)

		runBlock(t, ctx, sqlEng,
			"use mydb",
			"call dolt_checkout('main')",
			"call dolt_branch('-D', 'feat1')",
		)
		// mydb: main
		// thirddb: main, feat1
		require.Equal(t, sc.Stats.DbCnt, 3)

		stat, ok = sc.Stats.stats[tableIndexesKey{"mydb", "feat1", "xy", ""}]
		require.False(t, ok)
		stat, ok = sc.Stats.stats[tableIndexesKey{"mydb", "main", "xy", ""}]
		require.True(t, ok)

		runBlock(t, ctx, sqlEng, "call dolt_stats_gc()")

		// 3 dbs remaining, mydb/main, thirddb/feat1, thirddb/main
		kv = sc.kv.(*memStats)
		require.Equal(t, 4+2, len(kv.buckets))
		require.Equal(t, 4, len(kv.bounds))
		require.Equal(t, 5, len(kv.templates))
		require.Equal(t, 3, len(sc.Stats.stats))
	}
}

func runBlock(t *testing.T, ctx *sql.Context, sqlEng *gms.Engine, qs ...string) {
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_restart()"))
	for _, q := range qs {
		require.NoError(t, executeQuery(ctx, sqlEng, q))
	}
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_wait()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_stop()"))
}

func TestBucketCounting(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, true, false)
	sc.enableGc = false

	// add more data
	b := strings.Repeat("b", 100)
	require.NoError(t, executeQuery(ctx, sqlEng, "create table ab (a int primary key, b varchar(100), key (b,a))"))
	abIns := strings.Builder{}
	abIns.WriteString("insert into ab values")
	for i := range 200 {
		if i > 0 {
			abIns.WriteString(", ")
		}
		abIns.WriteString(fmt.Sprintf("(%d, '%s')", i, b))
	}
	runBlock(t, ctx, sqlEng, abIns.String())

	// 4 old + 2*7 new ab
	kv := sc.kv.(*memStats)
	require.Equal(t, 18, len(kv.buckets))
	require.Equal(t, 2, len(sc.Stats.stats))

	runBlock(t, ctx, sqlEng,
		"create table cd (c int primary key, d varchar(200), key (d,c))",
		"insert into cd select a,b from ab",
	)

	// no new buckets
	kv = sc.kv.(*memStats)
	require.Equal(t, 18, len(kv.buckets))
	require.Equal(t, 3, len(sc.Stats.stats))
}

func TestDropOnlyDb(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, false, false)
	require.NoError(t, sc.Restart(ctx))

	_, ok := sc.kv.(*prollyStats)
	require.True(t, ok)
	statsPath, err := sc.statsBackingDb.Abs("")
	require.NoError(t, err)
	require.Equal(t, "mydb", filepath.Base(statsPath))

	// what happens when we drop the only database? swap to memory?
	// add first database, switch to prolly?
	runBlock(t, ctx, sqlEng, "drop database mydb")

	<-sc.Stop()

	// empty memory KV
	_, ok = sc.kv.(*memStats)
	require.True(t, ok)
	require.Equal(t, nil, sc.statsBackingDb)

	require.NoError(t, executeQuery(ctx, sqlEng, "create database otherdb"))

	// empty prollyKv
	_, ok = sc.kv.(*prollyStats)
	require.True(t, ok)
	statsPath, err = sc.statsBackingDb.Abs("")
	require.NoError(t, err)
	require.Equal(t, "otherdb", filepath.Base(statsPath))
}

func TestRotateBackingDb(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := defaultSetup(t, threads, false, false)

	runBlock(t, ctx, sqlEng, "create database backupdb",
		"use backupdb",
		"create table xy (x int primary key, y int)",
		"insert into xy values (0,0), (1,1), (2,2)",
	)

	require.Equal(t, 5, sc.kv.Len())
	require.Equal(t, 2, len(sc.Stats.stats))

	runBlock(t, ctx, sqlEng, "drop database mydb")

	_, ok := sc.kv.(*prollyStats)
	require.True(t, ok)
	statsPath, err := sc.statsBackingDb.Abs("")
	require.NoError(t, err)
	require.Equal(t, "backupdb", filepath.Base(statsPath))

	// lost the backing storage, previous in-memory moves into new kv
	require.Equal(t, 5, sc.kv.Len())
	require.Equal(t, 1, len(sc.Stats.stats))

}

func TestFailedRotateStorage(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, _, sc := defaultSetup(t, threads, false, false)

	prev, ok := sc.kv.(*prollyStats)
	require.True(t, ok)

	// Without a home directory provider, creating the new stats database fails.
	sc.getUserHomeDir = nil
	require.Error(t, sc.rotateStorage(ctx))

	// The rotation closed |prev|, which must not be left in place to be used or closed again.
	require.Same(t, prev.mem, sc.kv)
	require.Equal(t, 4, sc.kv.Len())
}

func TestPanic(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := emptySetup(t, threads, false, true)
	sc.SetEnableGc(true)

	require.NoError(t, sc.Restart(ctx))

	sc.rateLimiter.execute(ctx, func() error {
		panic("test panic")
	})

	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_wait()"))
}

func TestMemoryOnly(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := emptySetup(t, threads, true, true)
	sc.SetEnableGc(false)

	require.NoError(t, sc.Restart(ctx))

	runBlock(t, ctx, sqlEng, "create database otherdb",
		"create table xy (x int primary key, y int)",
		"insert into xy values (0,0), (1,1), (2,2)",
		"call dolt_stats_wait()",
	)

	_, ok := sc.kv.(*memStats)
	require.True(t, ok, "expected *memStats")
}

func newStatsCoord(t *testing.T, bthreads *sql.BackgroundThreads) *StatsController {
	dEnv := dtestutils.CreateTestEnv()
	sqlEng, ctx := newTestEngine(context.Background(), t, dEnv, bthreads)
	ctx.Session.SetClient(sql.Client{
		User:    "billy boy",
		Address: "bigbillie@fake.horse",
	})

	setTimers(t, ctx, 1*time.Millisecond, 100*time.Millisecond)

	return sqlEng.Analyzer.Catalog.StatsProvider.(*StatsController)
}

func emptySetup(t *testing.T, threads *sql.BackgroundThreads, memOnly bool, gcEnabled bool) (*sql.Context, *gms.Engine, *StatsController) {
	return emptySetupDetail(t, threads, memOnly, gcEnabled, false)
}

func emptySetupDetail(t *testing.T, threads *sql.BackgroundThreads, memOnly bool, gcEnabled bool, fsEnabled bool) (*sql.Context, *gms.Engine, *StatsController) {
	var dEnv *env.DoltEnv
	if fsEnabled {
		dEnv = dtestutils.CreateTestEnvForLocalFilesystem()
	} else {
		dEnv = dtestutils.CreateTestEnv()
	}
	sqlEng, ctx := newTestEngine(context.Background(), t, dEnv, threads)
	ctx.Session.SetClient(sql.Client{
		User:    "billy boy",
		Address: "bigbillie@fake.horse",
	})

	setTimers(t, ctx, 1*time.Millisecond, 100*time.Millisecond)
	vars := ctx.SystemVariables()
	if memOnly {
		require.NoError(t, vars.AssignValues(ctx, map[string]interface{}{
			dsess.DoltStatsMemoryOnly: int8(1),
		}))
	} else {
		require.NoError(t, vars.AssignValues(ctx, map[string]interface{}{
			dsess.DoltStatsMemoryOnly: int8(0),
		}))
	}
	if gcEnabled {
		require.NoError(t, vars.AssignValues(ctx, map[string]interface{}{
			dsess.DoltStatsGCEnabled: int8(1),
		}))
	} else {
		require.NoError(t, vars.AssignValues(ctx, map[string]interface{}{
			dsess.DoltStatsGCEnabled: int8(0),
		}))
	}

	sc := sqlEng.Analyzer.Catalog.StatsProvider.(*StatsController)
	sc.SetEnableGc(false)

	require.NoError(t, sc.Restart(ctx))

	ctx, _ = sc.ctxGen(ctx)
	ctx.Session.SetClient(sql.Client{
		User:    "billy boy",
		Address: "bigbillie@fake.horse",
	})
	require.NoError(t, executeQuery(ctx, sqlEng, "create database mydb"))
	require.NoError(t, executeQuery(ctx, sqlEng, "use mydb"))

	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_wait()"))
	<-sc.Stop()

	var sqlDbs []sqle.Database
	for _, db := range sqlEng.Analyzer.Catalog.DbProvider.AllDatabases(ctx) {
		if sqlDb, ok := db.(sqle.Database); ok {
			branch := ref.NewBranchRef("main")
			db, err := sqle.RevisionDbForBranch(ctx, sqlDb, branch.GetPath(), branch.GetPath()+"/"+sqlDb.AliasedName())
			require.NoError(t, err)
			sqlDbs = append(sqlDbs, db.(sqle.Database))
		}
	}

	if memOnly {
		statsKv := NewMemStats()
		sc.kv = statsKv
	}

	return ctx, sqlEng, sc
}

func defaultSetup(t *testing.T, threads *sql.BackgroundThreads, memOnly bool, gcEnabled bool) (*sql.Context, *gms.Engine, *StatsController) {
	return defaultSetupDetail(t, threads, memOnly, gcEnabled, false)
}

func defaultSetupDetail(t *testing.T, threads *sql.BackgroundThreads, memOnly bool, gcEnabled bool, fsEnabled bool) (*sql.Context, *gms.Engine, *StatsController) {
	ctx, sqlEng, sc := emptySetupDetail(t, threads, memOnly, gcEnabled, fsEnabled)
	//sc.Debug = true

	require.NoError(t, executeQuery(ctx, sqlEng, "create table xy (x int primary key, y int, key (y,x))"))

	xyIns := strings.Builder{}
	xyIns.WriteString("insert into xy values")
	for i := range 500 {
		if i > 0 {
			xyIns.WriteString(", ")
		}
		xyIns.WriteString(fmt.Sprintf("(%d, %d)", i, i%25))
	}
	require.NoError(t, executeQuery(ctx, sqlEng, xyIns.String()))

	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_restart()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_wait()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_stop()"))

	var kv *memStats
	switch s := sc.kv.(type) {
	case *memStats:
		kv = s
	case *prollyStats:
		kv = s.mem
	}
	require.Equal(t, 4, len(kv.buckets))
	require.Equal(t, 2, len(kv.bounds))
	require.Equal(t, 2, len(kv.templates))
	require.Equal(t, 1, len(sc.Stats.stats))
	for _, tableStats := range sc.Stats.stats {
		require.Equal(t, 3, len(tableStats))
	}

	switch s := sc.kv.(type) {
	case *memStats:
		kv = s
	case *prollyStats:
		kv = s.mem
	}
	require.Equal(t, 4, len(kv.buckets))
	require.Equal(t, 2, len(kv.bounds))
	require.Equal(t, 2, len(kv.templates))
	require.Equal(t, 1, len(sc.Stats.stats))
	for _, tableStats := range sc.Stats.stats {
		require.Equal(t, 3, len(tableStats))
	}

	return ctx, sqlEng, sc
}

func executeQuery(ctx *sql.Context, eng *gms.Engine, query string) error {
	_, iter, _, err := eng.Query(ctx, query)
	if err != nil {
		return err
	}
	for {
		_, err = iter.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	return iter.Close(ctx) // tx commit
}

// runQueries executes |queries| in order, returning the first error.
func runQueries(ctx *sql.Context, eng *gms.Engine, queries ...string) error {
	for _, q := range queries {
		if err := executeQuery(ctx, eng, q); err != nil {
			return fmt.Errorf("query %q failed: %w", q, err)
		}
	}
	return nil
}

func executeQueryResults(ctx *sql.Context, eng *gms.Engine, query string) ([]sql.Row, error) {
	_, iter, _, err := eng.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	var ret []sql.Row
	for {
		r, err := iter.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		ret = append(ret, r)
	}
	return ret, iter.Close(ctx) // tx commit
}

func newTestEngine(ctx context.Context, t *testing.T, dEnv *env.DoltEnv, threads *sql.BackgroundThreads) (*gms.Engine, *sql.Context) {
	vars := sqle.NewEngineVariables()
	pro, err := sqle.NewDoltDatabaseProviderWithDatabases("main", dEnv.FS, nil, nil, sql.EngineOverrides{})
	if err != nil {
		panic(err)
	}

	mrEnv, err := env.MultiEnvForDirectory(ctx, dEnv.FS, dEnv)
	if err != nil {
		panic(err)
	}

	sc := NewStatsController(logrus.StandardLogger(), threads, dEnv)
	t.Cleanup(func() {
		sc.Close()
	})

	gcSafepointController := gcctx.NewGCSafepointController()

	doltSession, err := dsess.NewDoltSession(sql.NewBaseSessionWithVariables(vars), pro, dEnv.Config.WriteableConfig(), branch_control.CreateDefaultController(ctx), sc, writer.NewWriteSession, gcSafepointController, nil, nil)
	if err != nil {
		panic(err)
	}

	sqlCtx := sql.NewContext(ctx, sql.WithSession(doltSession))
	sqlCtx.SetCurrentDatabase(mrEnv.GetFirstDatabase())

	ctxGen := func(ctx context.Context) (*sql.Context, error) {
		doltSession, err := dsess.NewDoltSession(sql.NewBaseSessionWithVariables(vars), pro, dEnv.Config.WriteableConfig(), branch_control.CreateDefaultController(ctx), sc, writer.NewWriteSession, gcSafepointController, nil, nil)
		if err != nil {
			return nil, err
		}
		return sql.NewContext(ctx, sql.WithSession(doltSession)), nil
	}

	pro.InitDatabaseHooks = append(pro.InitDatabaseHooks, NewInitDatabaseHook(sc))
	pro.DropDatabaseHooks = append(pro.DropDatabaseHooks, NewDropDatabaseHook(sc))

	sqlEng := gms.New(analyzer.NewBuilder(pro).Build(), &gms.Config{
		IsReadOnly:      false,
		IsServerLocked:  false,
		EngineVariables: vars,
	})

	if err := sc.Init(sqlCtx, pro, ctxGen, pro.AllDatabases(sqlCtx)); err != nil {
		log.Fatal(err)
	}
	sqlEng.Analyzer.Catalog.StatsProvider = sc
	return sqlEng, sqlCtx
}

func setTimers(t *testing.T, ctx *sql.Context, jobI, gcI time.Duration) {
	if jobI > 0 {
		_, origJob, _ := ctx.SystemVariables().GetGlobal(dsess.DoltStatsJobInterval)
		ctx.SystemVariables().SetGlobal(ctx, dsess.DoltStatsJobInterval, strconv.Itoa(int(jobI/time.Millisecond)))
		t.Cleanup(func() {
			ctx.SystemVariables().SetGlobal(ctx, dsess.DoltStatsJobInterval, origJob)
		})
	}
	if gcI > 0 {
		_, origGc, _ := ctx.SystemVariables().GetGlobal(dsess.DoltStatsGCInterval)
		ctx.SystemVariables().SetGlobal(ctx, dsess.DoltStatsGCInterval, strconv.Itoa(int(gcI/time.Millisecond)))
		t.Cleanup(func() {
			ctx.SystemVariables().SetGlobal(ctx, dsess.DoltStatsGCInterval, origGc)
		})
	}
}

func TestStatsProcedureArgs(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := emptySetup(t, threads, true, true)

	for _, tt := range []struct {
		query  string
		expErr string
	}{
		{"call dolt_stats_restart('x')", "dolt_stats_restart takes no arguments"},
		{"call dolt_stats_stop('x')", "dolt_stats_stop takes no arguments"},
		{"call dolt_stats_purge('x')", "dolt_stats_purge takes no arguments"},
		{"call dolt_stats_wait('x')", "dolt_stats_wait takes no arguments"},
		{"call dolt_stats_flush('x')", "dolt_stats_flush takes no arguments"},
		{"call dolt_stats_once('x')", "dolt_stats_once takes no arguments"},
		{"call dolt_stats_gc('x')", "dolt_stats_gc takes no arguments"},
		{"call dolt_stats_info('--long')", "unknown argument '--long'"},
		{"call dolt_stats_info('--short', '--short')", "at most one argument"},
		{"call dolt_stats_timers()", "expected timer arguments"},
		{"call dolt_stats_timers(1)", "expected timer arguments"},
		{"call dolt_stats_timers(0, 1000000000)", "invalid job interval '0'"},
		{"call dolt_stats_timers(-1, 1000000000)", "invalid job interval '-1'"},
		{"call dolt_stats_timers('x', 1000000000)", "invalid job interval 'x'"},
		{"call dolt_stats_timers(1, 0)", "invalid gc interval '0'"},
		{"call dolt_stats_timers(1, -1)", "invalid gc interval '-1'"},
		{"call dolt_stats_timers(1, 999999999)", "invalid gc interval '999999999'"},
		{"call dolt_stats_timers(1, '9223372036854775808')", "invalid gc interval '9223372036854775808'"},
	} {
		t.Run(tt.query, func(t *testing.T) {
			require.ErrorContains(t, executeQuery(ctx, sqlEng, tt.query), tt.expErr)
		})
	}

	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_info()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_info('-s')"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_timers(1000000, 2000000000)"))
	require.Equal(t, 2*time.Second, sc.gcInterval)
}

func TestZeroGcIntervalUsesDefault(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, _, sc := emptySetup(t, threads, true, true)
	_, orig, _ := ctx.SystemVariables().GetGlobal(dsess.DoltStatsGCInterval)
	require.NoError(t, ctx.SystemVariables().SetGlobal(ctx, dsess.DoltStatsGCInterval, int64(0)))
	t.Cleanup(func() {
		ctx.SystemVariables().SetGlobal(ctx, dsess.DoltStatsGCInterval, orig)
	})

	require.NoError(t, sc.Restart(ctx))
	require.Equal(t, defaultGcInterval, sc.gcInterval)
	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	require.NoError(t, sc.WaitForSync(waitCtx))
}

func TestStatsGcConcurrency(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := emptySetup(t, threads, false, true)
	sc.SetEnableGc(true)
	setTimers(t, ctx, 1*time.Millisecond, 100*time.Millisecond)
	require.NoError(t, sc.Restart(ctx))

	addDb := func(ctx *sql.Context, dbName string) error {
		return runQueries(ctx, sqlEng, "create database "+dbName)
	}

	addData := func(ctx *sql.Context, dbName string, i int) error {
		return runQueries(ctx, sqlEng,
			"use "+dbName,
			"create table xy (x int primary key, y int)",
			"insert into xy values (0,0),(1,1),(2,2),(3,3),(4,4),(5,5), (6,"+strconv.Itoa(i)+")",
		)
	}

	dropDb := func(dropCtx *sql.Context, dbName string) error {
		return runQueries(dropCtx, sqlEng,
			"use mydb",
			"drop database "+dbName,
		)
	}

	iters := 20
	dbs := make(chan string, iters)

	eg, egCtx := errgroup.WithContext(t.Context())
	// it is important to use new sessions for this test, to avoid working root conflicts
	addCtx, _ := sc.ctxGen(egCtx)
	writeCtx, _ := sc.ctxGen(egCtx)
	dropCtx, _ := sc.ctxGen(egCtx)

	eg.Go(func() error {
		defer close(dbs)
		for i := range iters {
			dbName := "db" + strconv.Itoa(i)
			if err := addDb(addCtx, dbName); err != nil {
				return err
			}
			if err := addData(writeCtx, dbName, i); err != nil {
				return err
			}
			dbs <- dbName
		}
		return nil
	})

	eg.Go(func() error {
		i := 0
		for db := range dbs {
			if i%2 == 0 {
				time.Sleep(10 * time.Millisecond)
				if err := dropDb(dropCtx, db); err != nil {
					return err
				}
			}
			i++
		}
		return nil
	})

	require.NoError(t, eg.Wait())

	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_wait()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_gc()"))

	<-sc.Stop()

	// 101 dbs, 100 with stats (not main)
	require.Equal(t, iters/2, len(sc.Stats.stats))
	//require.NoError(t, sc.ValidateState(ctx))
	require.Equal(t, iters/2, sc.kv.Len())
}

func TestStatsBranchConcurrency(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := emptySetup(t, threads, false, false)
	setTimers(t, ctx, 1*time.Millisecond, time.Hour)
	require.NoError(t, sc.Restart(ctx))

	addBranch := func(ctx *sql.Context, i int) error {
		branchName := "branch" + strconv.Itoa(i)
		return runQueries(ctx, sqlEng,
			"use mydb",
			"call dolt_checkout('main')",
			"call dolt_checkout('-b', '"+branchName+"')",
		)
	}

	addData := func(ctx *sql.Context, i int) error {
		branchName := "branch" + strconv.Itoa(i)
		return runQueries(ctx, sqlEng,
			"use mydb",
			"call dolt_checkout('"+branchName+"')",
			"create table xy (x int primary key, y int)",
			"insert into xy values (0,0),(1,1),(2,2),(3,3),(4,4),(5,5), (6,"+strconv.Itoa(i)+")",
			"call dolt_stats_wait()",
		)
	}

	dropBranch := func(dropCtx *sql.Context, branchName string) error {
		return runQueries(dropCtx, sqlEng,
			"use mydb",
			"call dolt_branch('-d', '"+branchName+"')",
		)
	}

	iters := 20
	branches := make(chan string, iters)

	eg, egCtx := errgroup.WithContext(t.Context())
	// it is important to use new sessions for this test, to avoid working root conflicts
	addCtx, _ := sc.ctxGen(egCtx)
	dropCtx, _ := sc.ctxGen(egCtx)

	eg.Go(func() error {
		defer close(branches)
		for i := range iters {
			if err := addBranch(addCtx, i); err != nil {
				return err
			}
			if err := addData(addCtx, i); err != nil {
				return err
			}
			branches <- "branch" + strconv.Itoa(i)
		}
		return nil
	})

	eg.Go(func() error {
		i := 0
		for br := range branches {
			if i%2 == 0 {
				if err := dropBranch(dropCtx, br); err != nil {
					return err
				}
				time.Sleep(50 * time.Microsecond)
			}
			i++
		}
		return nil
	})

	require.NoError(t, eg.Wait())

	err := executeQuery(ctx, sqlEng, "call dolt_stats_wait()")
	require.NoError(t, err)

	err = executeQuery(ctx, sqlEng, "call dolt_stats_gc()")
	require.NoError(t, err)
	<-sc.Stop()

	// at the end we should still have |iters/2| databases
	require.Equal(t, iters/2, len(sc.Stats.stats))
	//require.NoError(t, sc.ValidateState(ctx))
	require.Equal(t, iters/2, sc.kv.Len())
}

func TestStatsCacheGrowth(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := emptySetup(t, threads, false, true)
	sc.SetEnableGc(true)
	setTimers(t, ctx, 1*time.Millisecond, time.Hour)
	require.NoError(t, sc.Restart(ctx))

	addBranch := func(ctx *sql.Context, i int) error {
		branchName := "branch" + strconv.Itoa(i)
		return runQueries(ctx, sqlEng,
			"use mydb",
			"call dolt_checkout('main')",
			"call dolt_checkout('-b', '"+branchName+"')",
		)
	}

	addData := func(ctx *sql.Context, i int) error {
		branchName := "branch" + strconv.Itoa(i)
		return runQueries(ctx, sqlEng,
			"use mydb",
			"call dolt_checkout('"+branchName+"')",
			"create table xy (x int primary key, y int)",
			"insert into xy values (0,0),(1,1),(2,2),(3,3),(4,4),(5,5), (6,"+strconv.Itoa(i)+")",
		)
	}

	iters := 20
	branches := make(chan string, iters)

	eg, egCtx := errgroup.WithContext(t.Context())
	addCtx, _ := sc.ctxGen(egCtx)
	eg.Go(func() error {
		defer close(branches)
		for i := range iters {
			if err := addBranch(addCtx, i); err != nil {
				return err
			}
			if err := addData(addCtx, i); err != nil {
				return err
			}
			branches <- "branch" + strconv.Itoa(i)
		}
		return nil
	})

	for range branches {
	}

	require.NoError(t, eg.Wait())

	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_wait()"))
	require.NoError(t, executeQuery(ctx, sqlEng, "call dolt_stats_gc()"))

	<-sc.Stop()

	// at the end we should still have |iters/2| databases
	require.Equal(t, iters, len(sc.Stats.stats))
	//require.NoError(t, sc.ValidateState(ctx))
	require.Equal(t, iters, sc.kv.Len())
}

// TestStaleIndexStatsSkippedAfterAlter verifies that stale cached statistics are ignored by GetTableStats and GetStats
// after ALTER TABLE changes a primary key, secondary index, or indexed column type, before statistics are refreshed.
// https://github.com/dolthub/dolt/issues/13098
func TestStaleIndexStatsSkippedAfterAlter(t *testing.T) {
	threads := sql.NewBackgroundThreads()
	defer threads.Shutdown()
	ctx, sqlEng, sc := emptySetup(t, threads, true, false)

	require.NoError(t, runQueries(ctx, sqlEng,
		"create table t (type varchar(32) not null, created_by varchar(64) not null, issue_id varchar(64) not null, id char(36) not null, unique key uk (id), primary key (type, created_by, issue_id))",
		"insert into t values ('blocks','tester','p-1','id-1'),('blocks','tester','p-2','id-2'),('blocks','tester','p-3','id-3'),('blocks','tester','p-4','id-4')",
		"create table s (id int primary key, kind varchar(16) not null, job varchar(16) not null, key ix (kind, job))",
		"insert into s values (1,'a','x'),(2,'a','y'),(3,'b','x'),(4,'b','y')",
		"create table ref (k varchar(32) primary key)",
		"insert into ref values ('blocks'), ('x')",
		"analyze table t, s",
		"alter table t drop primary key, add primary key (id)",
		"alter table s drop index ix, add index ix (kind)",
	))

	for _, q := range []struct {
		sql  string
		want int64
	}{
		{"select count(*) from t where type in ('blocks', 'conditional-blocks')", 4},
		{"select count(*) from t where type = 'blocks'", 4},
		{"select count(*) from t join ref on t.type = ref.k", 4},
		{"select count(*) from s where job in ('x', 'y')", 4},
		{"select count(*) from s where job = 'x'", 2},
		{"select count(*) from s where kind = 'a' and job in ('x', 'y')", 2},
		{"select count(*) from s join ref on s.job = ref.k", 2},
	} {
		rows, err := executeQueryResults(ctx, sqlEng, q.sql)
		require.NoError(t, err, q.sql)
		require.Equal(t, []sql.Row{{q.want}}, rows, q.sql)
	}

	// GetStats rejects stale columns and accepts matching columns.
	_, ok := sc.GetStats(ctx, sql.NewStatQualifier("mydb", "", "t", "primary"), []string{"id"})
	require.False(t, ok)
	_, ok = sc.GetStats(ctx, sql.NewStatQualifier("mydb", "", "s", "ix"), []string{"kind"})
	require.False(t, ok)
	_, ok = sc.GetStats(ctx, sql.NewStatQualifier("mydb", "", "t", "uk"), []string{"id"})
	require.True(t, ok)

	// Swapping an index to another column of the exact same type must still invalidate cached stats.
	require.NoError(t, runQueries(ctx, sqlEng,
		"analyze table s",
		"alter table s drop index ix, add index ix (job)",
	))
	for _, q := range []struct {
		sql  string
		want int64
	}{
		{"select count(*) from s where kind in ('a', 'b')", 4},
		{"select count(*) from s where kind = 'a'", 2},
	} {
		rows, err := executeQueryResults(ctx, sqlEng, q.sql)
		require.NoError(t, err, q.sql)
		require.Equal(t, []sql.Row{{q.want}}, rows, q.sql)
	}
	idRows, err := executeQueryResults(ctx, sqlEng, "select id from s where kind = 'a' order by id")
	require.NoError(t, err)
	require.Equal(t, []sql.Row{{int32(1)}, {int32(2)}}, idRows)

	// Modifying an indexed column's type invalidates that index's cached statistic.
	require.NoError(t, runQueries(ctx, sqlEng,
		"analyze table s",
		"delete from s",
		"alter table s modify column job int not null",
	))
	db, err := dsess.DSessFromSess(ctx.Session).Provider().Database(ctx, "mydb")
	require.NoError(t, err)
	sTbl, found, err := db.GetTableInsensitive(ctx, "s")
	require.NoError(t, err)
	require.True(t, found)
	tableStats, err := sc.GetTableStats(ctx, "", "mydb", sTbl)
	require.NoError(t, err)
	for _, st := range tableStats {
		require.NotEqual(t, "ix", strings.ToLower(st.Qualifier().Index()))
	}

	// Making a uniquely indexed NOT NULL column nullable invalidates its strict-key cached statistic.
	require.NoError(t, runQueries(ctx, sqlEng,
		"create table u (a int not null, id int primary key, unique key k (a))",
		"insert into u values (1, 1), (2, 2)",
		"analyze table u",
		"alter table u modify column a int null",
		"insert into u values (null, 3), (null, 4)",
	))
	uTbl, found, err := db.GetTableInsensitive(ctx, "u")
	require.NoError(t, err)
	require.True(t, found)
	uStats, err := sc.GetTableStats(ctx, "", "mydb", uTbl)
	require.NoError(t, err)
	for _, st := range uStats {
		require.NotEqual(t, "k", strings.ToLower(st.Qualifier().Index()))
	}
}
