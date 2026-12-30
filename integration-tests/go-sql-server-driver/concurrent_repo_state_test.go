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

package main

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	driver "github.com/dolthub/dolt/go/libraries/doltcore/dtestutils/sql_server_driver"
)

const (
	repoStateWorkersPerChange = 4
	repoStateNamesPerWorker   = 12
)

// repoStateChange is a kind of statement which modifies repo_state.json.
type repoStateChange struct {
	// setup is optional
	setup func(name string) string
	apply func(name string) string
	// result is the repoStateQuery row expected after apply. Nil when apply leaves nothing behind.
	result func(name string) string
}

const repoStateQuery = `
SELECT CONCAT('remote ', name) FROM dolt_remotes
UNION ALL SELECT CONCAT('backup ', name) FROM dolt_backups
UNION ALL SELECT CONCAT('upstream ', name) FROM dolt_branches WHERE remote = 'origin'`

func addRemoteStatement(name string) string {
	return fmt.Sprintf("CALL dolt_remote('add', '%s', 'http://localhost/remotes/%s')", name, name)
}

func addBackupStatement(name string) string {
	return fmt.Sprintf("CALL dolt_backup('add', '%s', 'http://localhost/backups/%s')", name, name)
}

var addRemoteChange = repoStateChange{
	apply:  addRemoteStatement,
	result: func(name string) string { return "remote " + name },
}

var removeRemoteChange = repoStateChange{
	setup: addRemoteStatement,
	apply: func(name string) string { return fmt.Sprintf("CALL dolt_remote('remove', '%s')", name) },
}

var addBackupChange = repoStateChange{
	apply:  addBackupStatement,
	result: func(name string) string { return "backup " + name },
}

var removeBackupChange = repoStateChange{
	setup: addBackupStatement,
	apply: func(name string) string { return fmt.Sprintf("CALL dolt_backup('remove', '%s')", name) },
}

var setUpstreamChange = repoStateChange{
	setup: func(name string) string { return fmt.Sprintf("CALL dolt_branch('%s')", name) },
	apply: func(name string) string {
		return fmt.Sprintf("CALL dolt_branch('--set-upstream-to', 'origin/main', '%s')", name)
	},
	result: func(name string) string { return "upstream " + name },
}

// TestConcurrentRepoStateChanges is a regression test for #13108. The server
// answers queries about remotes, backups and upstreams from memory, so a change
// missing from repo_state.json is only visible after a restart.
func TestConcurrentRepoStateChanges(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		first, second repoStateChange
	}{
		{"add remotes", addRemoteChange, addRemoteChange},
		{"add and remove remotes", addRemoteChange, removeRemoteChange},
		{"add backups", addBackupChange, addBackupChange},
		{"add and remove backups", addBackupChange, removeBackupChange},
		{"add remotes and add backups", addRemoteChange, addBackupChange},
		{"set upstreams and add remotes", setUpstreamChange, addRemoteChange},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			server, db := startRepoStateServer(t)
			mustExec(t, db, fmt.Sprintf("CALL dolt_remote('add', 'origin', 'file://%s')", t.TempDir()))
			mustExec(t, db, "CALL dolt_push('origin', 'main')")

			want := []string{"remote origin"}
			var workers [][]string
			for i, change := range []repoStateChange{test.first, test.second} {
				for j := range repoStateWorkersPerChange {
					var statements []string
					for k := range repoStateNamesPerWorker {
						name := fmt.Sprintf("n%d_%d_%d", i, j, k)
						if change.setup != nil {
							mustExec(t, db, change.setup(name))
						}
						statements = append(statements, change.apply(name))
						if change.result != nil {
							want = append(want, change.result(name))
						}
					}
					workers = append(workers, statements)
				}
			}

			for _, err := range runConcurrently(t, openConns(t, db, len(workers)), workers) {
				require.NoError(t, err)
			}
			require.ElementsMatch(t, want, queryStrings(t, db, repoStateQuery))
			restartRepoStateServer(t, server, db)
			require.ElementsMatch(t, want, queryStrings(t, db, repoStateQuery))
		})
	}
}

func TestConcurrentAddOfSameRemote(t *testing.T) {
	t.Parallel()
	const numRemotes = 25
	_, db := startRepoStateServer(t)

	for i := range numRemotes {
		var workers [][]string
		for j := range 2 * repoStateWorkersPerChange {
			workers = append(workers, []string{
				fmt.Sprintf("CALL dolt_remote('add', 'r%d', 'http://localhost/remotes/%d')", i, j),
			})
		}
		successes := 0
		for _, err := range runConcurrently(t, openConns(t, db, len(workers)), workers) {
			if err == nil {
				successes++
			} else {
				require.ErrorContains(t, err, "already exists")
			}
		}
		require.Equal(t, 1, successes, "adds of remote r%d which reported success", i)
	}
}

func TestConcurrentDefaultBranchRenameAndAddRemote(t *testing.T) {
	t.Parallel()
	const numRenames = 40
	server, db := startRepoStateServer(t)
	mustExec(t, db, "CALL dolt_branch('other')")

	var renames []string
	branch := "main"
	for i := range numRenames {
		renamed := fmt.Sprintf("main%d", i)
		renames = append(renames, fmt.Sprintf("CALL dolt_branch('-m', '-f', '%s', '%s')", branch, renamed))
		branch = renamed
	}
	workers := [][]string{renames}
	var want []string
	for i := range repoStateWorkersPerChange {
		var adds []string
		for j := range repoStateNamesPerWorker {
			name := fmt.Sprintf("r%d_%d", i, j)
			adds = append(adds, addRemoteStatement(name))
			want = append(want, "remote "+name)
		}
		workers = append(workers, adds)
	}

	conns := openConns(t, db, len(workers))
	for _, conn := range conns[1:] {
		// Sessions on the branch being renamed would fail.
		_, err := conn.ExecContext(t.Context(), "CALL dolt_checkout('other')")
		require.NoError(t, err)
	}
	for _, err := range runConcurrently(t, conns, workers) {
		require.NoError(t, err)
	}
	// A fresh connection before restart must see the renamed default branch from in-memory RepoState.
	require.Equal(t, []string{branch}, queryStrings(t, db, "SELECT active_branch()"))
	restartRepoStateServer(t, server, db)
	require.Equal(t, []string{branch}, queryStrings(t, db, "SELECT active_branch()"))
	require.ElementsMatch(t, want, queryStrings(t, db, repoStateQuery))
}

func TestRepoStateBranchLifecycle(t *testing.T) {
	t.Parallel()
	server, db := startRepoStateServer(t)

	mustExec(t, db, fmt.Sprintf("CALL dolt_remote('add', 'origin', 'file://%s')", t.TempDir()))
	mustExec(t, db, "CALL dolt_push('origin', 'main')")
	mustExec(t, db, "CALL dolt_branch('feat')")
	mustExec(t, db, "CALL dolt_branch('--set-upstream-to', 'origin/main', 'feat')")
	mustExec(t, db, "CALL dolt_branch('ephemeral')")
	mustExec(t, db, "CALL dolt_branch('--set-upstream-to', 'origin/main', 'ephemeral')")

	// Renaming the default branch updates both live DefaultHead (before restart) and repo_state.json.
	mustExec(t, db, "CALL dolt_branch('-m', '-f', 'main', 'trunk')")
	require.Equal(t, []string{"trunk"}, queryStrings(t, db, "SELECT active_branch()"))

	// Case-only rename of the default branch also updates both live DefaultHead and repo_state.json.
	mustExec(t, db, "CALL dolt_branch('-m', '-f', 'trunk', 'TRUNK')")
	require.Equal(t, []string{"TRUNK"}, queryStrings(t, db, "SELECT active_branch()"))

	// Renaming a branch migrates its upstream; deleting a branch clears its upstream.
	mustExec(t, db, "CALL dolt_branch('-m', 'feat', 'feat_renamed')")
	mustExec(t, db, "CALL dolt_branch('-D', 'ephemeral')")
	mustExec(t, db, "CALL dolt_branch('ephemeral')")

	checkUpstreams := func() {
		require.Equal(t, []string{"upstream feat_renamed"}, queryStrings(t, db, "SELECT CONCAT('upstream ', name) FROM dolt_branches WHERE remote = 'origin'"))
	}
	checkUpstreams()

	restartRepoStateServer(t, server, db)
	require.Equal(t, []string{"TRUNK"}, queryStrings(t, db, "SELECT active_branch()"))
	checkUpstreams()
}

func TestRepoStateReadOnlyRevisionDatabase(t *testing.T) {
	t.Parallel()
	_, db := startRepoStateServer(t)

	mustExec(t, db, "CALL dolt_remote('add', 'origin', 'http://localhost/remotes/origin')")
	mustExec(t, db, "CALL dolt_backup('add', 'bak1', 'http://localhost/backups/bak1')")
	mustExec(t, db, "CALL dolt_tag('v1')")

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()

	_, err = conn.ExecContext(t.Context(), "USE `concurrent_repo_state_test/v1`")
	require.NoError(t, err)

	// Reading dolt_remotes and dolt_backups on a tag revision database must see base DB entries without panicking.
	rows, err := conn.QueryContext(t.Context(), "SELECT name FROM dolt_remotes")
	require.NoError(t, err)
	var remotes []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		remotes = append(remotes, name)
	}
	require.NoError(t, rows.Close())
	require.Equal(t, []string{"origin"}, remotes)

	rows, err = conn.QueryContext(t.Context(), "SELECT name FROM dolt_backups")
	require.NoError(t, err)
	var backups []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		backups = append(backups, name)
	}
	require.NoError(t, rows.Close())
	require.Equal(t, []string{"bak1"}, backups)

	// Mutating repo_state.json on a read-only revision database must fail.
	_, err = conn.ExecContext(t.Context(), "CALL dolt_remote('add', 'r2', 'http://localhost/remotes/r2')")
	require.Error(t, err)
	_, err = conn.ExecContext(t.Context(), "CALL dolt_backup('add', 'bak2', 'http://localhost/backups/bak2')")
	require.Error(t, err)
	_, err = conn.ExecContext(t.Context(), "CALL dolt_backup('remove', 'bak1')")
	require.Error(t, err)
}

func TestRepoStateUnwritableDoltDirFails(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("chmod 0555 does not prevent writes as root or on Windows")
	}
	t.Parallel()
	_, db, repoDir := startRepoStateServerWithDir(t)

	doltDir := filepath.Join(repoDir, ".dolt")
	require.NoError(t, os.Chmod(doltDir, 0o555))
	t.Cleanup(func() { _ = os.Chmod(doltDir, 0o755) })

	_, err := db.ExecContext(t.Context(), "CALL dolt_remote('add', 'r1', 'http://localhost/remotes/r1')")
	require.Error(t, err)
	require.Empty(t, queryStrings(t, db, "SELECT name FROM dolt_remotes"))

	_, err = db.ExecContext(t.Context(), "CALL dolt_branch('-m', '-f', 'main', 'trunk')")
	require.Error(t, err)
}

func startRepoStateServer(t *testing.T) (*driver.SqlServer, *sql.DB) {
	server, db, _ := startRepoStateServerWithDir(t)
	return server, db
}

func startRepoStateServerWithDir(t *testing.T) (*driver.SqlServer, *sql.DB, string) {
	var ports DynamicResources
	ports.global = &GlobalPorts
	ports.t = t
	u, err := driver.NewDoltUser()
	require.NoError(t, err)
	t.Cleanup(func() {
		u.Cleanup()
	})
	rs, err := u.MakeRepoStore()
	require.NoError(t, err)
	const dbName = "concurrent_repo_state_test"
	repo, err := rs.MakeRepo(dbName)
	require.NoError(t, err)

	server := MakeServer(t, repo, &driver.Server{
		Args:        []string{"-P", `{{get_port "server_port"}}`},
		DynamicPort: "server_port",
	}, &ports)
	server.DBName = dbName
	db, err := server.DB(driver.Connection{User: "root"})
	require.NoError(t, err)
	db.SetMaxIdleConns(0)
	t.Cleanup(func() {
		db.Close()
	})
	return server, db, repo.Dir
}

func restartRepoStateServer(t *testing.T, server *driver.SqlServer, db *sql.DB) {
	require.NoError(t, server.Restart(nil, nil))
	require.Eventually(t, func() bool {
		return db.PingContext(t.Context()) == nil
	}, 10*time.Second, 50*time.Millisecond)
}

func openConns(t *testing.T, db *sql.DB, count int) []*sql.Conn {
	conns := make([]*sql.Conn, count)
	for i := range conns {
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		t.Cleanup(func() {
			conn.Close()
		})
		conns[i] = conn
	}
	return conns
}

// runConcurrently runs each worker's statements in order on its own connection,
// stopping at the worker's first error. It returns one result for each worker.
func runConcurrently(t *testing.T, conns []*sql.Conn, workers [][]string) []error {
	start := make(chan struct{})
	results := make([]error, len(workers))
	var wg sync.WaitGroup
	for i, statements := range workers {
		wg.Go(func() {
			<-start
			for _, statement := range statements {
				if _, err := conns[i].ExecContext(t.Context(), statement); err != nil {
					results[i] = fmt.Errorf("%s: %w", statement, err)
					return
				}
			}
		})
	}
	close(start)
	wg.Wait()
	return results
}

func mustExec(t *testing.T, db *sql.DB, statement string) {
	_, err := db.ExecContext(t.Context(), statement)
	require.NoError(t, err, statement)
}

func queryStrings(t *testing.T, db *sql.DB, query string) []string {
	rows, err := db.QueryContext(t.Context(), query)
	require.NoError(t, err)
	defer rows.Close()
	var values []string
	for rows.Next() {
		var value string
		require.NoError(t, rows.Scan(&value))
		values = append(values, value)
	}
	require.NoError(t, rows.Err())
	return values
}
