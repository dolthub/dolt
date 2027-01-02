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
	"context"
	"database/sql"
	"fmt"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	driver "github.com/dolthub/dolt/go/libraries/doltcore/dtestutils/sql_server_driver"
)

// TestClusterStandbyRejectsLocalWrites asserts that a cluster standby refuses
// writes which would land only on the standby: a dolt push to its plain
// remotesapi endpoint, and call dolt_backup('restore', ...). Reads, and
// dolt_backup syncs and backup configuration on the standby, still work. Once
// the standby becomes primary, the same push and restore succeed.
func TestClusterStandbyRejectsLocalWrites(t *testing.T) {
	t.Parallel()

	var ports DynamicResources
	ports.global = &GlobalPorts
	ports.t = t

	server1Port := ports.GetOrAllocatePort("server1")
	server1Cluster := ports.GetOrAllocatePort("server1_cluster")
	server2Port := ports.GetOrAllocatePort("server2")
	server2Cluster := ports.GetOrAllocatePort("server2_cluster")
	server2RemotesAPI := ports.GetOrAllocatePort("server2_remotesapi")

	primaryConfig := fmt.Sprintf(`
log_level: trace
listener:
  host: 0.0.0.0
  port: %d
cluster:
  standby_remotes:
  - name: standby
    remote_url_template: http://127.0.0.1:%d/{database}
  bootstrap_role: primary
  bootstrap_epoch: 1
  remotesapi:
    port: %d
`, server1Port, server2Cluster, server1Cluster)

	standbyConfig := fmt.Sprintf(`
log_level: trace
listener:
  host: 0.0.0.0
  port: %d
remotesapi:
  port: %d
  read_only: false
cluster:
  standby_remotes:
  - name: standby
    remote_url_template: http://127.0.0.1:%d/{database}
  bootstrap_role: standby
  bootstrap_epoch: 1
  remotesapi:
    port: %d
`, server2Port, server2RemotesAPI, server1Cluster, server2Cluster)

	primary, _ := makeClusterServer(t, &ports, "server1", "server1", primaryConfig)
	standby, _ := makeClusterServer(t, &ports, "server2", "server2", standbyConfig)

	ctx := t.Context()

	primaryDB, err := primary.DB(driver.Connection{User: "root"})
	require.NoError(t, err)
	t.Cleanup(func() { primaryDB.Close() })
	standbyDB, err := standby.DB(driver.Connection{User: "root"})
	require.NoError(t, err)
	t.Cleanup(func() { standbyDB.Close() })

	clusterExecs(t, ctx, primaryDB,
		"SET @@GLOBAL.dolt_cluster_ack_writes_timeout_secs = 10",
		"create database repo1",
		"use repo1",
		"create table vals (i int primary key)",
		"insert into vals values (1)",
		"call dolt_commit('-Am', 'init')",
		"create user pusher@'%' identified by 'pusherpassword'",
		"grant all on *.* to pusher@'%'",
	)
	primaryHead := clusterQueryString(t, ctx, primaryDB, "select hash from repo1.dolt_branches where name = 'main'")
	require.Eventually(t, func() bool {
		head, err := clusterTryQueryString(ctx, standbyDB, "select hash from repo1.dolt_branches where name = 'main'")
		return err == nil && head == primaryHead
	}, 30*time.Second, 100*time.Millisecond, "repo1 never replicated to the standby")

	u, err := driver.NewDoltUser()
	require.NoError(t, err)
	t.Cleanup(func() { u.Cleanup() })
	client, err := u.MakeRepoStore()
	require.NoError(t, err)
	cloneDir := filepath.Join(client.Dir, "repo1")
	clientCmd := func(args ...string) *exec.Cmd {
		cmd := client.DoltCmd(args...)
		cmd.Dir = cloneDir
		cmd.Env = append(cmd.Env, "DOLT_REMOTE_PASSWORD=pusherpassword")
		return cmd
	}

	// Reads from the standby's remotesapi endpoint still work.
	cloneCmd := client.DoltCmd("clone", "--user", "pusher", fmt.Sprintf("http://127.0.0.1:%d/repo1", server2RemotesAPI))
	cloneCmd.Env = append(cloneCmd.Env, "DOLT_REMOTE_PASSWORD=pusherpassword")
	out, err := cloneCmd.CombinedOutput()
	require.NoErrorf(t, err, "clone from standby: %s", out)
	out, err = clientCmd("sql", "-q", "insert into vals values (42)").CombinedOutput()
	require.NoErrorf(t, err, "%s", out)
	out, err = clientCmd("commit", "-am", "pushed to the standby").CombinedOutput()
	require.NoErrorf(t, err, "%s", out)

	backupURL := "file://" + filepath.ToSlash(t.TempDir())

	t.Run("StandbyRejectsPush", func(t *testing.T) {
		out, err := clientCmd("push", "--user", "pusher", "origin", "main").CombinedOutput()
		require.Errorf(t, err, "push to the standby succeeded: %s", out)
		require.Contains(t, string(out), "not the cluster primary")
		require.Equal(t, primaryHead, clusterQueryString(t, ctx, standbyDB, "select hash from repo1.dolt_branches where name = 'main'"))
		require.Equal(t, primaryHead, clusterQueryString(t, ctx, primaryDB, "select hash from repo1.dolt_branches where name = 'main'"))
	})

	t.Run("StandbyAllowsBackupSync", func(t *testing.T) {
		clusterExecs(t, ctx, standbyDB,
			"use repo1",
			fmt.Sprintf("call dolt_backup('sync-url', '%s')", backupURL),
			fmt.Sprintf("call dolt_backup('add', 'bak', '%s')", backupURL),
			"call dolt_backup('sync', 'bak')",
			"call dolt_backup('remove', 'bak')",
		)
	})

	t.Run("StandbyRejectsBackupRestore", func(t *testing.T) {
		conn, err := standbyDB.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, fmt.Sprintf("call dolt_backup('restore', '%s', 'restored')", backupURL))
		require.ErrorContains(t, err, "cannot restore a backup: the server is read only because its cluster role is standby")
		dbs, err := showDatabases(ctx, conn)
		require.NoError(t, err)
		require.NotContains(t, dbs, "restored")
	})

	// Fail over, so that server2 is the primary.
	clusterExecs(t, ctx, primaryDB, "call dolt_assume_cluster_role('standby', 2)")
	clusterExecs(t, ctx, standbyDB, "call dolt_assume_cluster_role('primary', 2)")
	// The transition ends the connections pooled before it.
	newPrimaryDB, err := standby.DB(driver.Connection{User: "root"})
	require.NoError(t, err)
	t.Cleanup(func() { newPrimaryDB.Close() })

	t.Run("NewPrimaryAcceptsPush", func(t *testing.T) {
		out, err := clientCmd("push", "--user", "pusher", "origin", "main").CombinedOutput()
		require.NoErrorf(t, err, "push to the new primary: %s", out)
		clientHead, err := clientCmd("sql", "-r", "csv", "-q", "select hashof('main')").Output()
		require.NoError(t, err)
		lines := strings.Split(strings.TrimSpace(string(clientHead)), "\n")
		require.Equal(t, lines[len(lines)-1], clusterQueryString(t, ctx, newPrimaryDB, "select hash from repo1.dolt_branches where name = 'main'"))
	})

	t.Run("NewPrimaryAllowsBackupRestore", func(t *testing.T) {
		clusterExecs(t, ctx, newPrimaryDB, fmt.Sprintf("call dolt_backup('restore', '%s', 'restored')", backupURL))
		conn, err := newPrimaryDB.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		dbs, err := showDatabases(ctx, conn)
		require.NoError(t, err)
		require.True(t, slices.Contains(dbs, "restored"), "databases: %v", dbs)
	})
}

// TestReadOnlyServerRejectsBackupRestore asserts that a read-only sql-server
// refuses call dolt_backup('restore', ...), which would write a database, while
// a dolt_backup sync, which only reads, still works.
func TestReadOnlyServerRejectsBackupRestore(t *testing.T) {
	t.Parallel()

	var ports DynamicResources
	ports.global = &GlobalPorts
	ports.t = t

	u, err := driver.NewDoltUser()
	require.NoError(t, err)
	t.Cleanup(func() { u.Cleanup() })
	rs, err := u.MakeRepoStore()
	require.NoError(t, err)
	repo, err := rs.MakeRepo("repo1")
	require.NoError(t, err)
	require.NoError(t, repo.DoltExec("sql", "-q", "create table vals (i int primary key); insert into vals values (1); call dolt_commit('-Am', 'init')"))

	server := MakeServer(t, rs, &driver.Server{
		Args:        []string{"-P", `{{get_port "server"}}`, "--readonly"},
		DynamicPort: "server",
	}, &ports)
	require.NotNil(t, server)

	ctx := t.Context()
	db, err := server.DB(driver.Connection{User: "root"})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	backupURL := "file://" + filepath.ToSlash(t.TempDir())
	clusterExecs(t, ctx, db, "use repo1", fmt.Sprintf("call dolt_backup('sync-url', '%s')", backupURL))

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, fmt.Sprintf("call dolt_backup('restore', '%s', 'restored')", backupURL))
	require.ErrorContains(t, err, "cannot restore a backup: the server is read only")
	dbs, err := showDatabases(ctx, conn)
	require.NoError(t, err)
	require.NotContains(t, dbs, "restored")
}

// clusterExecs runs |stmts| in order on one new connection to |db|.
func clusterExecs(t *testing.T, ctx context.Context, db *sql.DB, stmts ...string) {
	t.Helper()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	for _, stmt := range stmts {
		_, err := conn.ExecContext(ctx, stmt)
		require.NoErrorf(t, err, "statement: %s", stmt)
	}
}

func clusterQueryString(t *testing.T, ctx context.Context, db *sql.DB, query string) string {
	t.Helper()
	res, err := clusterTryQueryString(ctx, db, query)
	require.NoErrorf(t, err, "query: %s", query)
	return res
}

func clusterTryQueryString(ctx context.Context, db *sql.DB, query string) (string, error) {
	var res string
	err := db.QueryRowContext(ctx, query).Scan(&res)
	return res, err
}
