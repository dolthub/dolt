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
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	driver "github.com/dolthub/dolt/go/libraries/doltcore/dtestutils/sql_server_driver"
)

// TestClusterBackupRestoreReplicates asserts that dolt_backup('restore') on a
// primary waits for the restored database to replicate to the standby, like
// other writes do under dolt_cluster_ack_writes_timeout_secs. The restore swaps
// in the database's root directly, so it has to run the commit hooks itself.
func TestClusterBackupRestoreReplicates(t *testing.T) {
	t.Parallel()

	var ports DynamicResources
	ports.global = &GlobalPorts
	ports.t = t

	primaryPort := ports.GetOrAllocatePort("server1")
	primaryCluster := ports.GetOrAllocatePort("server1_cluster")
	standbyPort := ports.GetOrAllocatePort("server2")
	standbyCluster := ports.GetOrAllocatePort("server2_cluster")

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
`, primaryPort, standbyCluster, primaryCluster)

	standbyConfig := fmt.Sprintf(`
log_level: trace
listener:
  host: 0.0.0.0
  port: %d
cluster:
  standby_remotes:
  - name: primary
    remote_url_template: http://127.0.0.1:%d/{database}
  bootstrap_role: standby
  bootstrap_epoch: 1
  remotesapi:
    port: %d
`, standbyPort, primaryCluster, standbyCluster)

	primary, _ := makeClusterServer(t, &ports, "server1", "server1", primaryConfig)
	standby, _ := makeClusterServer(t, &ports, "server2", "server2", standbyConfig)

	ctx := t.Context()

	primaryDB, err := primary.DB(driver.Connection{User: "root"})
	require.NoError(t, err)
	t.Cleanup(func() { primaryDB.Close() })
	primaryConn, err := primaryDB.Conn(ctx)
	require.NoError(t, err)
	defer primaryConn.Close()

	backupURL := "file://" + t.TempDir()
	for _, stmt := range []string{
		"SET @@GLOBAL.dolt_cluster_ack_writes_timeout_secs = 10",
		"create database src",
		"use src",
		"create table vals (i int primary key)",
		"insert into vals values (0),(1),(2),(3),(4)",
		"call dolt_commit('-Am', 'vals')",
		"call dolt_backup('sync-url', '" + backupURL + "')",
		"call dolt_backup('restore', '" + backupURL + "', 'restored')",
	} {
		_, err := primaryConn.ExecContext(ctx, stmt)
		require.NoErrorf(t, err, "statement: %s", stmt)
	}

	standbyDB, err := standby.DB(driver.Connection{User: "root"})
	require.NoError(t, err)
	t.Cleanup(func() { standbyDB.Close() })

	require.Empty(t, replicationTimeoutWarnings(t, ctx, primaryConn))

	var cnt int
	require.NoError(t, standbyDB.QueryRowContext(ctx, "select count(*) from restored.vals").Scan(&cnt))
	require.Equal(t, 5, cnt)
}
