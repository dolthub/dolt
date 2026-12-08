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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	driver "github.com/dolthub/dolt/go/libraries/doltcore/dtestutils/sql_server_driver"
)

// TestClusterIdlePrimaryReportsUnreachableStandby stops the standby of an
// idle primary. Without any writes, the primary's heartbeats should report the
// broken link in dolt_cluster_status, log it once, and clear it once the
// standby is back.
func TestClusterIdlePrimaryReportsUnreachableStandby(t *testing.T) {
	t.Parallel()

	var ports DynamicResources
	ports.global = &GlobalPorts
	ports.t = t

	primaryPort := ports.GetOrAllocatePort("server1")
	primaryCluster := ports.GetOrAllocatePort("server1_cluster")
	standbyPort := ports.GetOrAllocatePort("server2")
	standbyCluster := ports.GetOrAllocatePort("server2_cluster")

	primaryConfig := fmt.Sprintf(`
log_level: info
listener:
  host: 0.0.0.0
  port: %d
cluster:
  standby_remotes:
  - name: standby
    remote_url_template: http://localhost:%d/{database}
  bootstrap_role: primary
  bootstrap_epoch: 1
  remotesapi:
    port: %d
`, primaryPort, standbyCluster, primaryCluster)

	standbyConfig := fmt.Sprintf(`
log_level: info
listener:
  host: 0.0.0.0
  port: %d
cluster:
  standby_remotes:
  - name: standby
    remote_url_template: http://localhost:%d/{database}
  bootstrap_role: standby
  bootstrap_epoch: 1
  remotesapi:
    port: %d
`, standbyPort, primaryCluster, standbyCluster)

	var primaryLog logLines
	primary, _ := makeClusterServer(t, &ports, "server1", "server1", primaryConfig, driver.WithOutputVisitor(primaryLog.add))
	standby, _ := makeClusterServer(t, &ports, "server2", "server2", standbyConfig)

	ctx := t.Context()
	primaryDB, err := primary.DB(driver.Connection{User: "root"})
	require.NoError(t, err)
	defer primaryDB.Close()

	for _, stmt := range []string{
		"create database repo1",
		"create table repo1.vals (i int primary key)",
		"insert into repo1.vals values (1)",
	} {
		_, err := primaryDB.ExecContext(ctx, stmt)
		require.NoErrorf(t, err, "statement: %s", stmt)
	}
	waitForPrimaryCaughtUp(t, ctx, primary, []string{"repo1"})

	// While the primary is idle, its heartbeats keep last_contact current
	// on both servers.
	requireEventuallyStatus(t, ctx, primaryDB, func(s clusterStatus) bool {
		return !s.currentError.Valid && s.lastContactAgeSecs.Valid && s.lastContactAgeSecs.Int64 <= 2
	})
	func() {
		standbyDB, err := standby.DB(driver.Connection{User: "root"})
		require.NoError(t, err)
		defer standbyDB.Close()
		requireEventuallyStatus(t, ctx, standbyDB, func(s clusterStatus) bool {
			return s.lastContactAgeSecs.Valid && s.lastContactAgeSecs.Int64 <= 2
		})
	}()

	require.NoError(t, standby.GracefulStop())

	// With no writes, the failed heartbeats are reported as the current
	// error, and the replication lag is unchanged.
	requireEventuallyStatus(t, ctx, primaryDB, func(s clusterStatus) bool {
		return s.currentError.Valid && strings.HasPrefix(s.currentError.String, "heartbeat to standby failed")
	})
	// Let several more heartbeats fail.
	time.Sleep(5 * time.Second)
	status, err := queryClusterStatus(ctx, primaryDB)
	require.NoError(t, err)
	require.True(t, status.currentError.Valid)
	require.Contains(t, status.currentError.String, "heartbeat to standby failed")
	// The error says why the standby could not be reached, not only that
	// the heartbeat timed out.
	require.Contains(t, status.currentError.String, "code = Unavailable")
	require.True(t, status.replicationLagMillis.Valid)
	require.Equal(t, int64(0), status.replicationLagMillis.Int64)
	require.True(t, status.lastContactAgeSecs.Valid)
	require.GreaterOrEqual(t, status.lastContactAgeSecs.Int64, int64(4))
	// Failures are logged once, and then at most once a minute.
	require.Len(t, primaryLog.matching("repo1", "heartbeat to standby failed"), 1)
	require.Empty(t, primaryLog.matching("repo1", "heartbeat to standby has been failing"))

	require.NoError(t, standby.Restart(nil, nil))

	requireEventuallyStatus(t, ctx, primaryDB, func(s clusterStatus) bool {
		return !s.currentError.Valid && s.lastContactAgeSecs.Valid && s.lastContactAgeSecs.Int64 <= 2
	})
	require.Len(t, primaryLog.matching("repo1", "standby is reachable again"), 1)
}

type clusterStatus struct {
	replicationLagMillis sql.NullInt64
	lastContactAgeSecs   sql.NullInt64
	currentError         sql.NullString
}

// queryClusterStatus returns the dolt_cluster_status row for repo1.
func queryClusterStatus(ctx context.Context, db *sql.DB) (clusterStatus, error) {
	var s clusterStatus
	err := db.QueryRowContext(ctx, "select replication_lag_millis, "+
		"TIMESTAMPDIFF(SECOND, CONVERT_TZ(last_contact, 'GMT', @@GLOBAL.time_zone), NOW()), "+
		"current_error from dolt_cluster.dolt_cluster_status where `database` = 'repo1'").
		Scan(&s.replicationLagMillis, &s.lastContactAgeSecs, &s.currentError)
	return s, err
}

func requireEventuallyStatus(t *testing.T, ctx context.Context, db *sql.DB, cond func(clusterStatus) bool) {
	t.Helper()
	var mu sync.Mutex
	var last clusterStatus
	var lastErr error
	ok := assert.Eventually(t, func() bool {
		s, err := queryClusterStatus(ctx, db)
		mu.Lock()
		defer mu.Unlock()
		last, lastErr = s, err
		return err == nil && cond(s)
	}, 60*time.Second, 100*time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	require.Truef(t, ok, "last dolt_cluster_status for repo1: %+v, error: %v", last, lastErr)
}

// logLines collects a server's log lines. It is safe to read while the
// server is writing them.
type logLines struct {
	mu    sync.Mutex
	lines []string
}

func (l *logLines) add(line string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, line)
}

func (l *logLines) matching(substrs ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var ret []string
	for _, line := range l.lines {
		matches := true
		for _, s := range substrs {
			if !strings.Contains(line, s) {
				matches = false
				break
			}
		}
		if matches {
			ret = append(ret, line)
		}
	}
	return ret
}
