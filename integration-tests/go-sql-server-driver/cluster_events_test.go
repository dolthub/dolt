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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	driver "github.com/dolthub/dolt/go/libraries/doltcore/dtestutils/sql_server_driver"
)

// eventRunLog records the event runs a sql-server logs.
type eventRunLog struct {
	mu   sync.Mutex
	runs int
}

func (l *eventRunLog) visit(line string) {
	if strings.Contains(line, `msg="executing event`) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.runs++
	}
}

func (l *eventRunLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.runs
}

// TestClusterEventsRunOnlyOnPrimary checks that a cluster standby doesn't run the events it replicates from the
// primary, even after a restart, and that it runs them once it becomes the primary.
func TestClusterEventsRunOnlyOnPrimary(t *testing.T) {
	t.Parallel()
	var ports DynamicResources
	ports.global = &GlobalPorts
	ports.t = t

	s1Port := ports.GetOrAllocatePort("server1")
	s1Cluster := ports.GetOrAllocatePort("server1_cluster")
	s2Port := ports.GetOrAllocatePort("server2")
	s2Cluster := ports.GetOrAllocatePort("server2_cluster")
	config := func(port, standbyCluster, cluster int, role string) string {
		return fmt.Sprintf(`
log_level: debug
listener:
  host: 0.0.0.0
  port: %d
cluster:
  standby_remotes:
  - name: standby
    remote_url_template: http://localhost:%d/{database}
  bootstrap_role: %s
  bootstrap_epoch: 1
  remotesapi:
    port: %d
`, port, standbyCluster, role, cluster)
	}

	var runs1, runs2 eventRunLog
	period := driver.WithEnvs("DOLT_EVENT_SCHEDULER_PERIOD=1")
	s1, _ := makeClusterServer(t, &ports, "server1", "server1", config(s1Port, s2Cluster, s1Cluster, "primary"), period, driver.WithOutputVisitor(runs1.visit))
	s2, _ := makeClusterServer(t, &ports, "server2", "server2", config(s2Port, s1Cluster, s2Cluster, "standby"), period, driver.WithOutputVisitor(runs2.visit))

	ctx := t.Context()
	open := func(s *driver.SqlServer) *sql.DB {
		db, err := s.DB(driver.Connection{User: "root"})
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })
		return db
	}
	logRows := func(db *sql.DB) int {
		var n int
		require.NoError(t, db.QueryRowContext(ctx, "select count(*) from repo1.log").Scan(&n))
		return n
	}

	db1 := open(s1)
	conn, err := db1.Conn(ctx)
	require.NoError(t, err)
	for _, stmt := range []string{
		"SET @@GLOBAL.dolt_cluster_ack_writes_timeout_secs = 10",
		"create database repo1",
		"use repo1",
		"create table log (id int auto_increment primary key)",
		"create event ev on schedule every 1 second do insert into log values ()",
	} {
		_, err := conn.ExecContext(ctx, stmt)
		require.NoErrorf(t, err, "statement: %s", stmt)
	}
	require.NoError(t, conn.Close())
	require.Eventually(t, func() bool { return logRows(db1) >= 2 }, 10*time.Second, 100*time.Millisecond)

	// A restarted standby loads the replicated event at startup, but doesn't run it.
	s2.DBName = "repo1"
	require.Eventually(t, func() bool {
		db, err := s2.DB(driver.Connection{User: "root"})
		if err != nil {
			return false
		}
		defer db.Close()
		var n int
		err = db.QueryRowContext(ctx, "select count(*) from information_schema.events where event_schema = 'repo1'").Scan(&n)
		return err == nil && n == 1
	}, 10*time.Second, 100*time.Millisecond)
	require.NoError(t, s2.Restart(nil, nil))
	db2 := open(s2)
	time.Sleep(3 * time.Second)
	require.Zero(t, runs2.count(), "standby ran events")
	var status string
	require.NoError(t, db2.QueryRowContext(ctx, "select @@global.event_scheduler").Scan(&status))
	require.Equal(t, "ON", status)

	// After a failover, the new primary runs the event, and the new standby stops running it.
	_, err = db1.ExecContext(ctx, "call dolt_assume_cluster_role('standby', 2)")
	require.NoError(t, err)
	_, err = db2.ExecContext(ctx, "call dolt_assume_cluster_role('primary', 2)")
	require.NoError(t, err)
	db1.Close()
	db2.Close()
	db2 = open(s2)
	atFailover := logRows(db2)
	require.Eventually(t, func() bool { return logRows(db2) >= atFailover+2 }, 10*time.Second, 100*time.Millisecond)
	demoted := runs1.count()
	time.Sleep(3 * time.Second)
	require.Equal(t, demoted, runs1.count(), "demoted primary ran events")
}
