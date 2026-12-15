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

package clusterdb

import (
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestClusterDatabaseEventsDoNotError asserts that the dolt_cluster database does not cause the
// event scheduler to error or block quiescing.
func TestClusterDatabaseEventsDoNotError(t *testing.T) {
	db := NewClusterDatabase(nil)

	edb, ok := db.(sql.EventDatabase)
	require.True(t, ok, "cluster database must implement sql.EventDatabase so the event scheduler does not error")

	needsReload, err := edb.NeedsToReloadEvents(nil, nil)
	require.NoError(t, err)
	assert.False(t, needsReload)

	events, _, err := edb.GetEvents(nil)
	require.NoError(t, err)
	assert.Empty(t, events)

	// dolt_cluster must not prevent the event executor from quiescing when there are no events.
	qedb, ok := db.(sql.QuiescableEventDatabase)
	require.True(t, ok)
	assert.True(t, qedb.QuiescableEvents(), "dolt_cluster must not block event-executor quiescing")
}
