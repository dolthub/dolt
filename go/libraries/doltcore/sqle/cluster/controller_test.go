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

package cluster

import (
	"context"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
)

func TestRunCommitHooksStartsEachHookOnce(t *testing.T) {
	ctx := context.Background()
	newHook := func(dbname string) *commithook {
		srcEnv := dtestutils.CreateTestEnv()
		t.Cleanup(func() { srcEnv.Close() })
		destEnv := dtestutils.CreateTestEnv()
		t.Cleanup(func() { destEnv.Close() })
		// As a standby, the hook's replication thread waits instead of pushing.
		return newCommitHook(logrus.StandardLogger(), "standby", "https://localhost:50051/"+dbname, dbname, RoleStandby, func(context.Context) (*doltdb.DoltDB, error) {
			return destEnv.DoltDB(ctx), nil
		}, srcEnv.DoltDB(ctx), t.TempDir())
	}
	isRunning := func(h *commithook) bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.running
	}
	bt := sql.NewBackgroundThreads()
	t.Cleanup(func() { require.NoError(t, bt.Shutdown()) })

	c := &Controller{}

	// A database created before replication starts, like the default
	// database Doltgres creates during engine initialization.
	early := newHook("early")
	require.NoError(t, c.registerCommitHook(early, bt))
	require.False(t, isRunning(early))

	require.NoError(t, c.RunCommitHooks(bt))
	require.True(t, isRunning(early))

	// A database created after replication starts.
	late := newHook("late")
	require.NoError(t, c.registerCommitHook(late, bt))
	require.True(t, isRunning(late))

	require.NoError(t, c.RunCommitHooks(bt))
}
