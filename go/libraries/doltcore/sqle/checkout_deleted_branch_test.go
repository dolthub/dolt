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

package sqle

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
)

// logHook calls |fire| for each warning logged.
type logHook struct {
	fire func(message string)
}

func (h logHook) Levels() []logrus.Level { return []logrus.Level{logrus.WarnLevel} }
func (h logHook) Fire(e *logrus.Entry) error {
	h.fire(e.Message)
	return nil
}

// TestCheckoutWhileCheckedOutBranchIsDeleted deletes the session's checked out branch while a statement is loading it.
// The branch has no working set, so loading it writes one, which fails because the branch is gone. The session must not
// keep the partially loaded branch, and can still check out another one.
func TestCheckoutWhileCheckedOutBranchIsDeleted(t *testing.T) {
	ctx := context.Background()
	dEnv := CreateTestEnv()
	ddb := dEnv.DoltDB(ctx)
	defer ddb.Close()
	db, err := NewDatabase(ctx, "dolt", dEnv.DbData(ctx), editor.Options{})
	require.NoError(t, err)
	engine, sqlCtx, err := NewTestEngine(dEnv, ctx, db)
	require.NoError(t, err)
	query := func(q string) []sql.Row {
		_, iter, _, err := engine.Query(sqlCtx, q)
		require.NoError(t, err, q)
		rows, err := sql.RowIterToRows(sqlCtx, iter)
		require.NoError(t, err, q)
		return rows
	}

	query("call dolt_checkout('-b', 'feature')")
	// Caches the database for this branch in the session, so that dolt_checkout doesn't notice the branch is gone until it
	// loads it.
	query("use dolt")
	feature := ref.NewBranchRef("feature")
	wsRef, err := ref.WorkingSetRefForHead(feature)
	require.NoError(t, err)
	require.NoError(t, ddb.DeleteWorkingSet(ctx, wsRef))

	// This warning is logged between reading the branch and writing its working set.
	deleted := false
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	logger.AddHook(logHook{func(message string) {
		if !deleted && strings.Contains(message, "initializing empty working set for branch feature") {
			deleted = true
			require.NoError(t, ddb.DeleteBranch(ctx, feature, nil))
		}
	}})
	sqlCtx.Session.SetLogger(logrus.NewEntry(logger))

	query("call dolt_checkout('main')")
	require.True(t, deleted)
	require.Equal(t, []sql.Row{{"main"}}, query("select active_branch()"))
}
