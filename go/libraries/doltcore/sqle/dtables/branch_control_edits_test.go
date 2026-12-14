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

package dtables_test

import (
	"errors"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dtables"
)

// TestBranchControlEditorsShareStatementEdits checks that discarding a statement undoes the edits of all of its
// editors in reverse order, as for an INSERT ... ON DUPLICATE KEY UPDATE that inserts a row and then updates it.
func TestBranchControlEditorsShareStatementEdits(t *testing.T) {
	ctx := sql.NewEmptyContext()
	controller := branch_control.CreateDefaultController(ctx)
	tbl := dtables.NewBranchControlTable(controller.Access)
	rows := func() []sql.Row {
		iter, err := tbl.PartitionRows(ctx, nil)
		require.NoError(t, err)
		rows, err := sql.RowIterToRows(ctx, iter)
		require.NoError(t, err)
		return rows
	}
	before := rows()

	admin := uint64(branch_control.Permissions_Admin)
	inserter, updater := tbl.Inserter(ctx), tbl.Updater(ctx)
	inserter.StatementBegin(ctx)
	updater.StatementBegin(ctx)
	require.NoError(t, inserter.Insert(ctx, sql.Row{"mydb", "x", "u1", "%", admin}))
	require.NoError(t, updater.Update(ctx, sql.Row{"mydb", "x", "u1", "%", admin}, sql.Row{"mydb", "y", "u1", "%", admin}))
	stmtErr := errors.New("statement failed")
	require.NoError(t, inserter.DiscardChanges(ctx, stmtErr))
	require.NoError(t, updater.DiscardChanges(ctx, stmtErr))
	assert.Equal(t, before, rows())
}
