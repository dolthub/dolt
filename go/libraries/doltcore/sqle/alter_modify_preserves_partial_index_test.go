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
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
)

// TestAlterModifyVirtualColumnPreservesPartialIndexPredicate checks that rewriting a table to change a
// virtual generated column expression keeps the WHERE predicate of an unrelated partial index.
func TestAlterModifyVirtualColumnPreservesPartialIndexPredicate(t *testing.T) {
	ctx := context.Background()
	dEnv := CreateTestEnv()
	defer dEnv.DoltDB(ctx).Close()

	db, err := NewDatabase(ctx, "dolt", dEnv.DbData(ctx), editor.Options{})
	require.NoError(t, err)
	engine, sqlCtx, err := NewTestEngine(dEnv, ctx, db)
	require.NoError(t, err)

	_, err = QueryRows(sqlCtx, engine, `CREATE TABLE t (
		id INT PRIMARY KEY,
		active TINYINT,
		j JSON,
		v VARCHAR(10) AS (j->>'$.a') VIRTUAL,
		UNIQUE KEY iv (v)
	)`)
	require.NoError(t, err)
	addIndexPredicate(t, sqlCtx, "t", "iv", "active = 0")

	// Both rows are excluded by the partial unique index, and changing the expression makes both v values 'new'.
	// Without the predicate the rewrite would fail with a duplicate key on the full unique index.
	_, err = QueryRows(sqlCtx, engine, `INSERT INTO t (id, active, j) VALUES (1, 0, '{"a":"same","b":"new"}'), (2, 0, '{"a":"same","b":"new"}')`)
	require.NoError(t, err)

	_, err = QueryRows(sqlCtx, engine, `ALTER TABLE t MODIFY COLUMN v VARCHAR(10) AS (j->>'$.b') VIRTUAL`)
	require.NoError(t, err)

	tbl, ok, err := db.GetTableInsensitive(sqlCtx, "t")
	require.NoError(t, err)
	require.True(t, ok)
	alterable, ok := tbl.(*AlterableDoltTable)
	require.Truef(t, ok, "unexpected table type %T", tbl)
	doltTbl, err := alterable.WritableDoltTable.DoltTable.DoltTable(sqlCtx)
	require.NoError(t, err)
	sch, err := doltTbl.GetSchema(ctx)
	require.NoError(t, err)
	idx := sch.Indexes().GetByName("iv")
	require.NotNil(t, idx)
	require.Equal(t, "active = 0", idx.Predicate())

	rows, err := QueryRows(sqlCtx, engine, `SELECT id, v FROM t ORDER BY id`)
	require.NoError(t, err)
	require.Equal(t, []sql.Row{{int32(1), "new"}, {int32(2), "new"}}, rows)
}
