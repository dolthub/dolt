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

package actions

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/variables"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

type countingCommitTableResolver struct {
	doltdb.TableResolver
	calls atomic.Int64
}

func (c *countingCommitTableResolver) ResolveTable(ctx *sql.Context, root doltdb.RootValue, tblName doltdb.TableName) (*doltdb.Table, bool, error) {
	c.calls.Add(1)
	return c.TableResolver.ResolveTable(ctx, root, tblName)
}

func newCommitTestSQLCtx(t *testing.T, fkChecks int8) *sql.Context {
	t.Helper()
	ctx := sql.NewContextWithVariables(context.Background(), variables.NewEngineVariables())
	err := ctx.SetSessionVariable(ctx, "foreign_key_checks", fkChecks)
	require.NoError(t, err)
	return ctx
}

func TestGetCommitStagedDeltaFKValidation(t *testing.T) {
	dEnv, _ := createTestEnv()
	defer dEnv.Close()

	ctx := context.Background()
	err := dEnv.InitRepo(ctx, types.Format_DOLT, "test user", "test@test.com", "main")
	require.NoError(t, err)

	ddb := dEnv.DoltDB(ctx)
	vrw := ddb.ValueReadWriter()
	ns := ddb.NodeStore()

	parentSch, err := schema.SchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 10, types.IntKind, true, schema.NotNullConstraint{}),
	))
	require.NoError(t, err)

	childSch, err := schema.SchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 20, types.IntKind, true, schema.NotNullConstraint{}),
		schema.NewColumn("pid", 21, types.IntKind, false),
	))
	require.NoError(t, err)
	_, err = childSch.Indexes().AddIndexByColTags("pid_idx", []uint64{21}, nil, schema.IndexProperties{})
	require.NoError(t, err)

	unrelatedSch, err := schema.SchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 30, types.IntKind, true, schema.NotNullConstraint{}),
	))
	require.NoError(t, err)

	parentTbl, err := doltdb.NewEmptyTable(ctx, vrw, ns, parentSch)
	require.NoError(t, err)
	childTbl, err := doltdb.NewEmptyTable(ctx, vrw, ns, childSch)
	require.NoError(t, err)
	unrelatedTbl, err := doltdb.NewEmptyTable(ctx, vrw, ns, unrelatedSch)
	require.NoError(t, err)

	headRoot, err := dEnv.HeadRoot(ctx)
	require.NoError(t, err)
	headRoot, err = headRoot.PutTable(ctx, doltdb.TableName{Name: "parent"}, parentTbl)
	require.NoError(t, err)
	headRoot, err = headRoot.PutTable(ctx, doltdb.TableName{Name: "child"}, childTbl)
	require.NoError(t, err)
	headRoot, err = headRoot.PutTable(ctx, doltdb.TableName{Name: "unrelated"}, unrelatedTbl)
	require.NoError(t, err)

	fk := doltdb.ForeignKey{
		Name:                   "fk_child_parent",
		TableName:              doltdb.TableName{Name: "child"},
		TableIndex:             "pid_idx",
		TableColumns:           []uint64{21},
		ReferencedTableName:    doltdb.TableName{Name: "parent"},
		ReferencedTableIndex:   "",
		ReferencedTableColumns: []uint64{10},
	}
	fkc, err := doltdb.NewForeignKeyCollection(fk)
	require.NoError(t, err)
	headRoot, err = headRoot.PutForeignKeyCollection(ctx, fkc)
	require.NoError(t, err)

	ws, err := dEnv.WorkingSet(ctx)
	require.NoError(t, err)

	ident := datas.CommitIdent{
		Name:  "test user",
		Email: "test@test.com",
		Date:  datas.CommitDateAt(time.Now()),
	}
	props := CommitStagedProps{
		Message:          "test commit",
		SkipVerification: true,
		Author:           ident,
		Committer:        ident,
	}

	sqlCtx := newCommitTestSQLCtx(t, 1)

	// 1. Data-only change (simulated via auto-increment bump with identical schema hash)
	//    skips full FK validation completely (0 ResolveTable calls).
	updatedUnrelatedTbl, err := unrelatedTbl.SetAutoIncrementValue(ctx, 42)
	require.NoError(t, err)
	stagedDataOnly, err := headRoot.PutTable(ctx, doltdb.TableName{Name: "unrelated"}, updatedUnrelatedTbl)
	require.NoError(t, err)

	resolver := &countingCommitTableResolver{TableResolver: doltdb.SimpleTableResolver{}}
	roots := doltdb.Roots{
		Head:    headRoot,
		Staged:  stagedDataOnly,
		Working: stagedDataOnly,
	}
	pending, err := GetCommitStaged(sqlCtx, resolver, roots, ws, nil, hash.Hash{}, ddb, props)
	require.NoError(t, err)
	require.NotNil(t, pending)
	assert.Equal(t, int64(0), resolver.calls.Load())

	// 2. Adding an unrelated FK-less table also requires 0 FK schema resolutions.
	extraSch, err := schema.SchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 40, types.IntKind, true, schema.NotNullConstraint{}),
	))
	require.NoError(t, err)
	extraTbl, err := doltdb.NewEmptyTable(ctx, vrw, ns, extraSch)
	require.NoError(t, err)
	stagedExtra, err := headRoot.PutTable(ctx, doltdb.TableName{Name: "extra"}, extraTbl)
	require.NoError(t, err)

	resolver.calls.Store(0)
	roots.Staged = stagedExtra
	roots.Working = stagedExtra
	pending, err = GetCommitStaged(sqlCtx, resolver, roots, ws, nil, hash.Hash{}, ddb, props)
	require.NoError(t, err)
	require.NotNil(t, pending)
	assert.Equal(t, int64(0), resolver.calls.Load())

	// 3. Schema change on an FK-participating table that breaks the FK index is caught.
	brokenChildSch, err := schema.SchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 20, types.IntKind, true, schema.NotNullConstraint{}),
		schema.NewColumn("pid", 21, types.IntKind, false),
	))
	require.NoError(t, err)
	brokenChildTbl, err := doltdb.NewEmptyTable(ctx, vrw, ns, brokenChildSch)
	require.NoError(t, err)
	stagedBrokenChild, err := headRoot.PutTable(ctx, doltdb.TableName{Name: "child"}, brokenChildTbl)
	require.NoError(t, err)

	resolver.calls.Store(0)
	roots.Staged = stagedBrokenChild
	roots.Working = stagedBrokenChild
	_, err = GetCommitStaged(sqlCtx, resolver, roots, ws, nil, hash.Hash{}, ddb, props)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing the index `pid_idx`")
	assert.Greater(t, resolver.calls.Load(), int64(0))

	// 4. FK collection change referencing a missing table is caught.
	badFk := doltdb.ForeignKey{
		Name:                "fk_missing_parent",
		TableName:           doltdb.TableName{Name: "unrelated"},
		ReferencedTableName: doltdb.TableName{Name: "does_not_exist"},
		UnresolvedFKDetails: doltdb.UnresolvedFKDetails{
			TableColumns:           []string{"id"},
			ReferencedTableColumns: []string{"id"},
		},
	}
	badFkc, err := fkc.AddKeys(badFk)
	require.NoError(t, err)
	stagedBadFk, err := stagedDataOnly.PutForeignKeyCollection(ctx, badFkc)
	require.NoError(t, err)

	roots.Staged = stagedBadFk
	roots.Working = stagedBadFk
	_, err = GetCommitStaged(sqlCtx, resolver, roots, ws, nil, hash.Hash{}, ddb, props)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires the referenced table `does_not_exist`")

	// 5. Pre-existing unresolved FK in HEAD is still caught on a data-only commit when foreign_key_checks=1.
	headWithUnresolved, err := headRoot.PutForeignKeyCollection(ctx, badFkc)
	require.NoError(t, err)
	stagedWithUnresolved, err := headWithUnresolved.PutTable(ctx, doltdb.TableName{Name: "unrelated"}, updatedUnrelatedTbl)
	require.NoError(t, err)

	roots = doltdb.Roots{
		Head:    headWithUnresolved,
		Staged:  stagedWithUnresolved,
		Working: stagedWithUnresolved,
	}
	_, err = GetCommitStaged(sqlCtx, resolver, roots, ws, nil, hash.Hash{}, ddb, props)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "requires the referenced table `does_not_exist`")
}
