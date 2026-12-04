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

package fk

import (
	"context"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
)

func TestGetReferencedForeignKeysPreservesSchema(t *testing.T) {
	ctx := context.Background()
	dEnv := dtestutils.CreateTestEnv()
	defer dEnv.Close()

	roots, err := dEnv.Roots(ctx)
	require.NoError(t, err)

	fkc, err := roots.Working.GetForeignKeyCollection(ctx)
	require.NoError(t, err)

	fkc, err = fkc.AddKeys(
		doltdb.ForeignKey{
			Name:                   "fk_same_schema",
			TableName:              doltdb.TableName{Schema: "s1", Name: "c"},
			TableColumns:           []uint64{1},
			ReferencedTableName:    doltdb.TableName{Schema: "s1", Name: "p"},
			ReferencedTableColumns: []uint64{1},
			OnUpdate:               doltdb.ForeignKeyReferentialAction_Cascade,
			OnDelete:               doltdb.ForeignKeyReferentialAction_Restrict,
			IsNotValid:             true,
			MatchType:              doltdb.ForeignKeyMatchType_Full,
			UnresolvedFKDetails: doltdb.UnresolvedFKDetails{
				TableColumns:           []string{"a"},
				ReferencedTableColumns: []string{"a"},
			},
		},
		doltdb.ForeignKey{
			Name:                   "fk_cross_schema",
			TableName:              doltdb.TableName{Schema: "s2", Name: "c2"},
			TableColumns:           []uint64{1},
			ReferencedTableName:    doltdb.TableName{Schema: "s1", Name: "p"},
			ReferencedTableColumns: []uint64{1},
			OnUpdate:               doltdb.ForeignKeyReferentialAction_NoAction,
			OnDelete:               doltdb.ForeignKeyReferentialAction_Cascade,
			UnresolvedFKDetails: doltdb.UnresolvedFKDetails{
				TableColumns:           []string{"a"},
				ReferencedTableColumns: []string{"a"},
			},
		},
	)
	require.NoError(t, err)

	root, err := roots.Working.PutForeignKeyCollection(ctx, fkc)
	require.NoError(t, err)

	sqlCtx := sql.NewEmptyContext()
	fks, err := GetReferencedForeignKeys(sqlCtx, root, "postgres", doltdb.TableName{Schema: "s1", Name: "p"}, nil)
	require.NoError(t, err)
	require.Len(t, fks, 2)

	byName := make(map[string]sql.ForeignKeyConstraint, len(fks))
	for _, fk := range fks {
		byName[fk.Name] = fk
	}

	same := byName["fk_same_schema"]
	require.Equal(t, "s1", same.SchemaName)
	require.Equal(t, "c", same.Table)
	require.Equal(t, "s1", same.ParentSchema)
	require.Equal(t, "p", same.ParentTable)
	require.True(t, same.IsNotValid)
	require.Equal(t, sql.ForeignKeyMatchType_Full, same.MatchType)

	cross := byName["fk_cross_schema"]
	require.Equal(t, "s2", cross.SchemaName)
	require.Equal(t, "c2", cross.Table)
	require.Equal(t, "s1", cross.ParentSchema)
	require.Equal(t, "p", cross.ParentTable)
	require.False(t, cross.IsNotValid)
}
