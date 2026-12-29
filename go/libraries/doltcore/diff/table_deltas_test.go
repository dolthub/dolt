// Copyright 2022 Dolthub, Inc.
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

package diff

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
)

var sch = schema.MustSchemaFromCols(schema.NewColCollection(
	schema.NewColumn("pk", 0, types.StringKind, false),
))
var sch2 = schema.MustSchemaFromCols(schema.NewColCollection(
	schema.NewColumn("pk2", 1, types.StringKind, false),
))
var sch3 = schema.MustSchemaFromCols(schema.NewColCollection(
	schema.NewColumn("pk3", 2, types.StringKind, false),
))
var sch4 = schema.MustSchemaFromCols(schema.NewColCollection(
	schema.NewColumn("pk4", 3, types.StringKind, false),
))
var sch5 = schema.MustSchemaFromCols(schema.NewColCollection(
	schema.NewColumn("pk5", 4, types.StringKind, false),
))

func TestMatchTableDeltas(t *testing.T) {
	var fromDeltas = []TableDelta{
		{FromName: doltdb.TableName{Name: "should_match_on_name"}, FromSch: sch},
		{FromName: doltdb.TableName{Name: "dropped"}, FromSch: sch},
		{FromName: doltdb.TableName{Name: "dropped2"}, FromSch: sch3},
		{FromName: doltdb.TableName{Name: "renamed_before"}, FromSch: sch5},
	}
	var toDeltas = []TableDelta{
		{ToName: doltdb.TableName{Name: "should_match_on_name"}, ToSch: sch},
		{ToName: doltdb.TableName{Name: "added"}, ToSch: sch2},
		{ToName: doltdb.TableName{Name: "added2"}, ToSch: sch4},
		{ToName: doltdb.TableName{Name: "renamed_after"}, ToSch: sch5},
	}
	expected := []TableDelta{
		{FromName: doltdb.TableName{Name: "should_match_on_name"}, ToName: doltdb.TableName{Name: "should_match_on_name"}, FromSch: sch, ToSch: sch},
		{FromName: doltdb.TableName{Name: "renamed_before"}, ToName: doltdb.TableName{Name: "renamed_after"}, FromSch: sch5, ToSch: sch5},
		{FromName: doltdb.TableName{Name: "dropped"}, FromSch: sch},
		{FromName: doltdb.TableName{Name: "dropped2"}, FromSch: sch3},
		{ToName: doltdb.TableName{Name: "added"}, ToSch: sch2},
		{ToName: doltdb.TableName{Name: "added2"}, ToSch: sch4},
	}

	for i := 0; i < 100; i++ {
		received := matchTableDeltas(fromDeltas, toDeltas)
		require.ElementsMatch(t, expected, received)
	}
}

func TestGetTableDeltasForeignKeysAndShortCircuit(t *testing.T) {
	ctx := context.Background()
	cs := &chunks.TestStorage{}
	ts := cs.NewViewWithDefaultFormat()
	vrw := types.NewValueStore(ts)
	ns := tree.NewNodeStore(ts)

	root0, err := doltdb.EmptyRootValue(ctx, vrw, ns)
	require.NoError(t, err)

	parentSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 10, types.IntKind, true),
	))
	parentSchRenamed := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("parent_id", 10, types.IntKind, true),
	))
	childSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 20, types.IntKind, true),
		schema.NewColumn("pid", 21, types.IntKind, false),
	))
	_, err = childSch.Indexes().AddIndexByColTags("pid_idx", []uint64{21}, nil, schema.IndexProperties{})
	require.NoError(t, err)

	newEmptyTable := func(s schema.Schema) *doltdb.Table {
		rowData, err := durable.NewEmptyPrimaryIndex(ctx, vrw, ns, s)
		require.NoError(t, err)
		tbl, err := doltdb.NewTable(ctx, vrw, ns, s, rowData, nil, nil)
		require.NoError(t, err)
		return tbl
	}

	parentName := doltdb.TableName{Name: "parent"}
	childName := doltdb.TableName{Name: "child"}
	unrelatedName := doltdb.TableName{Name: "unrelated"}

	root1, err := root0.PutTable(ctx, parentName, newEmptyTable(parentSch))
	require.NoError(t, err)
	root1, err = root1.PutTable(ctx, childName, newEmptyTable(childSch))
	require.NoError(t, err)
	root1, err = root1.PutTable(ctx, unrelatedName, newEmptyTable(parentSch))
	require.NoError(t, err)

	// Equal roots short-circuit to empty deltas.
	deltas, err := GetTableDeltas(ctx, root1, root1)
	require.NoError(t, err)
	assert.Empty(t, deltas)

	// Adding an FK on child without changing child's table address must produce a delta for child.
	fk := doltdb.ForeignKey{
		Name:                   "fk_child_parent",
		TableName:              childName,
		TableIndex:             "pid_idx",
		TableColumns:           []uint64{21},
		ReferencedTableName:    parentName,
		ReferencedTableColumns: []uint64{10},
	}
	fkc, err := doltdb.NewForeignKeyCollection(fk)
	require.NoError(t, err)

	root2, err := root1.PutForeignKeyCollection(ctx, fkc)
	require.NoError(t, err)

	deltas, err = GetTableDeltas(ctx, root1, root2)
	require.NoError(t, err)
	require.Len(t, deltas, 1)
	assert.Equal(t, childName, deltas[0].ToName)
	assert.True(t, deltas[0].HasFKChanges())

	// Renaming parent's referenced column while keeping the same tag changes only parent;
	// untouched child's resolved FK still matches by tag.
	root3, err := root2.PutTable(ctx, parentName, newEmptyTable(parentSchRenamed))
	require.NoError(t, err)

	deltas, err = GetTableDeltas(ctx, root2, root3)
	require.NoError(t, err)
	require.Len(t, deltas, 1)
	assert.Equal(t, parentName, deltas[0].ToName)

	// Dropping the FK without changing child's table address produces a delta for child.
	emptyFkc, err := doltdb.NewForeignKeyCollection()
	require.NoError(t, err)

	root4, err := root2.PutForeignKeyCollection(ctx, emptyFkc)
	require.NoError(t, err)

	deltas, err = GetTableDeltas(ctx, root2, root4)
	require.NoError(t, err)
	require.Len(t, deltas, 1)
	assert.Equal(t, childName, deltas[0].ToName)
	assert.True(t, deltas[0].HasFKChanges())
}

func TestWorkingSetContainsOnlyIgnoredTables(t *testing.T) {
	ctx := context.Background()
	cs := &chunks.TestStorage{}
	ts := cs.NewViewWithDefaultFormat()
	vrw := types.NewValueStore(ts)
	ns := tree.NewNodeStore(ts)

	base, err := doltdb.EmptyRootValue(ctx, vrw, ns)
	require.NoError(t, err)
	base, err = base.CreateDatabaseSchema(ctx, schema.DatabaseSchema{Name: "public"})
	require.NoError(t, err)

	withNewSchema, err := base.CreateDatabaseSchema(ctx, schema.DatabaseSchema{Name: "newschema"})
	require.NoError(t, err)

	withDroppedSchema, err := withNewSchema.DropDatabaseSchema(ctx, schema.DatabaseSchema{Name: "newschema"})
	require.NoError(t, err)

	withNewCollation, err := base.SetCollation(ctx, schema.Collation_utf8mb4_general_ci)
	require.NoError(t, err)

	tblSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("id", 10, types.IntKind, true),
	))
	rowData, err := durable.NewEmptyPrimaryIndex(ctx, vrw, ns, tblSch)
	require.NoError(t, err)
	tbl, err := doltdb.NewTable(ctx, vrw, ns, tblSch, rowData, nil, nil)
	require.NoError(t, err)
	withUnignoredTable, err := base.PutTable(ctx, doltdb.TableName{Name: "t1", Schema: "public"}, tbl)
	require.NoError(t, err)

	tests := []struct {
		name     string
		roots    doltdb.Roots
		expected bool
	}{
		{
			name:     "clean working set",
			roots:    doltdb.Roots{Head: base, Staged: base, Working: base},
			expected: true,
		},
		{
			name:     "unstaged new schema",
			roots:    doltdb.Roots{Head: base, Staged: base, Working: withNewSchema},
			expected: false,
		},
		{
			name:     "staged new schema",
			roots:    doltdb.Roots{Head: base, Staged: withNewSchema, Working: withNewSchema},
			expected: false,
		},
		{
			name:     "unstaged dropped schema",
			roots:    doltdb.Roots{Head: withNewSchema, Staged: withNewSchema, Working: withDroppedSchema},
			expected: false,
		},
		{
			name:     "staged dropped schema",
			roots:    doltdb.Roots{Head: withNewSchema, Staged: withDroppedSchema, Working: withDroppedSchema},
			expected: false,
		},
		{
			name:     "unstaged collation change",
			roots:    doltdb.Roots{Head: base, Staged: base, Working: withNewCollation},
			expected: false,
		},
		{
			name:     "staged collation change",
			roots:    doltdb.Roots{Head: base, Staged: withNewCollation, Working: withNewCollation},
			expected: false,
		},
		{
			name:     "unstaged unignored table",
			roots:    doltdb.Roots{Head: base, Staged: base, Working: withUnignoredTable},
			expected: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			onlyIgnored, err := WorkingSetContainsOnlyIgnoredTables(ctx, tc.roots)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, onlyIgnored)
		})
	}
}
