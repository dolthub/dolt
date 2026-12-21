// Copyright 2025 Dolthub, Inc.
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

package merge_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/merge"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

type dataMergeTest struct {
	name                string
	schema              namedSchema
	conflict            bool
	skipNewFmt          bool
	skipOldFmt          bool
	skipFlipOnNewFormat bool
	skipFlipOnOldFormat bool
	dataTests           []dataTest
}

// TestDataMerge are data merge integration tests
func TestDataMerge(t *testing.T) {
	t.Run("column add/drop tests", func(t *testing.T) {
		testDataMerge(t, []dataMergeTest{shiftingNodeBoundariesTest})
	})
}

// shiftingNodeBoundariesTest is a regression test for a merge bug that could occur when one side of the merge adds a
// new prolly tree node, but none of the keys in that new node have changed from the common ancestor. The merge
// algorithm assumed that any new node on one side of the merge would necessarily contain a changed key-value pair, but
// this is not guaranteed. One example where this could cause an error is when all the following are true:
//   - An insert caused a shift in node boundaries on the right side of the merge.
//   - The node immediately prior to this boundary shift is unchanged on the left side.
//   - Within the region where node boundaries have shifted, the right side has no other changes, but the left side does.
//   - After the point where the node boundaries realign, neither branch has any additional changes from the common ancestor.
//
// In this situation, the merge algorithm would hit an unexpected EOF error while attempting to diff the two nodes.
//
// The below table recreates these conditions: inserting the key 15 shifts the node boundaries, resulting in the right
// branch containing a new node with keys ranging from 32 to 47, all of which match the ancestor. The left branch contains
// a new node with keys ranging from 37 to 58, including an additional inserted key 40.
var shiftingNodeBoundariesTest = func() dataMergeTest {
	charString := strings.Repeat("1", 255)
	var rows []sql.Row
	for i := 0; i < 64; i++ {
		rows = append(rows, sql.NewRow(i, charString))
	}
	rowsWithHoles := func(holes ...int) []sql.Row {
		if len(holes) == 0 {
			return rows
		}
		var result []sql.Row
		result = append(result, rows[:holes[0]]...)
		previousHole := holes[0]
		for _, hole := range holes[1:] {
			result = append(result, rows[previousHole+1:hole]...)
			previousHole = hole
		}
		result = append(result, rows[previousHole+1:]...)
		return result
	}
	return dataMergeTest{
		name:   "insert rows that shift chunk boundaries",
		schema: sch("CREATE TABLE t (id int PRIMARY KEY, t char(255))"),
		dataTests: []dataTest{
			{
				name:     "left side adds column and assigns non-null value",
				ancestor: rowsWithHoles(15, 40),
				left:     rowsWithHoles(15),
				right:    rowsWithHoles(40),
				merged:   rows,
			},
		},
	}
}()

func testDataMerge(t *testing.T, tests []dataMergeTest) {
	t.Run("merge left to right", func(t *testing.T) {
		testDataMergeHelper(t, tests, false)
	})
	t.Run("merge right to left", func(t *testing.T) {
		testDataMergeHelper(t, tests, true)
	})
}

func testDataMergeHelper(t *testing.T, tests []dataMergeTest, flipSides bool) {
	for _, test := range tests {
		if flipSides {
			for i, _ := range test.dataTests {
				tmp := test.dataTests[i].left
				test.dataTests[i].left = test.dataTests[i].right
				test.dataTests[i].right = tmp
			}
		}

		t.Run(test.name, func(t *testing.T) {
			for _, data := range test.dataTests {
				t.Run(data.name, func(t *testing.T) {
					if data.skip {
						t.Skip()
					}
					ctx := context.Background()
					a, l, r, m := setupDataMergeTest(ctx, t, test.schema, data)
					ns := a.NodeStore()

					var mo merge.MergeOpts
					var eo editor.Options
					// attempt merge before skipping to assert no panics
					result, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, mo)

					if data.dataConflict {
						// TODO: Test the conflict error message more deeply
						require.Error(t, err)
					} else {
						require.NoError(t, err)
						verifyMerge(t, ctx, m, result, ns, data.dataConflict, data.constraintViolations)
					}
				})
			}
		})
	}
}

func setupDataMergeTest(ctx context.Context, t *testing.T, schema namedSchema, test dataTest) (anc, left, right, merged doltdb.RootValue) {
	denv := dtestutils.CreateTestEnv()
	var eo editor.Options

	ancestorTable := tbl(schema, test.ancestor...)
	anc = makeRootWithTable(t, denv.DoltDB(ctx), eo, *ancestorTable)
	assert.NotNil(t, anc)

	leftTable := tbl(schema, test.left...)
	left = makeRootWithTable(t, denv.DoltDB(ctx), eo, *leftTable)
	assert.NotNil(t, left)

	rightTable := tbl(schema, test.right...)
	right = makeRootWithTable(t, denv.DoltDB(ctx), eo, *rightTable)
	assert.NotNil(t, right)

	mergedTable := tbl(schema, test.merged...)
	merged = makeRootWithTable(t, denv.DoltDB(ctx), eo, *mergedTable)
	assert.NotNil(t, merged)

	return anc, left, right, merged
}

func TestUniqueValidatorClearAndModify(t *testing.T) {
	ctx := context.Background()

	type uniqViol struct {
		pk   int32
		name string
	}

	collectUniqViolations := func(t *testing.T, root doltdb.RootValue, tableName string) []uniqViol {
		t.Helper()
		table, ok, err := root.GetTable(ctx, doltdb.TableName{Name: tableName})
		require.NoError(t, err)
		require.True(t, ok)

		tableSch, err := table.GetSchema(ctx)
		require.NoError(t, err)
		kd := tableSch.GetKeyDescriptor(root.NodeStore())

		arts, err := table.GetArtifacts(ctx)
		require.NoError(t, err)
		itr, err := durable.ProllyMapFromArtifactIndex(arts).IterAllCVs(ctx)
		require.NoError(t, err)

		var got []uniqViol
		for {
			art, err := itr.Next(ctx)
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			require.Equal(t, prolly.ArtifactTypeUniqueKeyViol, art.ArtType)
			pk, ok := kd.GetInt32(0, art.SourceKey)
			require.True(t, ok)
			var cvm prolly.ConstraintViolationMeta
			require.NoError(t, json.Unmarshal(art.Metadata, &cvm))
			var meta merge.UniqCVMeta
			require.NoError(t, json.Unmarshal(cvm.VInfo, &meta))
			got = append(got, uniqViol{pk: pk, name: meta.Name})
		}
		sort.Slice(got, func(i, j int) bool {
			if got[i].pk != got[j].pk {
				return got[i].pk < got[j].pk
			}
			return got[i].name < got[j].name
		})
		return got
	}

	t.Run("delete on uq1 preserves unresolved uq2 violation", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, u1 int, u2 int, UNIQUE KEY uq1 (u1), UNIQUE KEY uq2 (u2))")
		// Merged rows are (pk=2, 200, 2000) and (pk=5, 100, 2000).
		// pk=10 is deleted on right, resolving uq1, while pk=2 and pk=5 still collide on uq2.
		data := dataTest{
			name:     "delete-resolves-uq1-keep-uq2",
			ancestor: []sql.Row{sql.NewRow(10, 100, 1000)},
			left:     []sql.Row{sql.NewRow(2, 200, 2000), sql.NewRow(10, 100, 1000)},
			right:    []sql.Row{sql.NewRow(5, 100, 2000)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Equal(t, 1, res.CountOfTablesWithConstraintViolations())
		require.Equal(t, []uniqViol{{pk: 2, name: "uq2"}, {pk: 5, name: "uq2"}}, collectUniqViolations(t, res.Root, "t"))
	})

	t.Run("delete one of three colliding rows keeps remaining two violations", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, a int, b int, UNIQUE KEY uq (a, b))")
		// pk=2 and pk=3 both cell-merge to (1, 10), colliding with pk=10 before pk=10 is deleted on right.
		data := dataTest{
			name:     "delete-one-of-three-colliding",
			ancestor: []sql.Row{sql.NewRow(2, 2, 20), sql.NewRow(3, 3, 30), sql.NewRow(10, 1, 10)},
			left:     []sql.Row{sql.NewRow(2, 1, 20), sql.NewRow(3, 1, 30), sql.NewRow(10, 1, 10)},
			right:    []sql.Row{sql.NewRow(2, 2, 10), sql.NewRow(3, 3, 10)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Equal(t, 1, res.CountOfTablesWithConstraintViolations())
		require.Equal(t, []uniqViol{{pk: 2, name: "uq"}, {pk: 3, name: "uq"}}, collectUniqViolations(t, res.Root, "t"))
	})

	t.Run("modify one of three colliding rows keeps remaining two violations", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, a int, b int, UNIQUE KEY uq (a, b))")
		// pk=2 and pk=3 both cell-merge to (1, 10), colliding with pk=10 before pk=10 updates to (9, 90).
		data := dataTest{
			name:     "modify-one-of-three-colliding",
			ancestor: []sql.Row{sql.NewRow(2, 2, 20), sql.NewRow(3, 3, 30), sql.NewRow(10, 1, 10)},
			left:     []sql.Row{sql.NewRow(2, 1, 20), sql.NewRow(3, 1, 30), sql.NewRow(10, 1, 10)},
			right:    []sql.Row{sql.NewRow(2, 2, 10), sql.NewRow(3, 3, 10), sql.NewRow(10, 9, 90)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Equal(t, 1, res.CountOfTablesWithConstraintViolations())
		require.Equal(t, []uniqViol{{pk: 2, name: "uq"}, {pk: 3, name: "uq"}}, collectUniqViolations(t, res.Root, "t"))
	})

	t.Run("modify resolving earlier temporary collision leaves no violations", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, code int, UNIQUE KEY uq_code (code))")
		// Right moves code=100 from pk=10 to pk=5 and updates pk=10 to code=200.
		// Merged rows (pk=5, 100), (pk=10, 200), (pk=30, 300) have no duplicates.
		data := dataTest{
			name:     "modify-pk10-resolves-uq",
			ancestor: []sql.Row{sql.NewRow(10, 100)},
			left:     []sql.Row{sql.NewRow(10, 100), sql.NewRow(30, 300)},
			right:    []sql.Row{sql.NewRow(5, 100), sql.NewRow(10, 200)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Zero(t, res.CountOfTablesWithConstraintViolations())
		require.Empty(t, collectUniqViolations(t, res.Root, "t"))
	})

	t.Run("swap unique values across two rows leaves no violations", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, code int, UNIQUE KEY uq_code (code))")
		data := dataTest{
			name:     "swap-unique-values",
			ancestor: []sql.Row{sql.NewRow(5, 100), sql.NewRow(10, 200)},
			left:     []sql.Row{sql.NewRow(5, 100), sql.NewRow(10, 200), sql.NewRow(20, 300)},
			right:    []sql.Row{sql.NewRow(5, 200), sql.NewRow(10, 100)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Zero(t, res.CountOfTablesWithConstraintViolations())
		require.Empty(t, collectUniqViolations(t, res.Root, "t"))
	})

	t.Run("modify resolving uq1 preserves unresolved uq2 violation on partner", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, u1 int, u2 int, UNIQUE KEY uq1 (u1), UNIQUE KEY uq2 (u2))")
		data := dataTest{
			name:     "modify-resolves-uq1-keep-uq2",
			ancestor: []sql.Row{sql.NewRow(10, 100, 1000)},
			left:     []sql.Row{sql.NewRow(2, 200, 2000), sql.NewRow(10, 100, 1000)},
			right:    []sql.Row{sql.NewRow(5, 100, 2000), sql.NewRow(10, 300, 1000)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Equal(t, 1, res.CountOfTablesWithConstraintViolations())
		require.Equal(t, []uniqViol{{pk: 2, name: "uq2"}, {pk: 5, name: "uq2"}}, collectUniqViolations(t, res.Root, "t"))
	})

	t.Run("modify resolves old collision and records new collision on same index", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, u1 int, UNIQUE KEY uq1 (u1))")
		// pk=5 takes u1=100 from pk=10, and pk=10 updates to u1=200 which collides with pk=2.
		data := dataTest{
			name:     "modify-moves-collision",
			ancestor: []sql.Row{sql.NewRow(10, 100)},
			left:     []sql.Row{sql.NewRow(2, 200), sql.NewRow(10, 100)},
			right:    []sql.Row{sql.NewRow(5, 100), sql.NewRow(10, 200)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Equal(t, 1, res.CountOfTablesWithConstraintViolations())
		require.Equal(t, []uniqViol{{pk: 2, name: "uq1"}, {pk: 10, name: "uq1"}}, collectUniqViolations(t, res.Root, "t"))
	})

	t.Run("divergent modify resolved clears earlier temporary collision", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, code int, note int, UNIQUE KEY uq_code (code))")
		// Left edits note on pk=10 while right moves code=100 to pk=5 and changes pk=10's code to 200.
		data := dataTest{
			name:     "divergent-modify-resolves-uq",
			ancestor: []sql.Row{sql.NewRow(10, 100, 1)},
			left:     []sql.Row{sql.NewRow(10, 100, 2)},
			right:    []sql.Row{sql.NewRow(5, 100, 1), sql.NewRow(10, 200, 1)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Zero(t, res.CountOfTablesWithConstraintViolations())
		require.Empty(t, collectUniqViolations(t, res.Root, "t"))
	})

	t.Run("modify unique column to NULL resolves earlier temporary collision", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, code int, UNIQUE KEY uq_code (code))")
		data := dataTest{
			name:     "modify-to-null-resolves-uq",
			ancestor: []sql.Row{sql.NewRow(10, 100)},
			left:     []sql.Row{sql.NewRow(10, 100), sql.NewRow(30, 300)},
			right:    []sql.Row{sql.NewRow(5, 100), sql.NewRow(10, nil)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Zero(t, res.CountOfTablesWithConstraintViolations())
		require.Empty(t, collectUniqViolations(t, res.Root, "t"))
	})

	t.Run("modify non-unique column of colliding row keeps single violation with updated value", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, a int, b int, u2 int, UNIQUE KEY uq1 (a, b), UNIQUE KEY uq2 (u2))")
		// pk=5 cell-merges to (1, 1, 2000), colliding with pk=10 on uq1 and pk=2 on uq2.
		// pk=10 updates u2 from 1000 to 3000 while keeping (a, b) = (1, 1).
		data := dataTest{
			name:     "modify-non-unique-on-colliding-row",
			ancestor: []sql.Row{sql.NewRow(5, 5, 5, 500), sql.NewRow(10, 1, 1, 1000)},
			left:     []sql.Row{sql.NewRow(2, 2, 2, 2000), sql.NewRow(5, 1, 5, 500), sql.NewRow(10, 1, 1, 1000)},
			right:    []sql.Row{sql.NewRow(5, 5, 1, 2000), sql.NewRow(10, 1, 1, 3000)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
		require.NoError(t, err)
		require.Equal(t, 1, res.CountOfTablesWithConstraintViolations())
		require.Equal(t, []uniqViol{
			{pk: 2, name: "uq2"},
			{pk: 5, name: "uq1"},
			{pk: 5, name: "uq2"},
			{pk: 10, name: "uq1"},
		}, collectUniqViolations(t, res.Root, "t"))

		// Verify pk=10's violation artifact stores the updated value u2=3000 rather than stale u2=1000.
		table, ok, err := res.Root.GetTable(ctx, doltdb.TableName{Name: "t"})
		require.NoError(t, err)
		require.True(t, ok)
		tableSch, err := table.GetSchema(ctx)
		require.NoError(t, err)
		kd, vd := tableSch.GetMapDescriptors(res.Root.NodeStore())
		arts, err := table.GetArtifacts(ctx)
		require.NoError(t, err)
		itr, err := durable.ProllyMapFromArtifactIndex(arts).IterAllCVs(ctx)
		require.NoError(t, err)
		foundPK10 := false
		for {
			art, err := itr.Next(ctx)
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			pk, _ := kd.GetInt32(0, art.SourceKey)
			if pk == 10 {
				foundPK10 = true
				var cvm prolly.ConstraintViolationMeta
				require.NoError(t, json.Unmarshal(art.Metadata, &cvm))
				u2, ok := vd.GetInt32(2, cvm.Value)
				require.True(t, ok)
				require.Equal(t, int32(3000), u2)
			}
		}
		require.True(t, foundPK10)
	})

	t.Run("divergent delete resolved clears earlier temporary collision", func(t *testing.T) {
		uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, code int, note int, UNIQUE KEY uq_code (code))")
		// Left edits note on pk=10; right deletes pk=10 and inserts pk=5 with code=100.
		// RowMergePolicy resolves the modify/delete conflict on pk=10 to delete.
		data := dataTest{
			name:     "divergent-delete-resolves-uq",
			ancestor: []sql.Row{sql.NewRow(10, 100, 1)},
			left:     []sql.Row{sql.NewRow(10, 100, 2)},
			right:    []sql.Row{sql.NewRow(5, 100, 1)},
		}
		a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, data)

		var eo editor.Options
		mo := merge.MergeOpts{
			RowMergePolicy: func(_ *sql.Context, in merge.RowMergeInput) (val.Tuple, tree.RowMergeStatus, error) {
				if in.Right == nil {
					return nil, tree.RowMergeResolved, nil
				}
				return nil, tree.RowMergeDefer, nil
			},
		}
		res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, mo)
		require.NoError(t, err)
		require.Zero(t, res.CountOfTablesWithConstraintViolations())
		require.Empty(t, collectUniqViolations(t, res.Root, "t"))
	})
}
