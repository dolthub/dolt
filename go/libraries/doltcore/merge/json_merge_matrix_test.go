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

package merge_test

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	sqltypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/prolly/tree"
)

// TestJsonMergeMatrix merges a JSON cell three ways and checks what happens to a "subject" key against the usual
// three-way rules: a change made by one side is kept, the same change made by both sides is kept once, and different
// changes, or a change on one side and a removal on the other, conflict (see jsonMergeCells). It covers every
// combination of:
//   - what each side did to the subject,
//   - the kind of value the subject holds,
//   - how the subject's name sorts against a "companion" key,
//   - how deeply the two keys are nested,
//   - whether the document is small or spans many chunks.
//
// Both sides always edit the companion without conflict, so the cell changed on both sides and the merge has to diff
// inside the document instead of taking one side's value, and the merged document must hold both companion edits. Key
// order, nesting and chunking change the order in which the two sides' diffs reach the merge, which is where the bugs
// this guards against were. Each case is merged in both directions.
func TestJsonMergeMatrix(t *testing.T) {
	t.Run("small documents", func(t *testing.T) {
		testSchemaMerge(t, jsonMergeMatrixTests(t, false))
	})
	t.Run("large documents", func(t *testing.T) {
		testSchemaMerge(t, jsonMergeMatrixTests(t, true))
	})
}

const (
	absent   = -1
	conflict = -2
)

// jsonMergeCell describes the subject in each commit as an index into a jsonValueKind's values, or absent.
type jsonMergeCell struct {
	name                    string
	base, left, right, want int
}

var jsonMergeCells = []jsonMergeCell{
	{"ours inserts", absent, 1, absent, 1},
	{"theirs inserts", absent, absent, 1, 1},
	{"both insert the same value", absent, 1, 1, 1},
	{"both insert different values", absent, 1, 2, conflict},
	{"neither modifies", 0, 0, 0, 0},
	{"ours modifies", 0, 1, 0, 1},
	{"theirs modifies", 0, 0, 1, 1},
	{"both modify to the same value", 0, 1, 1, 1},
	{"both modify to different values", 0, 1, 2, conflict},
	{"ours deletes", 0, absent, 0, absent},
	{"theirs deletes", 0, 0, absent, absent},
	{"both delete", 0, absent, absent, absent},
	{"ours modifies, theirs deletes", 0, 1, absent, conflict},
	{"theirs modifies, ours deletes", 0, absent, 1, conflict},
}

type jsonValueKind struct {
	name   string
	values [3]string
}

var jsonValueKinds = []jsonValueKind{
	{"scalar", [3]string{`"v0"`, `"v1"`, `"v2"`}},
	{"object", [3]string{`{"k": "v0"}`, `{"k": "v1"}`, `{"k": "v2"}`}},
	{"empty object", [3]string{`{}`, `{"k": "v1"}`, `{"k": "v2"}`}},
	{"array", [3]string{`["v0", "v0", "v0"]`, `["v0"]`, `["v0", "v0", "v0", "v1"]`}},
	{"empty array", [3]string{`[]`, `["v1"]`, `["v2", "v2"]`}},
	{"changing type", [3]string{`"v0"`, `{"k": "v1"}`, `["v2"]`}},
}

type jsonKeyRelationship struct {
	name, subject, companion string
}

var jsonKeyRelationships = []jsonKeyRelationship{
	{"companion sorts before subject", "m", "a"},
	{"companion sorts after subject", "m", "z"},
	{"companion is a prefix of subject", "mb", "m"},
	{"subject is a prefix of companion", "m", "mb"},
}

var jsonMergeDepths = [][]string{
	{},
	{"p"},
	{"p", "q", "r"},
}

const (
	companionBase   = `{"l": "v0", "r": "v0"}`
	companionLeft   = `{"l": "v1", "r": "v0"}`
	companionRight  = `{"l": "v0", "r": "v1"}`
	companionMerged = `{"l": "v1", "r": "v1"}`
)

// matrixDocument returns the top-level fields of one commit's version of a matrix document.
//   - |path| is the chain of object keys the subject and companion are nested under; empty means the top level.
//   - |rel| names the subject and companion keys.
//   - |companion| is the companion's value in this commit.
//   - |kind| is the kind of value the subject holds, and |subject| indexes its values for this commit, or is absent to
//     leave the subject out.
func matrixDocument(t *testing.T, path []string, rel jsonKeyRelationship, companion string, kind jsonValueKind, subject int) map[string]interface{} {
	fields := map[string]interface{}{rel.companion: parseMatrixJson(t, companion)}
	if subject != absent {
		fields[rel.subject] = parseMatrixJson(t, kind.values[subject])
	}
	for i := len(path) - 1; i >= 0; i-- {
		fields = map[string]interface{}{path[i]: fields}
	}
	return fields
}

func parseMatrixJson(t *testing.T, s string) interface{} {
	var v interface{}
	require.NoError(t, json.Unmarshal([]byte(s), &v))
	return v
}

func jsonMergeMatrixTests(t *testing.T, large bool) []schemaMergeTest {
	ctx := sql.NewEmptyContext()
	ns := tree.NewTestNodeStore()

	// A large document gets the matrix's fields added to the top level of a document that spans many chunks.
	// None of the matrix's top-level names are used by that document.
	var largeObject tree.IndexedJsonDocument
	if large {
		largeObject = createLargeDocumentForTesting(t, ctx, ns)
	}
	document := func(fields map[string]interface{}) interface{} {
		if !large {
			bytes, err := json.Marshal(fields)
			require.NoError(t, err)
			return string(bytes)
		}
		var doc sqltypes.MutableJSON = largeObject
		for name, value := range fields {
			var changed bool
			var err error
			doc, changed, err = doc.Insert(ctx, "$."+name, sqltypes.JSONDocument{Val: value})
			require.NoError(t, err)
			require.True(t, changed)
		}
		return doc
	}

	var dataTests []dataTest
	for _, path := range jsonMergeDepths {
		for _, rel := range jsonKeyRelationships {
			for _, kind := range jsonValueKinds {
				for _, cell := range jsonMergeCells {
					test := dataTest{
						name:     fmt.Sprintf("depth %d, %s, %s, %s", len(path), rel.name, kind.name, cell.name),
						ancestor: singleRow(1, 1, 1, document(matrixDocument(t, path, rel, companionBase, kind, cell.base))),
						left:     singleRow(1, 2, 1, document(matrixDocument(t, path, rel, companionLeft, kind, cell.left))),
						right:    singleRow(1, 1, 2, document(matrixDocument(t, path, rel, companionRight, kind, cell.right))),
					}
					if cell.want == conflict {
						test.dataConflict = true
					} else {
						test.merged = singleRow(1, 2, 2, document(matrixDocument(t, path, rel, companionMerged, kind, cell.want)))
					}
					dataTests = append(dataTests, test)
				}
			}
		}
	}

	return []schemaMergeTest{
		{
			name:      "json merge matrix",
			ancestor:  *tbl(sch("CREATE TABLE t (id int PRIMARY KEY, a int, b int, j json)")),
			left:      tbl(sch("CREATE TABLE t (id int PRIMARY KEY, a int, b int, j json)")),
			right:     tbl(sch("CREATE TABLE t (id int PRIMARY KEY, a int, b int, j json)")),
			merged:    *tbl(sch("CREATE TABLE t (id int PRIMARY KEY, a int, b int, j json)")),
			dataTests: dataTests,
		},
	}
}
