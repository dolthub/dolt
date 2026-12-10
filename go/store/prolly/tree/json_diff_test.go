// Copyright 2023 Dolthub, Inc.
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

package tree

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/expression/function/json"

	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func largeJsonDiffTests(t *testing.T) []JsonDiffTest {
	ctx := sql.NewEmptyContext()
	ns := NewTestNodeStore()

	emptyDocument := types.JSONDocument{Val: types.JsonObject{}}

	insert := func(document types.MutableJSON, path string, val interface{}) types.MutableJSON {
		jsonVal, inRange, err := types.JSON.Convert(ctx, val)
		require.NoError(t, err)
		require.True(t, inRange == sql.InRange)
		document = document.Clone(ctx).(types.MutableJSON)
		newDoc, changed, err := document.Insert(ctx, path, jsonVal.(sql.JSONWrapper))
		require.NoError(t, err)
		require.True(t, changed)
		return newDoc
	}

	set := func(document types.MutableJSON, path string, val interface{}) types.MutableJSON {
		jsonVal, inRange, err := types.JSON.Convert(ctx, val)
		require.NoError(t, err)
		require.True(t, inRange == sql.InRange)
		newDoc, changed, err := document.Replace(ctx, path, jsonVal.(sql.JSONWrapper))
		require.NoError(t, err)
		require.True(t, changed)
		return newDoc
	}

	lookup := func(document types.SearchableJSON, path string) sql.JSONWrapper {
		newDoc, err := document.Lookup(ctx, path)
		require.NoError(t, err)
		return newDoc
	}

	remove := func(document types.MutableJSON, path string) types.MutableJSON {
		newDoc, changed, err := document.Remove(ctx, path)
		require.True(t, changed)
		require.NoError(t, err)
		return newDoc
	}

	largeObject := createLargeArraylessDocumentForTesting(t, ctx, ns)
	return []JsonDiffTest{
		{
			Name: "nested insert",
			From: largeObject,
			To:   insert(largeObject, "$.level7.newKey", 2),
			ExpectedDiffs: []JsonDiff{
				{
					Key:  makeJsonPathKey(`level7`, `newKey`),
					From: nil,
					To:   &types.JSONDocument{Val: 2},
					Type: AddedDiff,
				},
			},
		},
		{
			Name: "nested remove",
			From: largeObject,
			To:   remove(largeObject, "$.level7.level6"),
			ExpectedDiffs: []JsonDiff{
				{
					Key:  makeJsonPathKey(`level7`, `level6`),
					From: lookup(largeObject, "$.level7.level6"),
					To:   nil,
					Type: RemovedDiff,
				},
			},
		},
		{
			Name: "nested modification 1",
			From: largeObject,
			To:   set(largeObject, "$.level7.level5", 2),
			ExpectedDiffs: []JsonDiff{
				{
					Key:  makeJsonPathKey(`level7`, `level5`),
					From: lookup(largeObject, "$.level7.level5"),
					To:   &types.JSONDocument{Val: 2},
					Type: ModifiedDiff,
				},
			},
		},
		{
			Name: "nested modification 2",
			From: largeObject,
			To:   set(largeObject, "$.level7.level4", 1),
			ExpectedDiffs: []JsonDiff{
				{
					Key:  makeJsonPathKey(`level7`, `level4`),
					From: lookup(largeObject, "$.level7.level4"),
					To:   &types.JSONDocument{Val: 1},
					Type: ModifiedDiff,
				},
			},
		},
		{
			Name: "convert object To array",
			From: largeObject,
			To:   set(largeObject, "$.level7.level6", []interface{}{}),
			ExpectedDiffs: []JsonDiff{
				{
					Key:  makeJsonPathKey(`level7`, `level6`),
					From: lookup(largeObject, "$.level7.level6"),
					To:   &types.JSONDocument{Val: []interface{}{}},
					Type: ModifiedDiff,
				},
			},
		},
		{
			Name: "convert array To object",
			From: set(largeObject, "$.level7.level6", []interface{}{}),
			To:   largeObject,
			ExpectedDiffs: []JsonDiff{
				{
					Key:  makeJsonPathKey(`level7`, `level6`),
					From: &types.JSONDocument{Val: []interface{}{}},
					To:   lookup(largeObject, "$.level7.level6"),
					Type: ModifiedDiff,
				},
			},
		},
		{
			// This is a regression test.
			// If:
			// - One document fits in a single chunk and the other doesn't
			// - The location of the chunk boundary in the larger document is also present in the smaller document
			// - The chunk boundary doesn't fall at the beginning of value.
			// Then the differ would fail To advance the prolly tree cursor and would incorrectly see the larger document as corrupt.
			// The values in this test case are specifically chosen To meet these conditions.
			Name: "no error when diffing large doc with small doc",
			From: largeObject,
			To:   insert(emptyDocument, "$.level6", insert(emptyDocument, "$.level4", lookup(largeObject, "$.level6.level4"))),
		},
		{
			// This is a regression test.
			//
			// If:
			// - A chunk begins with an object "A"
			// - If a value "A.b" within this object was modified
			// - The previous chunk was also modified
			// Then the differ would incorrectly report that the entire "A" object had been modified, instead of the sub-value "A.b"
			// The values in this test case are specifically chosen To meet these conditions,
			// as there is a chunk boundary immediately before "$.level5.level3.level1"
			Name: "correctly diff object that begins on chunk boundary",
			From: largeObject,
			To:   set(set(largeObject, "$.level5.level2.number", 2), "$.level5.level3.level1.number", 2),
			ExpectedDiffs: []JsonDiff{
				{
					Key:  makeJsonPathKey(`level5`, `level2`, `number`),
					From: types.JSONDocument{Val: 1},
					To:   types.JSONDocument{Val: 2},
					Type: ModifiedDiff,
				},
				{
					Key:  makeJsonPathKey(`level5`, `level3`, `level1`, `number`),
					From: types.JSONDocument{Val: 1},
					To:   types.JSONDocument{Val: 2},
					Type: ModifiedDiff,
				},
			},
		},
	}
}

// createLargeArraylessDocumentForTesting creates a JSON document large enough to be split across multiple chunks that
// does not contain arrays. This makes it easier to write tests for three-way merging, since we cant't currently merge
// concurrent changes to arrays.
func createLargeArraylessDocumentForTesting(t *testing.T, ctx *sql.Context, ns NodeStore) IndexedJsonDocument {
	leafDoc := make(map[string]interface{})
	leafDoc["number"] = float64(1.0)
	leafDoc["string"] = "dolt"
	var docExpression sql.Expression = expression.NewLiteral(newIndexedJsonDocumentFromValue(t, ctx, ns, leafDoc), types.JSON)
	var err error

	for level := 0; level < 8; level++ {
		docExpression, err = json.NewJSONInsert(ctx, docExpression, expression.NewLiteral(fmt.Sprintf("$.level%d", level), types.Text), docExpression)
		require.NoError(t, err)
	}
	doc, err := docExpression.Eval(ctx, nil)
	require.NoError(t, err)
	return newIndexedJsonDocumentFromValue(t, ctx, ns, doc)
}

func TestJsonDiff(t *testing.T) {
	t.Run("simple tests", func(t *testing.T) {
		runTestBatch(t, SimpleJsonDiffTests)
	})
	t.Run("large document tests", func(t *testing.T) {
		runTestBatch(t, largeJsonDiffTests(t))
	})
}

func runTestBatch(t *testing.T, tests []JsonDiffTest) {
	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			runTest(t, test)
		})
	}
}

func runTest(t *testing.T, test JsonDiffTest) {
	ctx := context.Background()
	ns := NewTestNodeStore()
	from := newIndexedJsonDocumentFromValue(t, ctx, ns, test.From)
	to := newIndexedJsonDocumentFromValue(t, ctx, ns, test.To)
	differ, err := NewIndexedJsonDiffer(ctx, from, to)
	require.NoError(t, err)
	var actualDiffs []JsonDiff
	for {
		diff, err := differ.Next(ctx)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		actualDiffs = append(actualDiffs, diff)
	}

	diffsEqual := func(expected, actual JsonDiff) bool {
		if expected.Type != actual.Type {
			return false
		}
		if !bytes.Equal(expected.Key, actual.Key) {
			return false
		}
		cmp, err := types.CompareJSON(ctx, expected.From, actual.From)
		require.NoError(t, err)
		if cmp != 0 {
			return false
		}
		cmp, err = types.CompareJSON(ctx, expected.To, actual.To)
		require.NoError(t, err)

		return cmp == 0
	}
	if test.ExpectedDiffs != nil {

		if !assert.Equal(t, len(test.ExpectedDiffs), len(actualDiffs)) {
			require.Fail(t, "Diffs don't match", "Expected: %v\nActual: %v", test.ExpectedDiffs, actualDiffs)
		}
		for i, expected := range test.ExpectedDiffs {
			actual := actualDiffs[i]
			require.True(t, diffsEqual(expected, actual), fmt.Sprintf("Expected: %v\nActual: %v", expected, actual))
		}
	}
}

// jsonDiffKey builds a diff key from a sequence of object keys (string) and array indexes (int).
func jsonDiffKey(elements ...interface{}) []byte {
	key := jsonLocationKey{byte(startOfValue)}
	for _, element := range elements {
		switch e := element.(type) {
		case string:
			key = key.appendObjectKeyString(e)
		case int:
			key = key.appendArrayIndex(e)
		}
	}
	return key
}

func TestCompareJsonDiffKeys(t *testing.T) {
	// Each path must sort strictly before all of the paths that follow it.
	ordered := [][]byte{
		jsonDiffKey(),
		jsonDiffKey(""),
		jsonDiffKey("", "q"),
		jsonDiffKey("a"),
		jsonDiffKey("a", 1),
		jsonDiffKey("a", 2),
		jsonDiffKey("a", 10),
		jsonDiffKey("a", 240),
		jsonDiffKey("a", 241),
		jsonDiffKey("a", 300),
		jsonDiffKey("a", 3000),
		jsonDiffKey("a", 70000),
		jsonDiffKey("a", "q"),
		jsonDiffKey("a", "q", 0),
		jsonDiffKey("a\n"),
		jsonDiffKey("a\""),
		jsonDiffKey("a."),
		jsonDiffKey("a.q"),
		jsonDiffKey("a1"),
		jsonDiffKey("a\\"),
		jsonDiffKey("ab"),
		jsonDiffKey("ab", "a"),
		jsonDiffKey("a\u00e9"),
		jsonDiffKey("b"),
	}
	for i, left := range ordered {
		for j, right := range ordered {
			c, err := CompareJsonDiffKeys(left, right)
			require.NoError(t, err)
			assert.Equal(t, cmp.Compare(i, j), c, "comparing %v and %v", left, right)
		}
	}
}

func TestCompareJsonDiffKeysRejectsOtherKeys(t *testing.T) {
	valid := jsonDiffKey("a")
	atState := func(state jsonPathType, elements ...interface{}) []byte {
		key := jsonDiffKey(elements...)
		key[0] = byte(state)
		return key
	}
	tests := []struct {
		name    string
		key     []byte
		message string
	}{
		{"empty key", []byte{}, "invalid JSON diff key: the key is empty"},
		{"initial element of an object", atState(objectInitialElement, "a"), "invalid JSON diff key: $.a does not point to the start of a value"},
		{"initial element of an array", atState(arrayInitialElement, "a"), "invalid JSON diff key: $.a does not point to the start of a value"},
		{"end of a value", atState(endOfValue, "a", 1), "invalid JSON diff key: $.a[1] does not point to the start of a value"},
		{"unknown position", atState(jsonPathTypeNumElements, "a"), "invalid JSON diff key: $.a does not point to the start of a value"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := CompareJsonDiffKeys(test.key, valid)
			require.ErrorIs(t, err, invalidJsonDiffKeyError)
			require.EqualError(t, err, test.message)

			_, err = CompareJsonDiffKeys(valid, test.key)
			require.ErrorIs(t, err, invalidJsonDiffKeyError)
			require.EqualError(t, err, test.message)
		})
	}
}

func TestJsonDiffEmitsKeysInComparatorOrder(t *testing.T) {
	ctx := context.Background()
	ns := NewTestNodeStore()

	array := func(value int) types.JsonArray {
		result := make(types.JsonArray, 300)
		for i := range result {
			result[i] = float64(value)
		}
		return result
	}
	document := func(value int) types.JsonObject {
		return types.JsonObject{
			"a":   types.JsonObject{"b": float64(value), "q": array(value)},
			"a\n": float64(value),
			"a\"": float64(value),
			"a.":  float64(value),
			"a.q": float64(value),
			"a1":  float64(value),
			"a\\": float64(value),
			"ab":  float64(value),
			"abc": types.JsonObject{"a": float64(value)},
			"b":   float64(value),
		}
	}
	from, to := document(1), document(2)

	indexed, err := NewIndexedJsonDiffer(ctx,
		newIndexedJsonDocumentFromValue(t, ctx, ns, from),
		newIndexedJsonDocumentFromValue(t, ctx, ns, to))
	require.NoError(t, err)
	inMemory, err := NewJsonDiffer(ctx, types.JSONDocument{Val: from}, types.JSONDocument{Val: to})
	require.NoError(t, err)

	for name, differ := range map[string]JsonDiffer{"indexed": indexed, "in memory": inMemory} {
		t.Run(name, func(t *testing.T) {
			var previous []byte
			count := 0
			for {
				diff, err := differ.Next(ctx)
				if err == io.EOF {
					break
				}
				require.NoError(t, err)
				if previous != nil {
					c, err := CompareJsonDiffKeys(previous, diff.Key)
					require.NoError(t, err)
					require.Negative(t, c, "%v was emitted before %v", previous, diff.Key)
				}
				previous = bytes.Clone(diff.Key)
				count++
			}
			require.Equal(t, 310, count)
		})
	}
}

func TestJsonKeyParent(t *testing.T) {
	tests := []struct {
		key           []byte
		parent        []byte
		parentIsArray bool
	}{
		{key: jsonDiffKey()},
		{key: jsonDiffKey("a"), parent: jsonDiffKey()},
		{key: jsonDiffKey("a", "b"), parent: jsonDiffKey("a")},
		{key: jsonDiffKey(0), parent: jsonDiffKey(), parentIsArray: true},
		{key: jsonDiffKey("a", 1), parent: jsonDiffKey("a"), parentIsArray: true},
		{key: jsonDiffKey("a", 300), parent: jsonDiffKey("a"), parentIsArray: true},
		{key: jsonDiffKey("a", 1, "b"), parent: jsonDiffKey("a", 1)},
		{key: jsonDiffKey("a", 1, 2), parent: jsonDiffKey("a", 1), parentIsArray: true},
		{key: jsonDiffKey("", 0), parent: jsonDiffKey(""), parentIsArray: true},
	}
	for _, test := range tests {
		parent, parentIsArray := JsonKeyParent(test.key)
		assert.Equal(t, test.parentIsArray, parentIsArray, "key %v", test.key)
		assert.Equal(t, test.parent, parent, "key %v", test.key)
	}
}
