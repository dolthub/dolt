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

package tree

import (
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"
)

func TestToMysqlJsonPathQuotesKeys(t *testing.T) {
	tests := []struct {
		name string
		keys []string
		want string
	}{
		{"plain key", []string{"a"}, `$.a`},
		{"identifier chars", []string{"_a$1", "b"}, `$._a$1.b`},
		{"dot in key", []string{"a.b"}, `$."a.b"`},
		{"dot in nested key", []string{"x", "a.b"}, `$.x."a.b"`},
		{"star key", []string{"*"}, `$."*"`},
		{"bracket in key", []string{"a[0]"}, `$."a[0]"`},
		{"space in key", []string{"a b"}, `$."a b"`},
		{"leading digit", []string{"1a"}, `$."1a"`},
		{"quote in key", []string{`a"b`}, `$."a\"b"`},
		{"backslash in key", []string{`a\b`}, `$."a\\b"`},
		{"empty key", []string{""}, `$.""`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			loc := newRootLocation()
			for _, k := range tt.keys {
				loc.appendObjectKey([]byte(k))
			}
			require.Equal(t, tt.want, loc.toMysqlJsonPath())
		})
	}
}

// Both producers of location keys, the in-memory differ and the scanner used by indexed documents, must store the
// decoded object key, so that equivalent spellings of a key are the same location.
func TestJsonLocationKeyEscapes(t *testing.T) {
	for _, tt := range []struct{ encoded, decoded, path string }{
		{`a\nb`, "a\nb", `$."a\nb"`},
		{`a\\nb`, `a\nb`, `$."a\\nb"`},
		{`a\"b`, `a"b`, `$."a\"b"`},
		{`\u0030`, "0", `$."0"`},
		{`a\u000Ab`, "a\nb", `$."a\nb"`},
	} {
		t.Run(tt.encoded, func(t *testing.T) {
			scanner := ScanJsonFromBeginning([]byte(`{"` + tt.encoded + `":true}`))
			require.NoError(t, scanner.AdvanceToNextLocation())
			require.NoError(t, scanner.AdvanceToNextLocation())
			fromScanner := scanner.currentPath.key

			fromPath, err := jsonPathElementsFromMySQLJsonPath([]byte(`$."` + tt.encoded + `"`))
			require.NoError(t, err)

			fromValue := newRootLocation()
			fromValue.appendObjectKey([]byte(tt.decoded))

			require.Equal(t, fromValue.key, fromScanner)
			require.Equal(t, fromValue.key, fromPath.key)
			require.Equal(t, tt.path, MySqlJsonPathFromKey(fromScanner))
		})
	}
}

// Inserting a key into an indexed document must encode it again.
func TestIndexedJsonDocumentInsertEscapedKey(t *testing.T) {
	ctx := sql.NewEmptyContext()
	ns := NewTestNodeStore()
	root, err := SerializeJsonToAddr(ctx, ns, types.JSONDocument{Val: map[string]interface{}{"z": 1}})
	require.NoError(t, err)

	doc, changed, err := NewIndexedJsonDocument(root, ns).Insert(ctx, `$."a\nb\\c"`, types.JSONDocument{Val: 2})
	require.NoError(t, err)
	require.True(t, changed)

	val, err := doc.ToInterface(ctx)
	require.NoError(t, err)
	require.Equal(t, map[string]interface{}{"a\nb\\c": float64(2), "z": float64(1)}, val)
}
