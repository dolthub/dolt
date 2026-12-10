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
	"cmp"
	"math/rand"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"
)

var specialKeyCharacters = []string{
	"a", "\"", "\\", "/", ".", "\b", "\f", "\n", "\r", "\t", "\x00", "\x1f", "\x7f", "<", "&",
	"é", " ", " ", "\U0001F600", "\xff", "\xe2\x80",
}

// randomSpecialKeys returns keys of up to five characters drawn from specialKeyCharacters, the same keys on every run.
func randomSpecialKeys(count int) []string {
	rng := rand.New(rand.NewSource(1))
	keys := make([]string, count)
	for i := range keys {
		var key strings.Builder
		for j := rng.Intn(6); j > 0; j-- {
			key.WriteString(specialKeyCharacters[rng.Intn(len(specialKeyCharacters))])
		}
		keys[i] = key.String()
	}
	return keys
}

func encodedObjectKey(key string) []byte {
	return jsonLocationKey(nil).appendObjectKeyString(key)[1:]
}

func TestAppendObjectKeyStringMatchesDocumentWriter(t *testing.T) {
	keys := append(append([]string{}, specialKeyCharacters...), randomSpecialKeys(10000)...)
	for _, key := range keys {
		written, err := types.MarshallJsonValue(key)
		require.NoError(t, err)
		require.Equal(t, string(unescapeKey(written[1:len(written)-1])), string(encodedObjectKey(key)), "key %q", key)
	}
}

func TestCompareJsonObjectKeys(t *testing.T) {
	t.Run("orders encoded keys by the text they encode", func(t *testing.T) {
		keys := randomSpecialKeys(10000)
		for i := 0; i+1 < len(keys); i++ {
			left, right := keys[i], keys[i+1]
			if !utf8.ValidString(left) || !utf8.ValidString(right) {
				continue
			}
			require.Equal(t, strings.Compare(left, right), compareJsonObjectKeys(encodedObjectKey(left), encodedObjectKey(right)),
				"%q and %q", left, right)
		}
	})

	t.Run("equal for any spelling of the same text", func(t *testing.T) {
		tests := []struct{ left, right string }{
			{`A`, `A`},
			{`\/`, `/`},
			{`é`, "é"},
			{`é`, "é"},
			{`😀`, "\U0001F600"},
			{`😀`, "\U0001F600"},
			{`\"`, `"`},
			{`a\n`, "a\n"},
		}
		for _, test := range tests {
			require.Equal(t, 0, compareJsonObjectKeys([]byte(test.left), []byte(test.right)), "%s and %q", test.left, test.right)
		}
	})

	t.Run("orders malformed escapes consistently", func(t *testing.T) {
		keys := []string{`\`, `a\`, `\u`, `\u12`, `\uzzzz`, `\ud83d`, `\ude00`, `\ud83d\u`, `\ud83d\ud83d`, `\q`, "\\\xff", "\xff", `\\`, `a`, ``}
		for _, left := range keys {
			for _, right := range keys {
				require.Equal(t, compareJsonObjectKeys([]byte(left), []byte(right)), -compareJsonObjectKeys([]byte(right), []byte(left)),
					"%q and %q", left, right)
			}
		}
		require.Equal(t, 0, compareJsonObjectKeys([]byte(`\ud83d`), []byte("�")), "a lone surrogate is the replacement character")
		require.Equal(t, 0, compareJsonObjectKeys([]byte(`\q`), []byte(`\q`)))
		require.Equal(t, -1, compareJsonObjectKeys([]byte(`a\`), []byte(`a\q`)))
	})

	t.Run("does not allocate", func(t *testing.T) {
		left, right := []byte(`aé😀\n\\`), []byte(`aé😀\n\"`)
		require.Zero(t, testing.AllocsPerRun(100, func() {
			compareJsonObjectKeys(left, right)
		}))
	})
}

func TestCompareJsonLocationsEscapedKeys(t *testing.T) {
	// Each location must sort strictly before all of the locations that follow it.
	ordered := []jsonLocation{
		jsonPathFromKey(jsonDiffKey("a\n")),
		jsonPathFromKey(jsonDiffKey("a\n", "b\\")),
		jsonPathFromKey(jsonDiffKey("a\n", "b\\", 0)),
		jsonPathFromKey(jsonDiffKey("a\n", "b\\c")),
		jsonPathFromKey(jsonDiffKey("a\"")),
		jsonPathFromKey(jsonDiffKey("a\"", "\t")),
		jsonPathFromKey(jsonDiffKey("a\"", "\"")),
		jsonPathFromKey(jsonDiffKey("a\\")),
	}
	for i, left := range ordered {
		for j, right := range ordered {
			c, err := compareJsonLocations(left, right)
			require.NoError(t, err)
			require.Equal(t, cmp.Compare(i, j), c, "%s and %s", left.toMysqlJsonPath(), right.toMysqlJsonPath())
		}
	}
}
