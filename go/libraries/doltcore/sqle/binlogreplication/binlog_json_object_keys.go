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

package binlogreplication

import (
	"fmt"
	"sort"
)

// maxJsonObjectKeyLength is the maximum key length representable by the
// two-byte length field in a MySQL JSON object key entry.
const maxJsonObjectKeyLength = 0xffff

// sortedJsonObjectKeys returns object keys in MySQL's binary JSON order:
// shortest key first, with byte-wise ordering among equal-length keys.
// MySQL uses this order for binary searches during member lookup.
func sortedJsonObjectKeys(jsonObject map[string]any) []string {
	keys := make([]string, 0, len(jsonObject))
	for key := range jsonObject {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if len(keys[i]) != len(keys[j]) {
			return len(keys[i]) < len(keys[j])
		}
		return keys[i] < keys[j]
	})
	return keys
}

// appendJsonObjectKeyLength appends the little-endian uint16 key length used
// by a MySQL JSON object key entry.
func appendJsonObjectKeyLength(buffer []byte, key string) ([]byte, error) {
	if len(key) > maxJsonObjectKeyLength {
		return nil, fmt.Errorf("JSON object key is too long: %d bytes", len(key))
	}
	return append(buffer, byte(len(key)), byte(len(key)>>8)), nil
}
