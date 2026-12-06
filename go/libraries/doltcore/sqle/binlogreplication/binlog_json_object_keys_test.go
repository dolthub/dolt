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
	"reflect"
	"testing"
)

func TestSortedJsonObjectKeys(t *testing.T) {
	object := map[string]any{
		"zip":   "02139",
		"city":  "Cambridge",
		"state": "MA",
		"a":     "A",
		"bb":    "BB",
		"c":     "C",
	}
	got := sortedJsonObjectKeys(object)
	want := []string{"a", "c", "bb", "zip", "city", "state"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sorted keys = %v, want %v", got, want)
	}
}

func TestAppendJsonObjectKeyLength(t *testing.T) {
	buffer, err := appendJsonObjectKeyLength(nil, generateKeyOfLengthForTest(300))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(buffer, []byte{0x2c, 0x01}) {
		t.Fatalf("length bytes = %v, want [0x2c 0x01]", buffer)
	}

	if _, err := appendJsonObjectKeyLength(nil, generateKeyOfLengthForTest(maxJsonObjectKeyLength+1)); err == nil {
		t.Fatal("expected an error for an oversized key")
	}
}

func generateKeyOfLengthForTest(length int) string {
	key := make([]byte, length)
	for i := range key {
		key[i] = 'x'
	}
	return string(key)
}
