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

package diff

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func TestStoredValueOrdinals(t *testing.T) {
	t.Parallel()

	pk := schema.NewColumn("pk", 1, types.IntKind, true, schema.NotNullConstraint{})
	vCol := schema.NewColumn("v", 2, types.IntKind, false)
	vCol.Virtual = true
	bCol := schema.NewColumn("b", 3, types.IntKind, false)
	cCol := schema.NewColumn("c", 4, types.IntKind, false)

	tests := []struct {
		name     string
		fromCols []schema.Column
		toCols   []schema.Column
		expected val.OrdinalMapping
	}{
		{
			name:     "virtual column omitted and target remapped",
			fromCols: []schema.Column{pk, vCol, bCol},
			toCols:   []schema.Column{pk, vCol, cCol, bCol},
			expected: val.OrdinalMapping{1},
		},
		{
			name:     "dropped stored column maps to negative one",
			fromCols: []schema.Column{pk, vCol, bCol, cCol},
			toCols:   []schema.Column{pk, vCol, cCol},
			expected: val.OrdinalMapping{-1, 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fromSch := schema.MustSchemaFromCols(schema.NewColCollection(tt.fromCols...))
			toSch := schema.MustSchemaFromCols(schema.NewColCollection(tt.toCols...))
			_, vMapping, err := schema.MapSchemaBasedOnTagAndName(fromSch, toSch)
			require.NoError(t, err)

			got := storedValueOrdinals(fromSch, toSch, vMapping)
			require.Equal(t, tt.expected, got)
		})
	}
}
