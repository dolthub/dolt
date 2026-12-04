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

func TestStoredValueMapping(t *testing.T) {
	virtualCol := schema.NewColumn("g", 1, types.IntKind, false)
	virtualCol.Generated = "a+1"
	virtualCol.Virtual = true

	virtualSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("a", 0, types.IntKind, true),
		virtualCol,
		schema.NewColumn("x", 2, types.IntKind, false),
	))

	_, logicalMapping, err := schema.MapSchemaBasedOnTagAndName(virtualSch, virtualSch)
	require.NoError(t, err)
	require.Equal(t, val.OrdinalMapping{-1, 1}, logicalMapping)
	require.Equal(t, val.OrdinalMapping{0}, storedValueMapping(virtualSch, virtualSch, logicalMapping))

	storedSch := schema.MustSchemaFromCols(schema.NewColCollection(
		schema.NewColumn("a", 0, types.IntKind, true),
		schema.NewColumn("x", 2, types.IntKind, false),
		schema.NewColumn("y", 3, types.IntKind, false),
	))

	_, logicalMapping, err = schema.MapSchemaBasedOnTagAndName(storedSch, storedSch)
	require.NoError(t, err)
	require.Equal(t, val.OrdinalMapping{0, 1}, logicalMapping)
	require.Equal(t, logicalMapping, storedValueMapping(storedSch, storedSch, logicalMapping))
}
