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

package dtables

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func TestRowPlacements(t *testing.T) {
	t.Parallel()
	aPK := schema.NewColumn("a", 1, types.IntKind, true, schema.NotNullConstraint{})
	bNonPK := schema.NewColumn("b", 2, types.IntKind, false)
	aNonPK := schema.NewColumn("a", 1, types.IntKind, false)
	bPK := schema.NewColumn("b", 2, types.IntKind, true, schema.NotNullConstraint{})
	a2NonPK := schema.NewColumn("a2", 1, types.IntKind, false)

	t.Run("demoted renamed primary key column falls back to tag", func(t *testing.T) {
		origFrom := schema.MustSchemaFromCols(schema.NewColCollection(aPK, bNonPK))
		rekeyedFrom := schema.MustSchemaFromCols(schema.NewColCollection(aNonPK, bPK))
		outSch := schema.MustSchemaFromCols(schema.NewColCollection(a2NonPK, bPK))

		demoted := demotedPKTags(origFrom, rekeyedFrom)
		require.Equal(t, map[uint64]bool{1: true}, demoted)

		keyProj, valProj := rowPlacements(rekeyedFrom, outSch, demoted)
		require.Equal(t, val.OrdinalMapping{1}, keyProj)
		require.Equal(t, val.OrdinalMapping{0}, valProj)
	})

	t.Run("plain renamed non-key column stays unmapped", func(t *testing.T) {
		inSch := schema.MustSchemaFromCols(schema.NewColCollection(aPK, bNonPK))
		bRenamed := schema.NewColumn("b2", 2, types.IntKind, false)
		outSch := schema.MustSchemaFromCols(schema.NewColCollection(aPK, bRenamed))

		keyProj, valProj := rowPlacements(inSch, outSch, nil)
		require.Equal(t, val.OrdinalMapping{0}, keyProj)
		require.Equal(t, val.OrdinalMapping{-1}, valProj)
	})

	t.Run("column name swap preserves each slot without overwriting", func(t *testing.T) {
		inSch := schema.MustSchemaFromCols(schema.NewColCollection(aPK, bNonPK))
		swappedA := schema.NewColumn("a", 2, types.IntKind, false)
		swappedB := schema.NewColumn("b", 1, types.IntKind, true, schema.NotNullConstraint{})
		outSch := schema.MustSchemaFromCols(schema.NewColCollection(swappedB, swappedA))

		keyProj, valProj := rowPlacements(inSch, outSch, nil)
		require.Equal(t, val.OrdinalMapping{0}, keyProj)
		require.Equal(t, val.OrdinalMapping{-1}, valProj)
	})
}
