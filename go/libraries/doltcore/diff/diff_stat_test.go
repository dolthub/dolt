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
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func TestStoredValueMapping(t *testing.T) {
	pk := schema.NewColumn("pk", 0, types.IntKind, true)
	stored := func(name string, tag uint64) schema.Column {
		return schema.NewColumn(name, tag, types.IntKind, false)
	}
	virtual := func(name string, tag uint64) schema.Column {
		col := stored(name, tag)
		col.Generated = "(pk + 1)"
		col.Virtual = true
		return col
	}
	newSchema := func(cols ...schema.Column) schema.Schema {
		return schema.MustSchemaFromCols(schema.NewColCollection(cols...))
	}

	tests := []struct {
		name     string
		from     schema.Schema
		to       schema.Schema
		expected val.OrdinalMapping
	}{
		{
			name:     "no virtual columns",
			from:     newSchema(pk, stored("x", 1), stored("y", 2)),
			to:       newSchema(pk, stored("x", 1), stored("y", 2)),
			expected: val.OrdinalMapping{0, 1},
		},
		{
			name:     "reordered columns",
			from:     newSchema(pk, stored("x", 1), stored("y", 2)),
			to:       newSchema(pk, stored("y", 2), stored("x", 1)),
			expected: val.OrdinalMapping{1, 0},
		},
		{
			name:     "dropped column",
			from:     newSchema(pk, stored("x", 1), stored("y", 2)),
			to:       newSchema(pk, stored("y", 2)),
			expected: val.OrdinalMapping{-1, 0},
		},
		{
			name:     "virtual columns before and between stored columns",
			from:     newSchema(pk, virtual("g", 1), stored("x", 2), virtual("h", 3), stored("y", 4)),
			to:       newSchema(pk, virtual("g", 1), stored("x", 2), virtual("h", 3), stored("y", 4)),
			expected: val.OrdinalMapping{0, 1},
		},
		{
			name:     "virtual column only in from schema",
			from:     newSchema(pk, virtual("g", 1), stored("x", 2), stored("y", 3)),
			to:       newSchema(pk, stored("x", 2), stored("y", 3)),
			expected: val.OrdinalMapping{0, 1},
		},
		{
			// Column positions would silently map y to z here instead of panicking.
			name:     "virtual column only in to schema",
			from:     newSchema(pk, stored("x", 2), stored("y", 3)),
			to:       newSchema(pk, stored("x", 2), virtual("g", 1), stored("y", 3), stored("z", 4)),
			expected: val.OrdinalMapping{0, 1},
		},
		{
			name:     "stored column becomes virtual",
			from:     newSchema(pk, stored("g", 1), stored("x", 2)),
			to:       newSchema(pk, virtual("g", 3), stored("x", 2)),
			expected: val.OrdinalMapping{-1, 0},
		},
		{
			name:     "virtual column becomes stored",
			from:     newSchema(pk, virtual("g", 1), stored("x", 2)),
			to:       newSchema(pk, stored("g", 3), stored("x", 2)),
			expected: val.OrdinalMapping{1},
		},
		{
			name: "added table",
			from: schema.EmptySchema,
			to:   newSchema(pk, stored("x", 1)),
		},
		{
			name: "dropped table",
			from: newSchema(pk, stored("x", 1)),
			to:   schema.EmptySchema,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mapping, err := storedValueMapping(test.from, test.to)
			require.NoError(t, err)
			assert.Equal(t, test.expected, mapping)
		})
	}

	t.Run("unmappable primary key", func(t *testing.T) {
		otherPk := schema.NewColumn("id", 9, types.IntKind, true)
		_, err := storedValueMapping(newSchema(pk), newSchema(otherPk))
		require.Error(t, err)
	})
}

func TestProllyCountCellDiffCountsAddedAndDroppedColumns(t *testing.T) {
	ctx := context.Background()
	valueStore := pool.NewBuffPool()
	intDesc := val.Type{Enc: val.Int64Enc}
	buildTuple := func(desc *val.TupleDesc, values ...int64) val.Tuple {
		t.Helper()
		builder := val.NewTupleBuilder(desc, nil)
		for i, v := range values {
			builder.PutInt64(i, v)
		}
		tup, err := builder.Build(ctx, valueStore)
		require.NoError(t, err)
		return tup
	}

	t.Run("added column reports one changed cell", func(t *testing.T) {
		fromD := val.NewTupleDescriptor(intDesc, intDesc)
		toD := val.NewTupleDescriptor(intDesc, intDesc, intDesc)
		from := buildTuple(fromD, 10, 20)
		to := buildTuple(toD, 10, 20, 30)

		changed, err := prollyCountCellDiff(ctx, val.OrdinalMapping{0, 1}, fromD, toD, from, to)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), changed)
	})

	t.Run("dropped column does not underflow newCols", func(t *testing.T) {
		fromD := val.NewTupleDescriptor(intDesc, intDesc)
		toD := val.NewTupleDescriptor(intDesc)
		from := buildTuple(fromD, 10, 20)
		to := buildTuple(toD, 20)

		changed, err := prollyCountCellDiff(ctx, val.OrdinalMapping{-1, 0}, fromD, toD, from, to)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), changed)
	})
}
