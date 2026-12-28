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

package merge

import (
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/transform"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/expranalysis"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// generatedColumns computes the generated columns of rows of a schema. Rows are indexed like the schema's columns,
// virtual ones included. Columns are computed in schema order, so a generated column sees the generated columns before
// it, whether they are virtual or stored.
type generatedColumns struct {
	sch schema.Schema
	// exprs holds the expression of each generated column at its row index, and nil for every other column.
	exprs []sql.Expression
	// virtualExprs is exprs with only the virtual columns.
	virtualExprs []sql.Expression
	storedFields []storedGeneratedField
}

// storedGeneratedField is a stored generated column's field in a value tuple and its index in a row.
type storedGeneratedField struct {
	valueField int
	rowIdx     int
}

// newGeneratedColumns returns the generated columns of |sch|, the schema of table |tableName|, or nil if it has none.
func newGeneratedColumns(ctx *sql.Context, tableName string, sch schema.Schema) (*generatedColumns, error) {
	allCols := sch.GetAllCols()
	hasGenerated := false
	for rowIdx := 0; rowIdx < allCols.Size(); rowIdx++ {
		if allCols.GetByIndex(rowIdx).Generated != "" {
			hasGenerated = true
			break
		}
	}
	if !hasGenerated {
		return nil, nil
	}

	resolvedSchema, err := expranalysis.ResolveSchema(ctx, tableName, sch)
	if err != nil {
		return nil, err
	}

	firstValueField := 0
	if schema.IsKeyless(sch) {
		// The first field of a keyless table's value is its cardinality.
		firstValueField = 1
	}

	generated := &generatedColumns{
		sch:          sch,
		exprs:        make([]sql.Expression, allCols.Size()),
		virtualExprs: make([]sql.Expression, allCols.Size()),
	}
	for rowIdx := 0; rowIdx < allCols.Size(); rowIdx++ {
		col := allCols.GetByIndex(rowIdx)
		if col.Generated == "" {
			continue
		}
		resolvedIdx := resolvedSchema.IndexOfColName(col.Name)
		if resolvedIdx < 0 || resolvedSchema[resolvedIdx].Generated == nil {
			return nil, fmt.Errorf("unable to resolve generated expression of column %s", col.Name)
		}
		expr := resolvedSchema[resolvedIdx].Generated
		generated.exprs[rowIdx] = expr
		if col.Virtual {
			generated.virtualExprs[rowIdx] = expr
		} else {
			storedIdx, _ := sch.GetNonPKCols().StoredIndexByTag(col.Tag)
			generated.storedFields = append(generated.storedFields, storedGeneratedField{valueField: firstValueField + storedIdx, rowIdx: rowIdx})
		}
	}
	return generated, nil
}

// hasStored returns whether any generated column is stored.
func (g *generatedColumns) hasStored() bool {
	return g != nil && len(g.storedFields) > 0
}

// referencedByVirtual returns whether |expr|, resolved against a row of the schema's columns, reads a virtual
// generated column.
func (g *generatedColumns) referencedByVirtual(ctx *sql.Context, expr sql.Expression) bool {
	if g == nil {
		return false
	}
	return transform.InspectExpr(ctx, expr, func(ctx *sql.Context, e sql.Expression) bool {
		getField, ok := e.(*expression.GetField)
		return ok && getField.Index() >= 0 && getField.Index() < len(g.virtualExprs) && g.virtualExprs[getField.Index()] != nil
	})
}

// computeVirtual sets the virtual generated columns of |row|. Its stored columns must already be current.
func (g *generatedColumns) computeVirtual(ctx *sql.Context, row sql.Row) error {
	return sql.EvalProjections(ctx, g.virtualExprs, row)
}

// withStoredColumns returns |value|, the value of the row with key |key|, with its stored generated columns computed
// again from its other columns.
func (g *generatedColumns) withStoredColumns(ctx *sql.Context, key, value val.Tuple, ns tree.NodeStore, bufferPool pool.BuffPool) (val.Tuple, error) {
	if !g.hasStored() {
		return value, nil
	}
	row, err := index.BuildRow(ctx, key, value, g.sch, ns)
	if err != nil {
		return nil, err
	}
	if err = sql.EvalProjections(ctx, g.exprs, row); err != nil {
		return nil, err
	}

	valueDesc := g.sch.GetValueDescriptor(ns)
	builder := val.NewTupleBuilder(valueDesc, ns)
	isGeneratedField := make([]bool, valueDesc.Count())
	for _, field := range g.storedFields {
		isGeneratedField[field.valueField] = true
	}
	for valueField := 0; valueField < value.Count(); valueField++ {
		if !isGeneratedField[valueField] {
			builder.PutRaw(valueField, value.GetField(valueField))
		}
	}
	for _, field := range g.storedFields {
		if err = tree.PutField(ctx, ns, builder, field.valueField, row[field.rowIdx]); err != nil {
			return nil, err
		}
	}
	return builder.Build(ctx, bufferPool)
}
