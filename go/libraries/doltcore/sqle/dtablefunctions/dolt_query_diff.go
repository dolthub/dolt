// Copyright 2020-2021 Dolthub, Inc.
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

package dtablefunctions

import (
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"

	gms "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
)

const queryDiffDefaultRowCount = 100

var _ sql.TableFunction = (*QueryDiffTableFunction)(nil)
var _ sql.CatalogTableFunction = (*QueryDiffTableFunction)(nil)
var _ sql.ExecSourceRel = (*QueryDiffTableFunction)(nil)
var _ sql.AuthorizationCheckerNode = (*QueryDiffTableFunction)(nil)

type QueryDiffTableFunction struct {
	ctx      *sql.Context
	database sql.Database
	sqlSch   sql.Schema
	catalog  sql.Catalog
	query1   sql.Expression
	query2   sql.Expression

	engine            *gms.Engine
	plan1             sql.Node
	plan2             sql.Node
	schema1           sql.Schema
	schema2           sql.Schema
	primaryKeyIndexes []int
	isKeyed           bool
}

// NewInstance creates a new instance of the TableFunction.
func (tf *QueryDiffTableFunction) NewInstance(ctx *sql.Context, database sql.Database, expressions []sql.Expression) (sql.Node, error) {
	newInstance := &QueryDiffTableFunction{
		ctx:      ctx,
		database: database,
	}
	node, err := newInstance.WithExpressions(ctx, expressions...)
	if err != nil {
		return nil, err
	}
	return node, nil
}

// WithCatalog implements the sql.CatalogTableFunction interface.
func (tf *QueryDiffTableFunction) WithCatalog(c sql.Catalog) (sql.TableFunction, error) {
	newInstance := *tf
	newInstance.catalog = c
	pro, ok := c.(sql.DatabaseProvider)
	if !ok {
		return nil, fmt.Errorf("unable to get database provider")
	}
	if tf.ctx == nil || tf.ctx.EngineVariables() == nil {
		return nil, fmt.Errorf("dolt_query_diff requires an engine variable owner")
	}
	newInstance.engine = gms.New(analyzer.NewDefault(pro), &gms.Config{EngineVariables: tf.ctx.EngineVariables()})
	err := newInstance.analyzeQueries()
	if err != nil {
		return nil, err
	}
	return &newInstance, nil
}

func (tf *QueryDiffTableFunction) DataLength(ctx *sql.Context) (uint64, error) {
	numBytesPerRow := schema.SchemaAvgLength(tf.Schema(ctx))
	numRows, _, err := tf.RowCount(ctx)
	if err != nil {
		return 0, err
	}
	return numBytesPerRow * numRows, nil
}

func (tf *QueryDiffTableFunction) RowCount(_ *sql.Context) (uint64, bool, error) {
	return queryDiffDefaultRowCount, false, nil
}

func (tf *QueryDiffTableFunction) analyzeQuery(query sql.Expression) (sql.Schema, sql.Node, error) {
	q, err := query.Eval(tf.ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	qStr, isStr := q.(string)
	if !isStr {
		return nil, nil, fmt.Errorf("query must be a string, not %T", q)
	}
	qStr = strings.TrimSpace(qStr)
	if !strings.HasPrefix(strings.ToLower(qStr), "select") { // TODO: allow "with?"
		return nil, nil, fmt.Errorf("query must be a SELECT statement")
	}
	plan, err := tf.engine.AnalyzeQuery(tf.ctx, qStr)
	if err != nil {
		return nil, nil, err
	}
	return plan.Schema(tf.ctx), plan, nil
}

// analyzeQueries analyzes both input queries, builds the output schema, and
// determines the primary key column indexes used for diffing.
func (tf *QueryDiffTableFunction) analyzeQueries() error {
	var err error
	if tf.schema1, tf.plan1, err = tf.analyzeQuery(tf.query1); err != nil {
		return err
	}
	if tf.schema2, tf.plan2, err = tf.analyzeQuery(tf.query2); err != nil {
		return err
	}
	tf.sqlSch = append(tf.sqlSch, tf.schema1.Copy()...)
	tf.sqlSch = append(tf.sqlSch, tf.schema2.Copy()...)
	tf.sqlSch = append(tf.sqlSch, &sql.Column{Name: "diff_type", Type: gmstypes.Text})
	for i := range tf.schema1 {
		tf.sqlSch[i].Source = "query_diff"
		tf.sqlSch[i].Name = "from_" + tf.sqlSch[i].Name
	}
	offset := len(tf.schema1)
	for i := range tf.schema2 {
		idx := offset + i
		tf.sqlSch[idx].Source = "query_diff"
		tf.sqlSch[idx].Name = "to_" + tf.sqlSch[idx].Name
	}
	if slices.EqualFunc(tf.schema1, tf.schema2, func(a, b *sql.Column) bool {
		return strings.EqualFold(a.Name, b.Name) && a.Type.Equals(b.Type)
	}) {
		leftOrderer, leftOK := tf.plan1.(sql.PrimaryKeyOrderer)
		rightOrderer, rightOK := tf.plan2.(sql.PrimaryKeyOrderer)
		if leftOK && rightOK {
			leftKeys, ok, err := leftOrderer.PrimaryKeyOrder(tf.ctx)
			if err != nil {
				return err
			}
			if ok {
				rightKeys, ok, err := rightOrderer.PrimaryKeyOrder(tf.ctx)
				if err != nil {
					return err
				}
				if ok && slices.Equal(leftKeys, rightKeys) {
					tf.primaryKeyIndexes = leftKeys
					tf.isKeyed = true
					return nil
				}
			}
		}
	}
	tf.isKeyed = tf.schema1.Equals(tf.schema2) && len(sql.NewPrimaryKeySchema(tf.schema1).PkOrdinals) == 0
	return nil
}

// Database implements the sql.Databaser interface
func (tf *QueryDiffTableFunction) Database() sql.Database {
	return tf.database
}

// WithDatabase implements the sql.Databaser interface
func (tf *QueryDiffTableFunction) WithDatabase(database sql.Database) (sql.Node, error) {
	ntf := *tf
	ntf.database = database
	return &ntf, nil
}

// Expressions implements the sql.Expressioner interface
func (tf *QueryDiffTableFunction) Expressions() []sql.Expression {
	return []sql.Expression{tf.query1, tf.query2}
}

// WithExpressions implements the sql.Expressioner interface
func (tf *QueryDiffTableFunction) WithExpressions(ctx *sql.Context, expression ...sql.Expression) (sql.Node, error) {
	if len(expression) != 2 {
		return nil, sql.ErrInvalidArgumentNumber.New(tf.Name(), "2", len(expression))
	}

	for _, expr := range expression {
		if !expr.Resolved() {
			return nil, ErrInvalidNonLiteralArgument.New(tf.Name(), expr.String())
		}
		// prepared statements resolve functions beforehand, so above check fails
		if _, ok := expr.(sql.FunctionExpression); ok {
			return nil, ErrInvalidNonLiteralArgument.New(tf.Name(), expr.String())
		}
		if containsUnsupportedExpression(ctx, expr) {
			return nil, ErrInvalidNonLiteralArgument.New(tf.Name(), expr.String())
		}
	}

	newQdtf := *tf
	newQdtf.query1 = expression[0]
	newQdtf.query2 = expression[1]

	return &newQdtf, nil
}

// Children implements the sql.Node interface
func (tf *QueryDiffTableFunction) Children() []sql.Node {
	return nil
}

// compareRows returns the primary key order of |row1| and |row2|, and whether
// any column differs under [diff.ValuesEqual]. The order is zero when their
// keys match.
func (tf *QueryDiffTableFunction) compareRows(ctx *sql.Context, pkOrds []int, row1, row2 sql.Row) (int, bool, error) {
	var cmp int
	var err error
	for _, pkOrd := range pkOrds {
		cmp, err = tf.schema1[pkOrd].Type.Compare(ctx, row1[pkOrd], row2[pkOrd])
		if err != nil {
			return 0, false, err
		}
		if cmp != 0 {
			break
		}
	}
	var changed bool
	for i := 0; i < len(row1); i++ {
		equal, err := diff.ValuesEqual(ctx, tf.schema1[i].Type, row1[i], row2[i])
		if err != nil {
			return 0, false, err
		}
		if !equal {
			changed = true
			break
		}
	}
	return cmp, changed, nil
}

// RowIter implements the sql.Node interface
func (tf *QueryDiffTableFunction) RowIter(ctx *sql.Context, _ sql.Row) (sql.RowIter, error) {
	_, iter1, _, err := tf.engine.PrepQueryPlanForExecution(ctx, "", tf.plan1, nil)
	if err != nil {
		return nil, err
	}
	_, iter2, _, err := tf.engine.PrepQueryPlanForExecution(ctx, "", tf.plan2, nil)
	if err != nil {
		return nil, err
	}
	if !tf.isKeyed {
		return tf.keylessRowIter(ctx, iter1, iter2)
	}
	return tf.pkRowIter(ctx, iter1, iter2)
}

// keylessRowIter uses the entire row for difference comparison
func (tf *QueryDiffTableFunction) keylessRowIter(ctx *sql.Context, iter1, iter2 sql.RowIter) (sql.RowIter, error) {
	var results []sql.Row
	var newRow sql.Row
	nilRow1, nilRow2 := make(sql.Row, len(tf.schema1)), make(sql.Row, len(tf.schema2))
	for {
		row, err := iter1.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		newRow = append(append(row, nilRow2...), "deleted")
		results = append(results, newRow)
	}
	for {
		row, err := iter2.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		newRow = append(append(nilRow1, row...), "added")
		results = append(results, newRow)
	}
	return sql.RowsToRowIter(results...), nil
}

// pkRowIter merges |iter1| and |iter2|, ordered by |tf.primaryKeyIndexes|,
// into added, deleted, and modified rows.
func (tf *QueryDiffTableFunction) pkRowIter(ctx *sql.Context, iter1, iter2 sql.RowIter) (sql.RowIter, error) {
	var results []sql.Row
	var newRow sql.Row
	row1, err1 := iter1.Next(ctx)
	row2, err2 := iter2.Next(ctx)
	nilRow := make(sql.Row, len(tf.schema1))
	for err1 == nil && err2 == nil {
		cmp, d, err := tf.compareRows(ctx, tf.primaryKeyIndexes, row1, row2)
		if err != nil {
			return nil, err
		}
		switch cmp {
		case -1: // deleted
			newRow = append(append(row1, nilRow...), "deleted")
			results = append(results, newRow)
			row1, err1 = iter1.Next(ctx)
		case 1: // added
			newRow = append(append(nilRow, row2...), "added")
			results = append(results, newRow)
			row2, err2 = iter2.Next(ctx)
		default: // modified or no change
			if d {
				newRow = append(append(row1, row2...), "modified")
				results = append(results, newRow)
			}
			row1, err1 = iter1.Next(ctx)
			row2, err2 = iter2.Next(ctx)
		}
	}

	// Append any remaining rows
	if err1 == io.EOF && err2 == io.EOF {
		return sql.RowsToRowIter(results...), nil
	} else if err1 == io.EOF {
		newRow = append(append(nilRow, row2...), "added")
		results = append(results, newRow)
		for {
			row2, err2 = iter2.Next(ctx)
			if err2 == io.EOF {
				break
			}
			newRow = append(append(nilRow, row2...), "added")
			results = append(results, newRow)
		}
	} else if err2 == io.EOF {
		newRow = append(append(row1, nilRow...), "deleted")
		results = append(results, newRow)
		for {
			row1, err1 = iter1.Next(ctx)
			if err1 == io.EOF {
				break
			}
			newRow = append(append(row1, nilRow...), "deleted")
			results = append(results, newRow)
		}
	} else {
		if err1 != nil {
			return nil, err1
		} else {
			return nil, err2
		}
	}
	return sql.RowsToRowIter(results...), nil
}

// WithChildren implements the sql.Node interface.
func (tf *QueryDiffTableFunction) WithChildren(ctx *sql.Context, node ...sql.Node) (sql.Node, error) {
	if len(node) != 0 {
		return nil, fmt.Errorf("unexpected children")
	}
	return tf, nil
}

// CheckAuth implements the sql.AuthorizationCheckerNode interface.
//
// Authorization is enforced when subquery plans are analyzed in
// WithCatalog.
func (tf *QueryDiffTableFunction) CheckAuth(ctx *sql.Context, opChecker sql.PrivilegedOperationChecker) bool {
	return true
}

// Schema implements the sql.Node interface.
func (tf *QueryDiffTableFunction) Schema(ctx *sql.Context) sql.Schema {
	if !tf.Resolved() {
		return nil
	}
	if tf.sqlSch == nil {
		panic("schema hasn't been generated yet")
	}
	return tf.sqlSch
}

// Resolved implements the sql.Resolvable interface.
func (tf *QueryDiffTableFunction) Resolved() bool {
	return tf.query1.Resolved() && tf.query2.Resolved()
}

// IsReadOnly implements the sql.Node interface.
func (tf *QueryDiffTableFunction) IsReadOnly() bool {
	if tf.plan1 != nil && tf.plan2 != nil {
		return tf.plan1.IsReadOnly() && tf.plan2.IsReadOnly()
	}
	return true
}

// String implements the fmt.Stringer interface.
func (tf *QueryDiffTableFunction) String() string {
	return fmt.Sprintf("DOLT_QUERY_DIFF('%s', '%s')", tf.query1.String(), tf.query2.String())
}

// Name implements the sql.TableFunction interface.
func (tf *QueryDiffTableFunction) Name() string {
	return "dolt_query_diff"
}
