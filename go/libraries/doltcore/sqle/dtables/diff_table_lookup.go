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
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"

	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
)

var _ sql.IndexSearchableTable = (*DiffTable)(nil)

// maxCommitPksLookupRanges caps the ranges a commit and primary key lookup
// builds. The ranges are the cross product of the listed commits and the
// listed values of each primary key column.
const maxCommitPksLookupRanges = 1024

// SkipIndexCosting implements [sql.IndexSearchable]. Filters that
// LookupForExpressions does not use still go through index costing.
func (dt *DiffTable) SkipIndexCosting() bool {
	return false
}

// LookupForExpressions implements [sql.IndexSearchable]. When |exprs| limit a
// commit column to listed commits and the leading primary key columns of the
// same side of the diff to listed values, it returns a lookup on the
// to_commit_pks or from_commit_pks index, which reads only those commits and
// only those keys within each.
//
// Index costing would not choose that index. The to_pks and from_pks indexes
// are declared unique, so a primary key filter on them looks like a single row
// read, though such a lookup walks every commit reachable from HEAD. They stay
// unique so that joins on the primary key keep using lookup joins.
//
// Only expressions that name this table directly, rather than through an
// alias, are used, since the table does not know its alias. Every expression
// stays as a filter above the lookup.
func (dt *DiffTable) LookupForExpressions(ctx *sql.Context, exprs ...sql.Expression) (sql.IndexLookup, *sql.FuncDepSet, sql.Expression, bool, error) {
	keys := make(map[string]lookupKeys)
	for _, e := range exprs {
		col, k, ok := dt.lookupKeysForExpression(ctx, e)
		if !ok {
			continue
		}
		// A second filter on the same column can only narrow the rows, so the first is enough for the lookup.
		if _, ok := keys[col]; !ok {
			keys[col] = k
		}
	}
	if len(keys) == 0 {
		return sql.IndexLookup{}, nil, nil, false, nil
	}

	indexes, err := dt.GetIndexes(ctx)
	if err != nil {
		return sql.IndexLookup{}, nil, nil, false, err
	}
	for _, idxID := range []string{index.ToCommitPksIndexId, index.FromCommitPksIndexId} {
		var idx sql.Index
		for _, i := range indexes {
			if i.ID() == idxID {
				idx = i
				break
			}
		}
		if idx == nil {
			continue
		}
		lookup, ok, err := commitPksLookup(ctx, idx, keys)
		if err != nil {
			return sql.IndexLookup{}, nil, nil, false, err
		}
		if ok {
			return lookup, nil, expression.JoinAnd(exprs...), true, nil
		}
	}
	return sql.IndexLookup{}, nil, nil, false, nil
}

// lookupKeys are the values a filter allows for one column, all of type |typ|.
type lookupKeys struct {
	typ    sql.Type
	values []interface{}
}

// commitPksLookup builds a lookup on |idx|, a commit column followed by primary
// key columns, from |keys|. It returns false unless |keys| cover the commit
// column and at least the first primary key column.
func commitPksLookup(ctx *sql.Context, idx sql.Index, keys map[string]lookupKeys) (sql.IndexLookup, bool, error) {
	cets := idx.ColumnExpressionTypes(ctx)
	colName := func(cet sql.ColumnExpressionType) string {
		e := strings.ToLower(cet.Expression)
		return e[strings.LastIndex(e, ".")+1:]
	}

	commitKeys, ok := keys[colName(cets[0])]
	if !ok || !sql.IsConvertibleKeyType(cets[0].Type, commitKeys.typ) {
		return sql.IndexLookup{}, false, nil
	}
	b := sql.NewMySQLIndexBuilder(ctx, idx).Equals(ctx, strings.ToLower(cets[0].Expression), commitKeys.typ, commitKeys.values...)
	numRanges := len(commitKeys.values)

	numKeyCols := 0
	for _, cet := range cets[1:] {
		k, ok := keys[colName(cet)]
		if !ok || !sql.IsConvertibleKeyType(cet.Type, k.typ) || numRanges*len(k.values) > maxCommitPksLookupRanges {
			break
		}
		b = b.Equals(ctx, strings.ToLower(cet.Expression), k.typ, k.values...)
		numRanges *= len(k.values)
		numKeyCols++
	}
	if numKeyCols == 0 {
		return sql.IndexLookup{}, false, nil
	}

	lookup, err := b.Build(ctx)
	if err != nil {
		// A key that cannot be converted to its column's type leaves the choice to index costing.
		return sql.IndexLookup{}, false, nil
	}
	if lookup.IsEmpty() {
		return sql.IndexLookup{}, false, nil
	}
	return lookup, true, nil
}

// lookupKeysForExpression returns the lowercase column name and the values |e|
// allows for it, if |e| is an equality or IN comparison between a column of
// this table and non-NULL literals of one type.
func (dt *DiffTable) lookupKeysForExpression(ctx *sql.Context, e sql.Expression) (string, lookupKeys, bool) {
	var left, right sql.Expression
	switch e := e.(type) {
	case *expression.InTuple:
		left, right = e.Left(), e.Right()
	case *expression.HashInTuple:
		left, right = e.Left(), e.Right()
	case expression.Equality:
		if !e.RepresentsEquality() {
			return "", lookupKeys{}, false
		}
		left, right = e.Left(), e.Right()
		if _, ok := left.(*expression.Literal); ok {
			left, right = right, left
		}
	default:
		return "", lookupKeys{}, false
	}

	gf, ok := left.(*expression.GetField)
	if !ok || !strings.EqualFold(gf.Table(), dt.Name()) || !strings.EqualFold(gf.Database(), dt.dbName) {
		return "", lookupKeys{}, false
	}

	var lits []sql.Expression
	if tup, ok := right.(expression.Tuple); ok {
		lits = tup
	} else {
		lits = []sql.Expression{right}
	}
	var k lookupKeys
	for _, l := range lits {
		lit, ok := l.(*expression.Literal)
		if !ok || lit.Value() == nil {
			return "", lookupKeys{}, false
		}
		if k.typ == nil {
			k.typ = lit.Type(ctx)
		} else if !k.typ.Equals(lit.Type(ctx)) {
			return "", lookupKeys{}, false
		}
		k.values = append(k.values, lit.Value())
	}
	return strings.ToLower(gf.Name()), k, len(k.values) > 0
}
