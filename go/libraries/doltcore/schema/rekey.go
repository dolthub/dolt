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

package schema

import (
	"errors"
	"fmt"
	"slices"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typecompatibility"
)

// ErrPrimaryKeySetChanged is returned when a common key column is virtual or
// changed to an incompatible type.
var ErrPrimaryKeySetChanged = errors.New("primary key set changed")

var typeCompatChecker = typecompatibility.NewTypeCompatabilityChecker()

// RekeyOptions configures how a [RekeyPlan] is made.
type RekeyOptions struct {
	// MatchRetaggedColumns also matches columns by name, since dropping and
	// re-adding a column gives it a new tag.
	MatchRetaggedColumns bool
	// IgnoreSecondaryIndexes is for callers that only read rows, so indexes that
	// cannot be rebuilt do not matter.
	IgnoreSecondaryIndexes bool
}

// RekeyPlan is a schema and the same schema under a new primary key. Use
// [NewRekeyPlan] to make a valid one.
type RekeyPlan struct {
	src    Schema
	target Schema
}

// Source returns the source schema that the plan rekeys from.
func (p RekeyPlan) Source() Schema { return p.src }

// Target returns the rekeyed schema with the target primary key.
func (p RekeyPlan) Target() Schema { return p.target }

// NewRekeyPlan plans moving |src| to the primary key of |target|, or returns
// false if it cannot. Key columns take the types in |target| so that keys from
// both tables can be compared.
func NewRekeyPlan(src, target Schema, opts RekeyOptions) (RekeyPlan, bool, error) {
	// Keyless value tuples start with a hidden cardinality field, so stored
	// column ordinals do not align with tuple fields.
	if IsKeyless(src) || IsKeyless(target) {
		return RekeyPlan{}, false, nil
	}
	if !opts.IgnoreSecondaryIndexes {
		// Only B-tree secondary indexes can be rebuilt. FULLTEXT, VECTOR, and
		// SPATIAL indexes use auxiliary tables or custom layouts.
		for _, idx := range src.Indexes().AllIndexes() {
			if idx.IsFullText() || idx.IsVector() || idx.IsSpatial() {
				return RekeyPlan{}, false, nil
			}
		}
	}
	srcCols, targetCols := src.GetAllCols(), target.GetAllCols()
	targetPKColl := target.GetPKCols()
	targetPKOrdinals := make([]int, targetPKColl.Size())
	for i, tc := range targetPKColl.cols {
		srcIdx, ok := opts.SourceColumnIndex(srcCols, targetCols, tc)
		if !ok {
			return RekeyPlan{}, false, nil
		}
		col := srcCols.GetByIndex(srcIdx)
		if col.Virtual || tc.Virtual || !isBinaryCoercible(col, tc) {
			return RekeyPlan{}, false, nil
		}
		targetPKOrdinals[i] = srcIdx
	}

	cols := srcCols.GetColumns()
	for _, idx := range src.GetPkOrdinals() {
		cols[idx].IsPartOfPK = false
	}
	for i, srcIdx := range targetPKOrdinals {
		col := &cols[srcIdx]
		if col.IsNullable() {
			col.Constraints = append(slices.Clone(col.Constraints), NotNullConstraint{})
		}
		col.TypeInfo = targetPKColl.GetByIndex(i).TypeInfo
		col.IsPartOfPK = true
	}

	var checks CheckCollection
	if src.Checks() != nil {
		checks = src.Checks().Copy()
	}
	rekeyed, err := NewSchema(NewColCollection(cols...), targetPKOrdinals, src.GetCollation(), nil, checks)
	if err != nil {
		return RekeyPlan{}, false, err
	}
	rekeyed.SetComment(src.GetComment())
	rekeyed.SetTargetRowSize(src.GetTargetRowSize())
	if !opts.IgnoreSecondaryIndexes {
		// Add indexes after NewSchema so each secondary index rebinds its
		// trailing PK tags to the new primary key.
		rekeyed.Indexes().AddIndex(src.Indexes().AllIndexes()...)
	}
	return RekeyPlan{src: src, target: rekeyed}, true, nil
}

// PlanCommonPrimaryKey plans putting |from| and |to| on a common primary key,
// or returns false if they have none. It rekeys only one side when it can, and
// the other side's plan is then empty.
func PlanCommonPrimaryKey(from, to Schema, opts RekeyOptions) (fromPlan, toPlan RekeyPlan, ok bool, err error) {
	if plan, ok, err := NewRekeyPlan(from, to, opts); err != nil || ok {
		return plan, RekeyPlan{}, ok, err
	}
	if plan, ok, err := NewRekeyPlan(to, from, opts); err != nil || ok {
		return RekeyPlan{}, plan, ok, err
	}
	keySch, err := commonPrimaryKeySchema(from, to, opts)
	if err != nil || keySch == nil {
		return RekeyPlan{}, RekeyPlan{}, false, err
	}
	fromPlan, ok, err = NewRekeyPlan(from, keySch, opts)
	if err != nil || !ok {
		return RekeyPlan{}, RekeyPlan{}, false, err
	}
	toPlan, ok, err = NewRekeyPlan(to, keySch, opts)
	return fromPlan, toPlan, ok, err
}

// commonPrimaryKeySchema returns |toSch| keyed by only the key columns that
// |fromSch| also has, or nil if there are none.
func commonPrimaryKeySchema(fromSch, toSch Schema, opts RekeyOptions) (Schema, error) {
	fromCols, toCols := fromSch.GetAllCols(), toSch.GetAllCols()
	var ordinals []int
	for _, tc := range toSch.GetPKCols().GetColumns() {
		idx, ok := opts.SourceColumnIndex(fromCols, toCols, tc)
		if !ok {
			continue
		}
		if err := checkCoercibleKeyCol(fromCols.GetByIndex(idx), tc); err != nil {
			return nil, err
		}
		ordinals = append(ordinals, toCols.TagToIdx[tc.Tag])
	}
	if len(ordinals) == 0 {
		for _, sc := range fromSch.GetPKCols().GetColumns() {
			idx, ok := opts.SourceColumnIndex(toCols, fromCols, sc)
			if !ok {
				continue
			}
			if err := checkCoercibleKeyCol(sc, toCols.GetByIndex(idx)); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}
	cols := toCols.GetColumns()
	for i := range cols {
		cols[i].IsPartOfPK = slices.Contains(ordinals, i)
	}
	return NewSchema(NewColCollection(cols...), ordinals, toSch.GetCollation(), nil, nil)
}

// checkCoercibleKeyCol returns [ErrPrimaryKeySetChanged] if the stored values
// of |fromCol| and |toCol| cannot be compared.
func checkCoercibleKeyCol(fromCol, toCol Column) error {
	if fromCol.Virtual || toCol.Virtual {
		side := "to"
		if fromCol.Virtual && toCol.Virtual {
			side = "from and to"
		} else if fromCol.Virtual {
			side = "from"
		}
		return fmt.Errorf("%w: column %s is a virtual generated column on the %s side, so its value is not stored and rows cannot be matched across the change",
			ErrPrimaryKeySetChanged, toCol.Name, side)
	}
	if !isBinaryCoercible(fromCol, toCol) {
		return fmt.Errorf("%w: column %s is %s on the from side and %s on the to side, so rows cannot be matched across the change",
			ErrPrimaryKeySetChanged, toCol.Name, fromCol.TypeInfo.ToSqlType().String(), toCol.TypeInfo.ToSqlType().String())
	}
	return nil
}

// isBinaryCoercible reports whether stored |src| values are also valid, equally
// sorted |target| values.
func isBinaryCoercible(src, target Column) bool {
	// The same SQL type can be stored in different encodings.
	if src.TypeInfo.Encoding() != target.TypeInfo.Encoding() {
		return false
	}
	compat := typeCompatChecker.IsTypeChangeCompatible(src.TypeInfo, target.TypeInfo)
	return compat.Compatible && !compat.RewriteRows && !compat.InvalidateSecondaryIndexes
}

// SourceColumnIndex returns the index in |src| of |targetCol| from |target|, or
// false if |src| does not have it.
func (opts RekeyOptions) SourceColumnIndex(src, target *ColCollection, targetCol Column) (int, bool) {
	if idx, ok := src.TagToIdx[targetCol.Tag]; ok {
		return idx, true
	}
	if !opts.MatchRetaggedColumns {
		return 0, false
	}
	if found, ok := src.GetByNameCaseInsensitive(targetCol.Name); ok {
		// A tag that |target| still has belongs to a column that was renamed.
		if _, existsInTarget := target.TagToIdx[found.Tag]; !existsInTarget {
			return src.TagToIdx[found.Tag], true
		}
	}
	return 0, false
}
