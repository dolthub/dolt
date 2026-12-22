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

// ErrPrimaryKeySetChanged reports an incompatible type change on a common primary key column.
var ErrPrimaryKeySetChanged = errors.New("primary key set changed")

var typeCompatChecker = typecompatibility.NewTypeCompatabilityChecker()

// RekeyOptions configures [NewRekeyPlan] and [PlanCommonPrimaryKey]. The zero
// value matches columns strictly by tag and validates secondary indexes for
// table rekeying.
type RekeyOptions struct {
	// MatchColumnNames enables case-insensitive column-name matching when a
	// target primary key column's tag is absent from |src| and the matched
	// |src| column's tag is absent from |target|.
	MatchColumnNames bool
	// IgnoreSecondaryIndexes skips secondary-index validation and omits
	// secondary indexes from the rekeyed schema. Callers that only rekey the
	// primary row map (such as diff) do not rebuild secondary indexes.
	IgnoreSecondaryIndexes bool
}

// RekeyPlan holds a validated source schema and its rekeyed target schema.
//
// Fields are unexported so only NewRekeyPlan can construct a valid plan. The
// zero value is invalid.
type RekeyPlan struct {
	src     Schema
	target  Schema
	ordered bool
}

// Source returns the source schema that the plan rekeys from.
func (p RekeyPlan) Source() Schema { return p.src }

// Target returns the rekeyed schema with the target primary key.
func (p RekeyPlan) Target() Schema { return p.target }

// Ordered reports whether the source primary key is a prefix of the target primary key, preserving sort order.
func (p RekeyPlan) Ordered() bool { return p.ordered }

// NewRekeyPlan returns a validated [RekeyPlan] rekeying |src| to the primary
// key of |target| under |opts|, or false if |src| cannot be rekeyed.
//
// Columns promoted into the primary key gain a NOT NULL constraint and adopt
// |target|'s type so key layouts match during diffs and merges. See
// [RekeyOptions] for column-matching and secondary-index behavior.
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
		srcIdx, ok := opts.sourceColumnIndex(srcCols, targetCols, tc)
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
	srcPK := src.GetPkOrdinals()
	for _, idx := range srcPK {
		cols[idx].IsPartOfPK = false
	}
	ordered := len(targetPKOrdinals) >= len(srcPK) && slices.Equal(targetPKOrdinals[:len(srcPK)], srcPK)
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
	return RekeyPlan{src: src, target: rekeyed, ordered: ordered}, true, nil
}

// PlanCommonPrimaryKey chooses the minimal pair of [RekeyPlan] values that put
// |from| and |to| on a common primary key under |opts|. A zero plan leaves
// that side untouched, and ok is false when the keys are disjoint.
//
// It prefers [NewRekeyPlan] onto |to|, then |from|, to rewrite only one side;
// if neither full key fits, it falls back to [primaryKeySubsetSchema].
func PlanCommonPrimaryKey(from, to Schema, opts RekeyOptions) (fromPlan, toPlan RekeyPlan, ok bool, err error) {
	if plan, ok, err := NewRekeyPlan(from, to, opts); err != nil || ok {
		return plan, RekeyPlan{}, ok, err
	}
	if plan, ok, err := NewRekeyPlan(to, from, opts); err != nil || ok {
		return RekeyPlan{}, plan, ok, err
	}
	keySch, err := primaryKeySubsetSchema(from, to, opts)
	if err != nil || keySch == nil {
		return RekeyPlan{}, RekeyPlan{}, false, err
	}
	fromPlan, ok, err = NewRekeyPlan(from, keySch, opts)
	if err != nil || !ok {
		return RekeyPlan{}, RekeyPlan{}, false, err
	}
	toPlan, ok, err = NewRekeyPlan(to, keySch, opts)
	if err != nil || !ok {
		return RekeyPlan{}, RekeyPlan{}, false, err
	}
	return fromPlan, toPlan, true, nil
}

// primaryKeySubsetSchema returns a schema keyed by the common
// [isBinaryCoercible] primary key columns of |toSch| present in |fromSch|, nil
// when none exist, or [ErrPrimaryKeySetChanged] via [checkCoercibleKeyCol].
func primaryKeySubsetSchema(fromSch, toSch Schema, opts RekeyOptions) (Schema, error) {
	fromCols, toCols := fromSch.GetAllCols(), toSch.GetAllCols()
	var ordinals []int
	for _, tc := range toSch.GetPKCols().GetColumns() {
		idx, ok := opts.sourceColumnIndex(fromCols, toCols, tc)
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
			idx, ok := opts.sourceColumnIndex(toCols, fromCols, sc)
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
	for _, idx := range toSch.GetPkOrdinals() {
		cols[idx].IsPartOfPK = false
	}
	for _, idx := range ordinals {
		cols[idx].IsPartOfPK = true
	}
	return NewSchema(NewColCollection(cols...), ordinals, toSch.GetCollation(), nil, nil)
}

// checkCoercibleKeyCol returns [ErrPrimaryKeySetChanged] if either |fromCol|
// or |toCol| is virtual or they fail [isBinaryCoercible].
func checkCoercibleKeyCol(fromCol, toCol Column) error {
	if fromCol.Virtual || toCol.Virtual {
		side := "to"
		if fromCol.Virtual && toCol.Virtual {
			side = "from and to"
		} else if fromCol.Virtual {
			side = "from"
		}
		return fmt.Errorf("%w: column %s is a virtual generated column on the %s side, so its value is not stored and rows cannot be paired across the change",
			ErrPrimaryKeySetChanged, toCol.Name, side)
	}
	if !isBinaryCoercible(fromCol, toCol) {
		return fmt.Errorf("%w: column %s is %s on the from side and %s on the to side, so rows cannot be paired across the change",
			ErrPrimaryKeySetChanged, toCol.Name, fromCol.TypeInfo.ToSqlType().String(), toCol.TypeInfo.ToSqlType().String())
	}
	return nil
}

// isBinaryCoercible reports whether raw bytes of |src| can be reinterpreted as
// |target| without rewriting values or changing value collation/sort order.
//
// [typecompatibility.TypeCompatibilityChecker.IsTypeChangeCompatible] only
// inspects SQL types, so this also requires identical storage encodings (for
// example, inline versus adaptive).
func isBinaryCoercible(src, target Column) bool {
	if src.TypeInfo.Encoding() != target.TypeInfo.Encoding() {
		return false
	}
	compat := typeCompatChecker.IsTypeChangeCompatible(src.TypeInfo, target.TypeInfo)
	return compat.Compatible && !compat.RewriteRows && !compat.InvalidateSecondaryIndexes
}

// sourceColumnIndex resolves |targetCol|'s ordinal in |src| per [RekeyOptions].
func (opts RekeyOptions) sourceColumnIndex(src, target *ColCollection, targetCol Column) (int, bool) {
	if idx, ok := src.TagToIdx[targetCol.Tag]; ok {
		return idx, true
	}
	if !opts.MatchColumnNames {
		return 0, false
	}
	if found, ok := src.GetByNameCaseInsensitive(targetCol.Name); ok {
		if _, existsInTarget := target.TagToIdx[found.Tag]; !existsInTarget {
			return src.TagToIdx[found.Tag], true
		}
	}
	return 0, false
}
