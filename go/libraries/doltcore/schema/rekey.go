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
	"slices"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typecompatibility"
)

var typeCompatChecker = typecompatibility.NewTypeCompatabilityChecker()

// RekeyPlan holds a validated source schema and its rekeyed target schema.
//
// Fields are unexported so only NewRekeyPlan can construct a valid plan. The
// zero value is invalid.
type RekeyPlan struct {
	src    Schema
	target Schema
}

// Source returns the source schema that the plan rekeys from.
func (p RekeyPlan) Source() Schema {
	return p.src
}

// Target returns the rekeyed schema with the target primary key.
func (p RekeyPlan) Target() Schema {
	return p.target
}

// NewRekeyPlan returns a validated RekeyPlan rekeying |src| to the primary key
// of |target|, or false if |src| cannot be rekeyed to |target|.
//
// Primary-key columns in SQL cannot be NULL, so any column promoted into the
// primary key gains an explicit NOT NULL constraint (matching ALTER TABLE ...
// ADD PRIMARY KEY).
//
// Each primary-key column adopts |target|'s type so the rekeyed schema's key
// types match |target| during diffs and merges.
func NewRekeyPlan(src, target Schema) (RekeyPlan, bool, error) {
	// Keyless value tuples start with a hidden cardinality field, so stored
	// column ordinals do not align with tuple fields.
	if IsKeyless(src) || IsKeyless(target) {
		return RekeyPlan{}, false, nil
	}
	// Specialized indexes use auxiliary tables or non-standard layouts that
	// table rekeying does not rebuild.
	for _, index := range src.Indexes().AllIndexes() {
		if index.IsFullText() || index.IsVector() || index.IsSpatial() {
			return RekeyPlan{}, false, nil
		}
	}
	srcCols := src.GetAllCols()
	targetPKColl := target.GetPKCols()
	targetPKOrdinals := make([]int, targetPKColl.Size())
	for i, tc := range targetPKColl.cols {
		srcIdx, ok := sourceColumnIndex(srcCols, tc)
		if !ok {
			return RekeyPlan{}, false, nil
		}
		col := srcCols.GetByIndex(srcIdx)
		if col.Virtual || !isBinaryCoercible(col, tc) {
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
	// Add indexes after NewSchema so each secondary index rebinds its trailing
	// PK tags to the new primary key.
	rekeyed.Indexes().AddIndex(src.Indexes().AllIndexes()...)
	return RekeyPlan{src: src, target: rekeyed}, true, nil
}

// sourceColumnIndex returns the ordinal of |targetCol| in |src| by tag.
func sourceColumnIndex(src *ColCollection, targetCol Column) (int, bool) {
	idx, ok := src.TagToIdx[targetCol.Tag]
	return idx, ok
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
