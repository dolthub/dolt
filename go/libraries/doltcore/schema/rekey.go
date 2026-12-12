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

// RekeyOptions configures [NewRekeyPlan] and [SourceColumnIndex]. The zero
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

// NewRekeyPlan returns a validated [RekeyPlan] rekeying |src| to the primary
// key of |target|, or false if |src| cannot be rekeyed to |target|.
//
// Columns are matched by tag by default so merge does not rekey tag-mismatched
// ancestors. Pass RekeyOptions{MatchColumnNames: true} in |opts| to fall back
// to case-insensitive name matching for dropped-and-recreated or retagged
// tables.
//
// Primary-key columns in SQL cannot be NULL, so any column promoted into the
// primary key gains an explicit NOT NULL constraint (matching ALTER TABLE ...
// ADD PRIMARY KEY). Each primary-key column adopts |target|'s type so the
// rekeyed schema's key types match |target| during diffs and merges.
func NewRekeyPlan(src, target Schema, opts ...RekeyOptions) (RekeyPlan, bool, error) {
	var opt RekeyOptions
	for _, o := range opts {
		opt.MatchColumnNames = opt.MatchColumnNames || o.MatchColumnNames
		opt.IgnoreSecondaryIndexes = opt.IgnoreSecondaryIndexes || o.IgnoreSecondaryIndexes
	}
	// Keyless value tuples start with a hidden cardinality field, so stored
	// column ordinals do not align with tuple fields.
	if IsKeyless(src) || IsKeyless(target) {
		return RekeyPlan{}, false, nil
	}
	if !opt.IgnoreSecondaryIndexes {
		// Secondary-index rebuilding only supports standard B-tree indexes;
		// FULLTEXT, VECTOR, and SPATIAL indexes use auxiliary tables or custom
		// layouts.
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
		srcIdx, ok := opt.sourceColumnIndex(srcCols, targetCols, tc)
		if !ok {
			return RekeyPlan{}, false, nil
		}
		col := srcCols.GetByIndex(srcIdx)
		if col.Virtual || !IsBinaryCoercible(col, tc) {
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
	if !opt.IgnoreSecondaryIndexes {
		// Add indexes after NewSchema so each secondary index rebinds its
		// trailing PK tags to the new primary key.
		rekeyed.Indexes().AddIndex(src.Indexes().AllIndexes()...)
	}
	return RekeyPlan{src: src, target: rekeyed}, true, nil
}

// IsBinaryCoercible reports whether raw bytes of |src| can be reinterpreted as
// |target| without rewriting values or changing value collation/sort order.
//
// [typecompatibility.TypeCompatibilityChecker.IsTypeChangeCompatible] only
// inspects SQL types, so this also requires identical storage encodings (for
// example, inline versus adaptive).
func IsBinaryCoercible(src, target Column) bool {
	if src.TypeInfo.Encoding() != target.TypeInfo.Encoding() {
		return false
	}
	compat := typeCompatChecker.IsTypeChangeCompatible(src.TypeInfo, target.TypeInfo)
	return compat.Compatible && !compat.RewriteRows && !compat.InvalidateSecondaryIndexes
}

// SourceColumnIndex returns the ordinal of |targetCol| in |src| according to
// |opts|. By default columns match by tag only; pass
// RekeyOptions{MatchColumnNames: true} to fall back to case-insensitive name
// matching when neither tag exists on the other side.
func SourceColumnIndex(src, target *ColCollection, targetCol Column, opts ...RekeyOptions) (int, bool) {
	var opt RekeyOptions
	for _, o := range opts {
		opt.MatchColumnNames = opt.MatchColumnNames || o.MatchColumnNames
	}
	return opt.sourceColumnIndex(src, target, targetCol)
}

func (opt RekeyOptions) sourceColumnIndex(src, target *ColCollection, targetCol Column) (int, bool) {
	if idx, ok := src.TagToIdx[targetCol.Tag]; ok {
		return idx, true
	}
	if !opt.MatchColumnNames {
		return 0, false
	}
	found, ok := src.GetByNameCaseInsensitive(targetCol.Name)
	if !ok {
		return 0, false
	}
	if _, ok := target.GetByTag(found.Tag); ok {
		return 0, false
	}
	return src.TagToIdx[found.Tag], true
}
