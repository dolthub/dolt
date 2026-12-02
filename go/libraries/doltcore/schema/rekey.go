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
	"github.com/dolthub/dolt/go/store/val"
)

var typeCompatChecker = typecompatibility.NewTypeCompatabilityChecker()

// Rekey returns |src| with the primary key of |target|, or false if |src|
// cannot be rekeyed to |target|.
//
// Primary-key columns in SQL cannot be NULL, so any column promoted into the
// primary key gains an explicit NOT NULL constraint (matching ALTER TABLE ...
// ADD PRIMARY KEY).
//
// Each primary-key column adopts |target|'s type so the rekeyed schema's key
// types match |target| during diffs and merges.
func Rekey(src, target Schema) (Schema, bool, error) {
	if HasUnrekeyableIndex(src) {
		return nil, false, nil
	}
	srcCols, targetCols := src.GetAllCols(), target.GetAllCols()
	targetPKColl := target.GetPKCols()
	targetPKOrdinals := make([]int, targetPKColl.Size())
	for i, tc := range targetPKColl.cols {
		srcIdx, ok := SourceColumnIndex(srcCols, targetCols, tc)
		if !ok {
			return nil, false, nil
		}
		col := srcCols.GetByIndex(srcIdx)
		if col.Virtual || !IsRekeyableColumn(col, tc) {
			return nil, false, nil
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
		return nil, false, err
	}
	rekeyed.SetComment(src.GetComment())
	rekeyed.SetTargetRowSize(src.GetTargetRowSize())
	// Add indexes after NewSchema so each secondary index rebinds its trailing
	// PK tags to the new primary key.
	rekeyed.Indexes().AddIndex(src.Indexes().AllIndexes()...)
	return rekeyed, true, nil
}

// HasUnrekeyableIndex reports whether |sch| defines a specialized index
// (fulltext, vector, or spatial) that table rekeying does not rebuild.
func HasUnrekeyableIndex(sch Schema) bool {
	for _, index := range sch.Indexes().AllIndexes() {
		if index.IsFullText() || index.IsVector() || index.IsSpatial() {
			return true
		}
	}
	return false
}

// IsRekeyableColumn reports whether |src| can be rekeyed to |target|, either by
// copying raw bytes or by remapping ENUM or SET members by name.
func IsRekeyableColumn(src, target Column) bool {
	if IsBinaryCoercible(src, target) {
		return true
	}
	srcEnc, targetEnc := src.TypeInfo.Encoding(), target.TypeInfo.Encoding()
	return srcEnc == targetEnc && (srcEnc == val.EnumEnc || srcEnc == val.SetEnc)
}

// SourceColumnIndex returns the column ordinal of |targetCol| in |src|.
//
// Columns match by tag first, then case-insensitively by name when
// |targetCol|'s tag is absent from |src| and the matched |src| column's tag is
// absent from |target|, so tables that were dropped and recreated still rekey.
func SourceColumnIndex(src, target *ColCollection, targetCol Column) (int, bool) {
	if idx, ok := src.TagToIdx[targetCol.Tag]; ok {
		return idx, true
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

// IsBinaryCoercible reports whether raw bytes of |src| can be reinterpreted as
// |target| without rewriting values or changing value collation/sort order.
//
// [typecompatibility.TypeCompatibilityChecker.IsTypeChangeCompatible] only
// inspects SQL types, so we also require identical storage encodings (for
// example, inline versus adaptive).
func IsBinaryCoercible(src, target Column) bool {
	if src.TypeInfo.Encoding() != target.TypeInfo.Encoding() {
		return false
	}
	compat := typeCompatChecker.IsTypeChangeCompatible(src.TypeInfo, target.TypeInfo)
	return compat.Compatible && !compat.RewriteRows && !compat.InvalidateSecondaryIndexes
}
