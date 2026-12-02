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
	"strings"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typecompatibility"
)

var typeCompatChecker = typecompatibility.NewTypeCompatabilityChecker()

// ErrPrimaryKeySetChanged reports that two table schemas cannot be aligned to a
// common primary key.
var ErrPrimaryKeySetChanged = errors.New("primary key set changed")

var errPrimaryKeyTypeChanged = errors.New("primary key column type changed")

// IsPrimaryKeyAlignmentError reports whether err indicates that two table
// schemas cannot be aligned for primary-key-change diffing.
func IsPrimaryKeyAlignmentError(err error) bool {
	return errors.Is(err, ErrPrimaryKeySetChanged) || errors.Is(err, errPrimaryKeyTypeChanged)
}

type rekeyConfig struct {
	nameResolution bool
}

// RekeyOption configures NewRekeyPlan.
type RekeyOption func(*rekeyConfig)

// WithNameResolution enables case-insensitive column-name fallback when a
// target primary key column's tag is absent from the source schema and the
// matched source column's tag is absent from the target schema.
func WithNameResolution() RekeyOption {
	return func(cfg *rekeyConfig) {
		cfg.nameResolution = true
	}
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

// NewRekeyPlan returns a validated RekeyPlan rekeying |src| to the primary key
// of |target|, or false if |src| cannot be rekeyed to |target|.
//
// By default columns are resolved by tag only. Pass WithNameResolution to fall
// back to case-insensitive name matching for dropped-and-recreated or retagged
// tables.
//
// Primary-key columns in SQL cannot be NULL, so any column promoted into the
// primary key gains an explicit NOT NULL constraint (matching ALTER TABLE ...
// ADD PRIMARY KEY).
//
// Each primary-key column adopts |target|'s type so the rekeyed schema's key
// types match |target| during diffs and merges.
func NewRekeyPlan(src, target Schema, opts ...RekeyOption) (RekeyPlan, bool, error) {
	var cfg rekeyConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	// Keyless value tuples start with a hidden cardinality field, so stored
	// column ordinals do not align with tuple fields.
	if IsKeyless(src) || IsKeyless(target) {
		return RekeyPlan{}, false, nil
	}
	// Specialized indexes use auxiliary tables or non-standard layouts that
	// table rekeying does not rebuild.
	if hasSpecializedIndex(src) {
		return RekeyPlan{}, false, nil
	}
	srcCols, targetCols := src.GetAllCols(), target.GetAllCols()
	targetPKColl := target.GetPKCols()
	targetPKOrdinals := make([]int, targetPKColl.Size())
	for i, tc := range targetPKColl.cols {
		srcIdx, ok := sourceColumnIndex(srcCols, targetCols, tc, cfg.nameResolution)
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

// CommonPrimaryKey returns the common primary key schema for src and target
// and whether a common key exists.
//
// It prefers target's full primary key if every column is stored in src, then
// src's full primary key if every column is stored in target, and otherwise
// falls back to a partial key (preferring target's key order). Because target's
// full key is preferred when both full keys exist, diffing A->B and B->A can
// pair by different keys when both sides have distinct full keys.
func CommonPrimaryKey(src, target Schema) (Schema, bool, error) {
	if IsEmpty(src) || IsEmpty(target) {
		return nil, false, nil
	}
	if IsKeyless(src) || IsKeyless(target) {
		return nil, false, nil
	}
	if !EqualPrimaryKeyEncoding(src, target) && (hasSpecializedIndex(src) || hasSpecializedIndex(target)) {
		return nil, false, fmt.Errorf("%w: table has a fulltext, vector, or spatial index that cannot be rekeyed", ErrPrimaryKeySetChanged)
	}
	keySch, ok, err := commonKeyFrom(src, target, src, target)
	if ok && keySch.GetPKCols().Size() == target.GetPKCols().Size() {
		return keySch, true, nil
	}
	if err != nil && !IsPrimaryKeyAlignmentError(err) {
		return nil, false, err
	}
	revSch, revOk, revErr := commonKeyFrom(target, src, src, target)
	if revOk && revSch.GetPKCols().Size() == src.GetPKCols().Size() && (!ok || revSch.GetPKCols().Size() >= keySch.GetPKCols().Size()) {
		return revSch, true, nil
	}
	if ok {
		return keySch, true, nil
	}
	if revOk {
		return revSch, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	return nil, false, revErr
}

func commonKeyFrom(other, keySide, fromSch, toSch Schema) (Schema, bool, error) {
	otherCols, keyCols := other.GetAllCols(), keySide.GetAllCols()
	var tags []uint64
	for _, kc := range keySide.GetPKCols().GetColumns() {
		idx, ok := sourceColumnIndex(otherCols, keyCols, kc, true)
		if !ok {
			if _, held := otherCols.GetByNameCaseInsensitive(kc.Name); held {
				return nil, false, unalignableError(fromSch, toSch)
			}
			continue
		}
		oc := otherCols.GetByIndex(idx)
		if oc.Virtual || kc.Virtual || !isBinaryCoercible(oc, kc) {
			return nil, false, unalignableError(fromSch, toSch)
		}
		tags = append(tags, kc.Tag)
	}
	if len(tags) == 0 {
		return nil, false, nil
	}
	cols := keyCols.GetColumns()
	newCols := make([]Column, len(cols))
	for i, col := range cols {
		col.IsPartOfPK = slices.Contains(tags, col.Tag)
		newCols[i] = col
	}
	allCols := NewColCollection(newCols...)
	ordinals := make([]int, len(tags))
	for i, tag := range tags {
		ordinals[i] = allCols.TagToIdx[tag]
	}
	keySch, err := NewSchema(allCols, ordinals, keySide.GetCollation(), nil, nil)
	if err != nil {
		return nil, false, err
	}
	return keySch, true, nil
}

// EqualPrimaryKeyEncoding reports whether the primary keys of src and target
// store identical bytes column by column.
func EqualPrimaryKeyEncoding(src, target Schema) bool {
	if IsEmpty(src) || IsEmpty(target) {
		return IsEmpty(src) == IsEmpty(target)
	}
	srcPKs, targetPKs := src.GetPKCols().GetColumns(), target.GetPKCols().GetColumns()
	if len(srcPKs) != len(targetPKs) {
		return false
	}
	srcAll, targetAll := src.GetAllCols(), target.GetAllCols()
	for i, tc := range targetPKs {
		idx, ok := sourceColumnIndex(srcAll, targetAll, tc, true)
		if !ok {
			return false
		}
		sc := srcAll.GetByIndex(idx)
		if sc.Tag != srcPKs[i].Tag || !isBinaryCoercible(sc, tc) {
			return false
		}
	}
	return true
}

func hasSpecializedIndex(sch Schema) bool {
	for _, index := range sch.Indexes().AllIndexes() {
		if index.IsFullText() || index.IsVector() || index.IsSpatial() {
			return true
		}
	}
	return false
}

// sourceColumnIndex returns the ordinal of |targetCol| in |src|.
//
// Columns match by tag first. When |nameResolution| is true and |targetCol|'s
// tag is absent from |src|, it falls back to case-insensitive name matching if
// the matched |src| column's tag is absent from |target|.
func sourceColumnIndex(src, target *ColCollection, targetCol Column, nameResolution bool) (int, bool) {
	if idx, ok := src.TagToIdx[targetCol.Tag]; ok {
		return idx, true
	}
	if !nameResolution {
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

func unalignableError(src, target Schema) error {
	if sc, tc, ok := retypedKeyColumn(src, target); ok {
		return fmt.Errorf("%w: column %s is %s on the from side and %s on the to side, so rows cannot be paired across the change",
			errPrimaryKeyTypeChanged, tc.Name, sc.TypeInfo.ToSqlType().String(), tc.TypeInfo.ToSqlType().String())
	}
	return fmt.Errorf("%w from %s to %s, and neither side has every column of the other's primary key with the same type",
		ErrPrimaryKeySetChanged, primaryKeyString(src), primaryKeyString(target))
}

func retypedKeyColumn(fromSch, toSch Schema) (Column, Column, bool) {
	fromCols, toCols := fromSch.GetAllCols(), toSch.GetAllCols()
	for _, tc := range toSch.GetPKCols().GetColumns() {
		fc, ok := fromCols.GetByTag(tc.Tag)
		if !ok {
			fc, ok = fromCols.GetByNameCaseInsensitive(tc.Name)
		}
		if ok && !isBinaryCoercible(fc, tc) {
			return fc, tc, true
		}
	}
	for _, fc := range fromSch.GetPKCols().GetColumns() {
		tc, ok := toCols.GetByTag(fc.Tag)
		if !ok {
			tc, ok = toCols.GetByNameCaseInsensitive(fc.Name)
		}
		if ok && !isBinaryCoercible(fc, tc) {
			return fc, tc, true
		}
	}
	return Column{}, Column{}, false
}

func primaryKeyString(sch Schema) string {
	return "(" + strings.Join(sch.GetPKCols().GetColumnNames(), ", ") + ")"
}
