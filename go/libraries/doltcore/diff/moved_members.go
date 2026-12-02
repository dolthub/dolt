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
	"bytes"
	"context"
	"io"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// MovedMembers holds the ENUM and SET members whose positions changed between
// the two sides of a diff.
//
// ALTER TABLE rewrites the stored values of a column whose members are
// reordered, so the bytes of each row change while its values do not, or a
// modified value can keep the same stored integer.
type MovedMembers struct {
	fromVD     *val.TupleDesc
	toVD       *val.TupleDesc
	vMapping   val.OrdinalMapping
	unmappedTo []int
	fields     []schema.MemberMap
	hasField   []bool
	hasMoved   bool
}

// NewMovedMembers returns the MovedMembers of a diff from |fromSch| to
// |toSch|, reading descriptors with |ns|. The result is empty for nil, empty,
// or keyless schemas, and when no stored non-PK column has moved members.
func NewMovedMembers(ns tree.NodeStore, fromSch, toSch schema.Schema) MovedMembers {
	if fromSch == nil || toSch == nil ||
		fromSch.GetAllCols().Size() == 0 || toSch.GetAllCols().Size() == 0 ||
		schema.IsKeyless(fromSch) || schema.IsKeyless(toSch) {
		return MovedMembers{}
	}
	_, rawMapping, err := schema.MapSchemaBasedOnTagAndName(fromSch, toSch)
	if err != nil {
		return MovedMembers{}
	}
	vMapping := storedValMapping(fromSch, toSch, rawMapping)
	fromNonPK := fromSch.GetNonPKCols()
	toNonPK := toSch.GetNonPKCols()
	fromStoredCount := fromNonPK.StoredSize()
	toStoredCount := toNonPK.StoredSize()

	fields := make([]schema.MemberMap, len(vMapping))
	hasField := make([]bool, len(vMapping))
	toMapped := make([]bool, toStoredCount)
	hasMoved := false
	for i, j := range vMapping {
		if j < 0 || i >= fromStoredCount || j >= toStoredCount {
			continue
		}
		toMapped[j] = true
		fromCol := fromNonPK.GetByStoredIndex(i)
		toCol := toNonPK.GetByStoredIndex(j)
		if members, ok := schema.NewMemberMap(fromCol.TypeInfo.ToSqlType(), toCol.TypeInfo.ToSqlType()); ok && !members.IsIdentity() {
			fields[i] = members
			hasField[i] = true
			hasMoved = true
		}
	}
	if !hasMoved {
		return MovedMembers{}
	}
	var unmappedTo []int
	for j, mapped := range toMapped {
		if !mapped {
			unmappedTo = append(unmappedTo, j)
		}
	}
	_, fromVD := fromSch.GetMapDescriptors(ns)
	_, toVD := toSch.GetMapDescriptors(ns)
	return MovedMembers{
		fromVD:     fromVD,
		toVD:       toVD,
		vMapping:   vMapping,
		unmappedTo: unmappedTo,
		fields:     fields,
		hasField:   hasField,
		hasMoved:   true,
	}
}

// HasMoved reports whether any members moved. When one has, equal bytes do not
// imply equal values, so [prolly.DiffMaps] must consider every row modified,
// and each row must pass IsUnchanged.
func (m MovedMembers) HasMoved() bool {
	return m.hasMoved
}

// HasMovedField reports whether stored field |fromIdx| on the from side has
// moved ENUM or SET members.
func (m MovedMembers) HasMovedField(fromIdx int) bool {
	return m.hasMoved && fromIdx >= 0 && fromIdx < len(m.hasField) && m.hasField[fromIdx]
}

// IsSameField reports whether stored field |fromIdx| of |from| and |toIdx| of
// |to| hold the same value, remapping moved ENUM/SET members by name.
func (m MovedMembers) IsSameField(fromIdx, toIdx int, from, to val.Tuple) bool {
	if m.HasMovedField(fromIdx) {
		return isSameMemberValue(m.fields[fromIdx], m.fromVD, fromIdx, from, m.toVD, toIdx, to)
	}
	if m.fromVD.Types[fromIdx].Enc != m.toVD.Types[toIdx].Enc {
		return false
	}
	return bytes.Equal(m.fromVD.GetField(fromIdx, from), m.toVD.GetField(toIdx, to))
}

// IsUnchanged reports whether |d| is a modified row whose values are the same
// on both sides, with only the positions of its members moved.
func (m MovedMembers) IsUnchanged(_ context.Context, d tree.Diff) (bool, error) {
	if !m.hasMoved || d.Type != tree.ModifiedDiff {
		return false, nil
	}
	from, to := val.Tuple(d.From), val.Tuple(d.To)
	for i, j := range m.vMapping {
		if j == -1 {
			if m.fromVD.GetField(i, from) != nil {
				return false, nil
			}
			continue
		}
		if !m.IsSameField(i, j, from, to) {
			return false, nil
		}
	}
	for _, j := range m.unmappedTo {
		if m.toVD.GetField(j, to) != nil {
			return false, nil
		}
	}
	return true, nil
}

// HasChange reports whether any row differs between |from| and |to|, which
// share one primary key.
//
// It compares map hashes unless members moved. Otherwise it walks every row
// and stops at the first change.
func (m MovedMembers) HasChange(ctx context.Context, from, to prolly.Map) (bool, error) {
	if !m.hasMoved {
		return !from.HashOf().Equal(to.HashOf()), nil
	}
	hasChange := false
	err := prolly.DiffMaps(ctx, from, to, true, func(ctx context.Context, d tree.Diff) error {
		isUnchanged, err := m.IsUnchanged(ctx, d)
		if err != nil || isUnchanged {
			return err
		}
		hasChange = true
		return io.EOF
	})
	if err != nil && err != io.EOF {
		return false, err
	}
	return hasChange, nil
}

// isSameMemberValue reports whether field |fromIdx| of |from| and |toIdx| of
// |to| hold the same ENUM or SET member under |members|, or are both NULL.
func isSameMemberValue(members schema.MemberMap, fromVD *val.TupleDesc, fromIdx int, from val.Tuple, toVD *val.TupleDesc, toIdx int, to val.Tuple) bool {
	if members.Encoding() == val.EnumEnc {
		fv, fok := fromVD.GetEnum(fromIdx, from)
		tv, tok := toVD.GetEnum(toIdx, to)
		if !fok || !tok {
			return !fok && !tok
		}
		remapped, ok := members.RemapEnum(fv)
		return ok && remapped == tv
	}
	fv, fok := fromVD.GetSet(fromIdx, from)
	tv, tok := toVD.GetSet(toIdx, to)
	if !fok || !tok {
		return !fok && !tok
	}
	remapped, ok := members.RemapSet(fv)
	return ok && remapped == tv
}
