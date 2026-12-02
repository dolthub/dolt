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

package durable

import (
	"context"
	"errors"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// ErrRekeyUnmappedMember is returned when a row's ENUM or SET value has no
// matching member in the target declaration.
var ErrRekeyUnmappedMember = errors.New("rekeyed row has unmapped enum or set member")

// RekeyStatus describes the outcome of checking a primary key.
type RekeyStatus uint8

const (
	// RekeyStatusUnknown is the zero value returned on error.
	RekeyStatusUnknown RekeyStatus = iota
	// RekeyStatusOK reports a unique, non-NULL primary key.
	RekeyStatusOK
	// RekeyStatusNullKey reports a NULL field in the primary key.
	RekeyStatusNullKey
	// RekeyStatusDuplicateKey reports a duplicate primary key.
	RekeyStatusDuplicateKey
)

// RowRekeyer rebuilds tuples of one schema under the primary key of another.
//
// It copies raw field bytes without decoding so rekeying avoids value
// conversion and out-of-band chunk reads.
//
// Internal tuple builders are reused across calls, so a RowRekeyer is not safe
// for concurrent use.
type RowRekeyer struct {
	ns       tree.NodeStore
	keyProj  []fieldProjection
	valProj  []fieldProjection
	kb       *val.TupleBuilder
	vb       *val.TupleBuilder
	targetKD *val.TupleDesc
}

// NewRowRekeyer returns a RowRekeyer for |src| and |target|, or false when
// either schema is keyless or any stored column cannot be projected.
//
// Stored columns are matched by tag and must share the same storage encoding.
func NewRowRekeyer(ns tree.NodeStore, src, target schema.Schema) (*RowRekeyer, bool) {
	// Keyless value tuples start with a hidden cardinality field, so stored
	// column ordinals do not align with tuple fields.
	if schema.IsKeyless(src) || schema.IsKeyless(target) {
		return nil, false
	}
	srcKD, srcVD := src.GetMapDescriptors(ns)
	targetKD, targetVD := target.GetMapDescriptors(ns)
	srcPK, srcVals := src.GetPKCols(), src.GetNonPKCols()
	r := &RowRekeyer{
		ns:       ns,
		kb:       val.NewTupleBuilder(targetKD, ns),
		vb:       val.NewTupleBuilder(targetVD, ns),
		targetKD: targetKD,
	}
	var ok bool
	if r.keyProj, ok = fieldProjections(srcPK, srcVals, srcKD, srcVD, target.GetPKCols(), targetKD); !ok {
		return nil, false
	}
	if r.valProj, ok = fieldProjections(srcPK, srcVals, srcKD, srcVD, target.GetNonPKCols(), targetVD); !ok {
		return nil, false
	}
	return r, true
}

// KeyTuple builds the target primary key tuple for |srcKeyTuple| and
// |srcValTuple|.
//
// NULL fields are preserved so callers can inspect invalid keys with
// TargetKeyStatus instead of panicking on a non-nullable key descriptor.
func (r *RowRekeyer) KeyTuple(ctx context.Context, srcKeyTuple, srcValTuple val.Tuple) (val.Tuple, error) {
	if err := projectFields(r.kb, r.keyProj, srcKeyTuple, srcValTuple); err != nil {
		r.kb.Recycle()
		return nil, err
	}
	return r.kb.BuildPermissive(ctx, r.ns.Pool())
}

// ValTuple builds the target value tuple for |srcKeyTuple| and |srcValTuple|.
func (r *RowRekeyer) ValTuple(ctx context.Context, srcKeyTuple, srcValTuple val.Tuple) (val.Tuple, error) {
	if err := projectFields(r.vb, r.valProj, srcKeyTuple, srcValTuple); err != nil {
		r.vb.Recycle()
		return nil, err
	}
	return r.vb.Build(ctx, r.ns.Pool())
}

// TargetKeyStatus reports whether |targetKeyTuple| is valid to insert into
// |mutMap|.
func (r *RowRekeyer) TargetKeyStatus(ctx context.Context, mutMap *prolly.MutableMap, targetKeyTuple val.Tuple) (RekeyStatus, error) {
	// Check NULLs before probing mutMap so a non-nullable key cannot panic.
	if r.targetKD.HasNulls(targetKeyTuple) {
		return RekeyStatusNullKey, nil
	}
	dup, err := mutMap.Has(ctx, targetKeyTuple)
	if err != nil {
		return RekeyStatusUnknown, err
	}
	if dup {
		return RekeyStatusDuplicateKey, nil
	}
	return RekeyStatusOK, nil
}

type tuplePart uint8

const (
	srcKeyPart tuplePart = iota
	srcValPart
)

// projectFields copies each field in |projs| from |srcKeyTuple| or
// |srcValTuple| into |b|, remapping moved ENUM and SET members by name.
func projectFields(b *val.TupleBuilder, projs []fieldProjection, srcKeyTuple, srcValTuple val.Tuple) error {
	row := [2]val.Tuple{srcKeyTuple, srcValTuple}
	for i, fp := range projs {
		tup := row[fp.part]
		if !fp.hasMembers {
			b.PutRaw(i, fp.desc.GetField(fp.idx, tup))
			continue
		}
		if err := fp.putRemapped(b, i, tup); err != nil {
			return err
		}
	}
	return nil
}

// fieldProjection identifies the source tuple part, descriptor, and field
// ordinal for one target tuple field.
//
// Precomputing projections once per table avoids per-row schema lookups.
type fieldProjection struct {
	desc       *val.TupleDesc
	idx        int
	part       tuplePart
	hasMembers bool
	members    schema.MemberMap
}

// putRemapped reads the ENUM or SET field from |tup|, remaps it by member name,
// and writes the target integer to |b| at |dstIdx|.
func (fp fieldProjection) putRemapped(b *val.TupleBuilder, dstIdx int, tup val.Tuple) error {
	if fp.members.Encoding() == val.EnumEnc {
		raw, ok := fp.desc.GetEnum(fp.idx, tup)
		if !ok {
			b.PutRaw(dstIdx, nil)
			return nil
		}
		mapped, ok := fp.members.RemapEnum(raw)
		if !ok {
			return ErrRekeyUnmappedMember
		}
		b.PutEnum(dstIdx, mapped)
		return nil
	}
	raw, ok := fp.desc.GetSet(fp.idx, tup)
	if !ok {
		b.PutRaw(dstIdx, nil)
		return nil
	}
	mapped, ok := fp.members.RemapSet(raw)
	if !ok {
		return ErrRekeyUnmappedMember
	}
	b.PutSet(dstIdx, mapped)
	return nil
}

// fieldProjections builds a fieldProjection for each stored column in
// |targetCols| from |srcPK| or |srcVals|, returning false on a missing tag or
// mismatched storage encoding.
func fieldProjections(srcPK, srcVals *schema.ColCollection, srcKD, srcVD *val.TupleDesc, targetCols *schema.ColCollection, targetDesc *val.TupleDesc) ([]fieldProjection, bool) {
	projs := make([]fieldProjection, targetDesc.Count())
	for i := range projs {
		col := targetCols.GetByStoredIndex(i)
		var fp fieldProjection
		var srcCol schema.Column
		if j, ok := srcPK.TagToIdx[col.Tag]; ok {
			fp = fieldProjection{desc: srcKD, idx: j, part: srcKeyPart}
			srcCol = srcPK.GetByIndex(j)
		} else if j, ok := srcVals.StoredIndexByTag(col.Tag); ok {
			fp = fieldProjection{desc: srcVD, idx: j, part: srcValPart}
			srcCol, _ = srcVals.GetByTag(col.Tag)
		} else {
			return nil, false
		}
		if fp.desc.Types[fp.idx].Enc != targetDesc.Types[i].Enc {
			return nil, false
		}
		if members, ok := schema.NewMemberMap(srcCol.TypeInfo.ToSqlType(), col.TypeInfo.ToSqlType()); ok && !members.IsIdentity() {
			fp.hasMembers = true
			fp.members = members
		}
		projs[i] = fp
	}
	return projs, true
}
