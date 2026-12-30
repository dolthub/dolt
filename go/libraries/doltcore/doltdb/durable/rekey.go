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

	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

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

// RowRekeyer rebuilds tuples from a source schema into a target schema.
//
// It copies raw field bytes without decoding so rekeying avoids value
// conversion and out-of-band chunk reads.
//
// Internal tuple builders are reused across calls, so a RowRekeyer is not safe
// for concurrent use.
type RowRekeyer struct {
	ns       tree.NodeStore
	keyProj  []FieldProjection
	valProj  []FieldProjection
	kb       *val.TupleBuilder
	vb       *val.TupleBuilder
	targetKD *val.TupleDesc
}

// NewRowRekeyer returns a RowRekeyer for |plan|, or false if |plan| is empty
// or any stored column cannot be projected with a matching storage encoding.
//
// Tuples passed to KeyTuple and ValTuple must be encoded with |plan|.Source().
func NewRowRekeyer(ns tree.NodeStore, plan schema.RekeyPlan) (*RowRekeyer, bool) {
	src, target := plan.Source(), plan.Target()
	if src == nil || target == nil {
		return nil, false
	}
	srcKD, srcVD := src.GetMapDescriptors(ns)
	targetKD, targetVD := target.GetMapDescriptors(ns)
	r := &RowRekeyer{
		ns:       ns,
		kb:       val.NewTupleBuilder(targetKD, ns),
		vb:       val.NewTupleBuilder(targetVD, ns),
		targetKD: targetKD,
	}
	var ok bool
	if r.keyProj, ok = fieldProjections(src, srcKD, srcVD, target.GetPKCols(), targetKD); !ok {
		return nil, false
	}
	if r.valProj, ok = fieldProjections(src, srcKD, srcVD, target.GetNonPKCols(), targetVD); !ok {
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
	projectFields(r.kb, r.keyProj, srcKeyTuple, srcValTuple)
	return r.kb.BuildPermissive(ctx, r.ns.Pool())
}

// ValTuple builds the target value tuple for |srcKeyTuple| and |srcValTuple|.
func (r *RowRekeyer) ValTuple(ctx context.Context, srcKeyTuple, srcValTuple val.Tuple) (val.Tuple, error) {
	projectFields(r.vb, r.valProj, srcKeyTuple, srcValTuple)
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

// projectFields copies each raw field in |projs| from |srcKeyTuple| or
// |srcValTuple| into |b| (see RowRekeyer).
func projectFields(b *val.TupleBuilder, projs []FieldProjection, srcKeyTuple, srcValTuple val.Tuple) {
	for i, fp := range projs {
		b.PutRaw(i, fp.Field(srcKeyTuple, srcValTuple))
	}
}

// fieldProjections builds a FieldProjection for each stored column in
// |targetCols| from |src|, returning false on a missing tag or mismatched
// storage encoding.
func fieldProjections(src schema.Schema, srcKD, srcVD *val.TupleDesc, targetCols *schema.ColCollection, targetDesc *val.TupleDesc) ([]FieldProjection, bool) {
	projs := make([]FieldProjection, targetDesc.Count())
	for i := range projs {
		fp, ok := NewFieldProjection(src, srcKD, srcVD, targetCols.GetByStoredIndex(i).Tag)
		if !ok || fp.Encoding() != targetDesc.Types[i].Enc {
			return nil, false
		}
		projs[i] = fp
	}
	return projs, true
}

// FieldProjection reads one column's raw field from a stored row.
//
// Precomputing projections once per table avoids per-row schema lookups.
type FieldProjection struct {
	desc    *val.TupleDesc
	idx     int
	inValue bool
}

// NewFieldProjection returns the FieldProjection of the column of |sch| with
// |tag|, or false when the column is virtual or missing. |kd| and |vd| describe
// the stored rows.
func NewFieldProjection(sch schema.Schema, kd, vd *val.TupleDesc, tag uint64) (FieldProjection, bool) {
	if i, ok := sch.GetPKCols().TagToIdx[tag]; ok {
		return FieldProjection{desc: kd, idx: i}, true
	}
	i, ok := sch.GetNonPKCols().StoredIndexByTag(tag)
	return FieldProjection{desc: vd, idx: i, inValue: true}, ok
}

// Field returns the projected field of the row stored as |key| and |value|.
func (p FieldProjection) Field(key, value val.Tuple) []byte {
	if p.inValue {
		return p.desc.GetField(p.idx, value)
	}
	return p.desc.GetField(p.idx, key)
}

// Encoding returns the storage encoding of the projected field.
func (p FieldProjection) Encoding() val.Encoding {
	return p.desc.Types[p.idx].Enc
}
