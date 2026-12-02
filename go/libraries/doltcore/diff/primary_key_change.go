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
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/val"
)

// ErrPrimaryKeySetChanged is wrapped when a primary key set change cannot be aligned.
var ErrPrimaryKeySetChanged = errors.New("primary key set changed")

var errPrimaryKeyTypeChanged = errors.New("primary key column type changed")

// IsPrimaryKeyAlignmentError reports whether |err| indicates that primary keys
// across a diff could not be aligned.
func IsPrimaryKeyAlignmentError(err error) bool {
	return errors.Is(err, ErrPrimaryKeySetChanged) || errors.Is(err, errPrimaryKeyTypeChanged)
}

// AlignedMap is one side of a diff: its aligned prolly.Map, schema, and any
// rows left unpaired by a primary key change (NULL/duplicate keys or no common
// key).
type AlignedMap struct {
	Map           prolly.Map
	Sch           schema.Schema
	Unpaired      prolly.Map
	UnpairedSch   schema.Schema
	UnpairedCount int
	NoCommonKey   bool
	rekeyer       *durable.RowRekeyer
}

// IterUnpaired calls |cb| for each unpaired row in its original schema.
func (m AlignedMap) IterUnpaired(ctx context.Context, cb func(k, v val.Tuple) error) error {
	if m.UnpairedCount == 0 {
		return nil
	}
	return iterMap(ctx, m.Unpaired, cb)
}

// UnpairedKey returns the key under Sch of the unpaired row |k|, |v|.
func (m AlignedMap) UnpairedKey(ctx context.Context, k, v val.Tuple) (val.Tuple, error) {
	return m.rekeyer.KeyTuple(ctx, k, v)
}

// AlignPrimaryKeys returns |from| and |to| keyed by the common primary key
// returned by AlignSchema, rekeying a side only when its stored key differs.
// Sides sharing no common key (including keyed/keyless pairs) have every row
// returned unpaired.
func AlignPrimaryKeys(ctx context.Context, from, to AlignedMap) (AlignedMap, AlignedMap, error) {
	if isEmptySchema(from.Sch) || isEmptySchema(to.Sch) {
		return from, to, nil
	}
	fromKeyless, toKeyless := schema.IsKeyless(from.Sch), schema.IsKeyless(to.Sch)
	if fromKeyless != toKeyless {
		return unpairBoth(ctx, from, to)
	}
	if fromKeyless {
		return from, to, nil
	}

	keySch, aligned, err := AlignSchema(from.Sch, to.Sch)
	if err != nil {
		if errors.Is(err, ErrPrimaryKeySetChanged) {
			if _, _, mapErr := schema.MapSchemaBasedOnTagAndName(from.Sch, to.Sch); mapErr == nil {
				return from, to, nil
			}
		}
		return from, to, err
	}
	if !aligned {
		return unpairBoth(ctx, from, to)
	}

	fromSch, toSch := from.Sch, to.Sch
	if !IsSameStoredKey(fromSch, keySch) {
		if from, err = rekeyTo(ctx, from, keySch, toSch); err != nil {
			return AlignedMap{}, AlignedMap{}, err
		}
	}
	if !IsSameStoredKey(toSch, keySch) {
		if to, err = rekeyTo(ctx, to, keySch, fromSch); err != nil {
			return AlignedMap{}, AlignedMap{}, err
		}
	}
	return from, to, nil
}

// AlignSchema returns the common primary key schema for |fromSch| and |toSch|
// (the PK columns of |toSch| also stored in |fromSch|, in |toSch| order) and
// whether a common key exists.
func AlignSchema(fromSch, toSch schema.Schema) (schema.Schema, bool, error) {
	if isEmptySchema(fromSch) || isEmptySchema(toSch) {
		return nil, false, nil
	}
	if schema.IsKeyless(fromSch) || schema.IsKeyless(toSch) {
		return nil, false, nil
	}
	if !IsSameStoredKey(fromSch, toSch) && (schema.HasUnrekeyableIndex(fromSch) || schema.HasUnrekeyableIndex(toSch)) {
		return nil, false, fmt.Errorf("%w: table has a fulltext, vector, or spatial index that cannot be rekeyed", ErrPrimaryKeySetChanged)
	}
	fromCols, toCols := fromSch.GetAllCols(), toSch.GetAllCols()
	var tags []uint64
	for _, tc := range toSch.GetPKCols().GetColumns() {
		idx, ok := schema.SourceColumnIndex(fromCols, toCols, tc)
		if !ok {
			if _, held := fromCols.GetByNameCaseInsensitive(tc.Name); held {
				return nil, false, unalignableError(fromSch, toSch)
			}
			continue
		}
		fc := fromCols.GetByIndex(idx)
		if fc.Virtual || tc.Virtual || !schema.IsRekeyableColumn(fc, tc) {
			return nil, false, unalignableError(fromSch, toSch)
		}
		tags = append(tags, tc.Tag)
	}
	if len(tags) == 0 {
		return nil, false, nil
	}
	cols := toCols.GetColumns()
	newCols := make([]schema.Column, len(cols))
	for i, col := range cols {
		col.IsPartOfPK = slices.Contains(tags, col.Tag)
		newCols[i] = col
	}
	allCols := schema.NewColCollection(newCols...)
	ordinals := make([]int, len(tags))
	for i, tag := range tags {
		ordinals[i] = allCols.TagToIdx[tag]
	}
	keySch, err := schema.NewSchema(allCols, ordinals, toSch.GetCollation(), nil, nil)
	if err != nil {
		return nil, false, err
	}
	return keySch, true, nil
}

// IsSameStoredKey reports whether the primary keys of |fromSch| and |toSch|
// store identical bytes column by column.
func IsSameStoredKey(fromSch, toSch schema.Schema) bool {
	fromPKs, toPKs := fromSch.GetPKCols().GetColumns(), toSch.GetPKCols().GetColumns()
	if len(fromPKs) != len(toPKs) {
		return false
	}
	fromAll, toAll := fromSch.GetAllCols(), toSch.GetAllCols()
	for i, to := range toPKs {
		idx, ok := schema.SourceColumnIndex(fromAll, toAll, to)
		if !ok {
			return false
		}
		from := fromAll.GetByIndex(idx)
		if from.Tag != fromPKs[i].Tag || !schema.IsBinaryCoercible(from, to) {
			return false
		}
	}
	return true
}

func rekeyTo(ctx context.Context, side AlignedMap, keySch, other schema.Schema) (AlignedMap, error) {
	newSch, ok, err := schema.Rekey(side.Sch, keySch)
	if err != nil {
		return AlignedMap{}, err
	}
	if !ok {
		return AlignedMap{}, unalignableError(side.Sch, other)
	}
	rk, ok := durable.NewRowRekeyer(side.Map.NodeStore(), side.Sch, newSch)
	if !ok {
		return AlignedMap{}, unalignableError(side.Sch, other)
	}
	rekeyed, unpaired, err := rekeyMap(ctx, rk, side.Map, newSch)
	if err != nil {
		return AlignedMap{}, err
	}
	n, err := unpaired.Count()
	if err != nil {
		return AlignedMap{}, err
	}
	return AlignedMap{
		Map:           rekeyed,
		Sch:           newSch,
		Unpaired:      unpaired,
		UnpairedSch:   side.Sch,
		UnpairedCount: n,
		rekeyer:       rk,
	}, nil
}

// rekeyMap rekeys |srcMap| to |targetSch| via |rk|, placing rows with NULL,
// unmapped, or duplicate target keys into the returned unpaired map.
func rekeyMap(ctx context.Context, rk *durable.RowRekeyer, srcMap prolly.Map, targetSch schema.Schema) (prolly.Map, prolly.Map, error) {
	ns := srcMap.NodeStore()
	targetKD, targetVD := targetSch.GetMapDescriptors(ns)
	rekeyedEmpty, err := prolly.NewMapFromTuples(ctx, ns, targetKD, targetVD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	srcKD, srcVD := srcMap.Descriptors()
	unpairedEmpty, err := prolly.NewMapFromTuples(ctx, ns, srcKD, srcVD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}

	mut := rekeyedEmpty.Mutate()
	unpairedMut := unpairedEmpty.Mutate()
	shared := map[string]val.Tuple{}

	err = iterMap(ctx, srcMap, func(k, v val.Tuple) error {
		nk, err := rk.KeyTuple(ctx, k, v)
		if errors.Is(err, durable.ErrRekeyUnmappedMember) {
			return unpairedMut.Put(ctx, k, v)
		}
		if err != nil {
			return err
		}
		status, err := rk.TargetKeyStatus(ctx, mut, nk)
		if err != nil {
			return err
		}
		switch status {
		case durable.RekeyStatusNullKey:
			return unpairedMut.Put(ctx, k, v)
		case durable.RekeyStatusDuplicateKey:
			shared[string(nk)] = nk
			return unpairedMut.Put(ctx, k, v)
		}
		nv, err := rk.ValTuple(ctx, k, v)
		if err != nil {
			return err
		}
		return mut.Put(ctx, nk, nv)
	})
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}

	if len(shared) > 0 {
		for _, nk := range shared {
			if err = mut.Delete(ctx, nk); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
		}
		err = iterMap(ctx, srcMap, func(k, v val.Tuple) error {
			nk, err := rk.KeyTuple(ctx, k, v)
			if errors.Is(err, durable.ErrRekeyUnmappedMember) {
				return nil
			}
			if err != nil {
				return err
			}
			if _, ok := shared[string(nk)]; !ok {
				return nil
			}
			return unpairedMut.Put(ctx, k, v)
		})
		if err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
	}

	rekeyed, err := mut.Map(ctx)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	unpaired, err := unpairedMut.Map(ctx)
	return rekeyed, unpaired, err
}

func iterMap(ctx context.Context, m prolly.Map, cb func(k, v val.Tuple) error) error {
	iter, err := m.IterAll(ctx)
	if err != nil {
		return err
	}
	for {
		k, v, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err = cb(k, v); err != nil {
			return err
		}
	}
}

func unpairBoth(ctx context.Context, from, to AlignedMap) (AlignedMap, AlignedMap, error) {
	var err error
	if from, err = unpairMap(ctx, from); err != nil {
		return AlignedMap{}, AlignedMap{}, err
	}
	to, err = unpairMap(ctx, to)
	return from, to, err
}

func unpairMap(ctx context.Context, side AlignedMap) (AlignedMap, error) {
	n, err := side.Map.Count()
	if err != nil {
		return AlignedMap{}, err
	}
	keyDesc, valDesc := side.Map.Descriptors()
	empty, err := prolly.NewMapFromTuples(ctx, side.Map.NodeStore(), keyDesc, valDesc)
	if err != nil {
		return AlignedMap{}, err
	}
	return AlignedMap{
		Map:           empty,
		Sch:           side.Sch,
		Unpaired:      side.Map,
		UnpairedSch:   side.Sch,
		UnpairedCount: n,
		NoCommonKey:   true,
	}, nil
}

func alignIndexes(ctx context.Context, from, to durable.Index, fromSch, toSch schema.Schema) (AlignedMap, AlignedMap, error) {
	fromMap, err := durable.ProllyMapFromIndex(from)
	if err != nil {
		return AlignedMap{}, AlignedMap{}, err
	}
	toMap, err := durable.ProllyMapFromIndex(to)
	if err != nil {
		return AlignedMap{}, AlignedMap{}, err
	}
	return AlignPrimaryKeys(ctx, AlignedMap{Map: fromMap, Sch: fromSch}, AlignedMap{Map: toMap, Sch: toSch})
}

func unalignableError(fromSch, toSch schema.Schema) error {
	if from, to, ok := retypedKeyColumn(fromSch, toSch); ok {
		return fmt.Errorf("%w: column %s is %s on the from side and %s on the to side, so rows cannot be paired across the change",
			errPrimaryKeyTypeChanged, to.Name, from.TypeInfo.ToSqlType().String(), to.TypeInfo.ToSqlType().String())
	}
	return fmt.Errorf("%w from %s to %s, and neither side has every column of the other's primary key with the same type",
		ErrPrimaryKeySetChanged, primaryKeyString(fromSch), primaryKeyString(toSch))
}

func retypedKeyColumn(fromSch, toSch schema.Schema) (schema.Column, schema.Column, bool) {
	fromCols := fromSch.GetAllCols()
	for _, to := range toSch.GetPKCols().GetColumns() {
		from, ok := fromCols.GetByTag(to.Tag)
		if !ok {
			from, ok = fromCols.GetByNameCaseInsensitive(to.Name)
		}
		if ok && !from.TypeInfo.ToSqlType().Equals(to.TypeInfo.ToSqlType()) {
			return from, to, true
		}
	}
	return schema.Column{}, schema.Column{}, false
}

func isEmptySchema(sch schema.Schema) bool {
	return sch == nil || sch.GetAllCols().Size() == 0
}

func primaryKeyString(sch schema.Schema) string {
	return "(" + strings.Join(sch.GetPKCols().GetColumnNames(), ", ") + ")"
}
