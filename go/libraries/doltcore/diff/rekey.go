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

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/val"
)

// ErrPrimaryKeySetChanged reports that two table schemas cannot be rekeyed to
// a common primary key.
var ErrPrimaryKeySetChanged = errors.New("primary key set changed")

// UnmatchedFlags reports why rows could not be matched across a primary key
// change. Callers map non-zero flags to SQL warnings.
type UnmatchedFlags uint8

const (
	// UnmatchedNone reports that every row was matched cleanly.
	UnmatchedNone UnmatchedFlags = 0
	// UnmatchedKeyConflict reports rows with NULL or colliding values in the
	// common primary key.
	UnmatchedKeyConflict UnmatchedFlags = 1 << 0
	// UnmatchedDisjointKeys reports schemas that share no primary key column.
	UnmatchedDisjointKeys UnmatchedFlags = 1 << 1
)

// Has reports whether |f| includes |flag|.
func (f UnmatchedFlags) Has(flag UnmatchedFlags) bool {
	return f&flag != 0
}

var diffRekeyOpts = schema.RekeyOptions{
	NameResolution:   true,
	PrimaryIndexOnly: true,
}

// rekeyIndexes rekeys |from| and |to| onto a common primary key when their
// primary keys differ, returning any rows with NULL, duplicate, or disjoint
// keys in |fromUnmatched| and |toUnmatched| (nil when empty).
//
// When no common primary key exists, |rekeyedFrom| and |rekeyedTo| are both
// nil and all rows are returned as unmatched.
func rekeyIndexes(ctx context.Context, from, to durable.Index, fromSch, toSch schema.Schema) (
	rekeyedFrom, rekeyedTo, fromUnmatched, toUnmatched durable.Index,
	rekeyedFromSch, rekeyedToSch schema.Schema,
	unmatched UnmatchedFlags,
	err error,
) {
	if schema.ComparePrimaryKeys(fromSch, toSch) != schema.PrimaryKeysDiffer {
		return from, to, nil, nil, fromSch, toSch, UnmatchedNone, nil
	}
	if schema.IsKeyless(fromSch) || schema.IsKeyless(toSch) {
		return disjointIndexes(from, to, fromSch, toSch)
	}

	fromPlan, toPlan, ok, err := planRekey(fromSch, toSch)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, UnmatchedNone, err
	}
	if !ok {
		return disjointIndexes(from, to, fromSch, toSch)
	}
	if fromPlan.Target() != nil {
		if from, fromUnmatched, err = rekeyIndex(ctx, from, fromPlan); err != nil {
			return nil, nil, nil, nil, nil, nil, UnmatchedNone, err
		}
		fromSch = fromPlan.Target()
	}
	if toPlan.Target() != nil {
		if to, toUnmatched, err = rekeyIndex(ctx, to, toPlan); err != nil {
			return nil, nil, nil, nil, nil, nil, UnmatchedNone, err
		}
		toSch = toPlan.Target()
	}
	if fromUnmatched != nil || toUnmatched != nil {
		unmatched = UnmatchedKeyConflict
	}
	return from, to, fromUnmatched, toUnmatched, fromSch, toSch, unmatched, nil
}

// planRekey chooses the minimal rekey plan(s) to put |fromSch| and |toSch| on
// a common primary key: target's full PK, source's full PK, or a shared PK
// subset. A zero plan leaves that side untouched; ok is false when the primary
// keys are disjoint.
func planRekey(fromSch, toSch schema.Schema) (fromPlan, toPlan schema.RekeyPlan, ok bool, err error) {
	if plan, ok, err := schema.NewRekeyPlan(fromSch, toSch, diffRekeyOpts); err != nil || ok {
		return plan, schema.RekeyPlan{}, ok, err
	}
	if plan, ok, err := schema.NewRekeyPlan(toSch, fromSch, diffRekeyOpts); err != nil || ok {
		return schema.RekeyPlan{}, plan, ok, err
	}
	keySch, err := sharedPrimaryKey(fromSch, toSch)
	if err != nil || keySch == nil {
		return schema.RekeyPlan{}, schema.RekeyPlan{}, false, err
	}
	fromPlan, ok, err = schema.NewRekeyPlan(fromSch, keySch, diffRekeyOpts)
	if err != nil || !ok {
		return schema.RekeyPlan{}, schema.RekeyPlan{}, false, err
	}
	toPlan, ok, err = schema.NewRekeyPlan(toSch, keySch, diffRekeyOpts)
	if err != nil || !ok {
		return schema.RekeyPlan{}, schema.RekeyPlan{}, false, err
	}
	return fromPlan, toPlan, true, nil
}

func disjointIndexes(from, to durable.Index, fromSch, toSch schema.Schema) (
	durable.Index, durable.Index, durable.Index, durable.Index,
	schema.Schema, schema.Schema, UnmatchedFlags, error,
) {
	fromEmpty, err := from.Empty()
	if err != nil {
		return nil, nil, nil, nil, nil, nil, UnmatchedNone, err
	}
	toEmpty, err := to.Empty()
	if err != nil {
		return nil, nil, nil, nil, nil, nil, UnmatchedNone, err
	}
	var fromUnmatched, toUnmatched durable.Index
	var unmatched UnmatchedFlags
	if !fromEmpty {
		fromUnmatched = from
	}
	if !toEmpty {
		toUnmatched = to
	}
	if !fromEmpty && !toEmpty {
		unmatched = UnmatchedDisjointKeys
	}
	return nil, nil, fromUnmatched, toUnmatched, fromSch, toSch, unmatched, nil
}

func rekeyIndex(ctx context.Context, idx durable.Index, plan schema.RekeyPlan) (durable.Index, durable.Index, error) {
	srcMap, err := durable.ProllyMapFromIndex(idx)
	if err != nil {
		return nil, nil, err
	}
	rekeyed, unmatched, err := rekeyMap(ctx, srcMap, plan)
	if err != nil {
		return nil, nil, err
	}
	var unmatchedIdx durable.Index
	if n, err := unmatched.Count(); err != nil {
		return nil, nil, err
	} else if n > 0 {
		unmatchedIdx = durable.IndexFromProllyMap(unmatched)
	}
	return durable.IndexFromProllyMap(rekeyed), unmatchedIdx, nil
}

// rekeyMap rebuilds srcMap under plan.Target()'s primary key using
// srcMap.NodeStore().
//
// Unlike merge.rekeyMap, diff uses a non-strict policy: rows with a NULL or
// colliding target key are stashed in the unmatched map so callers can still
// report them as removed or added with a warning.
func rekeyMap(ctx context.Context, srcMap prolly.Map, plan schema.RekeyPlan) (prolly.Map, prolly.Map, error) {
	ns := srcMap.NodeStore()
	rrk, ok := durable.NewRowRekeyer(ns, plan)
	if !ok {
		return prolly.Map{}, prolly.Map{}, fmt.Errorf("internal error: could not build row rekeyer for plan")
	}
	targetKD, targetVD := plan.Target().GetMapDescriptors(ns)
	rekeyedEmpty, err := prolly.NewMapFromTuples(ctx, ns, targetKD, targetVD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	srcKD, srcVD := srcMap.Descriptors()
	unmatchedEmpty, err := prolly.NewMapFromTuples(ctx, ns, srcKD, srcVD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	dupEmpty, err := prolly.NewMapFromTuples(ctx, ns, targetKD, val.NewTupleDescriptor())
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	firstEmpty, err := prolly.NewMapFromTuples(ctx, ns, targetKD, srcKD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}

	mutMap := rekeyedEmpty.Mutate()
	unmatchedMut := unmatchedEmpty.Mutate()
	// dupMut and firstMut use targetKD's comparator so collated or normalized
	// keys (such as 'A' and 'a' under _ai_ci) match the same way mutMap does.
	dupMut := dupEmpty.Mutate()
	firstMut := firstEmpty.Mutate()

	iter, err := srcMap.IterAll(ctx)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	for i := 0; ; i++ {
		if i&255 == 0 {
			if err = ctx.Err(); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
		}
		srcKeyTuple, srcValTuple, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
		targetKeyTuple, err := rrk.KeyTuple(ctx, srcKeyTuple, srcValTuple)
		if err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
		dup, err := dupMut.Has(ctx, targetKeyTuple)
		if err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
		if dup {
			if err = unmatchedMut.Put(ctx, srcKeyTuple, srcValTuple); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			continue
		}
		status, err := rrk.TargetKeyStatus(ctx, mutMap, targetKeyTuple)
		if err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
		switch status {
		case durable.RekeyStatusNullKey:
			if err = unmatchedMut.Put(ctx, srcKeyTuple, srcValTuple); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			continue
		case durable.RekeyStatusDuplicateKey:
			if err = dupMut.Put(ctx, targetKeyTuple, val.EmptyTuple); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			if err = mutMap.Delete(ctx, targetKeyTuple); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			var firstKey val.Tuple
			if err = firstMut.Get(ctx, targetKeyTuple, func(_, fk val.Tuple) error {
				firstKey = append(val.Tuple(nil), fk...)
				return nil
			}); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			if firstKey == nil {
				return prolly.Map{}, prolly.Map{}, fmt.Errorf("internal error: missing first colliding key during rekey")
			}
			if err = firstMut.Delete(ctx, targetKeyTuple); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			if err = srcMap.Get(ctx, firstKey, func(fk, fv val.Tuple) error {
				if fk == nil {
					return nil
				}
				return unmatchedMut.Put(ctx, fk, fv)
			}); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			if err = unmatchedMut.Put(ctx, srcKeyTuple, srcValTuple); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			continue
		}
		targetValTuple, err := rrk.ValTuple(ctx, srcKeyTuple, srcValTuple)
		if err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
		if err = firstMut.Put(ctx, targetKeyTuple, srcKeyTuple); err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
		if err = mutMap.Put(ctx, targetKeyTuple, targetValTuple); err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
	}

	rekeyed, err := mutMap.Map(ctx)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	unmatched, err := unmatchedMut.Map(ctx)
	return rekeyed, unmatched, err
}

func sharedPrimaryKey(fromSch, toSch schema.Schema) (schema.Schema, error) {
	fromCols, toCols := fromSch.GetAllCols(), toSch.GetAllCols()
	var tags []uint64
	for _, tc := range toSch.GetPKCols().GetColumns() {
		idx, ok := schema.SourceColumnIndex(fromCols, toCols, tc, diffRekeyOpts)
		if !ok {
			continue
		}
		sc := fromCols.GetByIndex(idx)
		if sc.Virtual || tc.Virtual || !schema.IsBinaryCoercible(sc, tc) {
			return nil, fmt.Errorf("%w: column %s is %s on the from side and %s on the to side, so rows cannot be paired across the change",
				ErrPrimaryKeySetChanged, tc.Name, sc.TypeInfo.ToSqlType().String(), tc.TypeInfo.ToSqlType().String())
		}
		tags = append(tags, tc.Tag)
	}
	if len(tags) == 0 {
		for _, sc := range fromSch.GetPKCols().GetColumns() {
			idx, ok := schema.SourceColumnIndex(toCols, fromCols, sc, diffRekeyOpts)
			if !ok {
				continue
			}
			tc := toCols.GetByIndex(idx)
			if sc.Virtual || tc.Virtual || !schema.IsBinaryCoercible(sc, tc) {
				return nil, fmt.Errorf("%w: column %s is %s on the from side and %s on the to side, so rows cannot be paired across the change",
					ErrPrimaryKeySetChanged, sc.Name, sc.TypeInfo.ToSqlType().String(), tc.TypeInfo.ToSqlType().String())
			}
		}
		return nil, nil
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
	return schema.NewSchema(allCols, ordinals, toSch.GetCollation(), nil, nil)
}
