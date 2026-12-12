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

// ErrPrimaryKeySetChanged reports that two table schemas cannot be rekeyed
// onto the same primary key.
var ErrPrimaryKeySetChanged = errors.New("primary key set changed")

// UnmatchedFlags reports why rows could not be matched across a primary key
// change.
type UnmatchedFlags uint8

const (
	// UnmatchedKeyConflict reports NULL or colliding target key values.
	UnmatchedKeyConflict UnmatchedFlags = 1 << iota
	// UnmatchedDisjointKeys reports schemas that share no primary key column.
	UnmatchedDisjointKeys

	// UnmatchedNone reports that every row was matched cleanly.
	UnmatchedNone UnmatchedFlags = 0
)

// Has reports whether |f| includes |flag|.
func (f UnmatchedFlags) Has(flag UnmatchedFlags) bool {
	return f&flag != 0
}

var diffRekeyOpts = schema.RekeyOptions{
	MatchColumnNames:       true,
	IgnoreSecondaryIndexes: true,
}

// HasRekeyedDataChanged reports whether |td|'s row data changed across a
// primary key change by rekeying both sides onto one primary key and comparing
// their prolly map hashes.
//
// A primary key change alone alters the raw row-map hash even when no row data
// changed, so callers that need an accurate data-change flag across key
// changes call this instead of relying on [TableDelta.HasDataChanged]. Returns
// non-zero [UnmatchedFlags] when rows could not be matched, or
// [ErrPrimaryKeySetChanged] when a shared key column changed to an
// incompatible type.
func (td TableDelta) HasRekeyedDataChanged(ctx context.Context) (changed bool, unmatched UnmatchedFlags, err error) {
	if td.FromTable == nil || td.ToTable == nil || schema.ComparePrimaryKeys(td.FromSch, td.ToSch) != schema.PrimaryKeysDiffer {
		changed, err = td.HasDataChanged(ctx)
		return changed, UnmatchedNone, err
	}

	fromRows, toRows, err := td.GetRowData(ctx)
	if err != nil {
		return false, UnmatchedNone, err
	}
	fromEmpty, err := fromRows.Empty()
	if err != nil {
		return false, UnmatchedNone, err
	}
	toEmpty, err := toRows.Empty()
	if err != nil {
		return false, UnmatchedNone, err
	}
	if fromEmpty && toEmpty {
		return false, UnmatchedNone, nil
	}

	rekeyedFrom, rekeyedTo, fromUnmatched, toUnmatched, _, _, unmatched, err := rekeyPrimaryIndexes(ctx, fromRows, toRows, td.FromSch, td.ToSch)
	if err != nil {
		return false, UnmatchedNone, err
	}
	if fromUnmatched != nil || toUnmatched != nil {
		return true, unmatched, nil
	}
	fromMap, err := durable.ProllyMapFromIndex(rekeyedFrom)
	if err != nil {
		return false, UnmatchedNone, err
	}
	toMap, err := durable.ProllyMapFromIndex(rekeyedTo)
	if err != nil {
		return false, UnmatchedNone, err
	}
	return !fromMap.HashOf().Equal(toMap.HashOf()), UnmatchedNone, nil
}

// rekeyPrimaryIndexes rekeys the two primary indexes (clustered row maps)
// |from| and |to| onto the same primary key when |fromSch| and |toSch| have
// different primary keys, returning rows with NULL, duplicate, or disjoint
// keys in |fromUnmatched| and |toUnmatched| (nil when empty).
//
// Prolly-tree diffs walk both primary indexes in primary-key order, so two
// revisions with different primary keys cannot be compared until both maps
// share a key layout. When no shared key can be derived, |rekeyedFrom| and
// |rekeyedTo| are both nil and all rows are returned as unmatched.
func rekeyPrimaryIndexes(ctx context.Context, from, to durable.Index, fromSch, toSch schema.Schema) (
	rekeyedFrom, rekeyedTo, fromUnmatched, toUnmatched durable.Index,
	rekeyedFromSch, rekeyedToSch schema.Schema,
	unmatched UnmatchedFlags,
	err error,
) {
	if schema.ComparePrimaryKeys(fromSch, toSch) != schema.PrimaryKeysDiffer {
		return from, to, nil, nil, fromSch, toSch, UnmatchedNone, nil
	}
	if schema.IsKeyless(fromSch) || schema.IsKeyless(toSch) {
		return unmatchedPrimaryIndexes(from, to, fromSch, toSch)
	}

	fromPlan, toPlan, ok, err := rekeyPlans(fromSch, toSch)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, UnmatchedNone, err
	}
	if !ok {
		return unmatchedPrimaryIndexes(from, to, fromSch, toSch)
	}
	if fromPlan.Target() != nil {
		if from, fromUnmatched, err = rekeyPrimaryIndex(ctx, from, fromPlan); err != nil {
			return nil, nil, nil, nil, nil, nil, UnmatchedNone, err
		}
		fromSch = fromPlan.Target()
	}
	if toPlan.Target() != nil {
		if to, toUnmatched, err = rekeyPrimaryIndex(ctx, to, toPlan); err != nil {
			return nil, nil, nil, nil, nil, nil, UnmatchedNone, err
		}
		toSch = toPlan.Target()
	}
	if fromUnmatched != nil || toUnmatched != nil {
		unmatched = UnmatchedKeyConflict
	}
	return from, to, fromUnmatched, toUnmatched, fromSch, toSch, unmatched, nil
}

// rekeyPlans chooses the minimal pair of [schema.RekeyPlan] values that put
// |fromSch| and |toSch| on one primary key. A zero plan leaves that side
// untouched, and ok is false when the keys are disjoint.
//
// Preferring |toSch|'s full primary key and then |fromSch|'s full primary key
// avoids rewriting the other revision, keeping the work to a single map scan
// and preserving full key uniqueness.
//
// When neither revision contains the other's full key, falling back to
// [primaryKeySubsetSchema] still matches rows with unique values on the shared
// key columns instead of reporting the entire table as deleted and added.
func rekeyPlans(fromSch, toSch schema.Schema) (fromPlan, toPlan schema.RekeyPlan, ok bool, err error) {
	if plan, ok, err := schema.NewRekeyPlan(fromSch, toSch, diffRekeyOpts); err != nil || ok {
		return plan, schema.RekeyPlan{}, ok, err
	}
	if plan, ok, err := schema.NewRekeyPlan(toSch, fromSch, diffRekeyOpts); err != nil || ok {
		return schema.RekeyPlan{}, plan, ok, err
	}
	keySch, err := primaryKeySubsetSchema(fromSch, toSch)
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

// unmatchedPrimaryIndexes returns |from| and |to| directly as unmatched sides
// when their primary keys are disjoint or either schema is keyless, setting
// [UnmatchedDisjointKeys] if both sides contain rows.
//
// Skipping rekeying avoids scanning either map when no column can pair rows
// across the change.
func unmatchedPrimaryIndexes(from, to durable.Index, fromSch, toSch schema.Schema) (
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

// rekeyPrimaryIndex unwraps |idx|, rebuilds its row map via [rekeyMap] using
// |plan|, and wraps the rekeyed and non-empty unmatched maps back into
// [durable.Index] values.
func rekeyPrimaryIndex(ctx context.Context, idx durable.Index, plan schema.RekeyPlan) (durable.Index, durable.Index, error) {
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

// rekeyMap partitions |srcMap| into a rekeyed map under |plan|.Target()'s
// primary key and an unmatched map retaining original source rows that could
// not be assigned a unique, non-NULL target key.
//
// Diffs are read-only and must still produce accurate counts when an older
// revision contains NULL or duplicate values in a column only later promoted
// into the primary key. Instead of aborting on those rows, rekeyMap moves them
// into the unmatched map so callers count them as pure removals or additions.
func rekeyMap(ctx context.Context, srcMap prolly.Map, plan schema.RekeyPlan) (prolly.Map, prolly.Map, error) {
	ns := srcMap.NodeStore()
	rrk, ok := durable.NewRowRekeyer(ns, plan)
	if !ok {
		return prolly.Map{}, prolly.Map{}, fmt.Errorf("internal error: could not build row rekeyer for plan")
	}
	targetKD, targetVD := plan.Target().GetMapDescriptors(ns)
	srcKD, srcVD := srcMap.Descriptors()

	mutMap, err := prolly.NewEmptyMutableMap(ctx, ns, targetKD, targetVD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	unmatchedMut, err := prolly.NewEmptyMutableMap(ctx, ns, srcKD, srcVD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	// dupMut and firstMut use targetKD's comparator so collated or normalized
	// keys (such as 'A' and 'a' under _ai_ci) match the same way mutMap does.
	dupMut, err := prolly.NewEmptyMutableMap(ctx, ns, targetKD, val.NewTupleDescriptor())
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	firstMut, err := prolly.NewEmptyMutableMap(ctx, ns, targetKD, srcKD)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}

	iter, err := srcMap.IterAll(ctx)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	for i := 0; ; i++ {
		if i&255 == 0 && ctx.Err() != nil {
			return prolly.Map{}, prolly.Map{}, ctx.Err()
		}
		srcKey, srcVal, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
		targetKey, err := rrk.KeyTuple(ctx, srcKey, srcVal)
		if err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
		if dup, err := dupMut.Has(ctx, targetKey); err != nil {
			return prolly.Map{}, prolly.Map{}, err
		} else if dup {
			if err = unmatchedMut.Put(ctx, srcKey, srcVal); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			continue
		}
		status, err := rrk.TargetKeyStatus(ctx, mutMap, targetKey)
		if err != nil {
			return prolly.Map{}, prolly.Map{}, err
		}
		switch status {
		case durable.RekeyStatusNullKey:
			if err = unmatchedMut.Put(ctx, srcKey, srcVal); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
		case durable.RekeyStatusDuplicateKey:
			if err = unmatchDuplicateKey(ctx, srcMap, mutMap, unmatchedMut, dupMut, firstMut, targetKey); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			if err = unmatchedMut.Put(ctx, srcKey, srcVal); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
		case durable.RekeyStatusOK:
			targetVal, err := rrk.ValTuple(ctx, srcKey, srcVal)
			if err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			if err = firstMut.Put(ctx, targetKey, srcKey); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
			if err = mutMap.Put(ctx, targetKey, targetVal); err != nil {
				return prolly.Map{}, prolly.Map{}, err
			}
		}
	}

	rekeyed, err := mutMap.Map(ctx)
	if err != nil {
		return prolly.Map{}, prolly.Map{}, err
	}
	unmatched, err := unmatchedMut.Map(ctx)
	return rekeyed, unmatched, err
}

// unmatchDuplicateKey records |targetKey| in |dupMut|, deletes the first
// colliding row from |mutMap|, and moves that original row from |srcMap| into
// |unmatchedMut|.
//
// Leaving the first row in |mutMap| would arbitrarily pair one of the
// colliding rows against the other revision based on scan order. Evicting it
// makes every row with |targetKey| unmatched and runs at most once per
// colliding key.
func unmatchDuplicateKey(
	ctx context.Context,
	srcMap prolly.Map,
	mutMap, unmatchedMut, dupMut, firstMut *prolly.MutableMap,
	targetKey val.Tuple,
) error {
	if err := dupMut.Put(ctx, targetKey, val.EmptyTuple); err != nil {
		return err
	}
	if err := mutMap.Delete(ctx, targetKey); err != nil {
		return err
	}
	var firstKey val.Tuple
	if err := firstMut.Get(ctx, targetKey, func(_, fk val.Tuple) error {
		firstKey = append(val.Tuple(nil), fk...)
		return nil
	}); err != nil {
		return err
	}
	if firstKey == nil {
		return fmt.Errorf("internal error: missing first colliding key during rekey")
	}
	if err := firstMut.Delete(ctx, targetKey); err != nil {
		return err
	}
	return srcMap.Get(ctx, firstKey, func(fk, fv val.Tuple) error {
		if fk == nil {
			return nil
		}
		return unmatchedMut.Put(ctx, fk, fv)
	})
}

// primaryKeySubsetSchema returns a schema keyed by the binary-coercible subset
// of |toSch|'s primary key columns present in |fromSch|, nil when no such
// column exists, or [ErrPrimaryKeySetChanged] when a matching key column
// changed to an incompatible type.
//
// When neither revision contains the other's full primary key (for example
// PK(a, b) changed to PK(a, c)), rekeying both sides onto the shared subset
// still pairs rows with unique values on those columns while routing colliding
// rows to unmatched.
func primaryKeySubsetSchema(fromSch, toSch schema.Schema) (schema.Schema, error) {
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
