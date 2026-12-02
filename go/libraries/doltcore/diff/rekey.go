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

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/val"
)

// ErrPrimaryKeySetChanged aliases [schema.ErrPrimaryKeySetChanged].
var ErrPrimaryKeySetChanged = schema.ErrPrimaryKeySetChanged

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

// RekeyedIndexes holds two primary indexes aligned onto a common primary key,
// along with any rows that could not be matched.
type RekeyedIndexes struct {
	From, To                   durable.Index
	FromUnmatched, ToUnmatched durable.Index
	FromSch, ToSch             schema.Schema
	Unmatched                  UnmatchedFlags
}

// hasDataChanged reports whether the rekeyed row data in |r| differs.
//
// Any unmatched row counts as a data change; otherwise it compares the root
// hashes of [RekeyedIndexes.From] and [RekeyedIndexes.To], treating a nil
// index as empty.
func (r RekeyedIndexes) hasDataChanged() (bool, error) {
	if r.FromUnmatched != nil || r.ToUnmatched != nil {
		return true, nil
	}
	if r.From == nil && r.To == nil {
		return false, nil
	}
	if r.From == nil {
		empty, err := r.To.Empty()
		return !empty, err
	}
	if r.To == nil {
		empty, err := r.From.Empty()
		return !empty, err
	}
	fromMap, err := durable.ProllyMapFromIndex(r.From)
	if err != nil {
		return false, err
	}
	toMap, err := durable.ProllyMapFromIndex(r.To)
	if err != nil {
		return false, err
	}
	return !fromMap.HashOf().Equal(toMap.HashOf()), nil
}

// CheckRekeyable reports whether |fromSch| and |toSch| can be diffed without
// an unsupported primary key change error.
func CheckRekeyable(fromSch, toSch schema.Schema) error {
	if schema.ComparePrimaryKeys(fromSch, toSch) != schema.PrimaryKeysDiffer {
		return nil
	}
	if schema.IsKeyless(fromSch) || schema.IsKeyless(toSch) {
		return nil
	}
	_, _, _, err := schema.PlanCommonPrimaryKey(fromSch, toSch, diffRekeyOpts)
	return err
}

// RekeyPrimaryIndexes aligns |from| and |to| onto a common primary key via
// [schema.PlanCommonPrimaryKey], [rekeyMap], and [unmatchedPrimaryIndexes].
//
// Prolly diffs walk both primary indexes in primary-key order, so differing
// key layouts must be aligned before diffing. Callers should read matched rows
// using [RekeyedIndexes.FromSch] and [RekeyedIndexes.ToSch], and unmatched
// rows using the original schemas.
func RekeyPrimaryIndexes(ctx context.Context, from, to durable.Index, fromSch, toSch schema.Schema) (RekeyedIndexes, error) {
	if schema.ComparePrimaryKeys(fromSch, toSch) != schema.PrimaryKeysDiffer {
		return RekeyedIndexes{From: from, To: to, FromSch: fromSch, ToSch: toSch}, nil
	}
	if schema.IsKeyless(fromSch) || schema.IsKeyless(toSch) {
		return unmatchedPrimaryIndexes(from, to, fromSch, toSch)
	}

	fromPlan, toPlan, ok, err := schema.PlanCommonPrimaryKey(fromSch, toSch, diffRekeyOpts)
	if err != nil {
		return RekeyedIndexes{}, err
	}
	if !ok {
		return unmatchedPrimaryIndexes(from, to, fromSch, toSch)
	}

	res := RekeyedIndexes{From: from, To: to, FromSch: fromSch, ToSch: toSch}
	if fromPlan.Target() != nil {
		if res.From, res.FromUnmatched, err = rekeyMap(ctx, from, fromPlan); err != nil {
			return RekeyedIndexes{}, err
		}
		res.FromSch = fromPlan.Target()
	}
	if toPlan.Target() != nil {
		if res.To, res.ToUnmatched, err = rekeyMap(ctx, to, toPlan); err != nil {
			return RekeyedIndexes{}, err
		}
		res.ToSch = toPlan.Target()
	}
	if res.FromUnmatched != nil || res.ToUnmatched != nil {
		res.Unmatched = UnmatchedKeyConflict
	}
	return res, nil
}

// unmatchedPrimaryIndexes returns |from| and |to| directly as unmatched sides
// when their primary keys are disjoint or either schema is keyless, setting
// [UnmatchedDisjointKeys] if both sides contain rows.
func unmatchedPrimaryIndexes(from, to durable.Index, fromSch, toSch schema.Schema) (RekeyedIndexes, error) {
	fromEmpty, err := from.Empty()
	if err != nil {
		return RekeyedIndexes{}, err
	}
	toEmpty, err := to.Empty()
	if err != nil {
		return RekeyedIndexes{}, err
	}
	res := RekeyedIndexes{FromSch: fromSch, ToSch: toSch}
	if !fromEmpty {
		res.FromUnmatched = from
	}
	if !toEmpty {
		res.ToUnmatched = to
	}
	if !fromEmpty && !toEmpty {
		res.Unmatched = UnmatchedDisjointKeys
	}
	return res, nil
}

// rekeyMap partitions |idx| into a rekeyed index under |plan| and a non-empty
// unmatched index (nil when empty) for rows with NULL or duplicate target keys,
// delegating collision eviction to [unmatchDuplicateKey].
func rekeyMap(ctx context.Context, idx durable.Index, plan schema.RekeyPlan) (durable.Index, durable.Index, error) {
	srcMap, err := durable.ProllyMapFromIndex(idx)
	if err != nil {
		return nil, nil, err
	}
	ns := srcMap.NodeStore()
	rrk, ok := durable.NewRowRekeyer(ns, plan)
	if !ok {
		return nil, nil, fmt.Errorf("internal error: could not build row rekeyer for plan")
	}
	targetKD, targetVD := plan.Target().GetMapDescriptors(ns)
	srcKD, srcVD := srcMap.Descriptors()

	mutMap, err := prolly.NewEmptyMutableMap(ctx, ns, targetKD, targetVD)
	if err != nil {
		return nil, nil, err
	}
	unmatchedMut, err := prolly.NewEmptyMutableMap(ctx, ns, srcKD, srcVD)
	if err != nil {
		return nil, nil, err
	}
	// dupMut and firstMut use targetKD's comparator so collated or normalized
	// keys (such as 'A' and 'a' under _ai_ci) match the same way mutMap does.
	dupMut, err := prolly.NewEmptyMutableMap(ctx, ns, targetKD, val.NewTupleDescriptor())
	if err != nil {
		return nil, nil, err
	}
	firstMut, err := prolly.NewEmptyMutableMap(ctx, ns, targetKD, srcKD)
	if err != nil {
		return nil, nil, err
	}

	iter, err := srcMap.IterAll(ctx)
	if err != nil {
		return nil, nil, err
	}
	for i := 0; ; i++ {
		if i&255 == 0 && ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		srcKey, srcVal, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, nil, err
		}
		targetKey, err := rrk.KeyTuple(ctx, srcKey, srcVal)
		if err != nil {
			return nil, nil, err
		}
		// Check TargetKeyStatus before probing dupMut so NULL target keys are
		// filtered before any non-nullable targetKD comparator runs.
		status, err := rrk.TargetKeyStatus(ctx, mutMap, targetKey)
		if err != nil {
			return nil, nil, err
		}
		switch status {
		case durable.RekeyStatusNullKey:
			if err = unmatchedMut.Put(ctx, srcKey, srcVal); err != nil {
				return nil, nil, err
			}
		case durable.RekeyStatusDuplicateKey:
			if err = unmatchDuplicateKey(ctx, srcMap, mutMap, unmatchedMut, dupMut, firstMut, targetKey); err != nil {
				return nil, nil, err
			}
			if err = unmatchedMut.Put(ctx, srcKey, srcVal); err != nil {
				return nil, nil, err
			}
		case durable.RekeyStatusOK:
			if dup, err := dupMut.Has(ctx, targetKey); err != nil {
				return nil, nil, err
			} else if dup {
				if err = unmatchedMut.Put(ctx, srcKey, srcVal); err != nil {
					return nil, nil, err
				}
				continue
			}
			targetVal, err := rrk.ValTuple(ctx, srcKey, srcVal)
			if err != nil {
				return nil, nil, err
			}
			if err = firstMut.Put(ctx, targetKey, srcKey); err != nil {
				return nil, nil, err
			}
			if err = mutMap.Put(ctx, targetKey, targetVal); err != nil {
				return nil, nil, err
			}
		}
	}

	rekeyed, err := mutMap.Map(ctx)
	if err != nil {
		return nil, nil, err
	}
	unmatched, err := unmatchedMut.Map(ctx)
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
