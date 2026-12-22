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
	"github.com/dolthub/dolt/go/store/prolly/message"
	"github.com/dolthub/dolt/go/store/prolly/sort"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/util/tempfiles"
	"github.com/dolthub/dolt/go/store/val"
)

// ErrPrimaryKeySetChanged aliases [schema.ErrPrimaryKeySetChanged].
var ErrPrimaryKeySetChanged = schema.ErrPrimaryKeySetChanged

// UnmatchedFlags reports why rows could not be matched on a primary key change.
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
// along with any rows that could not be matched. Callers should call
// [RekeyedIndexes.Close] when finished reading the rekeyed indexes so any
// temporary spill files are removed promptly.
type RekeyedIndexes struct {
	From, To                   durable.Index
	FromUnmatched, ToUnmatched durable.Index
	FromSch, ToSch             schema.Schema
	Unmatched                  UnmatchedFlags

	closer io.Closer
}

var _ io.Closer = RekeyedIndexes{}

// Close releases temporary resources owned by any rekeyed indexes in |r|.
func (r RekeyedIndexes) Close() error {
	if r.closer == nil {
		return nil
	}
	return r.closer.Close()
}

var errDiffFound = errors.New("diff found")

// Equal reports whether both sides of |r| contain identical row data.
//
// Any unmatched row makes the sides unequal. Otherwise it returns true on
// equal root hashes, falling back to a logical diff when hashes differ so rows
// whose adaptive encodings differ (inline vs out-of-band) still compare equal.
func (r RekeyedIndexes) Equal(ctx context.Context) (bool, error) {
	if r.FromUnmatched != nil || r.ToUnmatched != nil {
		return false, nil
	}
	if r.From == nil && r.To == nil {
		return true, nil
	}
	if r.From == nil {
		return r.To.Empty()
	}
	if r.To == nil {
		return r.From.Empty()
	}
	fromHash, err := r.From.HashOf()
	if err != nil {
		return false, err
	}
	toHash, err := r.To.HashOf()
	if err != nil {
		return false, err
	}
	if fromHash.Equal(toHash) {
		return true, nil
	}
	return indexesLogicallyEqual(ctx, r.From, r.To)
}

func indexesLogicallyEqual(ctx context.Context, from, to durable.Index) (bool, error) {
	fromMap, err := durable.ProllyMapFromIndex(from)
	if err != nil {
		return false, err
	}
	toMap, err := durable.ProllyMapFromIndex(to)
	if err != nil {
		return false, err
	}
	err = prolly.DiffMaps(ctx, fromMap, toMap, false, func(context.Context, tree.Diff) error {
		return errDiffFound
	})
	if errors.Is(err, errDiffFound) {
		return false, nil
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	return true, nil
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

	fromMap, err := durable.ProllyMapFromIndex(from)
	if err != nil {
		return RekeyedIndexes{}, err
	}
	// Share one overlay across both sides so tuple comparators on either side
	// can read out-of-band adaptive chunks written while rekeying the other.
	overlay := tree.NewOverlayNodeStore(fromMap.NodeStore())
	res := RekeyedIndexes{FromSch: fromSch, ToSch: toSch, closer: overlay}
	if fromPlan.Target() != nil {
		if res.From, res.FromUnmatched, err = rekeyMap(ctx, overlay, from, fromPlan); err != nil {
			_ = overlay.Close()
			return RekeyedIndexes{}, err
		}
		res.FromSch = fromPlan.Target()
	} else if res.From, err = wrapIndexNodeStore(from, fromSch, overlay); err != nil {
		_ = overlay.Close()
		return RekeyedIndexes{}, err
	}
	if toPlan.Target() != nil {
		if res.To, res.ToUnmatched, err = rekeyMap(ctx, overlay, to, toPlan); err != nil {
			_ = overlay.Close()
			return RekeyedIndexes{}, err
		}
		res.ToSch = toPlan.Target()
	} else if res.To, err = wrapIndexNodeStore(to, toSch, overlay); err != nil {
		_ = overlay.Close()
		return RekeyedIndexes{}, err
	}
	if res.FromUnmatched != nil || res.ToUnmatched != nil {
		res.Unmatched = UnmatchedKeyConflict
	}
	return res, nil
}

func wrapIndexNodeStore(idx durable.Index, sch schema.Schema, ns tree.NodeStore) (durable.Index, error) {
	m, err := durable.ProllyMapFromIndex(idx)
	if err != nil {
		return nil, err
	}
	kd, vd := sch.GetMapDescriptors(ns)
	return durable.IndexFromProllyMap(prolly.NewMap(m.Node(), ns, kd, vd)), nil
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

const (
	// cancelCheckInterval amortizes ctx.Err checks across row iterations.
	cancelCheckInterval = 256
	// rekeySortBatchSize bounds the in-memory batch size before spilling to disk.
	rekeySortBatchSize = 32 * 1024 * 1024
	// rekeySortFileMax caps concurrent open spill files during k-way merge sort.
	rekeySortFileMax = 128
)

// rekeyMap partitions |idx| into a rekeyed index under |plan| and a non-empty
// unmatched index (nil when empty) for rows with NULL or duplicate target keys.
//
// Order-preserving plans stream directly into a prolly chunker in O(N). General
// plans presort via [sort.NewTupleRowSorter] so the target tree is built in one
// pass and colliding keys are filtered as adjacent sorted entries.
func rekeyMap(ctx context.Context, ns tree.NodeStore, idx durable.Index, plan schema.RekeyPlan) (rekeyedIdx, unmatchedIdx durable.Index, err error) {
	srcMap, err := durable.ProllyMapFromIndex(idx)
	if err != nil {
		return nil, nil, err
	}
	rrk, ok := durable.NewRowRekeyer(ns, plan)
	if !ok {
		return nil, nil, fmt.Errorf("internal error: could not build row rekeyer for plan")
	}
	targetKD, targetVD := plan.Target().GetMapDescriptors(ns)
	srcKD, srcVD := srcMap.Descriptors()

	rekeyCh, err := tree.NewEmptyChunker(ctx, ns, message.NewProllyMapSerializer(targetKD, targetVD, ns.Pool()))
	if err != nil {
		return nil, nil, err
	}

	var unmatchedMut *prolly.MutableMap
	putUnmatched := func(srcKey, srcVal val.Tuple) error {
		if unmatchedMut == nil {
			var err error
			unmatchedMut, err = prolly.NewEmptyMutableMap(ctx, ns, srcKD, srcVD)
			if err != nil {
				return err
			}
		}
		return unmatchedMut.Put(ctx, srcKey, srcVal)
	}

	var sortErr error
	var rowSorter *sort.Sorter[[]val.Tuple]
	if !plan.Ordered() {
		rowSorter = sort.NewTupleRowSorter(rekeySortBatchSize, rekeySortFileMax, 3, func(a, b []val.Tuple) bool {
			if sortErr != nil {
				return false
			}
			cmp, err := targetKD.Compare(ctx, a[0], b[0])
			if err != nil {
				sortErr = err
				return false
			}
			return cmp < 0
		}, tempfiles.MovableTempFileProvider)
		defer rowSorter.Close()
	}

	iter, err := srcMap.IterAll(ctx)
	if err != nil {
		return nil, nil, err
	}
	for i := 0; ; i++ {
		if i%cancelCheckInterval == 0 && ctx.Err() != nil {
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
		if targetKD.HasNulls(targetKey) {
			if err = putUnmatched(srcKey, srcVal); err != nil {
				return nil, nil, err
			}
			continue
		}
		targetVal, err := rrk.ValTuple(ctx, srcKey, srcVal)
		if err != nil {
			return nil, nil, err
		}
		if rowSorter == nil {
			if err = rekeyCh.AddPair(ctx, tree.Item(targetKey), tree.Item(targetVal)); err != nil {
				return nil, nil, err
			}
			continue
		}
		if err = rowSorter.Insert(ctx, []val.Tuple{targetKey, targetVal, append(val.Tuple(nil), srcKey...)}); err != nil {
			return nil, nil, err
		}
		if sortErr != nil {
			return nil, nil, sortErr
		}
	}

	if rowSorter != nil {
		sorted, err := rowSorter.Flush(ctx)
		if err != nil {
			return nil, nil, err
		}
		if sortErr != nil {
			return nil, nil, sortErr
		}
		defer sorted.Close()

		sortedIter, err := sorted.IterAll(ctx)
		if err != nil {
			return nil, nil, err
		}
		defer sortedIter.Close()

		onCollision := func(srcKey val.Tuple) error {
			return srcMap.Get(ctx, srcKey, putUnmatched)
		}
		if err = drainSortedRekey(ctx, sortedIter, targetKD, rekeyCh, onCollision); err != nil {
			return nil, nil, err
		}
	}

	root, err := rekeyCh.Done(ctx)
	if err != nil {
		return nil, nil, err
	}
	rekeyed := prolly.NewMap(root, ns, targetKD, targetVD)

	if unmatchedMut != nil {
		unmatched, err := unmatchedMut.Map(ctx)
		if err != nil {
			return nil, nil, err
		}
		unmatchedIdx = durable.IndexFromProllyMap(unmatched)
	}
	return durable.IndexFromProllyMap(rekeyed), unmatchedIdx, nil
}

// drainSortedRekey streams unique entries from |iter| into |rekeyCh| and routes
// colliding keys to |onCollision|.
func drainSortedRekey(
	ctx context.Context,
	iter sort.Iter[[]val.Tuple],
	targetKD *val.TupleDesc,
	rekeyCh tree.Chunker,
	onCollision func(srcKey val.Tuple) error,
) error {
	var (
		prev         []val.Tuple
		prevCollided bool
	)
	for i := 0; ; i++ {
		if i%cancelCheckInterval == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		row, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if prev != nil {
			cmp, err := targetKD.Compare(ctx, prev[0], row[0])
			if err != nil {
				return err
			}
			if cmp == 0 {
				if !prevCollided {
					if err = onCollision(prev[2]); err != nil {
						return err
					}
					prevCollided = true
				}
				if err = onCollision(row[2]); err != nil {
					return err
				}
				continue
			}
			if !prevCollided {
				if err = rekeyCh.AddPair(ctx, tree.Item(prev[0]), tree.Item(prev[1])); err != nil {
					return err
				}
			}
		}
		prev, prevCollided = row, false
	}
	if prev != nil && !prevCollided {
		return rekeyCh.AddPair(ctx, tree.Item(prev[0]), tree.Item(prev[1]))
	}
	return nil
}
