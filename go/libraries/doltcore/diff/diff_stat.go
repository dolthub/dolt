// Copyright 2019 Dolthub, Inc.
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

	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/cmd/dolt/errhand"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// UnmatchedFlags reports why rows could not be matched on a primary key change.
type UnmatchedFlags uint8

const (
	// UnmatchedNullKey reports rows with a NULL in the common key.
	UnmatchedNullKey UnmatchedFlags = 1 << iota
	// UnmatchedDuplicateKey reports rows with the same common key.
	UnmatchedDuplicateKey
	// UnmatchedNoCommonKey reports schemas with no common key column.
	UnmatchedNoCommonKey
)

type DiffStatProgress struct {
	Adds, Removes, Changes, CellChanges, NewRowSize, OldRowSize, NewCellSize, OldCellSize uint64
	// Unmatched reports why a primary key change left rows unmatched.
	Unmatched UnmatchedFlags
}

type prollyReporter func(ctx context.Context, vMapping val.OrdinalMapping, fromD, toD *val.TupleDesc, change tree.Diff, ch chan<- DiffStatProgress) error

// Stat reports a stat of diff changes between two values
// todo: make package private once dolthub is migrated
func Stat(ctx context.Context, ch chan DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) (err error) {
	if schema.IsKeyless(fromSch) != schema.IsKeyless(toSch) {
		return fmt.Errorf("cannot perform a diff between keyless and keyed schema")
	}
	return diffProllyTrees(ctx, ch, from, to, fromSch, toSch)
}

// StatForTableDelta pushes diff stat progress messages for the table delta given to the channel given
func StatForTableDelta(ctx context.Context, ch chan DiffStatProgress, td TableDelta) error {
	// Check for root objects first, as they're handled differently
	if td.FromRootObject != nil && td.ToRootObject != nil {
		return sendProgress(ctx, ch, DiffStatProgress{Changes: 1})
	} else if td.FromRootObject == nil && td.ToRootObject != nil {
		return sendProgress(ctx, ch, DiffStatProgress{Adds: 1})
	} else if td.FromRootObject != nil && td.ToRootObject == nil {
		return sendProgress(ctx, ch, DiffStatProgress{Removes: 1})
	}

	fromSch, toSch, err := td.GetSchemas(ctx)
	if err != nil {
		return errhand.BuildDError("cannot retrieve schema for table %s", td.ToName).AddCause(err).Build()
	}

	fromRows, toRows, err := td.GetRowData(ctx)
	if err != nil {
		return err
	}

	if fromRows == nil {
		return statUnmatched(ctx, ch, toRows, toSch, tree.AddedDiff)
	}
	if toRows == nil {
		return statUnmatched(ctx, ch, fromRows, fromSch, tree.RemovedDiff)
	}
	if schema.ComparePrimaryKeys(fromSch, toSch) == schema.PrimaryKeysDiffer {
		if err = statPrimaryKeyChange(ctx, ch, fromRows, toRows, fromSch, toSch); err != nil {
			return fmt.Errorf("failed to compute diff stat for table %s: %w", td.CurName(), err)
		}
		return nil
	}
	return diffProllyTrees(ctx, ch, fromRows, toRows, fromSch, toSch)
}

// statPrimaryKeyChange sends the diff stats of |from| and |to|, whose primary
// keys differ, on |ch|.
//
// A primary key change reorders every row, so the prolly trees share no
// subtrees to skip. Instead, rows are split into ranges of the key columns both
// sides have in common, and each range is sorted and compared on its own. No
// tree is built, so nothing is written to the database's NodeStore.
func statPrimaryKeyChange(ctx context.Context, ch chan DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) error {
	fromPlan, toPlan, ok, err := schema.PlanCommonPrimaryKey(fromSch, toSch, diffRekeyOpts)
	if err != nil {
		return err
	}
	if !ok {
		return statNoCommonKey(ctx, ch, from, to, fromSch, toSch)
	}
	if err = sendSizes(ctx, ch, from, to, fromSch, toSch); err != nil {
		return err
	}
	fromSorter, err := newCommonKeySorter(from, fromSch, fromPlan)
	if err != nil {
		return err
	}
	toSorter, err := newCommonKeySorter(to, toSch, toPlan)
	if err != nil {
		return err
	}
	defer fromSorter.close()
	defer toSorter.close()
	numRanges, err := partitionByCommonKey(ctx, fromSorter, toSorter)
	if err != nil {
		return err
	}
	if removes, adds := fromSorter.nullKeys.Load(), toSorter.nullKeys.Load(); removes+adds > 0 {
		if err = sendProgress(ctx, ch, DiffStatProgress{Removes: removes, Adds: adds, Unmatched: UnmatchedNullKey}); err != nil {
			return err
		}
	}

	cmp := newRowComparer(fromSorter, toSorter)
	eg, ctx := errgroup.WithContext(ctx)
	for i := range numRanges {
		eg.Go(func() error {
			stat, err := statRange(ctx, fromSorter, toSorter, cmp, i)
			if err != nil {
				return err
			}
			return sendProgress(ctx, ch, stat)
		})
	}
	return eg.Wait()
}

// statNoCommonKey reports every row of |from| as removed and of |to| as added.
func statNoCommonKey(ctx context.Context, ch chan DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) error {
	fromEmpty, err := from.Empty()
	if err != nil {
		return err
	}
	toEmpty, err := to.Empty()
	if err != nil {
		return err
	}
	if !fromEmpty && !toEmpty {
		if err = sendProgress(ctx, ch, DiffStatProgress{Unmatched: UnmatchedNoCommonKey}); err != nil {
			return err
		}
	}
	if err = statUnmatched(ctx, ch, from, fromSch, tree.RemovedDiff); err != nil {
		return err
	}
	return statUnmatched(ctx, ch, to, toSch, tree.AddedDiff)
}

// statRange compares the rows of both sides in key range |i|. Rows are matched
// only when their common key is unique on both sides.
func statRange(ctx context.Context, from, to *commonKeySorter, cmp rowComparer, i int) (stat DiffStatProgress, err error) {
	fromGroups, err := from.keyGroups(ctx, i)
	if err != nil {
		return stat, err
	}
	defer fromGroups.close()
	toGroups, err := to.keyGroups(ctx, i)
	if err != nil {
		return stat, err
	}
	defer toGroups.close()

	for fromGroups.count > 0 || toGroups.count > 0 {
		if err = ctx.Err(); err != nil {
			return stat, err
		}
		var order int
		switch {
		case fromGroups.count == 0:
			order = 1
		case toGroups.count == 0:
			order = -1
		default:
			if order, err = to.keyDesc.Compare(ctx, fromGroups.row.key, toGroups.row.key); err != nil {
				return stat, err
			}
		}
		if fromGroups.count > 1 || toGroups.count > 1 {
			stat.Unmatched |= UnmatchedDuplicateKey
		}
		if order == 0 && fromGroups.count == 1 && toGroups.count == 1 {
			changed, cells, err := cmp.compare(ctx, fromGroups.row, toGroups.row)
			if err != nil {
				return stat, err
			}
			if changed {
				stat.Changes++
				stat.CellChanges += cells
			}
		} else {
			if order <= 0 {
				stat.Removes += fromGroups.count
			}
			if order >= 0 {
				stat.Adds += toGroups.count
			}
		}
		if order <= 0 {
			if err = fromGroups.advance(ctx); err != nil {
				return stat, err
			}
		}
		if order >= 0 {
			if err = toGroups.advance(ctx); err != nil {
				return stat, err
			}
		}
	}
	return stat, nil
}

// statUnmatched reports every row of |idx| as |diffType|, which is
// [tree.AddedDiff] or [tree.RemovedDiff]. Only a keyless index is scanned, to
// sum its row cardinalities.
func statUnmatched(ctx context.Context, ch chan DiffStatProgress, idx durable.Index, sch schema.Schema, diffType tree.DiffType) error {
	removed := diffType == tree.RemovedDiff
	if schema.IsKeyless(sch) {
		if removed {
			return diffProllyTrees(ctx, ch, idx, nil, sch, schema.EmptySchema)
		}
		return diffProllyTrees(ctx, ch, nil, idx, schema.EmptySchema, sch)
	}
	n, err := idx.Count()
	if err != nil {
		return err
	}
	cells := uint64(sch.GetAllCols().Size()) * n
	var stat DiffStatProgress
	if removed {
		stat = DiffStatProgress{Removes: n, OldRowSize: n, OldCellSize: cells}
	} else {
		stat = DiffStatProgress{Adds: n, NewRowSize: n, NewCellSize: cells}
	}
	return sendProgress(ctx, ch, stat)
}

// diffProllyTrees sends the diff stats of |from| and |to| on |ch|. A keyless
// index may be compared with nil to report all of its rows as added or removed.
func diffProllyTrees(ctx context.Context, ch chan DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) error {
	var err error
	var f, t prolly.Map
	if from != nil {
		f, err = durable.ProllyMapFromIndex(from)
		if err != nil {
			return err
		}
	}
	if to != nil {
		t, err = durable.ProllyMapFromIndex(to)
		if err != nil {
			return err
		}
	}

	_, fVD := f.Descriptors()
	_, tVD := t.Descriptors()

	rpr := reportPkChanges
	var vMapping val.OrdinalMapping
	if schema.IsKeyless(fromSch) || schema.IsKeyless(toSch) {
		rpr = reportKeylessChanges
	} else {
		if vMapping, err = storedValueMapping(fromSch, toSch); err != nil {
			return err
		}
		if err = sendSizes(ctx, ch, from, to, fromSch, toSch); err != nil {
			return err
		}
	}

	// TODO: Use `vMapping` to determine whether columns have been added or removed. If so, then all rows should
	// count as modifications in the diff.
	considerAllRowsModified := false
	err = prolly.DiffMaps(ctx, f, t, considerAllRowsModified, func(ctx context.Context, diff tree.Diff) error {
		return rpr(ctx, vMapping, fVD, tVD, diff, ch)
	})
	if err != nil && err != io.EOF {
		return err
	}
	return nil
}

// sendSizes sends the row and cell counts of keyed indexes |from| and |to| on
// |ch|.
func sendSizes(ctx context.Context, ch chan<- DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) error {
	fc, err := from.Count()
	if err != nil {
		return err
	}
	tc, err := to.Count()
	if err != nil {
		return err
	}
	return sendProgress(ctx, ch, DiffStatProgress{
		OldRowSize:  fc,
		NewRowSize:  tc,
		OldCellSize: uint64(fromSch.GetAllCols().Size()) * fc,
		NewCellSize: uint64(toSch.GetAllCols().Size()) * tc,
	})
}

// storedValueMapping maps the fields of |fromSch| value tuples to the fields of
// |toSch| value tuples. Fields with no counterpart map to -1. Virtual columns
// are not stored in tuples, so they have no entry in the mapping. Both schemas
// must be keyed: keyless value tuples start with a cardinality field, which the
// mapping does not account for.
func storedValueMapping(fromSch, toSch schema.Schema) (val.OrdinalMapping, error) {
	_, columnMapping, err := schema.MapSchemaBasedOnTagAndName(fromSch, toSch)
	if err != nil {
		return nil, err
	}

	// An added or dropped table has an empty schema on one side, and no modified rows to map.
	if fromSch.GetAllCols().Size() == 0 || toSch.GetAllCols().Size() == 0 {
		return nil, nil
	}

	fromCols, toCols := fromSch.GetNonPKCols(), toSch.GetNonPKCols()
	storedMapping := make(val.OrdinalMapping, 0, fromCols.StoredSize())
	for i, j := range columnMapping {
		if fromCols.GetByIndex(i).Virtual {
			continue
		}
		storedIdx := -1
		if j != -1 {
			if idx, ok := toCols.StoredIndexByTag(toCols.GetByIndex(j).Tag); ok {
				storedIdx = idx
			}
		}
		storedMapping = append(storedMapping, storedIdx)
	}
	return storedMapping, nil
}

func reportPkChanges(ctx context.Context, vMapping val.OrdinalMapping, fromD, toD *val.TupleDesc, change tree.Diff, ch chan<- DiffStatProgress) error {
	var stat DiffStatProgress
	switch change.Type {
	case tree.AddedDiff:
		stat.Adds++
	case tree.RemovedDiff:
		stat.Removes++
	case tree.ModifiedDiff:
		cellChanges, err := prollyCountCellDiff(ctx, vMapping, fromD, toD, val.Tuple(change.From), val.Tuple(change.To))
		if err != nil {
			return err
		}
		stat.CellChanges = cellChanges
		stat.Changes++
	default:
		return errors.New("unknown change type")
	}
	return sendProgress(ctx, ch, stat)
}

func reportKeylessChanges(ctx context.Context, vMapping val.OrdinalMapping, fromD, toD *val.TupleDesc, change tree.Diff, ch chan<- DiffStatProgress) error {
	var stat DiffStatProgress
	var n, n2 uint64
	switch change.Type {
	case tree.AddedDiff:
		n, _ = toD.GetUint64(0, val.Tuple(change.To))
		stat.Adds += n
	case tree.RemovedDiff:
		n, _ = fromD.GetUint64(0, val.Tuple(change.From))
		stat.Removes += n
	case tree.ModifiedDiff:
		n, _ = fromD.GetUint64(0, val.Tuple(change.From))
		n2, _ = toD.GetUint64(0, val.Tuple(change.To))
		if n < n2 {
			stat.Adds += n2 - n
		} else {
			stat.Removes += n - n2
		}
	default:
		return errors.New("unknown change type")
	}
	return sendProgress(ctx, ch, stat)
}

// sendProgress writes |stat| to |ch| unless |ctx| is canceled first.
func sendProgress(ctx context.Context, ch chan<- DiffStatProgress, stat DiffStatProgress) error {
	select {
	case ch <- stat:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// prollyCountCellDiff counts the number of changes columns between two tuples
// |from| and |to|. |mapping| should map tuple fields from |from| to |to|.
func prollyCountCellDiff(ctx context.Context, mapping val.OrdinalMapping, fromD, toD *val.TupleDesc, from, to val.Tuple) (uint64, error) {
	newCols := uint64(toD.Count())
	changed := uint64(0)
	for i, j := range mapping {
		newCols--
		if j == -1 {
			// column was dropped
			changed++
			continue
		}

		if fromD.Types[i].Enc != toD.Types[j].Enc {
			// column type is different
			changed++
			continue
		}

		cmp, err := fromD.CompareField(ctx, toD.GetField(j, to), i, from)
		if err != nil {
			return 0, err
		}
		if cmp != 0 {
			// column was modified
			changed++
			continue
		}
	}

	// some columns were added
	changed += newCols
	return changed, nil
}
