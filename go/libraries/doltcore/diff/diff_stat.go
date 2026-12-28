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

	"github.com/dolthub/dolt/go/cmd/dolt/errhand"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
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
	return statIndexes(ctx, ch, from, to, fromSch, toSch)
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

	if fromRows != nil && toRows != nil {
		rekeyed, err := RekeyPrimaryIndexes(ctx, fromRows, toRows, fromSch, toSch)
		if err != nil {
			return fmt.Errorf("failed to compute diff stat for table %s: %w", td.CurName(), err)
		}
		defer rekeyed.Close()
		if rekeyed.Unmatched != 0 {
			if err := sendProgress(ctx, ch, DiffStatProgress{Unmatched: rekeyed.Unmatched}); err != nil {
				return err
			}
		}
		if err := statUnmatched(ctx, ch, rekeyed.FromUnmatched, fromSch, true); err != nil {
			return err
		}
		if err := statUnmatched(ctx, ch, rekeyed.ToUnmatched, toSch, false); err != nil {
			return err
		}
		fromRows, toRows, fromSch, toSch = rekeyed.From, rekeyed.To, rekeyed.FromSch, rekeyed.ToSch
	}

	if fromRows == nil {
		return statUnmatched(ctx, ch, toRows, toSch, false)
	}
	if toRows == nil {
		return statUnmatched(ctx, ch, fromRows, fromSch, true)
	}
	return statIndexes(ctx, ch, fromRows, toRows, fromSch, toSch)
}

// statUnmatched reports every row in |idx| as a removal (when |removed| is
// true) or an addition. Keyed indexes use O(1) Count instead of scanning rows,
// while keyless indexes fall back to [statIndexes] to sum row cardinalities.
func statUnmatched(ctx context.Context, ch chan DiffStatProgress, idx durable.Index, sch schema.Schema, removed bool) error {
	if idx == nil {
		return nil
	}
	if schema.IsKeyless(sch) {
		if removed {
			return statIndexes(ctx, ch, idx, nil, sch, schema.EmptySchema)
		}
		return statIndexes(ctx, ch, nil, idx, schema.EmptySchema, sch)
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

// statIndexes streams diff stat progress for |from| and |to| on |ch|. Either
// index may be nil to report one side as pure additions or removals.
func statIndexes(ctx context.Context, ch chan DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) error {
	if from == nil && to == nil {
		return nil
	}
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

// sendSizes sends the initial row and cell size fields for keyed indexes
// |from| and |to| on |ch|.
func sendSizes(ctx context.Context, ch chan<- DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) error {
	var fc, tc uint64
	var err error
	if from != nil {
		fc, err = from.Count()
		if err != nil {
			return err
		}
	}
	if to != nil {
		tc, err = to.Count()
		if err != nil {
			return err
		}
	}
	return sendProgress(ctx, ch, DiffStatProgress{
		OldRowSize:  fc,
		NewRowSize:  tc,
		OldCellSize: uint64(len(fromSch.GetAllCols().GetColumns())) * fc,
		NewCellSize: uint64(len(toSch.GetAllCols().GetColumns())) * tc,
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
