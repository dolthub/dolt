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
	fc, err := from.Count()
	if err != nil {
		return err
	}
	tc, err := to.Count()
	if err != nil {
		return err
	}
	ch <- DiffStatProgress{OldRowSize: fc, NewRowSize: tc}

	if schema.IsKeyless(fromSch) != schema.IsKeyless(toSch) {
		return fmt.Errorf("cannot perform a diff between keyless and keyed schema")
	}

	return diffIndexes(ctx, ch, from, to, fromSch, toSch)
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
		origFromSch, origToSch := fromSch, toSch
		var fromUnmatched, toUnmatched durable.Index
		var unmatched UnmatchedFlags
		fromRows, toRows, fromUnmatched, toUnmatched, fromSch, toSch, unmatched, err = rekeyIndexes(ctx, fromRows, toRows, fromSch, toSch)
		if err != nil {
			return fmt.Errorf("failed to compute diff stat for table %s: %w", td.CurName(), err)
		}
		if unmatched != UnmatchedNone {
			if err := sendProgress(ctx, ch, DiffStatProgress{Unmatched: unmatched}); err != nil {
				return err
			}
		}
		if fromUnmatched != nil {
			if err := diffIndexes(ctx, ch, fromUnmatched, nil, origFromSch, schema.EmptySchema); err != nil {
				return err
			}
		}
		if toUnmatched != nil {
			if err := diffIndexes(ctx, ch, nil, toUnmatched, schema.EmptySchema, origToSch); err != nil {
				return err
			}
		}
	}

	if fromRows == nil && toRows == nil {
		return nil
	}
	return diffIndexes(ctx, ch, fromRows, toRows, fromSch, toSch)
}

// diffIndexes streams diff stat progress for |from| and |to| on |ch|. Either
// index may be nil to report one side as pure additions or removals.
func diffIndexes(ctx context.Context, ch chan DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) error {
	_, vMapping, err := schema.MapSchemaBasedOnTagAndName(fromSch, toSch)
	if err != nil {
		return err
	}
	vMapping = storedValueOrdinals(fromSch, toSch, vMapping)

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
	if isKeylessDiff(from, to, fromSch, toSch) {
		rpr = reportKeylessChanges
	} else if err := reportRowSizes(ctx, ch, from, to, fromSch, toSch); err != nil {
		return err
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

// isKeylessDiff reports whether the populated side(s) of a diff use keyless
// row storage.
func isKeylessDiff(from, to durable.Index, fromSch, toSch schema.Schema) bool {
	if from == nil {
		return schema.IsKeyless(toSch)
	}
	if to == nil {
		return schema.IsKeyless(fromSch)
	}
	return schema.IsKeyless(fromSch) && schema.IsKeyless(toSch)
}

// reportRowSizes sends the initial row and cell counts for keyed indexes |from|
// and |to| on |ch|.
func reportRowSizes(ctx context.Context, ch chan<- DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) error {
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

// sendProgress writes |stat| to |ch| unless |ctx| is canceled first.
func sendProgress(ctx context.Context, ch chan<- DiffStatProgress, stat DiffStatProgress) error {
	select {
	case ch <- stat:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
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

// prollyCountCellDiff counts the number of changes columns between two tuples
// |from| and |to|. |mapping| should map columns from |from| to |to|.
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

// storedValueOrdinals filters virtual columns out of vMapping and remaps
// target ordinals to stored value-tuple positions.
func storedValueOrdinals(fromSch, toSch schema.Schema, vMapping val.OrdinalMapping) val.OrdinalMapping {
	fromNonPK, toNonPK := fromSch.GetNonPKCols(), toSch.GetNonPKCols()
	out := make(val.OrdinalMapping, 0, fromNonPK.StoredSize())
	for i, j := range vMapping {
		if fromNonPK.GetByIndex(i).Virtual {
			continue
		}
		if j >= 0 && j < toNonPK.Size() {
			if storedIdx, ok := toNonPK.StoredIndexByTag(toNonPK.GetByIndex(j).Tag); ok {
				out = append(out, storedIdx)
				continue
			}
		}
		out = append(out, -1)
	}
	return out
}
