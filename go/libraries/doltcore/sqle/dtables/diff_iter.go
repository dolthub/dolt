// Copyright 2022 Dolthub, Inc.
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

package dtables

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

type commitInfo2 struct {
	ts   *time.Time
	name string
}

type prollyDiffIter struct {
	fromConverter ProllyRowConverter
	toConverter   ProllyRowConverter
	fromCm        commitInfo2
	toCm          commitInfo2

	fromSch       schema.Schema
	toSch         schema.Schema
	targetFromSch schema.Schema
	targetToSch   schema.Schema

	rows    chan sql.Row
	errChan chan error
	cancel  context.CancelFunc

	from   prolly.Map
	to     prolly.Map
	ranges []prolly.Range

	fromUnmatched unmatchedSide
	toUnmatched   unmatchedSide

	fromKeyless bool
	toKeyless   bool
}

var _ sql.RowIter = prollyDiffIter{}

type unmatchedSide struct {
	rows prolly.Map
	conv ProllyRowConverter
}

// newProllyDiffIter produces dolt_diff system table and dolt_diff table
// function rows. The rows first have the "to" columns on the left and the
// "from" columns on the right. After the "to" and "from" columns, a commit
// name, and commit date is also present. The final column is the diff_type
// column.
//
// An example: to_pk, to_col1, to_commit, to_commit_date, from_pk, from_col1, from_commit, from_commit_date, diff_type
//
// |targetFromSchema| and |targetToSchema| defines what the schema should be for
// the row data on the "from" or "to" side. In the above example, both schemas are
// identical with two columns "pk" and "col1". The dolt diff table function for
// example can provide two different schemas.
//
// The |from| and |to| tables in the DiffPartition may have different schemas
// than |targetFromSchema| or |targetToSchema|. We convert the rows from the
// schema of |from| to |targetFromSchema| and the schema of |to| to
// |targetToSchema|. See the tablediff_prolly package.
func newProllyDiffIter(ctx *sql.Context, dp DiffPartition, targetFromSchema, targetToSchema schema.Schema, ranges []prolly.Range) (prollyDiffIter, error) {
	fromCm := commitInfo2{
		name: dp.fromName,
		ts:   (*time.Time)(dp.fromDate),
	}
	toCm := commitInfo2{
		name: dp.toName,
		ts:   (*time.Time)(dp.toDate),
	}
	var fromIdx, toIdx durable.Index
	var fsch schema.Schema = schema.EmptySchema
	if dp.from != nil {
		var err error
		fromIdx, err = dp.from.GetRowData(ctx)
		if err != nil {
			return prollyDiffIter{}, err
		}
		if fsch, err = dp.from.GetSchema(ctx); err != nil {
			return prollyDiffIter{}, err
		}
	}

	var tsch schema.Schema = schema.EmptySchema
	if dp.to != nil {
		var err error
		toIdx, err = dp.to.GetRowData(ctx)
		if err != nil {
			return prollyDiffIter{}, err
		}
		if tsch, err = dp.to.GetSchema(ctx); err != nil {
			return prollyDiffIter{}, err
		}
	}

	origFromSch, origToSch := fsch, tsch
	rekeyed := diff.RekeyedIndexes{From: fromIdx, To: toIdx, FromSch: fsch, ToSch: tsch}
	var rekeyedCloser io.Closer
	started := false
	defer func() {
		if !started && rekeyedCloser != nil {
			_ = rekeyedCloser.Close()
		}
	}()
	if fromIdx != nil && toIdx != nil {
		var alreadyWarned bool
		var err error
		if dp.rekeyCache != nil && schema.ComparePrimaryKeys(fsch, tsch) == schema.PrimaryKeysDiffer {
			rekeyed, alreadyWarned, err = dp.rekeyCache.Rekey(ctx, dp.from, dp.to, fromIdx, toIdx, fsch, tsch)
		} else {
			rekeyed, err = diff.RekeyPrimaryIndexes(ctx, fromIdx, toIdx, fsch, tsch)
			rekeyedCloser = rekeyed
		}
		if err != nil {
			return prollyDiffIter{}, err
		}
		if !dp.suppressWarnings && !alreadyWarned {
			WarnUnmatchedRows(ctx, rekeyed.Unmatched, dp.fromName, dp.toName)
		}
	}
	fsch, tsch = rekeyed.FromSch, rekeyed.ToSch

	var from, to prolly.Map
	if rekeyed.From != nil {
		var err error
		if from, err = durable.ProllyMapFromIndex(rekeyed.From); err != nil {
			return prollyDiffIter{}, err
		}
	}
	if rekeyed.To != nil {
		var err error
		if to, err = durable.ProllyMapFromIndex(rekeyed.To); err != nil {
			return prollyDiffIter{}, err
		}
	}

	activeKeySch := tsch
	if dp.to == nil {
		activeKeySch = fsch
	}
	if dp.rangeSch == nil || schema.ComparePrimaryKeys(dp.rangeSch, activeKeySch) == schema.PrimaryKeysDiffer || rekeyed.Unmatched.Has(diff.UnmatchedDisjointKeys) {
		ranges = nil
	}

	var ns tree.NodeStore
	if dp.to != nil {
		ns = dp.to.NodeStore()
	} else {
		ns = dp.from.NodeStore()
	}

	fromConverter, err := newProllyRowConverter(ctx, fsch, targetFromSchema, demotedPKTags(origFromSch, fsch), ctx.Warn, ns)
	if err != nil {
		return prollyDiffIter{}, err
	}

	toConverter, err := newProllyRowConverter(ctx, tsch, targetToSchema, demotedPKTags(origToSch, tsch), ctx.Warn, ns)
	if err != nil {
		return prollyDiffIter{}, err
	}

	fromUnmatched, err := newUnmatchedSide(ctx, rekeyed.FromUnmatched, origFromSch, targetFromSchema, ns)
	if err != nil {
		return prollyDiffIter{}, err
	}
	toUnmatched, err := newUnmatchedSide(ctx, rekeyed.ToUnmatched, origToSch, targetToSchema, ns)
	if err != nil {
		return prollyDiffIter{}, err
	}

	fromKeyless := dp.from != nil && schema.IsKeyless(origFromSch)
	toKeyless := dp.to != nil && schema.IsKeyless(origToSch)
	child, cancel := context.WithCancel(ctx)
	iter := prollyDiffIter{
		from:          from,
		to:            to,
		fromSch:       fsch,
		toSch:         tsch,
		targetFromSch: targetFromSchema,
		targetToSch:   targetToSchema,
		fromConverter: fromConverter,
		toConverter:   toConverter,
		fromUnmatched: fromUnmatched,
		toUnmatched:   toUnmatched,
		fromKeyless:   fromKeyless,
		toKeyless:     toKeyless,
		fromCm:        fromCm,
		toCm:          toCm,
		ranges:        ranges,
		rows:          make(chan sql.Row, 64),
		errChan:       make(chan error),
		cancel:        cancel,
	}

	started = true
	go func() {
		defer sendRecoveredPanic(child, iter.errChan)
		if rekeyedCloser != nil {
			defer rekeyedCloser.Close()
		}
		iter.queueRows(child)
	}()

	return iter, nil
}

func newUnmatchedSide(ctx *sql.Context, idx durable.Index, origSch, targetSch schema.Schema, ns tree.NodeStore) (unmatchedSide, error) {
	if idx == nil {
		return unmatchedSide{}, nil
	}
	m, err := durable.ProllyMapFromIndex(idx)
	if err != nil {
		return unmatchedSide{}, err
	}
	conv, err := NewProllyRowConverter(ctx, origSch, targetSch, ctx.Warn, ns)
	if err != nil {
		return unmatchedSide{}, err
	}
	return unmatchedSide{rows: m, conv: conv}, nil
}

// sendRecoveredPanic recovers a panic in a goroutine that produces diff rows and sends it to |errChan| as an error.
// It must be deferred directly by the goroutine. Panics in these goroutines are not caught by the query handler's
// panic recovery, so an unrecovered panic here would bring down the entire server.
func sendRecoveredPanic(ctx context.Context, errChan chan<- error) {
	if r := recover(); r != nil {
		err := fmt.Errorf("panic while computing diff: %v", r)
		select {
		case <-ctx.Done():
		case errChan <- err:
		}
	}
}

// copyIndexLookupWithoutCommitRanges returns a copy of the specified |lookup|, with the lookup ranges for to_commit
// and from_commit removed. This allows the lookup ranges to be used to filter on the primary key index for the
// underlying table (if a third range for the primary key has been provided).
func copyIndexLookupWithoutCommitRanges(lookup sql.IndexLookup) sql.IndexLookup {
	if lookup.Ranges == nil {
		return lookup
	}

	// The first two columns of the index (to_commit and from_commit) don't actually exist on the underlying table.
	// We strip them out here so that we can generate the correct ranges for the eventual Diff.
	rangesCopy := make(sql.MySQLRangeCollection, 0)
	for i := range lookup.Ranges.(sql.MySQLRangeCollection) {
		rangesCopy = append(rangesCopy, lookup.Ranges.(sql.MySQLRangeCollection)[i][2:])
	}
	return sql.NewIndexLookup(lookup.Index, rangesCopy,
		lookup.IsPointLookup, lookup.IsEmptyRange, lookup.IsSpatialLookup, lookup.IsReverse)
}

func (itr prollyDiffIter) Next(ctx *sql.Context) (sql.Row, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err := <-itr.errChan:
		return nil, err
	case row, ok := <-itr.rows:
		if !ok {
			return nil, io.EOF
		}
		return row, nil
	}
}

func (itr prollyDiffIter) Close(ctx *sql.Context) error {
	itr.cancel()
	return nil
}

func (itr prollyDiffIter) queueRows(ctx context.Context) {
	if err := itr.diffRows(ctx); err != nil {
		select {
		case <-ctx.Done():
		case itr.errChan <- err:
		}
		return
	}
	close(itr.rows)
}

func (itr prollyDiffIter) diffRows(ctx context.Context) error {
	fullDiff := itr.ranges == nil
	for _, rng := range itr.ranges {
		// If any range can match all NULLs, run a single full diff to include every added/removed row
		// without duplicating rows matched by other ranges.
		matches, err := rng.Matches(ctx, val.EmptyTuple)
		if err != nil {
			return err
		}
		if matches {
			fullDiff = true
			break
		}
	}
	if fullDiff {
		if err := prolly.DiffMaps(ctx, itr.from, itr.to, false, itr.queueDiff); err != nil && err != io.EOF {
			return err
		}
	} else {
		for _, rng := range itr.ranges {
			if err := prolly.RangeDiffMaps(ctx, itr.from, itr.to, rng, itr.queueDiff); err != nil && err != io.EOF {
				return err
			}
		}
	}
	return itr.queueUnmatched(ctx)
}

func (itr prollyDiffIter) queueUnmatched(ctx context.Context) error {
	queueSide := func(side unmatchedSide, diffType tree.DiffType) error {
		if side.rows.Node() == nil {
			return nil
		}
		iter, err := side.rows.IterAll(ctx)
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
			d := tree.Diff{Type: diffType, Key: tree.Item(k)}
			if diffType == tree.RemovedDiff {
				d.From = tree.Item(v)
			} else {
				d.To = tree.Item(v)
			}
			if err = itr.queueDiffWith(ctx, d, itr.fromUnmatched.conv, itr.toUnmatched.conv); err != nil {
				return err
			}
		}
	}
	if err := queueSide(itr.fromUnmatched, tree.RemovedDiff); err != nil {
		return err
	}
	return queueSide(itr.toUnmatched, tree.AddedDiff)
}

func (itr prollyDiffIter) queueDiff(ctx context.Context, d tree.Diff) error {
	return itr.queueDiffWith(ctx, d, itr.fromConverter, itr.toConverter)
}

func (itr prollyDiffIter) queueDiffWith(ctx context.Context, d tree.Diff, fromConv, toConv ProllyRowConverter) error {
	dItr, err := itr.makeDiffRowItr(ctx, d, fromConv, toConv)
	if err != nil {
		return err
	}
	for {
		r, err := dItr.Next(ctx)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case itr.rows <- r:
		}
	}
}

// todo(andy): copy string fields
func (itr prollyDiffIter) makeDiffRowItr(ctx context.Context, d tree.Diff, fromConv, toConv ProllyRowConverter) (*repeatingRowIter, error) {
	var n uint64 = 1
	switch d.Type {
	case tree.AddedDiff:
		if itr.toKeyless {
			n = val.ReadKeylessCardinality(val.Tuple(d.To))
		}
	case tree.RemovedDiff:
		if itr.fromKeyless {
			n = val.ReadKeylessCardinality(val.Tuple(d.From))
		}
	case tree.ModifiedDiff:
		if itr.fromKeyless && itr.toKeyless {
			fN := val.ReadKeylessCardinality(val.Tuple(d.From))
			tN := val.ReadKeylessCardinality(val.Tuple(d.To))
			if fN < tN {
				n = tN - fN
				d.Type = tree.AddedDiff
			} else {
				n = fN - tN
				d.Type = tree.RemovedDiff
			}
		}
	}

	r, err := itr.getDiffTableRow(ctx, d, fromConv, toConv)
	if err != nil {
		return nil, err
	}
	return &repeatingRowIter{row: r, n: n}, nil
}

// getDiffTableRow returns a row for the diff table given the diff type and the row from the source and target tables. The
// output schema is intended for dolt_diff_* tables and dolt_diff function.
func (itr prollyDiffIter) getDiffTableRow(ctx context.Context, dif tree.Diff, fromConv, toConv ProllyRowConverter) (row sql.Row, err error) {
	tLen := schemaSize(itr.targetToSch)
	fLen := schemaSize(itr.targetFromSch)

	if fLen == 0 && dif.Type == tree.AddedDiff {
		fLen = tLen
	} else if tLen == 0 && dif.Type == tree.RemovedDiff {
		tLen = fLen
	}
	// 2 commit names, 2 commit dates, 1 diff_type
	row = make(sql.Row, fLen+tLen+5)

	// todo (dhruv): implement warnings for row column value coercions.

	if dif.Type != tree.RemovedDiff {
		err = toConv.PutConverted(ctx, val.Tuple(dif.Key), val.Tuple(dif.To), row[0:tLen])
		if err != nil {
			return nil, err
		}
	}

	idx := tLen
	row[idx] = itr.toCm.name
	row[idx+1] = maybeTime(itr.toCm.ts)

	if dif.Type != tree.AddedDiff {
		err = fromConv.PutConverted(ctx, val.Tuple(dif.Key), val.Tuple(dif.From), row[tLen+2:tLen+2+fLen])
		if err != nil {
			return nil, err
		}
	}

	idx = fLen + 2 + tLen
	if itr.fromCm.name != "" {
		row[idx] = itr.fromCm.name
	}
	row[idx+1] = maybeTime(itr.fromCm.ts)
	row[idx+2] = diffTypeString(dif)

	return row, nil
}

type repeatingRowIter struct {
	row sql.Row
	n   uint64
}

func (r *repeatingRowIter) Next(ctx context.Context) (sql.Row, error) {
	if r.n == 0 {
		return nil, io.EOF
	}
	r.n--
	c := make(sql.Row, len(r.row))
	copy(c, r.row)
	return c, nil
}

func schemaSize(sch schema.Schema) int {
	if sch == nil {
		return 0
	}
	return sch.GetAllCols().Size()
}

func diffTypeString(d tree.Diff) (s string) {
	switch d.Type {
	case tree.AddedDiff:
		s = diffTypeAdded
	case tree.ModifiedDiff:
		s = diffTypeModified
	case tree.RemovedDiff:
		s = diffTypeRemoved
	}
	return
}

func maybeTime(t *time.Time) interface{} {
	if t != nil {
		return *t
	}
	return nil
}

// ------------------------------------
// diffPartitionRowIter
// ------------------------------------

var _ sql.RowIter = (*diffPartitionRowIter)(nil)

type diffPartitionRowIter struct {
	ddb              *doltdb.DoltDB
	currentPartition *DiffPartition
	currentRowIter   *sql.RowIter
}

func NewDiffPartitionRowIter(partition *DiffPartition, ddb *doltdb.DoltDB) *diffPartitionRowIter {
	return &diffPartitionRowIter{
		currentPartition: partition,
		ddb:              ddb,
	}
}

func (itr *diffPartitionRowIter) Next(ctx *sql.Context) (sql.Row, error) {
	for {
		if itr.currentPartition == nil {
			return nil, io.EOF
		}
		if itr.currentRowIter == nil {
			rowIter, err := itr.currentPartition.GetRowIter(ctx)
			if err != nil {
				return nil, err
			}
			itr.currentRowIter = &rowIter
		}

		row, err := (*itr.currentRowIter).Next(ctx)
		if err == io.EOF {
			itr.currentPartition = nil
			itr.currentRowIter = nil
			return nil, err
		} else if err != nil {
			return nil, err
		} else {
			return row, nil
		}
	}
}

func (itr *diffPartitionRowIter) Close(_ *sql.Context) error {
	return nil
}
