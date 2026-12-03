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
	"fmt"
	"io"
	"time"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/diff"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/hash"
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

	// fromSide holds the from rows that a primary key change left unpaired.
	fromSide diff.AlignedSide
	// toSide holds the to rows that a primary key change left unpaired.
	toSide diff.AlignedSide
	// fromUnpairedConverter maps unpaired from-side rows to the diff output
	// schema. Their stored bytes use the source table's key rather than the key
	// the other rows pair by, so they need their own conversion.
	fromUnpairedConverter ProllyRowConverter
	// toUnpairedConverter maps unpaired to-side rows to the diff output schema.
	// Their stored bytes use the source table's key rather than the key the other
	// rows pair by, so they need their own conversion.
	toUnpairedConverter ProllyRowConverter

	fromKeyless bool
	toKeyless   bool
}

var _ sql.RowIter = prollyDiffIter{}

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
	var from, to prolly.Map

	var fsch schema.Schema = schema.EmptySchema
	if dp.from != nil {
		idx, err := dp.from.GetRowData(ctx)
		if err != nil {
			return prollyDiffIter{}, err
		}
		from, err = durable.ProllyMapFromIndex(idx)
		if err != nil {
			return prollyDiffIter{}, err
		}
		if fsch, err = dp.from.GetSchema(ctx); err != nil {
			return prollyDiffIter{}, err
		}
	}

	var tsch schema.Schema = schema.EmptySchema
	if dp.to != nil {
		idx, err := dp.to.GetRowData(ctx)
		if err != nil {
			return prollyDiffIter{}, err
		}
		to, err = durable.ProllyMapFromIndex(idx)
		if err != nil {
			return prollyDiffIter{}, err
		}
		if tsch, err = dp.to.GetSchema(ctx); err != nil {
			return prollyDiffIter{}, err
		}
	}

	var plan diff.KeyMatchPlan
	if dp.plan != nil {
		plan = *dp.plan
	} else {
		var err error
		plan, err = diff.PlanKeyMatch(fsch, tsch)
		if err != nil {
			return prollyDiffIter{}, err
		}
	}
	origFromSch, origToSch := fsch, tsch
	// prolly.DiffMaps pairs rows by key bytes, so both sides need one key.
	// When rekeying is needed, AlignWithPlan materializes the aligned map up
	// front before rows stream; reuse the partition's AlignmentCache when set.
	var aligned diff.Alignment
	var err error
	if dp.alignmentCache != nil && plan.Mode == diff.KeyMatchRekey {
		var fromSchHash, toSchHash hash.Hash
		if dp.from != nil {
			if fromSchHash, err = dp.from.GetSchemaHash(ctx); err != nil {
				return prollyDiffIter{}, err
			}
		}
		if dp.to != nil {
			if toSchHash, err = dp.to.GetSchemaHash(ctx); err != nil {
				return prollyDiffIter{}, err
			}
		}
		aligned, err = dp.alignmentCache.Align(ctx, plan, from, to, fsch, tsch, fromSchHash, toSchHash)
	} else {
		aligned, err = diff.AlignWithPlan(ctx, plan, from, to, fsch, tsch)
	}
	if err != nil {
		return prollyDiffIter{}, err
	}
	from, fsch, to, tsch = aligned.From.Map, aligned.From.Schema, aligned.To.Map, aligned.To.Schema
	// The ranges narrow only rows whose key bytes match dp.rangeSch, since a
	// range compares those bytes. When the table is dropped on the to side,
	// compare against fsch. Rows keyed otherwise, or by a key the sides do not
	// share, are diffed in full, and the filter above the scan selects them.
	activeKeySch := tsch
	if dp.to == nil {
		activeKeySch = fsch
	}
	if dp.rangeSch == nil || !schema.EqualPrimaryKeyEncoding(dp.rangeSch, activeKeySch) || aligned.DisjointKeys {
		ranges = nil
	}

	var fallbackNS tree.NodeStore
	if dp.to != nil {
		fallbackNS = dp.to.NodeStore()
	} else {
		fallbackNS = dp.from.NodeStore()
	}
	fromNS := from.NodeStore()
	if fromNS == nil {
		fromNS = fallbackNS
	}
	toNS := to.NodeStore()
	if toNS == nil {
		toNS = fallbackNS
	}

	fromConverter, err := newProllyRowConverter(ctx, fsch, targetFromSchema, demotedPKTags(origFromSch, fsch), ctx.Warn, fromNS)
	if err != nil {
		return prollyDiffIter{}, err
	}

	toConverter, err := newProllyRowConverter(ctx, tsch, targetToSchema, demotedPKTags(origToSch, tsch), ctx.Warn, toNS)
	if err != nil {
		return prollyDiffIter{}, err
	}

	// A diff shows unmatched rows as removed or added rather than modified,
	// which the warning explains. They convert from the schema they are
	// stored with, so a value the new key cannot hold still shows.
	var fromUnpairedConverter, toUnpairedConverter ProllyRowConverter
	if !dp.suppressWarnings {
		WarnUnmatched(ctx, aligned.Unmatched, dp.fromName, dp.toName)
	}
	if aligned.From.UnpairedCount > 0 {
		unpairedNS := aligned.From.Unpaired.NodeStore()
		if unpairedNS == nil {
			unpairedNS = fromNS
		}
		fromUnpairedConverter, err = NewProllyRowConverter(ctx, aligned.From.UnpairedSchema, targetFromSchema, ctx.Warn, unpairedNS)
		if err != nil {
			return prollyDiffIter{}, err
		}
	}
	if aligned.To.UnpairedCount > 0 {
		unpairedNS := aligned.To.Unpaired.NodeStore()
		if unpairedNS == nil {
			unpairedNS = toNS
		}
		toUnpairedConverter, err = NewProllyRowConverter(ctx, aligned.To.UnpairedSchema, targetToSchema, ctx.Warn, unpairedNS)
		if err != nil {
			return prollyDiffIter{}, err
		}
	}

	fromKeyless := dp.from != nil && schema.IsKeyless(fsch)
	toKeyless := dp.to != nil && schema.IsKeyless(tsch)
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
		fromKeyless:   fromKeyless,
		toKeyless:     toKeyless,
		fromCm:        fromCm,
		toCm:          toCm,
		fromSide:      aligned.From,
		toSide:        aligned.To,
		ranges:        ranges,
		rows:          make(chan sql.Row, 64),
		errChan:       make(chan error),
		cancel:        cancel,

		fromUnpairedConverter: fromUnpairedConverter,
		toUnpairedConverter:   toUnpairedConverter,
	}

	go func() {
		defer sendRecoveredPanic(child, iter.errChan)
		iter.queueRows(child)
	}()

	return iter, nil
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

// queueRows sends the rows of diffRows to the rows channel, and closes it. It
// sends the first error to errChan instead.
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

// diffRows queues the diff of from and to within ranges, then the unpaired
// rows, and returns the first error.
func (itr prollyDiffIter) diffRows(ctx context.Context) error {
	// TODO: Determine whether or not the schema has changed. If it has, then all rows should count as modifications in the diff.
	if itr.ranges == nil {
		considerAllRowsModified := false
		err := prolly.DiffMaps(ctx, itr.from, itr.to, considerAllRowsModified, itr.queueDiff)
		if err != nil && err != io.EOF {
			return err
		}
	}
	allRows := itr.ranges == nil
	for _, rng := range itr.ranges {
		// if the filter can match all NILs, then we need to return every added/removed diff
		matches, err := rng.Matches(ctx, val.EmptyTuple)
		if err != nil {
			return err
		}
		if matches {
			allRows = true
			err = prolly.DiffMaps(ctx, itr.from, itr.to, false, itr.queueDiff)
		} else {
			err = prolly.RangeDiffMaps(ctx, itr.from, itr.to, rng, itr.queueDiff)
		}
		if err != nil && err != io.EOF {
			return err
		}
	}
	return itr.queueUnpaired(ctx, allRows)
}

// queueUnpaired sends the rows that diff.AlignWithPlan kept apart, as removed
// rows of the from side and added rows of the to side. Unmatched rows are
// emitted after all matched rows rather than merged into key order.
//
// It sends every row when allRows is true, and otherwise only rows whose key
// is within ranges. The rows convert from the schema they are stored with,
// not the rekeyed one.
func (itr prollyDiffIter) queueUnpaired(ctx context.Context, allRows bool) error {
	queue := func(side diff.AlignedSide, d tree.Diff, k, v val.Tuple) error {
		if allRows {
			return itr.queueDiffWith(ctx, d, itr.fromUnpairedConverter, itr.toUnpairedConverter)
		}
		key, err := side.UnpairedKey(ctx, k, v)
		if err != nil {
			return err
		}
		for _, rng := range itr.ranges {
			matchesKey, err := rng.Matches(ctx, key)
			if err != nil {
				return err
			}
			if matchesKey {
				return itr.queueDiffWith(ctx, d, itr.fromUnpairedConverter, itr.toUnpairedConverter)
			}
		}
		return nil
	}
	err := itr.fromSide.IterUnpaired(ctx, func(k, v val.Tuple) error {
		return queue(itr.fromSide, tree.Diff{Type: tree.RemovedDiff, Key: tree.Item(k), From: tree.Item(v)}, k, v)
	})
	if err != nil {
		return err
	}
	return itr.toSide.IterUnpaired(ctx, func(k, v val.Tuple) error {
		return queue(itr.toSide, tree.Diff{Type: tree.AddedDiff, Key: tree.Item(k), To: tree.Item(v)}, k, v)
	})
}

// queueDiff sends the diff table rows of d to the rows channel.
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
	if itr.fromKeyless && itr.toKeyless {
		r, n, err := itr.getDiffRowAndCardinality(ctx, d, fromConv, toConv)
		if err != nil {
			return nil, err
		}
		return &repeatingRowIter{row: r, n: n}, nil
	}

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
	}

	r, err := itr.getDiffTableRow(ctx, d, fromConv, toConv)
	if err != nil {
		return nil, err
	}
	return &repeatingRowIter{row: r, n: n}, nil
}

func (itr prollyDiffIter) getDiffRowAndCardinality(ctx context.Context, d tree.Diff, fromConv, toConv ProllyRowConverter) (r sql.Row, n uint64, err error) {
	switch d.Type {
	case tree.AddedDiff:
		n = val.ReadKeylessCardinality(val.Tuple(d.To))
	case tree.RemovedDiff:
		n = val.ReadKeylessCardinality(val.Tuple(d.From))
	case tree.ModifiedDiff:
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

	r, err = itr.getDiffTableRow(ctx, d, fromConv, toConv)
	if err != nil {
		return nil, 0, err
	}

	return r, n, nil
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
	row[idx] = itr.fromCm.name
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
