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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	gosort "sort"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/memlimit"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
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
	// UnmatchedKeyConflict reports NULL or colliding common key values.
	UnmatchedKeyConflict UnmatchedFlags = 1 << iota
	// UnmatchedDisjointKeys reports schemas that share no primary key column.
	UnmatchedDisjointKeys
)

const (
	// maxKeyRanges is the most key ranges a table is split into. Each range has
	// its own goroutine and spill files, so this also bounds both.
	maxKeyRanges = 32
	// minRowsPerRange keeps small tables in one range.
	minRowsPerRange = 4096
	// maxSpillFiles is how many spill files one range keeps before merging them.
	maxSpillFiles = 8
	// cancelCheckInterval amortizes ctx.Err checks across row iterations.
	cancelCheckInterval = 256
)

var diffRekeyOpts = schema.RekeyOptions{
	MatchColumnNames:       true,
	IgnoreSecondaryIndexes: true,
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
		return statDisjoint(ctx, ch, from, to, fromSch, toSch)
	}
	if err = sendSizes(ctx, ch, from, to, fromSch, toSch); err != nil {
		return err
	}
	fromSide, err := newKeyedSide(from, fromSch, fromPlan)
	if err != nil {
		return err
	}
	toSide, err := newKeyedSide(to, toSch, toPlan)
	if err != nil {
		return err
	}
	// Only a side already in common key order has ranges that are contiguous in
	// its tree, so it decides the ranges when there is one.
	splitter := toSide
	if toSide.project != nil && fromSide.project == nil {
		splitter = fromSide
	}
	splits, err := splitter.splitKeys(ctx)
	if err != nil {
		return err
	}
	defer fromSide.close()
	defer toSide.close()
	for _, side := range []*keyedSide{fromSide, toSide} {
		if err = side.partition(ctx, splits); err != nil {
			return err
		}
	}
	if nulls := (DiffStatProgress{Removes: fromSide.nulls, Adds: toSide.nulls}); nulls.Removes+nulls.Adds > 0 {
		nulls.Unmatched = UnmatchedKeyConflict
		if err = sendProgress(ctx, ch, nulls); err != nil {
			return err
		}
	}

	cmp := newRowComparer(fromSide, toSide)
	eg, ctx := errgroup.WithContext(ctx)
	for i := range len(splits) + 1 {
		eg.Go(func() error {
			stat, err := statRange(ctx, fromSide, toSide, cmp, i)
			if err != nil {
				return err
			}
			return sendProgress(ctx, ch, stat)
		})
	}
	return eg.Wait()
}

// statDisjoint reports every row of |from| as removed and of |to| as added.
func statDisjoint(ctx context.Context, ch chan DiffStatProgress, from, to durable.Index, fromSch, toSch schema.Schema) error {
	fromEmpty, err := from.Empty()
	if err != nil {
		return err
	}
	toEmpty, err := to.Empty()
	if err != nil {
		return err
	}
	if !fromEmpty && !toEmpty {
		if err = sendProgress(ctx, ch, DiffStatProgress{Unmatched: UnmatchedDisjointKeys}); err != nil {
			return err
		}
	}
	if err = statUnmatched(ctx, ch, from, fromSch, true); err != nil {
		return err
	}
	return statUnmatched(ctx, ch, to, toSch, false)
}

// statRange compares the rows of both sides in key range |i|. Rows are paired
// only when their common key is unique on both sides.
func statRange(ctx context.Context, from, to *keyedSide, cmp rowComparer, i int) (stat DiffStatProgress, err error) {
	fromRows, err := from.rows(ctx, i)
	if err != nil {
		return stat, err
	}
	defer fromRows.close()
	toRows, err := to.rows(ctx, i)
	if err != nil {
		return stat, err
	}
	defer toRows.close()

	for n := 0; ; n++ {
		if n%cancelCheckInterval == 0 && ctx.Err() != nil {
			return stat, ctx.Err()
		}
		var order int
		switch {
		case fromRows.count == 0 && toRows.count == 0:
			return stat, nil
		case fromRows.count == 0:
			order = 1
		case toRows.count == 0:
			order = -1
		default:
			if order, err = to.keyDesc.Compare(ctx, fromRows.row.key, toRows.row.key); err != nil {
				return stat, err
			}
		}
		if fromRows.count > 1 || toRows.count > 1 {
			stat.Unmatched |= UnmatchedKeyConflict
		}
		if order == 0 && fromRows.count == 1 && toRows.count == 1 {
			changed, cells, err := cmp.compare(ctx, fromRows.row, toRows.row)
			if err != nil {
				return stat, err
			}
			if changed {
				stat.Changes++
				stat.CellChanges += cells
			}
		} else {
			if order <= 0 {
				stat.Removes += fromRows.count
			}
			if order >= 0 {
				stat.Adds += toRows.count
			}
		}
		if order <= 0 {
			if err = fromRows.advance(ctx); err != nil {
				return stat, err
			}
		}
		if order >= 0 {
			if err = toRows.advance(ctx); err != nil {
				return stat, err
			}
		}
	}
}

// keyedRow is a stored row along with its value for the common key.
type keyedRow struct {
	key              val.Tuple
	srcKey, srcValue val.Tuple
}

// keyedSide is one side of a diff, read in order of the common key.
type keyedSide struct {
	m   prolly.Map
	n   uint64
	sch schema.Schema
	// keyDesc describes the common key.
	keyDesc *val.TupleDesc
	// project locates the common key's fields in a stored row. It is nil when
	// the side is already stored in common key order.
	project []fieldLoc

	ranges []keyRange
	nulls  uint64
}

// keyRange sorts the rows of one key range that are not stored in key order.
type keyRange struct {
	mu     sync.Mutex
	sorter *sort.TupleSorter
	cmpErr error
}

func newKeyedSide(idx durable.Index, sch schema.Schema, plan schema.RekeyPlan) (*keyedSide, error) {
	m, err := durable.ProllyMapFromIndex(idx)
	if err != nil {
		return nil, err
	}
	n, err := m.Count()
	if err != nil {
		return nil, err
	}
	s := &keyedSide{m: m, n: uint64(n), sch: sch, keyDesc: sch.GetKeyDescriptor(m.NodeStore())}
	if target := plan.Target(); target != nil {
		s.keyDesc = target.GetKeyDescriptor(m.NodeStore())
		for _, col := range target.GetPKCols().GetColumns() {
			loc, _ := locateField(sch, m, col.Tag)
			s.project = append(s.project, loc)
		}
	}
	return s, nil
}

// commonKey returns the common key of a stored row, or nil when it has a NULL.
func (s *keyedSide) commonKey(fields [][]byte, key, value val.Tuple) val.Tuple {
	if s.project == nil {
		return key
	}
	for i, loc := range s.project {
		if fields[i] = loc.get(key, value); fields[i] == nil {
			return nil
		}
	}
	return val.NewTuple(s.m.Pool(), fields...)
}

// splitKeys returns the keys that divide the side into evenly sized ranges.
func (s *keyedSide) splitKeys(ctx context.Context) ([]val.Tuple, error) {
	parts := s.parts()
	fields := make([][]byte, len(s.project))
	var splits []val.Tuple
	for i := uint64(1); i < parts; i++ {
		start, _ := s.partBounds(i, parts)
		iter, err := s.m.IterOrdinalRange(ctx, start, start+1)
		if err != nil {
			return nil, err
		}
		k, v, err := iter.Next(ctx)
		if err != nil {
			return nil, err
		}
		key := s.commonKey(fields, k, v)
		if key != nil {
			splits = append(splits, key)
		}
	}
	if s.project != nil {
		var cmpErr error
		gosort.Slice(splits, func(i, j int) bool {
			c, err := s.keyDesc.Compare(ctx, splits[i], splits[j])
			cmpErr = errors.Join(cmpErr, err)
			return c < 0
		})
		return splits, cmpErr
	}
	return splits, nil
}

// parts returns how many equal parts to divide the side's rows into.
func (s *keyedSide) parts() uint64 {
	return min(max(s.n/minRowsPerRange, 1), maxKeyRanges)
}

func (s *keyedSide) partBounds(i, parts uint64) (start, stop uint64) {
	return s.n * i / parts, s.n * (i + 1) / parts
}

// partition distributes the side's rows into the ranges between |splits|. It
// does nothing when the side is stored in key order.
func (s *keyedSide) partition(ctx context.Context, splits []val.Tuple) error {
	if s.project == nil {
		return nil
	}
	s.ranges = make([]keyRange, len(splits)+1)
	batchSize := int(memlimit.MemtableSize()) / 2 / len(s.ranges)
	for i := range s.ranges {
		r := &s.ranges[i]
		r.sorter = sort.NewTupleSorter(batchSize, maxSpillFiles, func(a, b val.Tuple) bool {
			c, err := s.keyDesc.Compare(ctx, unpackKey(a), unpackKey(b))
			if err != nil {
				r.cmpErr = err
			}
			return c < 0
		}, tempfiles.MovableTempFileProvider)
	}

	var mu sync.Mutex
	parts := s.parts()
	eg, ctx := errgroup.WithContext(ctx)
	for part := range parts {
		eg.Go(func() error {
			start, stop := s.partBounds(part, parts)
			nulls, err := s.partitionRows(ctx, splits, start, stop)
			mu.Lock()
			defer mu.Unlock()
			s.nulls += nulls
			return err
		})
	}
	return eg.Wait()
}

func (s *keyedSide) partitionRows(ctx context.Context, splits []val.Tuple, start, stop uint64) (nulls uint64, err error) {
	iter, err := s.m.IterOrdinalRange(ctx, start, stop)
	if err != nil {
		return 0, err
	}
	fields := make([][]byte, len(s.project))
	for n := 0; ; n++ {
		if n%cancelCheckInterval == 0 && ctx.Err() != nil {
			return nulls, ctx.Err()
		}
		k, v, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			return nulls, nil
		}
		if err != nil {
			return nulls, err
		}
		key := s.commonKey(fields, k, v)
		if key == nil {
			nulls++
			continue
		}
		var cmpErr error
		i := gosort.Search(len(splits), func(i int) bool {
			c, err := s.keyDesc.Compare(ctx, key, splits[i])
			cmpErr = errors.Join(cmpErr, err)
			return c < 0
		})
		if cmpErr != nil {
			return nulls, cmpErr
		}
		if err = s.ranges[i].insert(ctx, packRow(key, k, v)); err != nil {
			return nulls, err
		}
	}
}

func (r *keyRange) insert(ctx context.Context, row val.Tuple) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return errors.Join(r.sorter.Insert(ctx, row), r.cmpErr)
}

func (s *keyedSide) close() {
	for i := range s.ranges {
		s.ranges[i].sorter.Close()
	}
}

// rows returns the rows of key range |i| in common key order.
func (s *keyedSide) rows(ctx context.Context, i int) (*keyGroupIter, error) {
	it := &keyGroupIter{desc: s.keyDesc}
	if s.project == nil {
		start, stop := s.partBounds(uint64(i), s.parts())
		iter, err := s.m.IterOrdinalRange(ctx, start, stop)
		if err != nil {
			return nil, err
		}
		it.next = func(ctx context.Context) (keyedRow, error) {
			k, v, err := iter.Next(ctx)
			return keyedRow{key: k, srcKey: k, srcValue: v}, err
		}
		return it, it.start(ctx)
	}
	sorted, err := s.ranges[i].sorter.Flush(ctx)
	if err = errors.Join(err, s.ranges[i].cmpErr); err != nil {
		return nil, err
	}
	iter, err := sorted.IterAll(ctx)
	if err != nil {
		return nil, err
	}
	it.closer = iter.Close
	it.next = func(ctx context.Context) (keyedRow, error) {
		packed, err := iter.Next(ctx)
		if err != nil {
			return keyedRow{}, err
		}
		return unpackRow(packed), nil
	}
	return it, it.start(ctx)
}

// keyGroupIter groups consecutive rows that share a common key.
type keyGroupIter struct {
	desc   *val.TupleDesc
	next   func(context.Context) (keyedRow, error)
	closer func()

	// row is the first row of the current group and count its size. count is
	// zero at the end.
	row   keyedRow
	count uint64

	ahead keyedRow
	done  bool
}

func (it *keyGroupIter) start(ctx context.Context) error {
	if err := it.read(ctx); err != nil {
		return err
	}
	return it.advance(ctx)
}

func (it *keyGroupIter) read(ctx context.Context) (err error) {
	it.ahead, err = it.next(ctx)
	if errors.Is(err, io.EOF) {
		it.done = true
		return nil
	}
	return err
}

func (it *keyGroupIter) advance(ctx context.Context) error {
	it.count = 0
	for !it.done {
		if it.count == 0 {
			it.row = it.ahead
		} else if c, err := it.desc.Compare(ctx, it.row.key, it.ahead.key); err != nil || c != 0 {
			return err
		}
		it.count++
		if err := it.read(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (it *keyGroupIter) close() {
	if it.closer != nil {
		it.closer()
	}
}

// packRow encodes a [keyedRow] as one tuple for [sort.TupleSorter].
func packRow(key, srcKey, srcValue val.Tuple) val.Tuple {
	buf := make([]byte, 0, 8+len(key)+len(srcKey)+len(srcValue))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(key)))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(srcKey)))
	buf = append(buf, key...)
	buf = append(buf, srcKey...)
	return append(buf, srcValue...)
}

func unpackKey(packed val.Tuple) val.Tuple {
	return packed[8 : 8+binary.BigEndian.Uint32(packed)]
}

func unpackRow(packed val.Tuple) keyedRow {
	key := unpackKey(packed)
	rest := packed[8+len(key):]
	n := binary.BigEndian.Uint32(packed[4:])
	return keyedRow{key: key, srcKey: rest[:n], srcValue: rest[n:]}
}

// fieldLoc locates a column's field in a stored row.
type fieldLoc struct {
	desc    *val.TupleDesc
	idx     int
	inValue bool
}

func (l fieldLoc) get(key, value val.Tuple) []byte {
	if l.inValue {
		return l.desc.GetField(l.idx, value)
	}
	return l.desc.GetField(l.idx, key)
}

// locateField returns where |m| stores the column with |tag|, or false when the
// column is virtual or missing.
func locateField(sch schema.Schema, m prolly.Map, tag uint64) (fieldLoc, bool) {
	kd, vd := m.Descriptors()
	if i, ok := sch.GetPKCols().TagToIdx[tag]; ok {
		return fieldLoc{desc: kd, idx: i}, true
	}
	i, ok := sch.GetNonPKCols().StoredIndexByTag(tag)
	return fieldLoc{desc: vd, idx: i, inValue: true}, ok
}

// rowComparer compares stored rows whose columns may be in different positions,
// or in the key on one side and the value on the other.
type rowComparer struct {
	ns             tree.NodeStore
	shared         [][2]fieldLoc
	dropped, added []fieldLoc
}

func newRowComparer(from, to *keyedSide) rowComparer {
	c := rowComparer{ns: from.m.NodeStore()}
	fromCols, toCols := from.sch.GetAllCols(), to.sch.GetAllCols()
	matched := make(map[uint64]bool)
	for _, col := range fromCols.GetColumns() {
		fromLoc, ok := locateField(from.sch, from.m, col.Tag)
		if !ok {
			continue
		}
		if i, ok := diffRekeyOpts.MatchColumn(toCols, fromCols, col); ok {
			toTag := toCols.GetByIndex(i).Tag
			if toLoc, ok := locateField(to.sch, to.m, toTag); ok {
				matched[toTag] = true
				c.shared = append(c.shared, [2]fieldLoc{fromLoc, toLoc})
				continue
			}
		}
		c.dropped = append(c.dropped, fromLoc)
	}
	for _, col := range toCols.GetColumns() {
		if loc, ok := locateField(to.sch, to.m, col.Tag); ok && !matched[col.Tag] {
			c.added = append(c.added, loc)
		}
	}
	return c
}

// compare reports whether two rows differ and how many cells changed. Values are
// compared as stored, without collations, so an edit that only changes case
// counts. A dropped or added column is a change only when its value is not NULL.
func (c rowComparer) compare(ctx context.Context, from, to keyedRow) (changed bool, cells uint64, err error) {
	for _, locs := range c.shared {
		enc := locs[0].desc.Types[locs[0].idx].Enc
		equal := enc == locs[1].desc.Types[locs[1].idx].Enc
		if equal {
			l, r := locs[0].get(from.srcKey, from.srcValue), locs[1].get(to.srcKey, to.srcValue)
			equal = bytes.Equal(l, r) && (l == nil) == (r == nil)
			if !equal && l != nil && r != nil && val.IsAdaptiveEncoding(enc) {
				// The same value can be stored inline on one side and
				// out-of-band on the other.
				order, err := c.ns.CompareAdaptive(ctx, l, r, enc)
				if err != nil {
					return false, 0, err
				}
				equal = order == 0
			}
		}
		if !equal {
			cells++
		}
	}
	changed = cells > 0
	for _, loc := range c.dropped {
		changed = changed || loc.get(from.srcKey, from.srcValue) != nil
	}
	for _, loc := range c.added {
		changed = changed || loc.get(to.srcKey, to.srcValue) != nil
	}
	return changed, cells + uint64(len(c.added)), nil
}
