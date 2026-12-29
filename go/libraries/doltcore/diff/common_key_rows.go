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
	"encoding/binary"
	"errors"
	"io"
	"slices"
	gosort "sort"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/memlimit"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/sort"
	"github.com/dolthub/dolt/go/store/util/tempfiles"
	"github.com/dolthub/dolt/go/store/val"
)

const (
	// maxKeyRanges is the most key ranges a table is split into. Each range has
	// its own goroutine and spill files, so this also bounds both.
	maxKeyRanges = 32
	// minRowsPerRange keeps small tables in one range.
	minRowsPerRange = 4096
	// maxSpillFiles is how many spill files one range keeps before merging them.
	maxSpillFiles = 8
)

var diffRekeyOpts = schema.RekeyOptions{
	MatchColumnNames:       true,
	IgnoreSecondaryIndexes: true,
}

// keyedRow is a stored row along with its value for the common key.
type keyedRow struct {
	key              val.Tuple
	srcKey, srcValue val.Tuple
}

// keyedSide is one side of a diff, read in order of the common key.
type keyedSide struct {
	m   prolly.Map
	sch schema.Schema
	// rowCount is the number of rows in |m|.
	rowCount int
	// numParts is how many equal parts the rows are read in, in stored order.
	numParts int
	// keyDesc describes the common key.
	keyDesc *val.TupleDesc
	// keyProj reads the common key's fields from a stored row. It is nil when
	// the side is already stored in common key order.
	keyProj []fieldProjection
	// sorters holds a sorter for each key range. It is empty when keyProj is
	// nil.
	sorters []rangeSorter
	// nullKeys counts the rows with a NULL in the common key.
	nullKeys atomic.Uint64
}

// rangeSorter sorts the rows of one key range by common key.
type rangeSorter struct {
	mu     sync.Mutex
	sorter *sort.TupleSorter
}

func newKeyedSide(idx durable.Index, sch schema.Schema, plan schema.RekeyPlan) (*keyedSide, error) {
	m, err := durable.ProllyMapFromIndex(idx)
	if err != nil {
		return nil, err
	}
	rowCount, err := m.Count()
	if err != nil {
		return nil, err
	}
	s := &keyedSide{
		m:        m,
		sch:      sch,
		rowCount: rowCount,
		numParts: min(max(rowCount/minRowsPerRange, 1), maxKeyRanges),
		keyDesc:  sch.GetKeyDescriptor(m.NodeStore()),
	}
	if target := plan.Target(); target != nil {
		s.keyDesc = target.GetKeyDescriptor(m.NodeStore())
		for _, col := range target.GetPKCols().GetColumns() {
			proj, _ := s.projection(col.Tag)
			s.keyProj = append(s.keyProj, proj)
		}
	}
	return s, nil
}

// partitionByCommonKey divides the rows of |from| and |to| into the same ranges
// of the common key and returns the number of ranges.
func partitionByCommonKey(ctx context.Context, from, to *keyedSide) (numRanges int, err error) {
	// Only a side already in common key order has ranges that are contiguous in
	// its tree, so it decides the ranges when there is one.
	splitter := to
	if from.keyProj == nil {
		splitter = from
	}
	splits, err := splitter.splitKeys(ctx)
	if err != nil {
		return 0, err
	}
	for _, side := range []*keyedSide{from, to} {
		if err = side.partition(ctx, splits); err != nil {
			return 0, err
		}
	}
	return len(splits) + 1, nil
}

// commonKey returns the common key of a stored row, or nil when it has a NULL.
// |fields| is scratch space for the key's fields.
func (s *keyedSide) commonKey(fields [][]byte, key, value val.Tuple) val.Tuple {
	if s.keyProj == nil {
		return key
	}
	for i, proj := range s.keyProj {
		if fields[i] = proj.get(key, value); fields[i] == nil {
			return nil
		}
	}
	return val.NewTuple(s.m.Pool(), fields...)
}

// splitKeys returns the keys that divide the side into evenly sized ranges.
func (s *keyedSide) splitKeys(ctx context.Context) ([]val.Tuple, error) {
	fields := make([][]byte, len(s.keyProj))
	var splits []val.Tuple
	for i := 1; i < s.numParts; i++ {
		iter, err := s.iterPart(ctx, i)
		if err != nil {
			return nil, err
		}
		k, v, err := iter.Next(ctx)
		if err != nil {
			return nil, err
		}
		if key := s.commonKey(fields, k, v); key != nil {
			splits = append(splits, key)
		}
	}
	var cmpErr error
	slices.SortFunc(splits, func(l, r val.Tuple) int {
		c, err := s.keyDesc.Compare(ctx, l, r)
		cmpErr = errors.Join(cmpErr, err)
		return c
	})
	return splits, cmpErr
}

// iterPart iterates part |i| of the side's rows in stored order.
func (s *keyedSide) iterPart(ctx context.Context, i int) (prolly.MapIter, error) {
	start, stop := s.rowCount*i/s.numParts, s.rowCount*(i+1)/s.numParts
	return s.m.IterOrdinalRange(ctx, uint64(start), uint64(stop))
}

// partition distributes the side's rows into the ranges between |splits|. It
// does nothing when the side is stored in key order.
func (s *keyedSide) partition(ctx context.Context, splits []val.Tuple) error {
	if s.keyProj == nil {
		return nil
	}
	s.sorters = make([]rangeSorter, len(splits)+1)
	batchSize := int(memlimit.MemtableSize()) / 2 / len(s.sorters)
	for i := range s.sorters {
		s.sorters[i].sorter = sort.NewTupleSorter(batchSize, maxSpillFiles, func(l, r val.Tuple) (int, error) {
			return s.keyDesc.Compare(ctx, unpackKey(l), unpackKey(r))
		}, tempfiles.MovableTempFileProvider)
	}

	eg, ctx := errgroup.WithContext(ctx)
	for part := range s.numParts {
		eg.Go(func() error {
			return s.partitionRows(ctx, splits, part)
		})
	}
	return eg.Wait()
}

// partitionRows inserts each row of |part| into the sorter of its key range.
func (s *keyedSide) partitionRows(ctx context.Context, splits []val.Tuple, part int) error {
	iter, err := s.iterPart(ctx, part)
	if err != nil {
		return err
	}
	fields := make([][]byte, len(s.keyProj))
	var packed val.Tuple
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		k, v, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		key := s.commonKey(fields, k, v)
		if key == nil {
			s.nullKeys.Add(1)
			continue
		}
		var cmpErr error
		i := gosort.Search(len(splits), func(i int) bool {
			c, err := s.keyDesc.Compare(ctx, key, splits[i])
			cmpErr = errors.Join(cmpErr, err)
			return c < 0
		})
		if cmpErr != nil {
			return cmpErr
		}
		packed = packRow(packed[:0], key, k, v)
		r := &s.sorters[i]
		r.mu.Lock()
		err = r.sorter.Insert(ctx, packed)
		r.mu.Unlock()
		if err != nil {
			return err
		}
	}
}

func (s *keyedSide) close() {
	for i := range s.sorters {
		s.sorters[i].sorter.Close()
	}
}

// keyGroups returns the rows of key range |i| grouped by common key.
func (s *keyedSide) keyGroups(ctx context.Context, i int) (*keyGroupIter, error) {
	it := &keyGroupIter{desc: s.keyDesc, close: func() {}}
	if s.keyProj == nil {
		iter, err := s.iterPart(ctx, i)
		if err != nil {
			return nil, err
		}
		it.next = func(ctx context.Context) (keyedRow, error) {
			k, v, err := iter.Next(ctx)
			return keyedRow{key: k, srcKey: k, srcValue: v}, err
		}
	} else {
		sorted, err := s.sorters[i].sorter.Flush(ctx)
		if err != nil {
			return nil, err
		}
		iter, err := sorted.IterAll(ctx)
		if err != nil {
			sorted.Close()
			return nil, err
		}
		it.close = iter.Close
		it.next = func(ctx context.Context) (keyedRow, error) {
			packed, err := iter.Next(ctx)
			if err != nil {
				return keyedRow{}, err
			}
			return unpackRow(packed), nil
		}
	}
	if err := it.start(ctx); err != nil {
		it.close()
		return nil, err
	}
	return it, nil
}

// keyGroupIter groups consecutive rows that share a common key.
type keyGroupIter struct {
	desc  *val.TupleDesc
	next  func(context.Context) (keyedRow, error)
	close func()

	// row is the first row of the current group and count its size. count is
	// zero at the end.
	row   keyedRow
	count uint64

	// ahead is the row after the group. Its key is nil at the end.
	ahead keyedRow
}

// start moves to the first group.
func (it *keyGroupIter) start(ctx context.Context) error {
	if err := it.read(ctx); err != nil {
		return err
	}
	return it.advance(ctx)
}

// read reads the next row into |ahead|.
func (it *keyGroupIter) read(ctx context.Context) (err error) {
	it.ahead, err = it.next(ctx)
	if errors.Is(err, io.EOF) {
		it.ahead, err = keyedRow{}, nil
	}
	return err
}

// advance moves to the next group.
func (it *keyGroupIter) advance(ctx context.Context) error {
	it.count = 0
	for it.ahead.key != nil {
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

// packRow appends a [keyedRow] to |buf| as one tuple for [sort.TupleSorter]:
// |len(key)|len(srcKey)|key|srcKey|srcValue|.
func packRow(buf, key, srcKey, srcValue val.Tuple) val.Tuple {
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

// fieldProjection reads a column's field from a stored row.
type fieldProjection struct {
	desc    *val.TupleDesc
	idx     int
	inValue bool
}

func (p fieldProjection) get(srcKey, srcValue val.Tuple) []byte {
	if p.inValue {
		return p.desc.GetField(p.idx, srcValue)
	}
	return p.desc.GetField(p.idx, srcKey)
}

// projection returns the [fieldProjection] of the column with |tag|, or false
// when the column is virtual or missing.
func (s *keyedSide) projection(tag uint64) (fieldProjection, bool) {
	kd, vd := s.m.Descriptors()
	if i, ok := s.sch.GetPKCols().TagToIdx[tag]; ok {
		return fieldProjection{desc: kd, idx: i}, true
	}
	i, ok := s.sch.GetNonPKCols().StoredIndexByTag(tag)
	return fieldProjection{desc: vd, idx: i, inValue: true}, ok
}
