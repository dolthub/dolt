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
	// maxKeyRanges also limits goroutines and spill files, which each range has.
	maxKeyRanges = 32
	// minRowsPerRange keeps small tables in one range.
	minRowsPerRange = 4096
	// maxSpillFiles is the most files a range keeps before merging them.
	maxSpillFiles = 8
)

var diffRekeyOpts = schema.RekeyOptions{
	MatchRetaggedColumns:   true,
	IgnoreSecondaryIndexes: true,
}

// commonKeyRow is a stored row along with its value for the common key.
type commonKeyRow struct {
	key              val.Tuple
	srcKey, srcValue val.Tuple
}

// commonKeySorter reads the rows of one side of a diff in common key order,
// sorting them first when they are stored in another order.
type commonKeySorter struct {
	m        prolly.Map
	sch      schema.Schema
	rowCount int
	// numParts is how many equal parts the stored rows are read in.
	numParts int
	keyDesc  *val.TupleDesc
	// keyProj is nil when rows are already stored in common key order.
	keyProj []durable.FieldProjection
	// rangeSorters is empty when keyProj is nil.
	rangeSorters []rangeSorter
	nullKeys     atomic.Uint64
}

// rangeSorter has a lock because parts are read in parallel.
type rangeSorter struct {
	mu     sync.Mutex
	sorter *sort.TupleSorter
}

func newCommonKeySorter(idx durable.Index, sch schema.Schema, plan schema.RekeyPlan) (*commonKeySorter, error) {
	m, err := durable.ProllyMapFromIndex(idx)
	if err != nil {
		return nil, err
	}
	rowCount, err := m.Count()
	if err != nil {
		return nil, err
	}
	s := &commonKeySorter{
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

// partitionByCommonKey splits both sides into the same key ranges, so that each
// range can be compared in parallel.
func partitionByCommonKey(ctx context.Context, from, to *commonKeySorter) (numRanges int, err error) {
	// Only a side already in common key order has ranges that are contiguous in
	// its tree, so it decides the ranges when there is one.
	splitter := to
	if from.keyProj == nil {
		splitter = from
	}
	splits, err := splitter.rangeBoundaries(ctx)
	if err != nil {
		return 0, err
	}
	for _, sorter := range []*commonKeySorter{from, to} {
		if err = sorter.sortIntoRanges(ctx, splits); err != nil {
			return 0, err
		}
	}
	return len(splits) + 1, nil
}

// rangeBoundaries returns sampled keys that split the rows into similar ranges.
func (s *commonKeySorter) rangeBoundaries(ctx context.Context) ([]val.Tuple, error) {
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

func (s *commonKeySorter) iterPart(ctx context.Context, i int) (prolly.MapIter, error) {
	start, stop := s.rowCount*i/s.numParts, s.rowCount*(i+1)/s.numParts
	return s.m.IterOrdinalRange(ctx, uint64(start), uint64(stop))
}

// commonKey returns nil when the key has a NULL. |fields| is reused by callers
// to avoid an allocation for each row.
func (s *commonKeySorter) commonKey(fields [][]byte, key, value val.Tuple) val.Tuple {
	if s.keyProj == nil {
		return key
	}
	for i, proj := range s.keyProj {
		if fields[i] = proj.Field(key, value); fields[i] == nil {
			return nil
		}
	}
	return val.NewTuple(s.m.Pool(), fields...)
}

// sortIntoRanges does nothing when rows are already in common key order.
func (s *commonKeySorter) sortIntoRanges(ctx context.Context, splits []val.Tuple) error {
	if s.keyProj == nil {
		return nil
	}
	s.rangeSorters = make([]rangeSorter, len(splits)+1)
	batchSize := int(memlimit.MemtableSize()) / 2 / len(s.rangeSorters)
	for i := range s.rangeSorters {
		s.rangeSorters[i].sorter = sort.NewTupleSorter(batchSize, maxSpillFiles, func(l, r val.Tuple) (int, error) {
			return s.keyDesc.Compare(ctx, unpackKey(l), unpackKey(r))
		}, tempfiles.MovableTempFileProvider)
	}

	eg, ctx := errgroup.WithContext(ctx)
	for part := range s.numParts {
		eg.Go(func() error {
			return s.sortPart(ctx, splits, part)
		})
	}
	return eg.Wait()
}

func (s *commonKeySorter) sortPart(ctx context.Context, splits []val.Tuple, part int) error {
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
		r := &s.rangeSorters[i]
		r.mu.Lock()
		err = r.sorter.Insert(ctx, packed)
		r.mu.Unlock()
		if err != nil {
			return err
		}
	}
}

func (s *commonKeySorter) close() {
	for i := range s.rangeSorters {
		s.rangeSorters[i].sorter.Close()
	}
}

func (s *commonKeySorter) keyGroups(ctx context.Context, i int) (*keyGroupIter, error) {
	it := &keyGroupIter{desc: s.keyDesc, close: func() {}}
	if s.keyProj == nil {
		iter, err := s.iterPart(ctx, i)
		if err != nil {
			return nil, err
		}
		it.next = func(ctx context.Context) (commonKeyRow, error) {
			k, v, err := iter.Next(ctx)
			return commonKeyRow{key: k, srcKey: k, srcValue: v}, err
		}
	} else {
		sorted, err := s.rangeSorters[i].sorter.Flush(ctx)
		if err != nil {
			return nil, err
		}
		iter, err := sorted.IterAll(ctx)
		if err != nil {
			sorted.Close()
			return nil, err
		}
		it.close = iter.Close
		it.next = func(ctx context.Context) (commonKeyRow, error) {
			packed, err := iter.Next(ctx)
			if err != nil {
				return commonKeyRow{}, err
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

// keyGroupIter groups rows by common key to find duplicate keys.
type keyGroupIter struct {
	desc  *val.TupleDesc
	next  func(context.Context) (commonKeyRow, error)
	close func()

	// row is the first of |count| rows in the group. |count| is zero at the end.
	row   commonKeyRow
	count uint64

	// ahead is the row after the group. Its key is nil at the end.
	ahead commonKeyRow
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
		it.ahead, err = commonKeyRow{}, nil
	}
	return err
}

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

// packRow joins a row into one tuple, since [sort.TupleSorter] sorts tuples:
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

func unpackRow(packed val.Tuple) commonKeyRow {
	key := unpackKey(packed)
	rest := packed[8+len(key):]
	n := binary.BigEndian.Uint32(packed[4:])
	return commonKeyRow{key: key, srcKey: rest[:n], srcValue: rest[n:]}
}

func (s *commonKeySorter) projection(tag uint64) (durable.FieldProjection, bool) {
	kd, vd := s.m.Descriptors()
	return durable.NewFieldProjection(s.sch, kd, vd, tag)
}
