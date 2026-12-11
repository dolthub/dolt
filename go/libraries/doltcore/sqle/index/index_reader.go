// Copyright 2020 Dolthub, Inc.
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

package index

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"slices"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

func ProllyRangesForIndex(ctx *sql.Context, index sql.Index, ranges sql.RangeCollection) ([]prolly.Range, error) {
	idx := index.(*doltIndex)
	return idx.prollyRanges(ctx, idx.ns, ranges.(sql.MySQLRangeCollection)...)
}

func RowIterForIndexLookup(ctx *sql.Context, t DoltTableable, lookup sql.IndexLookup, pkSch sql.PrimaryKeySchema, columns []uint64, columnIds sql.ColSet) (sql.ValueRowWriter, error) {
	mysqlRanges, ok := lookup.Ranges.(sql.MySQLRangeCollection)
	if !ok {
		return nil, fmt.Errorf("expected MySQL ranges while creating row iter")
	}
	idx := lookup.Index.(*doltIndex)
	durableState, err := idx.getDurableState(ctx, t)
	if err != nil {
		return nil, err
	}

	prollyRanges, err := idx.prollyRanges(ctx, idx.ns, mysqlRanges...)
	if len(prollyRanges) > 1 {
		return nil, fmt.Errorf("expected a single index range")
	}
	if err != nil {
		return nil, err
	}
	return RowIterForProllyRange(ctx, idx, prollyRanges[0], pkSch, columns, durableState, lookup.IsReverse, columnIds)
}

func RowIterForProllyRange(ctx *sql.Context, idx DoltIndex, r prolly.Range, pkSch sql.PrimaryKeySchema, projections []uint64, durableState *durableIndexState, reverse bool, columnIds sql.ColSet) (sql.ValueRowWriter, error) {
	if projections == nil {
		projections = idx.Schema().GetAllCols().Tags
	}

	primary, err := durableState.primaryMap()
	if err != nil {
		return nil, err
	}
	secondary, err := durableState.secondaryMap()
	if err != nil {
		return nil, err
	}

	if sql.IsKeyless(pkSch.Schema) {
		// in order to resolve row cardinality, keyless indexes must always perform
		// an indirect lookup through the clustered index.
		return newProllyKeylessIndexIter(ctx, idx, r, pkSch, projections, primary, secondary, reverse, columnIds)
	}

	covers := idx.coversColumnsByTag(durableState, projections)
	if covers {
		return newProllyCoveringIndexIter(ctx, idx, r, pkSch, projections, secondary, columnIds)
	}
	return newProllyIndexIter(ctx, idx, r, pkSch, projections, primary, secondary, columnIds)
}

func NewRangePartitionIter(ctx *sql.Context, t DoltTableable, lookup sql.IndexLookup) (sql.PartitionIter, error) {
	mysqlRanges := lookup.Ranges.(sql.MySQLRangeCollection)
	idx := lookup.Index.(*doltIndex)
	if lookup.IsPointLookup {
		return newPointPartitionIter(ctx, lookup, idx)
	}

	var prollyRanges []prolly.Range
	var err error
	prollyRanges, err = idx.prollyRanges(ctx, idx.ns, mysqlRanges...)
	if err != nil {
		return nil, err
	}
	return &rangePartitionIter{
		prollyRanges: rangesInScanOrder(prollyRanges, lookup.IsReverse),
		curr:         0,
		isReverse:    lookup.IsReverse,
	}, nil
}

// rangesInScanOrder returns |ranges| in the order a scan visits them. |ranges| arrives sorted by
// the physical position of its lower bounds (see prolly.SortRangesByStart), so a reverse scan
// visits them back to front. The input is left untouched.
func rangesInScanOrder(ranges []prolly.Range, reverse bool) []prolly.Range {
	if !reverse {
		return ranges
	}
	ordered := slices.Clone(ranges)
	slices.Reverse(ordered)
	return ordered
}

func newPointPartitionIter(ctx *sql.Context, lookup sql.IndexLookup, idx *doltIndex) (sql.PartitionIter, error) {
	prollyRanges, err := idx.prollyRanges(ctx, idx.ns, lookup.Ranges.(sql.MySQLRangeCollection)[0])
	if err != nil {
		return nil, err
	}
	return &pointPartition{
		r: prollyRanges[0],
	}, nil
}

var _ sql.PartitionIter = (*pointPartition)(nil)
var _ sql.Partition = pointPartition{}

type pointPartition struct {
	r    prolly.Range
	used bool
}

func (p pointPartition) Key() []byte {
	return []byte{0}
}

func (p *pointPartition) Close(c *sql.Context) error {
	return nil
}

func (p *pointPartition) Next(c *sql.Context) (sql.Partition, error) {
	if p.used {
		return nil, io.EOF
	}
	p.used = true
	return *p, nil
}

// rangePartitionIter hands out one partition per range, in scan order.
type rangePartitionIter struct {
	// prollyRanges is in scan order, so it is walked front to back regardless of isReverse.
	prollyRanges []prolly.Range
	curr         int
	// isReverse is the direction each partition is scanned in.
	isReverse bool
}

// Close is required by the sql.PartitionIter interface. Does nothing.
func (itr *rangePartitionIter) Close(*sql.Context) error {
	return nil
}

// Next returns the next partition if there is one, or io.EOF if there isn't.
func (itr *rangePartitionIter) Next(_ *sql.Context) (sql.Partition, error) {
	return itr.nextProllyPartition()
}

func (itr *rangePartitionIter) nextProllyPartition() (sql.Partition, error) {
	if itr.curr >= len(itr.prollyRanges) {
		return nil, io.EOF
	}

	var bytes [4]byte
	binary.BigEndian.PutUint32(bytes[:], uint32(itr.curr))
	pr := itr.prollyRanges[itr.curr]
	itr.curr += 1

	return rangePartition{
		prollyRange: pr,
		key:         bytes[:],
		isReverse:   itr.isReverse,
	}, nil
}

type rangePartition struct {
	key         []byte
	prollyRange prolly.Range
	isReverse   bool
}

func (rp rangePartition) Key() []byte {
	return rp.key
}

func GetDurableIndex(ctx *sql.Context,
	tab DoltTableable,
	idx DoltIndex) (durable.Index, error) {
	di := idx.(*doltIndex)
	s, err := di.getDurableState(ctx, tab)
	if err != nil {
		return nil, err
	}
	if s.pending != nil {
		return nil, fmt.Errorf("index %s has edits that have not been materialized", di.ID())
	}
	return s.Secondary, nil
}

// vectorPartitionIter is the sql.PartitionIter for vector indexes.
// Because it only ever has one partition, it also implements sql.Partition
// and returns itself in calls to Next.
type vectorPartitionIter struct {
	Column sql.Expression
	sql.OrderAndLimit
	used bool
}

var _ sql.PartitionIter = (*vectorPartitionIter)(nil)
var _ sql.Partition = vectorPartitionIter{}

// Key returns the key used to distinguish partitions. Since it only ever has one partition,
// this value is unused.
func (v vectorPartitionIter) Key() []byte {
	return nil
}

func (v *vectorPartitionIter) Close(_ *sql.Context) error {
	return nil
}

func (v *vectorPartitionIter) Next(_ *sql.Context) (sql.Partition, error) {
	if v.used {
		return nil, io.EOF
	}
	v.used = true
	return *v, nil
}

func NewVectorPartitionIter(lookup sql.IndexLookup) (sql.PartitionIter, error) {
	return &vectorPartitionIter{
		OrderAndLimit: lookup.VectorOrderAndLimit,
	}, nil
}

// IndexScanBuilder generates secondary lookups for partitions and
// encapsulates fast path optimizations for certain point lookups.
type IndexScanBuilder interface {
	IndexRangeIterable

	// NewPartitionRowIter returns a sql.RowIter for an index partition.
	NewPartitionRowIter(ctx *sql.Context, part sql.Partition, columnIds sql.ColSet) (sql.ValueRowWriter, error)

	// NewSecondaryIter returns an object used to perform secondary lookups
	// for index joins.
	NewSecondaryIter(strict bool, cnt int, nullSafe []bool) (SecondaryLookupIterGen, error)

	// Key returns the table root for caching purposes
	Key() doltdb.DataCacheKey

	// OutputSchema returns the output KV tuple schema
	OutputSchema() schema.Schema

	// WithRowLocker returns a builder like this one whose iterators, of every kind, lock each row with |locker|
	// before returning it. A nil |locker| returns the builder itself.
	WithRowLocker(locker RowLocker) IndexScanBuilder
}

type IndexRangeIterable interface {
	// NewRangeMapIter returns a prolly.MapIter for an index partition.
	NewRangeMapIter(ctx context.Context, r prolly.Range, reverse bool) (prolly.MapIter, error)
}

func NewIndexReaderBuilder(
	ctx *sql.Context,
	tab DoltTableable,
	idx DoltIndex,
	key doltdb.DataCacheKey,
	projections []uint64,
	pkSch sql.PrimaryKeySchema,
) (IndexScanBuilder, error) {
	if projections == nil {
		projections = idx.Schema().GetAllCols().Tags
	}

	di := idx.(*doltIndex)
	s, err := di.getDurableState(ctx, tab)
	if err != nil {
		return nil, err
	}
	base := &baseIndexImplBuilder{
		idx:         di,
		key:         key,
		sch:         pkSch,
		projections: projections,
	}

	if s.pending != nil {
		base.sec = s.pending.secondary
		base.ns = base.sec.NodeStore()
		base.secKd, base.secVd = base.sec.Descriptors()
	} else {
		secondaryIndex := durable.MapFromIndex(s.Secondary)
		base.ns = secondaryIndex.NodeStore()
		base.secKd, base.secVd = secondaryIndex.Descriptors()

		switch si := secondaryIndex.(type) {
		case prolly.Map:
			base.sec = si
		case prolly.ProximityMap:
			base.proximitySecondary = si
			base.isProximity = true
		default:
			return nil, fmt.Errorf("unknown index type %v", secondaryIndex)
		}
	}
	base.prefDesc = base.secKd.PrefixDesc(len(di.columns))

	switch {
	case sql.IsKeyless(pkSch.Schema):
		return &keylessIndexImplBuilder{
			baseIndexImplBuilder: base,
			s:                    s,
		}, nil
	case idx.coversColumnsByTag(s, projections):
		return newCoveringLookupBuilder(base), nil
	case idx.ID() == "PRIMARY":
		// If we are using the primary index, always use a covering lookup builder. In some cases, CoversColumns
		// can return false, for example if a column was modified in an older version and has a different tag than
		// the current schema. In those cases, the primary index is still the best we have, so go ahead and use it.
		return newCoveringLookupBuilder(base), nil
	default:
		return newNonCoveringLookupBuilder(s, base)
	}
}

func newCoveringLookupBuilder(b *baseIndexImplBuilder) *coveringIndexImplBuilder {
	var keyMap, valMap, ordMap val.OrdinalMapping
	if b.idx.IsPrimaryKey() {
		keyMap, valMap, ordMap = primaryIndexMapping(b.idx, b.projections)
	} else {
		keyMap, ordMap = coveringIndexMapping(b.idx, b.projections)
	}
	return &coveringIndexImplBuilder{
		baseIndexImplBuilder: b,
		keyMap:               keyMap,
		valMap:               valMap,
		ordMap:               ordMap,
	}
}

// newNonCoveringLookupBuilder returns a IndexScanBuilder that uses the specified index state and
// base lookup builder to create a nonCoveringIndexImplBuilder that uses the secondary index (from
// |b|) to find the PK row identifier, and then uses that PK to look up the complete row from
// the primary index (from |s|). If a baseIndexImplBuilder built on the primary index is passed in,
// this function returns an error.
func newNonCoveringLookupBuilder(s *durableIndexState, b *baseIndexImplBuilder) (*nonCoveringIndexImplBuilder, error) {
	if b.idx.ID() == "PRIMARY" {
		return nil, fmt.Errorf("incompatible index passed to newNonCoveringLookupBuilder: " +
			"primary index passed, but only secondary indexes are supported")
	}

	primary, err := s.primaryMap()
	if err != nil {
		return nil, err
	}
	priKd, _ := primary.Descriptors()
	tbBld := val.NewTupleBuilder(priKd, primary.NodeStore())
	pkMap := OrdinalMappingFromIndex(b.idx)
	keyProj, valProj, ordProj := projectionMappings(b.idx.Schema(), b.projections)
	return &nonCoveringIndexImplBuilder{
		baseIndexImplBuilder: b,
		pri:                  primary,
		pkBld:                tbBld,
		pkMap:                pkMap,
		keyMap:               keyProj,
		valMap:               valProj,
		ordMap:               ordProj,
	}, nil
}

var _ IndexScanBuilder = (*baseIndexImplBuilder)(nil)
var _ IndexScanBuilder = (*coveringIndexImplBuilder)(nil)
var _ IndexScanBuilder = (*keylessIndexImplBuilder)(nil)
var _ IndexScanBuilder = (*nonCoveringIndexImplBuilder)(nil)

// baseIndexImplBuilder is a common lookup builder for prolly covering and
// non covering index lookups.
type baseIndexImplBuilder struct {
	ns                 tree.NodeStore
	idx                *doltIndex
	secKd              *val.TupleDesc
	secVd              *val.TupleDesc
	prefDesc           *val.TupleDesc
	sec                prolly.MapReader
	sch                sql.PrimaryKeySchema
	projections        []uint64
	proximitySecondary prolly.ProximityMap
	key                doltdb.DataCacheKey
	isProximity        bool
	// rowLocker locks the rows that this builder's iterators return. It is nil for a builder that reads rows
	// without locking them.
	rowLocker RowLocker
}

func (ib *baseIndexImplBuilder) Key() doltdb.DataCacheKey {
	return ib.key
}

func (ib *baseIndexImplBuilder) OutputSchema() schema.Schema {
	return ib.idx.IndexSchema()
}

// NewPartitionRowIter implements IndexScanBuilder
func (ib *baseIndexImplBuilder) NewPartitionRowIter(_ *sql.Context, _ sql.Partition, _ sql.ColSet) (sql.ValueRowWriter, error) {
	panic("cannot call NewRowIter on baseIndexImplBuilder")
}

// NewRangeMapIter implements IndexScanBuilder
func (ib *baseIndexImplBuilder) NewRangeMapIter(_ context.Context, _ prolly.Range, reverse bool) (prolly.MapIter, error) {
	panic("cannot call NewMapIter on baseIndexImplBuilder")
}

func (ib *baseIndexImplBuilder) NewSecondaryIter(strict bool, cnt int, nullSafe []bool) (SecondaryLookupIterGen, error) {
	panic("cannot call NewSecondaryIter on baseIndexImplBuilder")
}

// WithRowLocker implements IndexScanBuilder
func (ib *baseIndexImplBuilder) WithRowLocker(RowLocker) IndexScanBuilder {
	panic("cannot call WithRowLocker on baseIndexImplBuilder")
}

// withRowLocker returns a copy of this builder that locks rows with |locker|.
func (ib *baseIndexImplBuilder) withRowLocker(locker RowLocker) *baseIndexImplBuilder {
	nb := *ib
	nb.rowLocker = locker
	return &nb
}

// newRowLockingIter returns |iter|, which iterates the storage of this builder's index, made to lock the row of each
// entry it returns. It returns |iter| itself for a builder that doesn't lock rows.
func (ib *baseIndexImplBuilder) newRowLockingIter(iter prolly.MapIter, ns tree.NodeStore) prolly.MapIter {
	return NewRowLockingIndexIter(iter, ib.rowLocker, ib.idx, ns)
}

// lockLookupRows returns |gen| made to lock the rows its iterators return, whose keys are those of this builder's
// index, or of the table's primary index if |primaryKeys| is set. It returns |gen| itself for a builder that doesn't
// lock rows.
func (ib *baseIndexImplBuilder) lockLookupRows(gen SecondaryLookupIterGen, primaryKeys bool) SecondaryLookupIterGen {
	if ib.rowLocker == nil {
		return gen
	}

	if primaryKeys {
		return &rowLockingLookupGen{SecondaryLookupIterGen: gen, iter: &rowLockingMapIter{locker: ib.rowLocker}}
	}

	return &rowLockingLookupGen{
		SecondaryLookupIterGen: gen,
		iter:                   newRowLockingIndexIter(ib.rowLocker, ib.idx, gen.NodeStore()),
	}
}

// newPointLookup will create a cursor once, and then use the same cursor for
// every subsequent point lookup. Note that equality joins can have a mix of
// point lookups on concrete values, and range lookups for null matches.
func (ib *baseIndexImplBuilder) newPointLookup(ctx *sql.Context, rang prolly.Range) (iter prolly.MapIter, err error) {
	if ib.isProximity {
		// TODO: It should be possible to do a point lookup with a proximity index.
		return nil, fmt.Errorf("can't perform point lookup with a proximity index")
	}
	err = ib.sec.GetPrefix(ctx, rang.Tup, ib.prefDesc, func(key val.Tuple, value val.Tuple) (err error) {
		if key != nil {
			matches, mErr := rang.Matches(ctx, key)
			if mErr != nil {
				return mErr
			}
			if matches {
				iter = prolly.NewPointLookup(key, value)
				return
			}
		}
		iter = prolly.EmptyPointLookup
		return
	})
	return
}

func (ib *baseIndexImplBuilder) rangeIter(ctx *sql.Context, part sql.Partition) (prolly.MapIter, error) {
	iter, err := ib.newRangeIter(ctx, part)
	if err != nil {
		return nil, err
	}

	return ib.newRowLockingIter(iter, ib.ns), nil
}

func (ib *baseIndexImplBuilder) newRangeIter(ctx *sql.Context, part sql.Partition) (prolly.MapIter, error) {
	switch p := part.(type) {
	case pointPartition:
		return ib.newPointLookup(ctx, p.r)
	case rangePartition:
		if ib.isProximity {
			return nil, fmt.Errorf("range iter not allowed for vector index")
		}
		if p.isReverse {
			return ib.sec.IterRangeReverse(ctx, p.prollyRange)
		} else {
			return ib.sec.IterRange(ctx, p.prollyRange)
		}
	case vectorPartitionIter:
		return nil, fmt.Errorf("ranger iter not allowed for vector partition")
	default:
		panic(fmt.Sprintf("unexpected prolly partition type: %T", part))
	}
}

func (ib *baseIndexImplBuilder) proximityIter(ctx *sql.Context, part vectorPartitionIter) (prolly.MapIter, error) {
	candidateVector, err := part.Literal.Eval(ctx, nil)
	if err != nil {
		return nil, err
	}
	limit, err := part.Limit.Eval(ctx, nil)
	if err != nil {
		return nil, err
	}
	limitVal, _, err := gmstypes.Int64.Convert(ctx, limit)
	if err != nil {
		return nil, err
	}
	if limitVal == nil {
		return nil, fmt.Errorf("vector index lookups must have a non-null limit")
	}
	iter, err := ib.proximitySecondary.GetClosest(ctx, candidateVector, int(limitVal.(int64)))
	if err != nil {
		return nil, err
	}

	return ib.newRowLockingIter(iter, ib.ns), nil
}

// coveringIndexImplBuilder constructs row iters for covering lookups,
// where we only need to cursor seek on a single index to both identify
// target keys and fill all requested projections
type coveringIndexImplBuilder struct {
	*baseIndexImplBuilder

	// keyMap transforms secondary index key tuples into SQL tuples.
	// secondary index value tuples are assumed to be empty.
	keyMap, valMap, ordMap val.OrdinalMapping
}

func NewSequenceRangeIter(ctx context.Context, irIter IndexRangeIterable, ranges []prolly.Range, reverse bool) (prolly.MapIter, error) {
	if len(ranges) == 0 {
		return &strictLookupIter{}, nil
	}
	ranges = rangesInScanOrder(ranges, reverse)
	// TODO: probably need to do something with Doltgres ranges here?
	cur, err := irIter.NewRangeMapIter(ctx, ranges[0], reverse)
	if err != nil || len(ranges) < 2 {
		return cur, err
	}
	return &sequenceRangeIter{
		cur:             cur,
		irIter:          irIter,
		reverse:         reverse,
		remainingRanges: ranges[1:],
	}, nil

}

// sequenceRangeIter iterates a list of ranges into
// an underlying map.
type sequenceRangeIter struct {
	cur    prolly.MapIter
	irIter IndexRangeIterable
	// remainingRanges is in scan order, so it is consumed front to back regardless of reverse.
	remainingRanges []prolly.Range
	// reverse is the direction each range is scanned in.
	reverse bool
}

var _ prolly.MapIter = (*sequenceRangeIter)(nil)

// Next implements prolly.MapIter
func (i *sequenceRangeIter) Next(ctx context.Context) (val.Tuple, val.Tuple, error) {
	k, v, err := i.cur.Next(ctx)
	if err == io.EOF {
		if len(i.remainingRanges) == 0 {
			return nil, nil, io.EOF
		}
		i.cur, err = i.irIter.NewRangeMapIter(ctx, i.remainingRanges[0], i.reverse)
		if err != nil {
			return nil, nil, err
		}
		i.remainingRanges = i.remainingRanges[1:]
		return i.Next(ctx)
	} else if err != nil {
		return nil, nil, err
	}
	return k, v, nil
}

type secIterGen struct {
	m prolly.MapReader
}

func NewSecondaryIterGen(m prolly.MapReader) IndexRangeIterable {
	return secIterGen{m: m}
}

// NewRangeMapIter implements IndexScanBuilder
func (si secIterGen) NewRangeMapIter(ctx context.Context, r prolly.Range, reverse bool) (prolly.MapIter, error) {
	if reverse {
		return si.m.IterRangeReverse(ctx, r)
	} else {
		return si.m.IterRange(ctx, r)
	}
}

func (ib *coveringIndexImplBuilder) OutputSchema() schema.Schema {
	return ib.idx.IndexSchema()
}

// NewRangeMapIter implements IndexScanBuilder
func (ib *coveringIndexImplBuilder) NewRangeMapIter(ctx context.Context, r prolly.Range, reverse bool) (prolly.MapIter, error) {
	if ib.isProximity {
		return nil, fmt.Errorf("range map iter not allowed for vector index")
	}

	var iter prolly.MapIter
	var err error
	if reverse {
		iter, err = ib.sec.IterRangeReverse(ctx, r)
	} else {
		iter, err = ib.sec.IterRange(ctx, r)
	}
	if err != nil {
		return nil, err
	}

	return ib.newRowLockingIter(iter, ib.ns), nil
}

// WithRowLocker implements IndexScanBuilder
func (ib *coveringIndexImplBuilder) WithRowLocker(locker RowLocker) IndexScanBuilder {
	if locker == nil {
		return ib
	}

	nb := *ib
	nb.baseIndexImplBuilder = ib.baseIndexImplBuilder.withRowLocker(locker)
	return &nb
}

// NewPartitionRowIter implements IndexScanBuilder
func (ib *coveringIndexImplBuilder) NewPartitionRowIter(ctx *sql.Context, part sql.Partition, columnIds sql.ColSet) (sql.ValueRowWriter, error) {
	var indexIter prolly.MapIter
	var err error
	if proximityPartition, ok := part.(vectorPartitionIter); ok {
		indexIter, err = ib.proximityIter(ctx, proximityPartition)
	} else {
		indexIter, err = ib.rangeIter(ctx, part)
	}
	if err != nil {
		return nil, err
	}
	columnIdMap := columnIdMapping(ib.idx.Schema(), ib.projections, columnIds)
	return prollyCoveringIndexIter{
		idx:         ib.idx,
		indexIter:   indexIter,
		keyDesc:     ib.secKd,
		valDesc:     ib.secVd,
		keyMap:      ib.keyMap,
		valMap:      ib.valMap,
		ordMap:      ib.ordMap,
		sqlSch:      ib.sch.Schema,
		projections: ib.projections,
		ns:          ib.ns,
		columnIds:   columnIds,
		columnIdMap: columnIdMap,
	}, nil
}

// NewSecondaryIter implements IndexScanBuilder
func (ib *coveringIndexImplBuilder) NewSecondaryIter(strict bool, cnt int, nullSafe []bool) (SecondaryLookupIterGen, error) {
	var gen SecondaryLookupIterGen
	if strict {
		gen = &covStrictSecondaryLookupGen{
			iter:       &strictLookupIter{},
			m:          ib.sec,
			prefixDesc: ib.secKd.PrefixDesc(cnt),
			index:      ib.idx,
		}
	} else {
		gen = &covLaxSecondaryLookupGen{
			m:          ib.sec,
			prefixDesc: ib.secKd.PrefixDesc(cnt),
			index:      ib.idx,
			nullSafe:   nullSafe,
		}
	}

	return ib.lockLookupRows(gen, false), nil
}

// nonCoveringIndexImplBuilder constructs row iters for non-covering lookups,
// where we need to seek on the secondary table for key identity, and then
// the primary table to fill all requested projections.
type nonCoveringIndexImplBuilder struct {
	*baseIndexImplBuilder

	pri   prolly.MapReader
	pkBld *val.TupleBuilder

	pkMap, keyMap, valMap, ordMap val.OrdinalMapping
}

type nonCoveringMapIter struct {
	indexIter prolly.MapIter
	pkBld     *val.TupleBuilder
	primary   prolly.MapReader
	pkMap     val.OrdinalMapping
}

var _ prolly.MapIter = (*nonCoveringMapIter)(nil)

// Next implements prolly.MapIter
func (i *nonCoveringMapIter) Next(ctx context.Context) (val.Tuple, val.Tuple, error) {
	idxKey, _, err := i.indexIter.Next(ctx)
	if err != nil {
		return nil, nil, err
	}
	if idxKey == nil {
		return nil, nil, nil
	}
	for to := range i.pkMap {
		from := i.pkMap.MapOrdinal(to)
		i.pkBld.PutRaw(to, idxKey.GetField(from))
	}
	pk, err := i.pkBld.Build(ctx, sharePool)
	if err != nil {
		return nil, nil, err
	}

	var value val.Tuple
	err = i.primary.Get(ctx, pk, func(_, v val.Tuple) error {
		value = v
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return pk, value, nil
}

func (ib *nonCoveringIndexImplBuilder) OutputSchema() schema.Schema {
	// this refs the table schema
	return ib.baseIndexImplBuilder.idx.Schema()
}

// NewRangeMapIter implements IndexScanBuilder
func (ib *nonCoveringIndexImplBuilder) NewRangeMapIter(ctx context.Context, r prolly.Range, reverse bool) (prolly.MapIter, error) {
	if ib.isProximity {
		return nil, fmt.Errorf("range map iter not allowed for vector index")
	}
	var secIter prolly.MapIter
	var err error
	if reverse {
		secIter, err = ib.sec.IterRangeReverse(ctx, r)
	} else {
		secIter, err = ib.sec.IterRange(ctx, r)
	}
	if err != nil {
		return nil, err
	}

	return &nonCoveringMapIter{
		indexIter: ib.newRowLockingIter(secIter, ib.pri.NodeStore()),
		primary:   ib.pri,
		pkBld:     ib.pkBld,
		pkMap:     ib.pkMap,
	}, nil
}

// WithRowLocker implements IndexScanBuilder
func (ib *nonCoveringIndexImplBuilder) WithRowLocker(locker RowLocker) IndexScanBuilder {
	if locker == nil {
		return ib
	}

	nb := *ib
	nb.baseIndexImplBuilder = ib.baseIndexImplBuilder.withRowLocker(locker)
	return &nb
}

// NewPartitionRowIter implements IndexScanBuilder
func (ib *nonCoveringIndexImplBuilder) NewPartitionRowIter(ctx *sql.Context, part sql.Partition, columnIds sql.ColSet) (sql.ValueRowWriter, error) {
	var indexIter prolly.MapIter
	var err error
	if proximityPartition, ok := part.(vectorPartitionIter); ok {
		indexIter, err = ib.proximityIter(ctx, proximityPartition)
	} else {
		indexIter, err = ib.rangeIter(ctx, part)
	}
	if err != nil {
		return nil, err
	}
	columnIdMap := columnIdMapping(ib.idx.Schema(), ib.projections, columnIds)
	return prollyIndexIter{
		idx:         ib.idx,
		indexIter:   indexIter,
		primary:     ib.pri,
		pkBld:       ib.pkBld,
		pkMap:       ib.pkMap,
		keyMap:      ib.keyMap,
		valMap:      ib.valMap,
		ordMap:      ib.ordMap,
		sqlSch:      ib.sch.Schema,
		projections: ib.projections,
		columnIds:   columnIds,
		columnIdMap: columnIdMap,
	}, nil
}

func (ib *nonCoveringIndexImplBuilder) NewSecondaryIter(strict bool, cnt int, nullSafe []bool) (SecondaryLookupIterGen, error) {
	var gen SecondaryLookupIterGen
	if strict {
		gen = &nonCovStrictSecondaryLookupGen{pri: ib.pri, sec: ib.sec, pkMap: ib.pkMap, pkBld: ib.pkBld, sch: ib.idx.tableSch, prefixDesc: ib.secKd.PrefixDesc(cnt)}
	} else {
		gen = &nonCovLaxSecondaryLookupGen{pri: ib.pri, sec: ib.sec, pkMap: ib.pkMap, pkBld: ib.pkBld, sch: ib.idx.tableSch, prefixDesc: ib.secKd.PrefixDesc(cnt), nullSafe: nullSafe}
	}

	return ib.lockLookupRows(gen, true), nil
}

func NewKeylessIndexImplBuilder(pri, sec durable.Index, idx DoltIndex) *keylessIndexImplBuilder {
	return &keylessIndexImplBuilder{
		baseIndexImplBuilder: &baseIndexImplBuilder{idx: idx.(*doltIndex)},
		s:                    &durableIndexState{Primary: pri, Secondary: sec},
	}
}

// TODO keylessIndexImplBuilder should be similar to the non-covering
// index case, where we will need to reference the primary index,
// but can take advantage of point lookup optimizations
type keylessIndexImplBuilder struct {
	*baseIndexImplBuilder
	s *durableIndexState
}

func (ib *keylessIndexImplBuilder) OutputSchema() schema.Schema {
	return ib.idx.Schema()
}

// NewRangeMapIter implements IndexScanBuilder
func (ib *keylessIndexImplBuilder) NewRangeMapIter(ctx context.Context, r prolly.Range, reverse bool) (prolly.MapIter, error) {
	secondary, err := ib.s.secondaryMap()
	if err != nil {
		return nil, err
	}
	indexIter, err := secondary.IterRange(ctx, r)
	if err != nil {
		return nil, err
	}
	clustered, err := ib.s.primaryMap()
	if err != nil {
		return nil, err
	}
	keyDesc := clustered.KeyDesc()
	indexMap := OrdinalMappingFromIndex(ib.idx)

	keyBld := val.NewTupleBuilder(keyDesc, clustered.NodeStore())
	indexIter = ib.newRowLockingIter(indexIter, clustered.NodeStore())

	return &keylessLookupIter{pri: clustered, secIter: indexIter, pkMap: indexMap, pkBld: keyBld, prefixDesc: keyDesc}, nil
}

// WithRowLocker implements IndexScanBuilder
func (ib *keylessIndexImplBuilder) WithRowLocker(locker RowLocker) IndexScanBuilder {
	if locker == nil {
		return ib
	}

	nb := *ib
	nb.baseIndexImplBuilder = ib.baseIndexImplBuilder.withRowLocker(locker)
	return &nb
}

// NewPartitionRowIter implements IndexScanBuilder
func (ib *keylessIndexImplBuilder) NewPartitionRowIter(ctx *sql.Context, part sql.Partition, columnIds sql.ColSet) (sql.ValueRowWriter, error) {
	var prollyRange prolly.Range
	var reverse bool
	switch p := part.(type) {
	case rangePartition:
		prollyRange = p.prollyRange
		reverse = p.isReverse
	case pointPartition:
		prollyRange = p.r
	}
	primary, err := ib.s.primaryMap()
	if err != nil {
		return nil, err
	}
	secondary, err := ib.s.secondaryMap()
	if err != nil {
		return nil, err
	}
	iter, err := newProllyKeylessIndexIter(ctx, ib.idx, prollyRange, ib.sch, ib.projections, primary, secondary, reverse, columnIds)
	if err != nil {
		return nil, err
	}

	iter.indexIter = ib.newRowLockingIter(iter.indexIter, primary.NodeStore())
	return iter, nil
}

func (ib *keylessIndexImplBuilder) NewSecondaryIter(strict bool, cnt int, nullSafe []bool) (SecondaryLookupIterGen, error) {
	pri, err := ib.s.primaryMap()
	if err != nil {
		return nil, err
	}
	pkDesc, _ := pri.Descriptors()
	pkBld := val.NewTupleBuilder(pkDesc, pri.NodeStore())

	secondary, err := ib.s.secondaryMap()
	if err != nil {
		return nil, err
	}

	gen := &keylessSecondaryLookupGen{
		pri:        pri,
		sec:        secondary,
		sch:        ib.idx.tableSch,
		pkMap:      OrdinalMappingFromIndex(ib.idx),
		pkBld:      pkBld,
		prefixDesc: secondary.KeyDesc().PrefixDesc(cnt),
	}

	return ib.lockLookupRows(gen, true), nil
}
