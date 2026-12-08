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

package prolly

import (
	"context"
	"math"
	"sort"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// PrefixRange constructs a Range for Tuples with a prefix of |prefix|.
func PrefixRange(ctx context.Context, prefix val.Tuple, desc *val.TupleDesc) (Range, error) {
	return closedRange(ctx, prefix, prefix, desc)
}

// Range defines a subset of a prolly Tree Tuple index.
//
// Range can be used either to physically partition an index or
// to logically filter an index.
// A Range's physical partition is a contiguous set of Tuples
// containing every Tuple matching the Range's predicates, but
// possibly containing non-matching Tuples.
// Non-matching Tuples can be filtered from physical partitions
// by using RangeFields as logical predicates (see filteredIter).
type Range struct {
	Fields []RangeField
	Desc   *val.TupleDesc
	Tup    val.Tuple
	// SkipRangeMatchCallback is false if any type in the index range
	// expression can return a false positive match. Strings, datetimes,
	// floats, and decimals ranges can prefix match invalid values.
	SkipRangeMatchCallback bool
	// IsContiguous indicates whether this range expression is a
	// single contiguous set of keys on disk. Permit a sequence of
	// (1) zero or more equality restrictions, (2) zero or one
	// non-equality, and (3) no further restrictions.
	IsContiguous bool
}

// RangeField bounds one dimension of a Range.
type RangeField struct {
	Lo, Hi Bound
	// BoundsAreEqual is |true| when |Lo.Value| == |Hi.Value|
	BoundsAreEqual bool
}

type Bound struct {
	Value     []byte
	Binding   bool // positive or negative infinity
	Inclusive bool
}

// aboveStart is used to find the start of the
// physical partition defined by a Range.
func (r Range) aboveStart(ctx context.Context, t val.Tuple) (bool, error) {
	order := r.Desc.Comparator()
	for i := range r.Fields {
		bound := r.Fields[i].Lo
		if !bound.Binding {
			return true, nil
		}

		field := r.Desc.GetField(i, t)
		typ := r.Desc.Types[i]

		cmp, err := order.CompareValues(ctx, i, field, bound.Value, typ)
		if err != nil {
			return false, err
		}
		if cmp < 0 {
			// |field| is outside Range
			return false, nil
		}

		if r.Fields[i].BoundsAreEqual && cmp == 0 {
			// for exact bounds (operators '=' and 'IS')
			// we can use subsequent columns to narrow
			// physical index scans.
			// this is not possible for interval bounds.
			continue
		}

		return cmp > 0 || bound.Inclusive, nil
	}
	return true, nil
}

// belowStop is used to find the end of the
// physical partition defined by a Range.
func (r Range) belowStop(ctx context.Context, t val.Tuple) (bool, error) {
	order := r.Desc.Comparator()
	for i := range r.Fields {
		bound := r.Fields[i].Hi
		if !bound.Binding {
			return true, nil
		}

		field := r.Desc.GetField(i, t)
		typ := r.Desc.Types[i]

		cmp, err := order.CompareValues(ctx, i, field, bound.Value, typ)
		if err != nil {
			return false, err
		}
		if cmp > 0 {
			// |field| is outside Range
			return false, nil
		}

		if r.Fields[i].BoundsAreEqual && cmp == 0 {
			// for exact bounds (operators '=' and 'IS')
			// we can use subsequent columns to narrow
			// physical index scans.
			// this is not possible for interval bounds.
			continue
		}

		return cmp < 0 || bound.Inclusive, nil
	}
	return true, nil
}

// SortRangesByStart orders `ranges` by the physical position of their lower bounds, so that scanning them in
// sequence returns tuples in map order. An unbound field starts before every bound one, and an inclusive bound
// before an exclusive bound on the same value.
func SortRangesByStart(ctx context.Context, ranges []Range) error {
	var err error
	sort.SliceStable(ranges, func(i, j int) bool {
		cmp, cmpErr := compareRangeStarts(ctx, ranges[i], ranges[j])
		if cmpErr != nil {
			err = cmpErr
		}
		return cmp < 0
	})
	return err
}

// MergeIntersectingRanges replaces each group of ranges that share keys with one range spanning the group, so that
// scanning the result visits each key at most once. A merged range can hold keys that none of its ranges held, so it
// checks every key against its bounds, and callers must filter its keys by their original predicates.
func MergeIntersectingRanges(ctx context.Context, ranges []Range) ([]Range, error) {
	if len(ranges) < 2 {
		return ranges, nil
	}
	sorted := append([]Range(nil), ranges...)
	if err := SortRangesByStart(ctx, sorted); err != nil {
		return nil, err
	}
	if allPointRanges(sorted) {
		return dedupeSortedPointRanges(ctx, sorted)
	}
	// Only ranges that overlap on the first field can intersect, so the pairwise merge runs within each such group.
	merged := make([]Range, 0, len(ranges))
	groupStart := 0
	groupHi := sorted[0].Fields[0].Hi
	for i := 1; i <= len(sorted); i++ {
		if i < len(sorted) {
			overlaps, err := boundsOverlap(ctx, sorted[i].Desc, 0, sorted[i].Fields[0].Lo, groupHi)
			if err != nil {
				return nil, err
			}
			if overlaps {
				groupHi, err = outerBound(ctx, sorted[i].Desc.Comparator(), 0, sorted[i].Desc.Types[0], groupHi, sorted[i].Fields[0].Hi, 1)
				if err != nil {
					return nil, err
				}
				continue
			}
		}
		var err error
		merged, err = mergeIntersectingGroup(ctx, merged, sorted[groupStart:i])
		if err != nil {
			return nil, err
		}
		if i < len(sorted) {
			groupStart = i
			groupHi = sorted[i].Fields[0].Hi
		}
	}
	return merged, nil
}

func allPointRanges(ranges []Range) bool {
	for _, r := range ranges {
		for _, f := range r.Fields {
			if !f.BoundsAreEqual || !f.Lo.Inclusive || !f.Hi.Inclusive {
				return false
			}
		}
	}
	return true
}

// dedupeSortedPointRanges drops each point range equal to the one before it. Sorting puts equal points next to each
// other, and point ranges only intersect when they are equal.
func dedupeSortedPointRanges(ctx context.Context, sorted []Range) ([]Range, error) {
	deduped := sorted[:1]
	for _, r := range sorted[1:] {
		cmp, err := compareRangeStarts(ctx, deduped[len(deduped)-1], r)
		if err != nil {
			return nil, err
		}
		if cmp != 0 {
			deduped = append(deduped, r)
		}
	}
	return deduped, nil
}

// mergeIntersectingGroup appends the merged ranges of |group| to |merged|.
func mergeIntersectingGroup(ctx context.Context, merged []Range, group []Range) ([]Range, error) {
	base := len(merged)
	for _, r := range group {
		for i := base; i < len(merged); {
			intersects, err := rangesIntersect(ctx, merged[i], r)
			if err != nil {
				return nil, err
			}
			if !intersects {
				i++
				continue
			}
			r, err = spanRanges(ctx, merged[i], r)
			if err != nil {
				return nil, err
			}
			// |r| grew, so it is checked against every remaining range again.
			merged = append(merged[:i], merged[i+1:]...)
			i = base
		}
		merged = append(merged, r)
	}
	return merged, nil
}

func rangesIntersect(ctx context.Context, a, b Range) (bool, error) {
	for i := range a.Fields {
		aBelowB, err := boundsOverlap(ctx, a.Desc, i, a.Fields[i].Lo, b.Fields[i].Hi)
		if err != nil || !aBelowB {
			return false, err
		}
		bBelowA, err := boundsOverlap(ctx, a.Desc, i, b.Fields[i].Lo, a.Fields[i].Hi)
		if err != nil || !bBelowA {
			return false, err
		}
	}
	return true, nil
}

// boundsOverlap returns whether some value of field |i| is at or above |lo| and at or below |hi|.
func boundsOverlap(ctx context.Context, desc *val.TupleDesc, i int, lo, hi Bound) (bool, error) {
	if !lo.Binding || !hi.Binding {
		return true, nil
	}
	cmp, err := desc.Comparator().CompareValues(ctx, i, lo.Value, hi.Value, desc.Types[i])
	if err != nil {
		return false, err
	}
	return cmp < 0 || (cmp == 0 && lo.Inclusive && hi.Inclusive), nil
}

// spanRanges returns the smallest range that holds every key of |a| and |b|.
func spanRanges(ctx context.Context, a, b Range) (Range, error) {
	order := a.Desc.Comparator()
	fields := make([]RangeField, len(a.Fields))
	for i := range a.Fields {
		typ := a.Desc.Types[i]
		var err error
		fields[i].Lo, err = outerBound(ctx, order, i, typ, a.Fields[i].Lo, b.Fields[i].Lo, -1)
		if err != nil {
			return Range{}, err
		}
		fields[i].Hi, err = outerBound(ctx, order, i, typ, a.Fields[i].Hi, b.Fields[i].Hi, 1)
		if err != nil {
			return Range{}, err
		}
		if fields[i].Lo.Binding && fields[i].Hi.Binding {
			cmp, err := order.CompareValues(ctx, i, fields[i].Lo.Value, fields[i].Hi.Value, typ)
			if err != nil {
				return Range{}, err
			}
			fields[i].BoundsAreEqual = cmp == 0
		}
	}
	return Range{
		Fields: fields,
		Desc:   a.Desc,
	}, nil
}

// outerBound returns whichever of |a| and |b| admits more values: the lower one when |direction| is -1, the higher
// one when it is 1.
func outerBound(ctx context.Context, order val.TupleComparator, i int, typ val.Type, a, b Bound, direction int) (Bound, error) {
	if !a.Binding || !b.Binding {
		return Bound{}, nil
	}
	cmp, err := order.CompareValues(ctx, i, a.Value, b.Value, typ)
	if err != nil {
		return Bound{}, err
	}
	switch {
	case cmp*direction > 0:
		return a, nil
	case cmp*direction < 0:
		return b, nil
	default:
		a.Inclusive = a.Inclusive || b.Inclusive
		return a, nil
	}
}

// compareRangeStarts compares the lower bounds of `a` and `b` field by field.
func compareRangeStarts(ctx context.Context, a, b Range) (int, error) {
	order := a.Desc.Comparator()
	for i := range a.Fields {
		lo, other := a.Fields[i].Lo, b.Fields[i].Lo
		if !lo.Binding || !other.Binding {
			if lo.Binding == other.Binding {
				return 0, nil
			} else if !lo.Binding {
				return -1, nil
			}
			return 1, nil
		}
		cmp, err := order.CompareValues(ctx, i, lo.Value, other.Value, a.Desc.Types[i])
		if err != nil || cmp != 0 {
			return cmp, err
		}
		if lo.Inclusive != other.Inclusive {
			if lo.Inclusive {
				return -1, nil
			}
			return 1, nil
		}
	}
	return 0, nil
}

// Matches returns true if all the filter predicates
// for Range |r| are true for Tuple |t|.
func (r Range) Matches(ctx context.Context, t val.Tuple) (bool, error) {
	order := r.Desc.Comparator()
	for i := range r.Fields {
		field := r.Desc.GetField(i, t)
		typ := r.Desc.Types[i]

		if r.Fields[i].BoundsAreEqual {
			v := r.Fields[i].Lo.Value
			cmp, err := order.CompareValues(ctx, i, field, v, typ)
			if err != nil {
				return false, err
			}
			if cmp == 0 {
				continue
			}
			return false, nil
		}

		lo := r.Fields[i].Lo
		if lo.Binding {
			cmp, err := order.CompareValues(ctx, i, field, lo.Value, typ)
			if err != nil {
				return false, err
			}
			if cmp < 0 || (cmp == 0 && !lo.Inclusive) {
				return false, nil
			}
		}

		hi := r.Fields[i].Hi
		if hi.Binding {
			cmp, err := order.CompareValues(ctx, i, field, hi.Value, typ)
			if err != nil {
				return false, err
			}
			if cmp > 0 || (cmp == 0 && !hi.Inclusive) {
				return false, nil
			}
		}
	}
	return true, nil
}

func (r Range) IsStrictKeyLookup(desc *val.TupleDesc) bool {
	// a strict key is a set of non-nil equality restrictions covering every field of a unique index
	if len(r.Fields) < len(desc.Types) {
		return false
	}
	for i := range r.Fields {
		if !r.Fields[i].BoundsAreEqual {
			return false
		}
	}
	return true
}

// KeyRangeLookup will return a stop key and true if the range can be scanned
// from a start to stop tuple. Otherwise, return a nil key and false. A range
// can be key range scanned if the prefix is exact, and the final field is
// numeric or string. The stop key adds +1 to a numeric final field, and appends
// '0' to a string final field.
// TODO: support non-exact final field, and use range upper bound?
func (r Range) KeyRangeLookup(ctx context.Context, pool pool.BuffPool, ns tree.NodeStore) (val.Tuple, bool, error) {
	if r.Tup == nil {
		return nil, false, nil
	}
	n := len(r.Fields) - 1
	for i := range r.Fields {
		if r.Fields[i].Lo.Value == nil {
			if r.Fields[i].Hi.Value != nil {
				return nil, false, nil
			}
			n = i - 1
			break
		}
		if !r.Fields[i].BoundsAreEqual {
			return nil, false, nil
		}
	}

	if n < 0 {
		// ex: range scan
		return nil, false, nil
	}
	order := r.Desc.Comparator()
	if order.Order(n).Descending {
		// the incremented key precedes the start key
		return nil, false, nil
	}

	for i, typ := range r.Desc.Types[n+1:] {
		if !typ.Nullable {
			// this is checked separately because fulltext descriptors
			// do not match field lengths sometimes
			// todo: why?
			return nil, false, nil
		}
		if order.Order(n + 1 + i).NullsLast {
			// the start key's NULL fields follow every matching key
			return nil, false, nil
		}
	}

	for i := n + 1; i < len(r.Fields); i++ {
		if r.Fields[i].Lo.Value != nil ||
			r.Fields[i].Hi.Value != nil {
			// these shouldn't be possible with regular index semantics,
			// but we manually inline indexes sometimes on the Dolt side,
			// and it's possible we'd change analyzer indexing semantics
			// in the future
			return nil, false, nil
		}

	}

	return IncrementTuple(ctx, r.Tup, n, r.Desc, pool, ns)
}

func IncrementTuple(ctx context.Context, start val.Tuple, n int, desc *val.TupleDesc, pool pool.BuffPool, ns tree.NodeStore) (val.Tuple, bool, error) {
	tb := val.NewTupleBuilder(desc, ns)
	for i := 0; i < n; i++ {
		if i != n {
			// direct copy all but the last field
			tb.PutRaw(i, start.GetField(i))
		}
	}

	// last field will be incremented by one to get the exclusive key
	// range [key, key+1)
	switch desc.Types[n].Enc {
	case val.StringEnc:
		v, ok := desc.GetString(n, start)
		if !ok {
			return nil, false, nil
		}
		tb.PutString(n, string(v)+"\000")
	case val.Int8Enc:
		v, ok := desc.GetInt8(n, start)
		if !ok {
			return nil, false, nil
		}
		tb.PutInt8(n, v+1)
	case val.Uint8Enc:
		v, ok := desc.GetUint8(n, start)
		if !ok {
			return nil, false, nil
		}
		tb.PutUint8(n, v+1)
	case val.Int16Enc:
		v, ok := desc.GetInt16(n, start)
		if !ok {
			return nil, false, nil
		}
		tb.PutInt16(n, v+1)
	case val.Uint16Enc:
		v, ok := desc.GetUint16(n, start)
		if !ok {
			return nil, false, nil
		}
		tb.PutUint16(n, v+1)
	case val.Int32Enc:
		v, ok := desc.GetInt32(n, start)
		if !ok {
			return nil, false, nil
		}
		tb.PutInt32(n, v+1)
	case val.Uint32Enc:
		v, ok := desc.GetUint32(n, start)
		if !ok {
			return nil, false, nil
		}
		tb.PutUint32(n, v+1)
	case val.Int64Enc:
		v, ok := desc.GetInt64(n, start)
		if !ok {
			return nil, false, nil
		}
		tb.PutInt64(n, v+1)
	case val.Uint64Enc:
		v, ok := desc.GetUint64(n, start)
		if !ok {
			return nil, false, nil
		}
		tb.PutUint64(n, v+1)
	case val.Float32Enc:
		v, ok := desc.GetFloat32(n, start)
		if !ok {
			return nil, false, nil
		}
		// increment the finest precision we can represent on disk (little endian)
		tb.PutFloat32(n, math.Float32frombits(math.Float32bits(v)+1))
	case val.Float64Enc:
		v, ok := desc.GetFloat64(n, start)
		if !ok {
			return nil, false, nil
		}
		// increment the finest precision we can represent on disk (little endian)
		tb.PutFloat64(n, math.Float64frombits(math.Float64bits(v)+1))
	case val.DecimalEnc:
		v, ok := desc.GetDecimal(n, start)
		if !ok {
			return nil, false, nil
		}
		_, err := sql.DecimalCtx.Add(v, v, types.DecimalFromInt64(1))
		if err != nil {
			return nil, false, err
		}
		tb.PutDecimal(n, v)
	default:
		return nil, false, nil
	}
	// A NULL prefix field is valid here. Build would reject it.
	stop, err := tb.BuildPermissive(ctx, pool)
	if err != nil {
		return nil, false, err
	}
	cmp, err := desc.Compare(ctx, start, stop)
	if err != nil {
		return nil, false, err
	}
	if cmp >= 0 {
		// If cmp == 0, we lost precision serializing.
		// If cmp > 0, we overflowed and |stop| < |start|.
		// |stop| has to be strictly greater than |start|
		// for this optimization to be valid.
		return nil, false, nil
	}
	return stop, true, nil
}

func rangeStartSearchFn(rng Range) tree.SearchFn {
	return func(ctx context.Context, nd *tree.Node) (int, error) {
		var searchErr error
		idx := sort.Search(nd.Count(), func(i int) (in bool) {
			if searchErr != nil {
				return false
			}
			// if |tup| ∈ |rng|, set |in| to true
			tup := val.Tuple(nd.GetKey(i))
			in, err := rng.aboveStart(ctx, tup)
			if err != nil {
				searchErr = err
				return false
			}
			return in
		})
		return idx, searchErr
	}
}

func rangeStopSearchFn(rng Range) tree.SearchFn {
	return func(ctx context.Context, nd *tree.Node) (idx int, err error) {
		var searchErr error
		idx = sort.Search(nd.Count(), func(i int) (out bool) {
			if searchErr != nil {
				return false
			}
			// if |tup| ∈ |rng|, set |out| to false
			tup := val.Tuple(nd.GetKey(i))
			below, err := rng.belowStop(ctx, tup)
			if err != nil {
				searchErr = err
				return false
			}
			return !below
		})
		return idx, searchErr
	}
}

// closedRange defines an inclusive Range of Tuples from [start, stop].
func closedRange(ctx context.Context, start, stop val.Tuple, desc *val.TupleDesc) (rng Range, err error) {
	rng = Range{
		Fields: make([]RangeField, len(desc.Types)),
		Desc:   desc,
	}
	order := desc.Comparator()
	for i := range rng.Fields {
		lo := desc.GetField(i, start)
		hi := desc.GetField(i, stop)
		cmp, err := order.CompareValues(ctx, i, lo, hi, desc.Types[i])
		if err != nil {
			return Range{}, err
		}
		isEq := cmp == 0
		rng.Fields[i] = RangeField{
			Lo:             Bound{Binding: true, Inclusive: true, Value: lo},
			Hi:             Bound{Binding: true, Inclusive: true, Value: hi},
			BoundsAreEqual: isEq,
		}
	}
	return
}

// OpenStartRange defines a half-open Range of Tuples (start, stop].
func openStartRange(ctx context.Context, start, stop val.Tuple, desc *val.TupleDesc) (rng Range, err error) {
	rng, err = closedRange(ctx, start, stop, desc)
	if err != nil {
		return Range{}, err
	}
	last := len(rng.Fields) - 1
	rng.Fields[last].Lo.Inclusive = false
	rng.Fields[last].BoundsAreEqual = false
	return rng, nil
}

// OpenStopRange defines a half-open Range of Tuples [start, stop).
func openStopRange(ctx context.Context, start, stop val.Tuple, desc *val.TupleDesc) (rng Range, err error) {
	rng, err = closedRange(ctx, start, stop, desc)
	if err != nil {
		return Range{}, err
	}
	last := len(rng.Fields) - 1
	rng.Fields[last].Hi.Inclusive = false
	rng.Fields[last].BoundsAreEqual = false
	return
}

// OpenRange defines a non-inclusive Range of Tuples from (start, stop).
func openRange(ctx context.Context, start, stop val.Tuple, desc *val.TupleDesc) (rng Range, err error) {
	rng, err = closedRange(ctx, start, stop, desc)
	if err != nil {
		return Range{}, err
	}
	last := len(rng.Fields) - 1
	rng.Fields[last].Lo.Inclusive = false
	rng.Fields[last].Hi.Inclusive = false
	rng.Fields[last].BoundsAreEqual = false
	return
}

// GreaterRange defines a Range of Tuples greater than |start|.
func greaterRange(start val.Tuple, desc *val.TupleDesc) (rng Range) {
	rng = greaterOrEqualRange(start, desc)
	last := len(rng.Fields) - 1
	rng.Fields[last].Lo.Inclusive = false
	return
}

// GreaterOrEqualRange defines a Range of Tuples greater than or equal to |start|.
func greaterOrEqualRange(start val.Tuple, desc *val.TupleDesc) (rng Range) {
	rng = Range{
		Fields: make([]RangeField, len(desc.Types)),
		Desc:   desc,
	}
	for i := range rng.Fields {
		lo := desc.GetField(i, start)
		rng.Fields[i] = RangeField{
			Lo: Bound{Binding: true, Inclusive: true, Value: lo},
		}
	}
	return
}

// LesserRange defines a Range of Tuples less than |stop|.
func lesserRange(stop val.Tuple, desc *val.TupleDesc) (rng Range) {
	rng = lesserOrEqualRange(stop, desc)
	last := len(rng.Fields) - 1
	rng.Fields[last].Hi.Inclusive = false
	return
}

// LesserOrEqualRange defines a Range of Tuples less than or equal to |stop|.
func lesserOrEqualRange(stop val.Tuple, desc *val.TupleDesc) (rng Range) {
	rng = Range{
		Fields: make([]RangeField, len(desc.Types)),
		Desc:   desc,
	}
	for i := range rng.Fields {
		hi := desc.GetField(i, stop)
		rng.Fields[i] = RangeField{
			Hi: Bound{Binding: true, Inclusive: true, Value: hi},
		}
	}
	return
}
