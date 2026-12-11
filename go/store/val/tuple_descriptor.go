// Copyright 2021 Dolthub, Inc.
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

package val

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/encodings"

	"github.com/dolthub/dolt/go/libraries/doltcore/dconfig"
	"github.com/dolthub/dolt/go/store/hash"
)

func init() {
	if v := os.Getenv(dconfig.EnvDisableFixedAccess); v != "" {
		disableFixedAccess = true
	}
}

// disableFixedAccess disables fast-access optimizations for
// not-null, fixed-width tuple values. See |makeFixedAccess|.
var disableFixedAccess = false

type fastCmpKind uint8

const (
	fastCmpNone fastCmpKind = iota
	fastCmpInt8
	fastCmpUint8
	fastCmpInt16
	fastCmpUint16
	fastCmpInt32
	fastCmpUint32
	fastCmpInt64
	fastCmpUint64
	fastCmpFloat32
	fastCmpFloat64
	fastCmpHash128
	fastCmpAddr
	fastCmpCell
	fastCmpString
	fastCmpDecimal
)

// TupleDesc describes a Tuple set.
// Data structures that contain Tuples and algorithms that process Tuples
// use a TupleDesc's types to interpret the fields of a Tuple.
type TupleDesc struct {
	Types    []Type
	Handlers []TupleTypeHandler
	cmp      TupleComparator
	fast     FixedAccess
	fastCmp  fastCmpKind
}

// TupleTypeHandler is used to specifically handle types that use extended encoding. Such types are declared by GMS, and
// this is a forward reference for the interface functions that are necessary here.
type TupleTypeHandler interface {
	// SerializedCompare compares two byte slices that each represent a serialized value, without first deserializing
	// the value.
	SerializedCompare(ctx context.Context, v1 []byte, v2 []byte) (int, error)
	// SerializeValue converts the given value into a binary representation.
	SerializeValue(ctx context.Context, val any) ([]byte, error)
	// DeserializeValue converts a binary representation of a value into its canonical type.
	DeserializeValue(ctx context.Context, val []byte) (any, error)
	// FormatValue returns a string version of the value. Primarily intended for display.
	FormatValue(val any) (string, error)
	// SerializationCompatible returns true if this TupleTypeHandler is binary compatible with the other TupleTypeHandler.
	SerializationCompatible(other TupleTypeHandler) bool
	// ConvertSerialized converts |val| from the type handled by |other| to the type handled by this TupleTypeHandler.
	ConvertSerialized(ctx context.Context, other TupleTypeHandler, val []byte) ([]byte, error)
}

// TupleDescriptorArgs are a set of optional arguments for TupleDesc creation.
type TupleDescriptorArgs struct {
	Comparator TupleComparator
	Handlers   []TupleTypeHandler
	// ValueStore, if non-nil, is attached to the TupleDesc's Comparator via |WithValueStore|.
	// It is required when comparing tuples with adaptive-encoded fields.
	ValueStore ValueStore
	// ColumnOrders, if non-nil, is the sort order of the leading fields. Fields past its end and every field of a nil
	// slice are ascending with NULLs first.
	ColumnOrders []sql.IndexColumnOrder
}

// NewTupleDescriptor makes a TupleDescriptor from |types|.
func NewTupleDescriptor(types ...Type) *TupleDesc {
	return NewTupleDescriptorWithArgs(TupleDescriptorArgs{}, types...)
}

// NewTupleDescriptorWithArgs returns a TupleDesc based on the given arguments.
func NewTupleDescriptorWithArgs(args TupleDescriptorArgs, types ...Type) (td *TupleDesc) {
	if len(types) > MaxTupleFields {
		panic("tuple field maxIdx exceeds maximum")
	}
	for _, typ := range types {
		if typ.Enc == NullEnc {
			panic("invalid encoding")
		}
	}
	if args.Comparator == nil {
		args.Comparator = &DefaultTupleComparator{}
	}
	if hasNonDefaultOrder(args.ColumnOrders) {
		args.Comparator = &OrderedTupleComparator{innerCmp: args.Comparator, orders: args.ColumnOrders}
	}
	args.Comparator = (&ExtendedTupleComparator{
		innerCmp: args.Comparator,
		handlers: args.Handlers,
	}).Validated(types)
	if args.ValueStore != nil {
		args.Comparator = args.Comparator.WithValueStore(args.ValueStore)
	}

	fast := makeFixedAccess(types)
	td = &TupleDesc{
		Types:    types,
		Handlers: args.Handlers,
		cmp:      args.Comparator,
		fast:     fast,
		fastCmp:  makeFastCmp(types, args.Comparator, fast),
	}
	return
}

func IterAddressFields(td *TupleDesc, cb func(int, Type)) {
	for i, typ := range td.Types {
		switch typ.Enc {
		case BytesAddrEnc, StringAddrEnc,
			JSONAddrEnc, CommitAddrEnc, GeomAddrEnc:
			cb(i, typ)
		}
	}
}

func IterAdaptiveFields(td *TupleDesc, cb func(int, Type)) {
	for i, typ := range td.Types {
		switch typ.Enc {
		case BytesAdaptiveEnc, StringAdaptiveEnc, ExtendedAdaptiveEnc, GeomAdaptiveEnc, JsonAdaptiveEnc:
			cb(i, typ)
		}
	}
}

type FixedAccess []ByteSize

func makeFixedAccess(types []Type) (acc FixedAccess) {
	if disableFixedAccess {
		return nil
	}

	off := ByteSize(0)
	acc = make(FixedAccess, 0, len(types))
	for _, typ := range types {
		if typ.Nullable {
			break
		}
		sz, ok := sizeFromType(typ)
		if !ok {
			break
		}
		off += sz
		acc = append(acc, off)
	}

	return
}

// AddressFieldCount returns the number of fields in the TupleDesc that are either address-encoded or adaptive-encoded,
// and thus require address lookups to access. For adaptive encoded fields, this count is a maximum.
func (td *TupleDesc) AddressFieldCount() (n int) {
	IterAddressFields(td, func(int, Type) {
		n++
	})
	IterAdaptiveFields(td, func(int, Type) {
		n++
	})
	return
}

// PrefixDesc returns a descriptor for the first n types.
func (td *TupleDesc) PrefixDesc(n int) *TupleDesc {
	if len(td.Handlers) == 0 {
		return NewTupleDescriptorWithArgs(TupleDescriptorArgs{Comparator: td.cmp.Prefix(n)}, td.Types[:n]...)
	}
	return NewTupleDescriptorWithArgs(TupleDescriptorArgs{Comparator: td.cmp.Prefix(n), Handlers: td.Handlers[:n]}, td.Types[:n]...)
}

// GetField returns the ith field of |tup|.
func (td *TupleDesc) GetField(i int, tup Tuple) []byte {
	if i < len(td.fast) {
		cnt := tup.Count()
		if i >= cnt {
			return nil
		}
		var start, stop ByteSize
		if i != 0 {
			start = td.fast[i-1]
		}
		stop = td.fast[i]
		return tup[start:stop]
	}
	return tup.GetField(i)
}

func makeFastCmp(types []Type, cmp TupleComparator, fast FixedAccess) fastCmpKind {
	if len(types) != 1 {
		return fastCmpNone
	}
	if _, ok := cmp.(*DefaultTupleComparator); !ok {
		return fastCmpNone
	}
	if len(fast) == 1 {
		switch types[0].Enc {
		case Int8Enc:
			return fastCmpInt8
		case Uint8Enc:
			return fastCmpUint8
		case Int16Enc:
			return fastCmpInt16
		case Uint16Enc, EnumEnc:
			return fastCmpUint16
		case Int32Enc:
			return fastCmpInt32
		case Uint32Enc, DateEnc:
			return fastCmpUint32
		case Int64Enc, DatetimeEnc, TimeEnc:
			return fastCmpInt64
		case Uint64Enc, Bit64Enc, SetEnc:
			return fastCmpUint64
		case Float32Enc:
			return fastCmpFloat32
		case Float64Enc:
			return fastCmpFloat64
		case Hash128Enc:
			return fastCmpHash128
		case GeomAddrEnc, BytesAddrEnc, CommitAddrEnc, JSONAddrEnc, StringAddrEnc:
			return fastCmpAddr
		case CellEnc:
			return fastCmpCell
		}
		return fastCmpNone
	}
	switch types[0].Enc {
	case StringEnc, ByteStringEnc:
		return fastCmpString
	case DecimalEnc:
		return fastCmpDecimal
	}
	return fastCmpNone
}

// Compare compares |left| and |right|.
func (td *TupleDesc) Compare(ctx context.Context, left, right Tuple) (cmp int, err error) {
	switch td.fastCmp {
	case fastCmpNone:
		return td.cmp.Compare(ctx, left, right, td)
	case fastCmpInt64:
		l := int64(binary.LittleEndian.Uint64(left))
		r := int64(binary.LittleEndian.Uint64(right))
		if l < r {
			return -1, nil
		} else if l > r {
			return 1, nil
		}
		return 0, nil
	case fastCmpUint64:
		l := binary.LittleEndian.Uint64(left)
		r := binary.LittleEndian.Uint64(right)
		if l < r {
			return -1, nil
		} else if l > r {
			return 1, nil
		}
		return 0, nil
	case fastCmpInt32:
		l := int32(binary.LittleEndian.Uint32(left))
		r := int32(binary.LittleEndian.Uint32(right))
		if l < r {
			return -1, nil
		} else if l > r {
			return 1, nil
		}
		return 0, nil
	case fastCmpUint32:
		l := binary.LittleEndian.Uint32(left)
		r := binary.LittleEndian.Uint32(right)
		if l < r {
			return -1, nil
		} else if l > r {
			return 1, nil
		}
		return 0, nil
	case fastCmpString:
		lf := firstField(left)
		rf := firstField(right)
		if lf == nil || rf == nil {
			if lf == nil && rf == nil {
				return 0, nil
			} else if lf == nil {
				return -1, nil
			}
			return 1, nil
		}
		return bytes.Compare(lf[:len(lf)-1], rf[:len(rf)-1]), nil
	case fastCmpDecimal:
		lf := firstField(left)
		rf := firstField(right)
		if lf == nil || rf == nil {
			if lf == nil && rf == nil {
				return 0, nil
			} else if lf == nil {
				return -1, nil
			}
			return 1, nil
		}
		return compareDecimalBytes(lf, rf), nil
	case fastCmpHash128:
		return bytes.Compare(left[:hash128Size], right[:hash128Size]), nil
	case fastCmpAddr:
		return bytes.Compare(left[:hash.ByteLen], right[:hash.ByteLen]), nil
	case fastCmpCell:
		return bytes.Compare(left[:cellSize], right[:cellSize]), nil
	case fastCmpInt16:
		return compareInt16(int16(binary.LittleEndian.Uint16(left)), int16(binary.LittleEndian.Uint16(right))), nil
	case fastCmpUint16:
		return compareUint16(binary.LittleEndian.Uint16(left), binary.LittleEndian.Uint16(right)), nil
	case fastCmpInt8:
		return compareInt8(int8(left[0]), int8(right[0])), nil
	case fastCmpUint8:
		return compareUint8(left[0], right[0]), nil
	case fastCmpFloat64:
		return compareFloat64(math.Float64frombits(binary.LittleEndian.Uint64(left)), math.Float64frombits(binary.LittleEndian.Uint64(right))), nil
	case fastCmpFloat32:
		return compareFloat32(math.Float32frombits(binary.LittleEndian.Uint32(left)), math.Float32frombits(binary.LittleEndian.Uint32(right))), nil
	default:
		return td.cmp.Compare(ctx, left, right, td)
	}
}

// CompareField compares |value| with the ith field of |tup|.
func (td *TupleDesc) CompareField(ctx context.Context, value []byte, i int, tup Tuple) (cmp int, err error) {
	var v []byte
	if i < len(td.fast) {
		var start, stop ByteSize
		if i != 0 {
			start = td.fast[i-1]
		}
		stop = td.fast[i]
		v = tup[start:stop]
	} else {
		v = tup.GetField(i)
	}
	return td.cmp.CompareValues(ctx, i, value, v, td.Types[i])
}

// Comparator returns this TupleDesc's TupleComparator.
func (td *TupleDesc) Comparator() TupleComparator {
	return td.cmp
}

// Count returns the number of fields in the TupleDesc.
func (td *TupleDesc) Count() int {
	return len(td.Types)
}

// IsNull returns true if the ith field of the Tuple is NULL.
func (td *TupleDesc) IsNull(i int, tup Tuple) bool {
	b := td.GetField(i, tup)
	return b == nil
}

func (td *TupleDesc) HasNulls(tup Tuple) bool {
	if tup.Count() < td.Count() {
		return true
	}
	for i := range td.Types {
		if tup.FieldIsNull(i) {
			return true
		}
	}
	return false
}

// GetFixedAccess returns the FixedAccess for this tuple descriptor.
func (td *TupleDesc) GetFixedAccess() FixedAccess {
	return td.fast
}

// WithoutFixedAccess returns a copy of |td| without fixed access metadata.
func (td *TupleDesc) WithoutFixedAccess() *TupleDesc {
	return &TupleDesc{Types: td.Types, Handlers: td.Handlers, cmp: td.cmp}
}

// GetBool reads a bool from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetBool(i int, tup Tuple) (v bool, ok bool) {
	td.expectEncoding(i, Int8Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readBool(b), true
	}
	return
}

// GetInt8 reads an int8 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetInt8(i int, tup Tuple) (v int8, ok bool) {
	td.expectEncoding(i, Int8Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readInt8(b), true
	}
	return
}

// GetUint8 reads a uint8 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetUint8(i int, tup Tuple) (v uint8, ok bool) {
	td.expectEncoding(i, Uint8Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readUint8(b), true
	}
	return
}

// GetInt16 reads an int16 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetInt16(i int, tup Tuple) (v int16, ok bool) {
	td.expectEncoding(i, Int16Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readInt16(b), true
	}
	return
}

// GetUint16 reads a uint16 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetUint16(i int, tup Tuple) (v uint16, ok bool) {
	td.expectEncoding(i, Uint16Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = ReadUint16(b), true
	}
	return
}

// GetInt32 reads an int32 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetInt32(i int, tup Tuple) (v int32, ok bool) {
	td.expectEncoding(i, Int32Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readInt32(b), true
	}
	return
}

// GetUint32 reads a uint32 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetUint32(i int, tup Tuple) (v uint32, ok bool) {
	td.expectEncoding(i, Uint32Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = ReadUint32(b), true
	}
	return
}

// GetInt64 reads an int64 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetInt64(i int, tup Tuple) (v int64, ok bool) {
	td.expectEncoding(i, Int64Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readInt64(b), true
	}
	return
}

// GetUint64 reads a uint64 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetUint64(i int, tup Tuple) (v uint64, ok bool) {
	td.expectEncoding(i, Uint64Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readUint64(b), true
	}
	return
}

// GetFloat32 reads a float32 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetFloat32(i int, tup Tuple) (v float32, ok bool) {
	td.expectEncoding(i, Float32Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readFloat32(b), true
	}
	return
}

// GetFloat64 reads a float64 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetFloat64(i int, tup Tuple) (v float64, ok bool) {
	td.expectEncoding(i, Float64Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readFloat64(b), true
	}
	return
}

// GetBit reads a uint64 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetBit(i int, tup Tuple) (v uint64, ok bool) {
	td.expectEncoding(i, Bit64Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readBit64(b), true
	}
	return
}

// GetDecimal reads a float64 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetDecimal(i int, tup Tuple) (v *apd.Decimal, ok bool) {
	td.expectEncoding(i, DecimalEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readDecimal(b), true
	}
	return
}

// GetYear reads an int16 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetYear(i int, tup Tuple) (v int16, ok bool) {
	td.expectEncoding(i, YearEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readYear(b), true
	}
	return
}

// GetDate reads a time.Time from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetDate(i int, tup Tuple) (v time.Time, ok bool) {
	td.expectEncoding(i, DateEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readDate(b), true
	}
	return
}

// GetSqlTime reads an int64 encoded Time value, representing a duration as a number of microseconds,
// from the ith field of the Tuple. If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetSqlTime(i int, tup Tuple) (v int64, ok bool) {
	td.expectEncoding(i, TimeEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readInt64(b), true
	}
	return
}

// GetDatetime reads a time.Time from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetDatetime(i int, tup Tuple) (v time.Time, ok bool) {
	td.expectEncoding(i, DatetimeEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readDatetime(b), true
	}
	return
}

// GetEnum reads a uin16 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetEnum(i int, tup Tuple) (v uint16, ok bool) {
	td.expectEncoding(i, EnumEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readEnum(b), true
	}
	return
}

// GetSet reads a uint64 from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetSet(i int, tup Tuple) (v uint64, ok bool) {
	td.expectEncoding(i, SetEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v, ok = readSet(b), true
	}
	return
}

// GetString reads a string from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetString(i int, tup Tuple) (v string, ok bool) {
	td.expectEncoding(i, StringEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v = readString(b)
		ok = true
	}
	return
}

// GetBytes reads a []byte from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetBytes(i int, tup Tuple) (v []byte, ok bool) {
	td.expectEncoding(i, ByteStringEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v = readByteString(b)
		ok = true
	}
	return
}

// GetJSON reads a []byte from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetJSON(i int, tup Tuple) (v []byte, ok bool) {
	td.expectEncoding(i, JSONEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v = readByteString(b)
		ok = true
	}
	return
}

// GetGeometry reads a []byte from the ith field of the Tuple.
// If the ith field is NULL, |ok| is set to false.
func (td *TupleDesc) GetGeometry(i int, tup Tuple) (v []byte, ok bool) {
	// TODO: we are support both Geometry and GeometryAddr for now, so we can't expect just one
	// td.expectEncoding(i, GeometryEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v = readByteString(b)
		ok = true
	}
	return
}

func (td *TupleDesc) GetGeometryAddr(i int, tup Tuple) (hash.Hash, bool) {
	// TODO: we are support both Geometry and GeometryAddr for now, so we can't expect just one
	// td.expectEncoding(i, GeomAddrEnc)
	return td.GetAddr(i, tup)
}

// GetGeomAdaptiveValue returns either a Geometry value or a GeometryStorage depending on whether it is stored inlined.
func (td *TupleDesc) GetGeomAdaptiveValue(ctx context.Context, i int, vs ValueStore, tup Tuple) (any, bool, error) {
	td.expectEncoding(i, GeomAdaptiveEnc)
	return getGeomAdaptiveValue(ctx, vs, td.GetField(i, tup))
}

// getGeomAdaptiveValue returns either a Geometry value or a GeometryStorage depending on whether it is stored inlined.
func getGeomAdaptiveValue(ctx context.Context, vs ValueStore, val []byte) (any, bool, error) {
	adaptiveValue := AdaptiveValue(val)
	if len(adaptiveValue) == 0 {
		return nil, false, nil
	}
	if adaptiveValue.isInlined() {
		bytes, err := adaptiveValue.getUnderlyingBytes(ctx, vs)
		return bytes, err == nil, err
	}
	gs, err := adaptiveValue.convertToGeometryStorage(ctx, vs)
	return gs, err == nil, err
}

func (td *TupleDesc) GetHash128(i int, tup Tuple) (v []byte, ok bool) {
	td.expectEncoding(i, Hash128Enc)
	b := td.GetField(i, tup)
	if b != nil {
		v = b
		ok = true
	}
	return
}

// GetExtended reads a byte slice from the ith field of the Tuple.
func (td *TupleDesc) GetExtended(i int, tup Tuple) ([]byte, bool) {
	td.expectEncoding(i, ExtendedEnc)
	v := td.GetField(i, tup)
	return v, v != nil
}

// GetExtendedAddr reads a hash from the ith field of the Tuple.
func (td *TupleDesc) GetExtendedAddr(i int, tup Tuple) (hash.Hash, bool) {
	td.expectEncoding(i, ExtendedAddrEnc)
	return td.GetAddr(i, tup)
}

// GetExtended reads a byte slice from the ith field of the Tuple.
func (td *TupleDesc) GetExtendedAdaptiveValue(i int, tup Tuple) ([]byte, bool) {
	td.expectEncoding(i, ExtendedAdaptiveEnc)
	v := td.GetField(i, tup)
	return v, v != nil
}

func (td *TupleDesc) GetJSONAddr(i int, tup Tuple) (hash.Hash, bool) {
	td.expectEncoding(i, JSONAddrEnc)
	return td.GetAddr(i, tup)
}

func (td *TupleDesc) GetStringAddr(i int, tup Tuple) (hash.Hash, bool) {
	td.expectEncoding(i, StringAddrEnc)
	return td.GetAddr(i, tup)
}

func (td *TupleDesc) GetBytesAddr(i int, tup Tuple) (hash.Hash, bool) {
	td.expectEncoding(i, BytesAddrEnc)
	return td.GetAddr(i, tup)
}

// GetBytesAdaptiveValue returns either a []byte or a BytesWrapper, but Go doesn't allow us to use a single type for that.
func (td *TupleDesc) GetBytesAdaptiveValue(ctx context.Context, i int, vs ValueStore, tup Tuple) (interface{}, bool, error) {
	td.expectEncoding(i, BytesAdaptiveEnc)
	return GetBytesAdaptiveValue(ctx, vs, td.GetField(i, tup))
}

func GetBytesAdaptiveValue(ctx context.Context, vs ValueStore, val []byte) (interface{}, bool, error) {
	adaptiveValue := AdaptiveValue(val)
	if len(adaptiveValue) == 0 {
		return nil, false, nil
	}
	if adaptiveValue.isInlined() {
		val, err := adaptiveValue.getUnderlyingBytes(ctx, vs)
		return val, err == nil, err
	}
	valBytes, err := adaptiveValue.convertToByteArray(ctx, vs, nil)
	return valBytes, err == nil, err
}

// GetStringAdaptiveValue returns either a string or a StringWrapper, but Go doesn't allow us to use a single type for that.
func (td *TupleDesc) GetStringAdaptiveValue(ctx context.Context, i int, vs ValueStore, tup Tuple) (interface{}, bool, error) {
	td.expectEncoding(i, StringAdaptiveEnc)
	adaptiveValue := AdaptiveValue(td.GetField(i, tup))
	if len(adaptiveValue) == 0 {
		return nil, false, nil
	}
	if adaptiveValue.isInlined() {
		val, err := adaptiveValue.getUnderlyingBytes(ctx, vs)
		return encodings.BytesToString(val), err == nil, err
	}
	valText, err := adaptiveValue.convertToTextStorage(ctx, vs, nil)
	return valText, err == nil, err
}

// GetJsonAdaptiveValue reads a JSON value from an adaptive-encoded field, returning a *JsonAdaptiveStorage
// that defers byte loading and JSON deserialization until the value is actually needed.
func (td *TupleDesc) GetJsonAdaptiveValue(ctx context.Context, i int, vs ValueStore, tup Tuple) (any, bool, error) {
	td.expectEncoding(i, JsonAdaptiveEnc)
	return GetJsonAdaptiveValue(ctx, vs, td.GetField(i, tup))
}

// GetJsonAdaptiveValue is the standalone version used when a TupleDesc is not available.
func GetJsonAdaptiveValue(ctx context.Context, vs ValueStore, field []byte) (any, bool, error) {
	adaptiveValue := AdaptiveValue(field)
	if adaptiveValue.IsNull() {
		return nil, false, nil
	}
	if adaptiveValue.isInlined() {
		bytes, err := adaptiveValue.getUnderlyingBytes(ctx, vs)
		return bytes, err == nil, err
	}
	gs, err := adaptiveValue.convertToJsonStorage(ctx, vs)
	return gs, err == nil, err
}

func (td *TupleDesc) GetCommitAddr(i int, tup Tuple) (v hash.Hash, ok bool) {
	td.expectEncoding(i, CommitAddrEnc)
	return td.GetAddr(i, tup)
}

func (td *TupleDesc) GetAddr(i int, tup Tuple) (hash.Hash, bool) {
	b := td.GetField(i, tup)
	if b == nil {
		return hash.Hash{}, false
	}
	return hash.New(b), true
}

func (td *TupleDesc) expectEncoding(i int, enc Encoding) {
	if td.Types[i].Enc != enc {
		panic("incorrect value encoding")
	}
}

func (td *TupleDesc) ExpectEncoding(i int, encodings ...Encoding) {
	for _, enc := range encodings {
		if enc == td.Types[i].Enc {
			return
		}
	}
	panic("incorrect value encoding")
}

func (td *TupleDesc) GetCell(i int, tup Tuple) (v Cell, ok bool) {
	td.expectEncoding(i, CellEnc)
	b := td.GetField(i, tup)
	if b != nil {
		v = readCell(b)
		ok = true
	}
	return
}

// Format prints a Tuple as a string.
func (td *TupleDesc) Format(ctx context.Context, tup Tuple) string {
	if tup == nil || tup.Count() == 0 {
		return "( )"
	}

	var sb strings.Builder
	sb.WriteString("( ")

	seenOne := false
	for i := range td.Types {
		if seenOne {
			sb.WriteString(", ")
		}
		seenOne = true
		sb.WriteString(td.FormatValue(ctx, i, tup.GetField(i)))
	}
	sb.WriteString(" )")
	return sb.String()
}

func (td *TupleDesc) FormatValue(ctx context.Context, i int, value []byte) string {
	if value == nil {
		return "NULL"
	}
	return td.formatValue(ctx, td.Types[i].Enc, i, value)
}

func (td *TupleDesc) formatValue(ctx context.Context, enc Encoding, i int, value []byte) string {
	switch enc {
	case Int8Enc:
		v := readInt8(value)
		return strconv.Itoa(int(v))
	case Uint8Enc:
		v := readUint8(value)
		return strconv.Itoa(int(v))
	case Int16Enc:
		v := readInt16(value)
		return strconv.Itoa(int(v))
	case Uint16Enc:
		v := ReadUint16(value)
		return strconv.Itoa(int(v))
	case Int32Enc:
		v := readInt32(value)
		return strconv.Itoa(int(v))
	case Uint32Enc:
		v := ReadUint32(value)
		return strconv.Itoa(int(v))
	case Int64Enc:
		v := readInt64(value)
		return strconv.FormatInt(v, 10)
	case Uint64Enc:
		v := readUint64(value)
		return strconv.FormatUint(v, 10)
	case Float32Enc:
		v := readFloat32(value)
		return fmt.Sprintf("%f", v)
	case Float64Enc:
		v := readFloat64(value)
		return fmt.Sprintf("%f", v)
	case Bit64Enc:
		v := readUint64(value)
		return strconv.FormatUint(v, 10)
	case DecimalEnc:
		v := readDecimal(value)
		return v.String()
	case YearEnc:
		v := readYear(value)
		return strconv.Itoa(int(v))
	case DateEnc:
		v := readDate(value)
		return v.Format("2006-01-02")
	case TimeEnc:
		v := readTime(value)
		return strconv.FormatInt(v, 10)
	case DatetimeEnc:
		v := readDatetime(value)
		return v.Format(time.RFC3339)
	case EnumEnc:
		v := readEnum(value)
		return strconv.Itoa(int(v))
	case SetEnc:
		v := readSet(value)
		return strconv.FormatUint(v, 10)
	case StringEnc:
		return readString(value)
	case StringAdaptiveEnc, BytesAdaptiveEnc:
		if b, isInline := InlineValueBytes(value); isInline {
			return string(b)
		}
		// for out of band values, we don't want to load the value just to format it, so we return a hex string of the bytes
		// TODO: this is used in user-facing error messages like duplicate key errors, but in this Format method it's not
		//  appropriate to make assumptions about what format is correct for specific use cases involving large values.
		//  We should find places that use adaptive encoded values for user-facing messages and decide what format is
		//  best there.
		return hex.EncodeToString(value)
	case ByteStringEnc:
		return hex.EncodeToString(value)
	case Hash128Enc:
		return hex.EncodeToString(value)
	case BytesAddrEnc:
		return hash.New(value).String()
	case StringAddrEnc:
		return hash.New(value).String()
	case CommitAddrEnc:
		return hash.New(value).String()
	case CellEnc:
		return hex.EncodeToString(value)
	case ExtendedEnc:
		handler := td.Handlers[i]
		v := readExtended(ctx, handler, value)
		str, err := handler.FormatValue(v)
		if err != nil {
			panic(err)
		}
		return str
	case ExtendedAddrEnc:
		return hex.EncodeToString(value)
	default:
		return string(value)
	}
}

// Equals returns true if |td| and |other| have equal type slices.
func (td *TupleDesc) Equals(other *TupleDesc) bool {
	if td == nil {
		return other == nil
	}
	if other == nil {
		return false
	}
	if len(td.Types) != len(other.Types) {
		return false
	}
	for i, typ := range td.Types {
		if typ != other.Types[i] {
			return false
		}
	}
	return true
}

// AddressTypeHandler is an implementation of TupleTypeHandler for columns that contain a content-address to some value
// stored in a ValueStore. This TypeHandler converts between the address and the underlying value as needed, allowing
// these columns to be used in contexts that need access to the underlying value, such as in primary indexes.
type AddressTypeHandler struct {
	vs           ValueStore
	childHandler TupleTypeHandler
}

func (handler AddressTypeHandler) SerializationCompatible(other TupleTypeHandler) bool {
	_, ok := other.(AddressTypeHandler)
	return ok
}

func (handler AddressTypeHandler) ConvertSerialized(ctx context.Context, other TupleTypeHandler, val []byte) ([]byte, error) {
	panic("unexpected call to ConvertSerialized on AddressTypeHandler; this should never be necessary because " +
		"AddressTypeHandler should only be used in contexts where the child handler's serialized form is never " +
		"directly compared or converted")
}

var _ TupleTypeHandler = AddressTypeHandler{}

func NewExtendedAddressTypeHandler(vs ValueStore, childHandler TupleTypeHandler) AddressTypeHandler {
	return AddressTypeHandler{
		vs:           vs,
		childHandler: childHandler,
	}
}

func (handler AddressTypeHandler) SerializedCompare(ctx context.Context, v1 []byte, v2 []byte) (int, error) {
	// If hashes are equal, the values must be equal
	if bytes.Compare(v1, v2) == 0 {
		return 0, nil
	}
	// TODO: If the child handler allows, compare the values one chunk at a time instead of always fully deserializing them.
	var err error
	var v1Bytes []byte
	if len(v1) > 0 {
		v1Bytes, err = handler.vs.ReadBytes(ctx, hash.New(v1))
		if err != nil {
			return 0, err
		}
	}
	var v2Bytes []byte
	if len(v2) > 0 {
		v2Bytes, err = handler.vs.ReadBytes(ctx, hash.New(v2))
		if err != nil {
			return 0, err
		}
	}
	return handler.childHandler.SerializedCompare(ctx, v1Bytes, v2Bytes)
}

func (handler AddressTypeHandler) SerializeValue(ctx context.Context, val any) ([]byte, error) {
	b, err := handler.childHandler.SerializeValue(ctx, val)
	if err != nil {
		return nil, err
	}
	if len(b) == 0 {
		return nil, nil
	}
	h, err := handler.vs.WriteBytes(ctx, b)
	if err != nil {
		return nil, err
	}
	return h[:], err
}

func (handler AddressTypeHandler) DeserializeValue(ctx context.Context, val []byte) (any, error) {
	if len(val) == 0 {
		return nil, nil
	}
	b, err := handler.vs.ReadBytes(ctx, hash.New(val))
	if err != nil {
		return nil, err
	}
	return handler.childHandler.DeserializeValue(ctx, b)
}

func (handler AddressTypeHandler) FormatValue(val any) (string, error) {
	return handler.childHandler.FormatValue(val)
}

func (handler AddressTypeHandler) ChildHandler() TupleTypeHandler {
	return handler.childHandler
}
