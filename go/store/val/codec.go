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
	"math"
	"math/bits"
	"time"
	"unsafe"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/encodings"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/gen/fb/serial"
	"github.com/dolthub/dolt/go/store/hash"
)

type Type struct {
	Enc      Encoding
	Nullable bool
}

const (
	strTerm = byte(0)
)

type ByteSize uint16

const (
	// TODO: these are the same gms/sql/values/encoding.go
	int8Size         ByteSize = 1
	uint8Size        ByteSize = 1
	int16Size        ByteSize = 2
	uint16Size       ByteSize = 2
	int32Size        ByteSize = 4
	uint32Size       ByteSize = 4
	int64Size        ByteSize = 8
	uint64Size       ByteSize = 8
	float32Size      ByteSize = 4
	float64Size      ByteSize = 8
	bit64Size        ByteSize = 8
	hash128Size      ByteSize = 16
	yearSize         ByteSize = 1
	dateSize         ByteSize = 4
	timeSize         ByteSize = 8
	datetimeSize     ByteSize = 8
	enumSize         ByteSize = 2
	setSize          ByteSize = 8
	bytesAddrEnc     ByteSize = hash.ByteLen
	commitAddrEnc    ByteSize = hash.ByteLen
	stringAddrEnc    ByteSize = hash.ByteLen
	jsonAddrEnc      ByteSize = hash.ByteLen
	cellSize         ByteSize = 17
	geomAddrEnc      ByteSize = hash.ByteLen
	extendedAddrSize ByteSize = hash.ByteLen
)

type Encoding byte

// Fixed Width Encodings
const (
	NullEnc         = Encoding(serial.EncodingNull)
	Int8Enc         = Encoding(serial.EncodingInt8)
	Uint8Enc        = Encoding(serial.EncodingUint8)
	Int16Enc        = Encoding(serial.EncodingInt16)
	Uint16Enc       = Encoding(serial.EncodingUint16)
	Int32Enc        = Encoding(serial.EncodingInt32)
	Uint32Enc       = Encoding(serial.EncodingUint32)
	Int64Enc        = Encoding(serial.EncodingInt64)
	Uint64Enc       = Encoding(serial.EncodingUint64)
	Float32Enc      = Encoding(serial.EncodingFloat32)
	Float64Enc      = Encoding(serial.EncodingFloat64)
	Bit64Enc        = Encoding(serial.EncodingBit64)
	Hash128Enc      = Encoding(serial.EncodingHash128)
	YearEnc         = Encoding(serial.EncodingYear)
	DateEnc         = Encoding(serial.EncodingDate)
	TimeEnc         = Encoding(serial.EncodingTime)
	DatetimeEnc     = Encoding(serial.EncodingDatetime)
	EnumEnc         = Encoding(serial.EncodingEnum)
	SetEnc          = Encoding(serial.EncodingSet)
	BytesAddrEnc    = Encoding(serial.EncodingBytesAddr)
	CommitAddrEnc   = Encoding(serial.EncodingCommitAddr)
	StringAddrEnc   = Encoding(serial.EncodingStringAddr)
	JSONAddrEnc     = Encoding(serial.EncodingJSONAddr)
	CellEnc         = Encoding(serial.EncodingCell)
	GeomAddrEnc     = Encoding(serial.EncodingGeomAddr)
	ExtendedAddrEnc = Encoding(serial.EncodingExtendedAddr)

	sentinel Encoding = 127
)

func IsAddrEncoding(enc Encoding) bool {
	switch enc {
	case BytesAddrEnc,
		CommitAddrEnc,
		StringAddrEnc,
		JSONAddrEnc,
		GeomAddrEnc,
		ExtendedAddrEnc:
		return true
	default:
		return false
	}
}

func IsAdaptiveEncoding(enc Encoding) bool {
	switch enc {
	case BytesAdaptiveEnc,
		StringAdaptiveEnc,
		ExtendedAdaptiveEnc,
		GeomAdaptiveEnc,
		JsonAdaptiveEnc:
		return true
	default:
		return false
	}
}

func IsExtendedEncoding(enc Encoding) bool {
	switch enc {
	case ExtendedEnc,
		ExtendedAdaptiveEnc,
		ExtendedAddrEnc:
		return true
	default:
		return false
	}
}

func IsReferenceEncoding(enc Encoding) bool {
	return IsAdaptiveEncoding(enc) || IsAddrEncoding(enc)
}

// Variable Width Encodings
const (
	StringEnc           = Encoding(serial.EncodingString)
	ByteStringEnc       = Encoding(serial.EncodingBytes)
	DecimalEnc          = Encoding(serial.EncodingDecimal)
	JSONEnc             = Encoding(serial.EncodingJSON)
	GeometryEnc         = Encoding(serial.EncodingGeometry)
	ExtendedEnc         = Encoding(serial.EncodingExtended)
	StringAdaptiveEnc   = Encoding(serial.EncodingStringAdaptive)
	BytesAdaptiveEnc    = Encoding(serial.EncodingBytesAdaptive)
	ExtendedAdaptiveEnc = Encoding(serial.EncodingExtendedAdaptive)
	GeomAdaptiveEnc     = Encoding(serial.EncodingGeomAdaptive)
	JsonAdaptiveEnc     = Encoding(serial.EncodingJsonAdaptive)
)

func sizeFromType(t Type) (ByteSize, bool) {
	switch t.Enc {
	case Int8Enc:
		return int8Size, true
	case Uint8Enc:
		return uint8Size, true
	case Int16Enc:
		return int16Size, true
	case Uint16Enc:
		return uint16Size, true
	case Int32Enc:
		return int32Size, true
	case Uint32Enc:
		return uint32Size, true
	case Int64Enc:
		return int64Size, true
	case Uint64Enc:
		return uint64Size, true
	case Float32Enc:
		return float32Size, true
	case Float64Enc:
		return float64Size, true
	case Bit64Enc:
		return bit64Size, true
	case Hash128Enc:
		return hash128Size, true
	case YearEnc:
		return yearSize, true
	case DateEnc:
		return dateSize, true
	case TimeEnc:
		return timeSize, true
	case DatetimeEnc:
		return datetimeSize, true
	case EnumEnc:
		return enumSize, true
	case SetEnc:
		return setSize, true
	case BytesAddrEnc:
		return bytesAddrEnc, true
	case CommitAddrEnc:
		return commitAddrEnc, true
	case StringAddrEnc:
		return stringAddrEnc, true
	case JSONAddrEnc:
		return jsonAddrEnc, true
	case GeomAddrEnc:
		return geomAddrEnc, true
	case ExtendedAddrEnc:
		return extendedAddrSize, true
	default:
		return 0, false
	}
}

func readBool(val []byte) bool {
	expectSize(val, int8Size)
	return val[0] == 1
}

func writeBool(buf []byte, val bool) {
	expectSize(buf, 1)
	if val {
		buf[0] = byte(1)
	} else {
		buf[0] = byte(0)
	}
}

// false is less that true
func compareBool(l, r bool) int {
	if l == r {
		return 0
	}
	if !l && r {
		return -1
	}
	return 1
}

func readInt8(val []byte) int8 {
	expectSize(val, int8Size)
	return int8(val[0])
}

func writeInt8(buf []byte, val int8) {
	expectSize(buf, int8Size)
	buf[0] = byte(val)
}

func compareInt8(l, r int8) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else {
		return 1
	}
}

func readUint8(val []byte) uint8 {
	expectSize(val, uint8Size)
	return val[0]
}

func writeUint8(buf []byte, val uint8) {
	expectSize(buf, uint8Size)
	buf[0] = byte(val)
}

func compareUint8(l, r uint8) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else {
		return 1
	}
}

func readInt16(val []byte) int16 {
	expectSize(val, int16Size)
	return int16(binary.LittleEndian.Uint16(val))
}

func writeInt16(buf []byte, val int16) {
	expectSize(buf, int16Size)
	binary.LittleEndian.PutUint16(buf, uint16(val))
}

func compareInt16(l, r int16) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else {
		return 1
	}
}

func ReadUint16(val []byte) uint16 {
	expectSize(val, uint16Size)
	return binary.LittleEndian.Uint16(val)
}

func WriteUint16(buf []byte, val uint16) {
	expectSize(buf, uint16Size)
	binary.LittleEndian.PutUint16(buf, val)
}

func compareUint16(l, r uint16) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else {
		return 1
	}
}

func readInt32(val []byte) int32 {
	expectSize(val, int32Size)
	return int32(binary.LittleEndian.Uint32(val))
}

func writeInt32(buf []byte, val int32) {
	expectSize(buf, int32Size)
	binary.LittleEndian.PutUint32(buf, uint32(val))
}

func compareInt32(l, r int32) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else {
		return 1
	}
}

func ReadUint32(val []byte) uint32 {
	expectSize(val, uint32Size)
	return binary.LittleEndian.Uint32(val)
}

func writeUint32(buf []byte, val uint32) {
	expectSize(buf, uint32Size)
	binary.LittleEndian.PutUint32(buf, val)
}

func compareUint32(l, r uint32) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else {
		return 1
	}
}

func readInt64(val []byte) int64 {
	expectSize(val, int64Size)
	return int64(binary.LittleEndian.Uint64(val))
}

func writeInt64(buf []byte, val int64) {
	expectSize(buf, int64Size)
	binary.LittleEndian.PutUint64(buf, uint64(val))
}

func compareInt64(l, r int64) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else {
		return 1
	}
}

func readUint64(val []byte) uint64 {
	expectSize(val, uint64Size)
	return binary.LittleEndian.Uint64(val)
}

func writeUint64(buf []byte, val uint64) {
	expectSize(buf, uint64Size)
	binary.LittleEndian.PutUint64(buf, val)
}

func compareUint64(l, r uint64) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else {
		return 1
	}
}

func readFloat32(val []byte) float32 {
	expectSize(val, float32Size)
	return math.Float32frombits(ReadUint32(val))
}

func writeFloat32(buf []byte, val float32) {
	expectSize(buf, float32Size)
	binary.LittleEndian.PutUint32(buf, math.Float32bits(val))
}

// compareFloat32 orders NaN after every other value and equal to itself, so that a NaN can be found by a lookup.
func compareFloat32(l, r float32) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else if l > r {
		return 1
	}
	return compareNaN(l != l, r != r)
}

func readFloat64(val []byte) float64 {
	expectSize(val, float64Size)
	return math.Float64frombits(readUint64(val))
}

func writeFloat64(buf []byte, val float64) {
	expectSize(buf, float64Size)
	binary.LittleEndian.PutUint64(buf, math.Float64bits(val))
}

// compareFloat64 orders NaN after every other value and equal to itself, so that a NaN can be found by a lookup.
func compareFloat64(l, r float64) int {
	if l == r {
		return 0
	} else if l < r {
		return -1
	} else if l > r {
		return 1
	}
	return compareNaN(math.IsNaN(l), math.IsNaN(r))
}

// compareNaN compares two floats of which at least one is NaN.
func compareNaN(lNaN, rNaN bool) int {
	if lNaN && rNaN {
		return 0
	} else if lNaN {
		return 1
	}
	return -1
}

func readBit64(val []byte) uint64 {
	return readUint64(val)
}

func writeBit64(buf []byte, val uint64) {
	writeUint64(buf, val)
}

func compareBit64(l, r uint64) int {
	return compareUint64(l, r)
}

func readDecimal(val []byte) *apd.Decimal {
	if len(val) == int(int32Size) {
		v := readInt32(val)
		if v == int32(types.DecimalNaN) {
			return &apd.Decimal{Form: apd.NaN}
		} else if v == int32(types.DecimalPosInf) {
			return &apd.Decimal{Form: apd.Infinite}
		} else if v == int32(types.DecimalNegInf) {
			return &apd.Decimal{Form: apd.Infinite, Negative: true}
		}
		panic("unable to read decimal value")
	}
	e := readInt32(val[:int32Size])
	s := readInt8(val[int32Size : int32Size+int8Size])
	d := new(apd.Decimal)
	d.Coeff.SetBytes(val[int32Size+int8Size:])
	d.Exponent = e
	if s < 0 {
		d.Negative = true
	}
	return d
}

func writeDecimal(buf []byte, val *apd.Decimal) {
	expectSize(buf, sizeOfDecimal(val))
	if val.Form == apd.NaN {
		writeInt32(buf[:int32Size], types.DecimalNaN)
	} else if val.Form == apd.Infinite {
		if val.Negative {
			writeInt32(buf[:int32Size], types.DecimalNegInf)
		} else {
			writeInt32(buf[:int32Size], types.DecimalPosInf)
		}
	} else {
		writeInt32(buf[:int32Size], val.Exponent)
		writeInt8(buf[int32Size:int32Size+int8Size], int8(val.Sign()))
		val.Coeff.FillBytes(buf[int32Size+int8Size:])
	}
}

func sizeOfDecimal(val *apd.Decimal) ByteSize {
	if val.Form == apd.NaN || val.Form == apd.Infinite {
		return int32Size
	}
	bsz := len(val.Coeff.MathBigInt().Bits()) * (bits.UintSize / 8)
	return int32Size + int8Size + ByteSize(bsz)
}

var pow10Uint64 = [20]uint64{
	1,
	10,
	100,
	1000,
	10000,
	100000,
	1000000,
	10000000,
	100000000,
	1000000000,
	10000000000,
	100000000000,
	1000000000000,
	10000000000000,
	100000000000000,
	1000000000000000,
	10000000000000000,
	100000000000000000,
	1000000000000000000,
	10000000000000000000,
}

func decimalSpecialRank(b []byte) int {
	if len(b) != int(int32Size) {
		return 0
	}
	v := readInt32(b)
	switch v {
	case int32(types.DecimalNaN):
		return 3
	case int32(types.DecimalPosInf):
		return 2
	case int32(types.DecimalNegInf):
		return -2
	default:
		panic("unable to read decimal value")
	}
}

func readBigEndianUint64(b []byte) uint64 {
	if len(b) == 8 {
		return binary.BigEndian.Uint64(b)
	}
	var v uint64
	for _, c := range b {
		v = (v << 8) | uint64(c)
	}
	return v
}

func loadBigEndianWords(src []byte, dst []uint64) {
	n := len(src)
	for w := 0; n > 0; w++ {
		start := n - 8
		if start < 0 {
			start = 0
		}
		dst[w] = readBigEndianUint64(src[start:n])
		n = start
	}
}

// compareDecimalBytes compares two DecimalEnc-encoded byte slices directly without
// heap-allocating apd.Decimal values, matching compareDecimal(readDecimal(l), readDecimal(r)).
func compareDecimalBytes(left, right []byte) int {
	if len(left) == int(int32Size) || len(right) == int(int32Size) {
		return compareInt(decimalSpecialRank(left), decimalSpecialRank(right))
	}

	lCoeff := left[int32Size+int8Size:]
	for len(lCoeff) > 0 && lCoeff[0] == 0 {
		lCoeff = lCoeff[1:]
	}
	rCoeff := right[int32Size+int8Size:]
	for len(rCoeff) > 0 && rCoeff[0] == 0 {
		rCoeff = rCoeff[1:]
	}

	var lSign, rSign int8
	if len(lCoeff) > 0 {
		if int8(left[int32Size]) < 0 {
			lSign = -1
		} else {
			lSign = 1
		}
	}
	if len(rCoeff) > 0 {
		if int8(right[int32Size]) < 0 {
			rSign = -1
		} else {
			rSign = 1
		}
	}
	if lSign != rSign {
		return compareInt8(lSign, rSign)
	}
	if lSign == 0 {
		return 0
	}

	lExp := readInt32(left[:int32Size])
	rExp := readInt32(right[:int32Size])
	var magCmp int
	if lExp == rExp {
		if len(lCoeff) != len(rCoeff) {
			if len(lCoeff) < len(rCoeff) {
				magCmp = -1
			} else {
				magCmp = 1
			}
		} else {
			magCmp = bytes.Compare(lCoeff, rCoeff)
		}
	} else {
		magCmp = compareDecimalMagnitudeDiffExp(lCoeff, lExp, rCoeff, rExp, lSign, left, right)
	}
	if lSign < 0 {
		return -magCmp
	}
	return magCmp
}

func compareDecimalMagnitudeDiffExp(lCoeff []byte, lExp int32, rCoeff []byte, rExp int32, sign int8, origLeft, origRight []byte) int {
	// Fast path: both coefficients fit in uint64 (up to 19 significant decimal digits).
	if len(lCoeff) <= 8 && len(rCoeff) <= 8 {
		lv := readBigEndianUint64(lCoeff)
		rv := readBigEndianUint64(rCoeff)
		diff := int64(lExp) - int64(rExp)
		if diff > 0 {
			if diff >= 20 {
				return 1
			}
			hi, lo := bits.Mul64(lv, pow10Uint64[diff])
			if hi > 0 {
				return 1
			}
			return compareUint64(lo, rv)
		}
		d := -diff
		if d >= 20 {
			return -1
		}
		hi, lo := bits.Mul64(rv, pow10Uint64[d])
		if hi > 0 {
			return -1
		}
		return compareUint64(lv, lo)
	}

	// Normalize so diff > 0: compare a * 10^diff vs b.
	a, b := lCoeff, rCoeff
	diff := int64(lExp) - int64(rExp)
	negate := false
	if diff < 0 {
		a, b = rCoeff, lCoeff
		diff = -diff
		negate = true
	}

	aBits := int64((len(a)-1)*8 + bits.Len8(a[0]))
	bBits := int64((len(b)-1)*8 + bits.Len8(b[0]))
	// 10^diff >= 8^diff = 2^(3*diff), a >= 2^(aBits-1), b < 2^bBits.
	if aBits-1+3*diff >= bBits {
		if negate {
			return -1
		}
		return 1
	}
	// 10^diff < 16^diff = 2^(4*diff) for diff > 0, a < 2^aBits, b >= 2^(bBits-1).
	if aBits+4*diff <= bBits-1 {
		if negate {
			return 1
		}
		return -1
	}

	// Narrow overlap band: stack-allocated 256-bit arithmetic covers all MySQL DECIMAL(65, s).
	if len(b) <= 32 {
		var aw, bw [4]uint64
		loadBigEndianWords(a, aw[:])
		loadBigEndianWords(b, bw[:])
		rem := diff
		for rem > 0 {
			chunk := rem
			if chunk > 19 {
				chunk = 19
			}
			mul := pow10Uint64[chunk]
			var carry uint64
			for i := 0; i < 4; i++ {
				hi, lo := bits.Mul64(aw[i], mul)
				sum, c := bits.Add64(lo, carry, 0)
				aw[i] = sum
				carry = hi + c
			}
			if carry > 0 {
				if negate {
					return -1
				}
				return 1
			}
			rem -= chunk
		}
		cmp := 0
		for i := 3; i >= 0; i-- {
			if aw[i] != bw[i] {
				if aw[i] < bw[i] {
					cmp = -1
				} else {
					cmp = 1
				}
				break
			}
		}
		if negate {
			return -cmp
		}
		return cmp
	}

	// Fallback for > 256-bit arbitrary-precision decimals.
	res := compareDecimal(readDecimal(origLeft), readDecimal(origRight))
	if sign < 0 {
		return -res
	}
	return res
}

func compareInt(l, r int) int {
	if l < r {
		return -1
	} else if l > r {
		return 1
	}
	return 0
}

func compareDecimal(l, r *apd.Decimal) int {
	if (l.Form == apd.NaN && r.Form == apd.NaN) ||
		(l.Form == apd.Infinite && r.Form == apd.Infinite && l.Negative == r.Negative) {
		return 0
	}
	if l.Form == apd.NaN {
		return 1
	}
	if r.Form == apd.NaN {
		return -1
	}
	return l.Cmp(r)
}

const minYear int16 = 1901
const maxYear int16 = 2155
const zeroToken uint8 = 255

func readYear(val []byte) int16 {
	expectSize(val, yearSize)
	v := readUint8(val)
	if v == zeroToken {
		return int16(0)
	}
	offset := int16(v)
	return offset + minYear
}

// writeYear encodes the year |val| as an offset from the minimum year 1901.
// |val| must be within 1901 - 2155. If val == 0, 255 is written as a special
// token value.
func writeYear(buf []byte, val int16) {
	expectSize(buf, yearSize)
	if val == 0 {
		writeUint8(buf, zeroToken)
		return
	}
	if val < minYear || val > maxYear {
		panic("year is outside of allowed range [1901, 2155]")
	}
	offset := uint8(val - minYear)
	writeUint8(buf, offset)
}

func compareYear(l, r int16) int {
	return compareInt16(l, r)
}

// adapted from:
// https://dev.mysql.com/doc/internals/en/date-and-time-data-type-representation.html
const (
	yearShift  uint32 = 16
	monthShift uint32 = 8
	monthMask  uint32 = 255 << monthShift
	dayMask    uint32 = 255
)

func readDate(val []byte) (date time.Time) {
	expectSize(val, dateSize)
	t := ReadUint32(val)
	y := t >> yearShift
	m := (t & monthMask) >> monthShift
	d := (t & dayMask)
	return time.Date(int(y), time.Month(m), int(d), 0, 0, 0, 0, time.UTC)
}

func writeDate(buf []byte, val time.Time) {
	expectSize(buf, dateSize)
	if val.Equal(types.ZeroTime) {
		writeUint32(buf, 0)
	} else {
		t := uint32(val.Year() << yearShift)
		t += uint32(val.Month() << monthShift)
		t += uint32(val.Day())
		writeUint32(buf, t)
	}
}

func compareDate(l, r time.Time) int {
	return compareDatetime(l, r)
}

func compareDateBytes(l, r []byte) int {
	expectSize(l, dateSize)
	expectSize(r, dateSize)
	return compareUint32(ReadUint32(l), ReadUint32(r))
}

func readTime(val []byte) int64 {
	expectSize(val, timeSize)
	return readInt64(val)
}

func writeTime(buf []byte, val int64) {
	expectSize(buf, timeSize)
	writeInt64(buf, val)
}

func compareTime(l, r int64) int {
	return compareInt64(l, r)
}

func readDatetime(buf []byte) (t time.Time) {
	expectSize(buf, datetimeSize)
	t = time.UnixMicro(readInt64(buf)).UTC()
	return
}

func writeDatetime(buf []byte, val time.Time) {
	expectSize(buf, datetimeSize)
	writeInt64(buf, val.UnixMicro())
}

func compareDatetime(l, r time.Time) int {
	if l.Equal(r) {
		return 0
	} else if l.Before(r) {
		return -1
	} else {
		return 1
	}
}

func compareDatetimeBytes(l, r []byte) int {
	expectSize(l, datetimeSize)
	expectSize(r, datetimeSize)
	return compareInt64(readInt64(l), readInt64(r))
}

func readEnum(val []byte) uint16 {
	return ReadUint16(val)
}

func writeEnum(buf []byte, val uint16) {
	WriteUint16(buf, val)
}

func compareEnum(l, r uint16) int {
	return compareUint16(l, r)
}

func readSet(val []byte) uint64 {
	return readUint64(val)
}

func writeSet(buf []byte, val uint64) {
	writeUint64(buf, val)
}

func compareSet(l, r uint64) int {
	return compareUint64(l, r)
}

func readString(val []byte) string {
	return stringFromBytes(readByteString(val))
}

func writeString(buf []byte, val string) {
	expectSize(buf, ByteSize(len(val))+1)
	copy(buf, val)
	buf[len(val)] = strTerm
}

func compareString(l, r string) int {
	return bytes.Compare([]byte(l), []byte(r))
}

func compareStringBytes(l, r []byte) int {
	return bytes.Compare(l[:len(l)-1], r[:len(r)-1])
}

func readByteString(val []byte) []byte {
	length := len(val) - 1
	return val[:length]
}

func writeByteString(buf, val []byte) {
	expectSize(buf, ByteSize(len(val))+1)
	copy(buf, val)
	buf[len(val)] = strTerm
}

func compareByteString(l, r []byte) int {
	return bytes.Compare(l, r)
}

func readExtended(ctx context.Context, handler TupleTypeHandler, val []byte) any {
	v, err := handler.DeserializeValue(ctx, val)
	if err != nil {
		panic(err)
	}
	return v
}

func writeExtended(handler TupleTypeHandler, buf []byte, val []byte) {
	expectSize(buf, ByteSize(len(val)))
	copy(buf, val)
}

func readHash128(val []byte) []byte {
	expectSize(val, hash128Size)
	return val
}

func writeHash128(buf, val []byte) {
	expectSize(buf, hash128Size)
	copy(buf, val)
}

func compareHash128(l, r []byte) int {
	return bytes.Compare(l, r)
}

func compareAddr(l, r hash.Hash) int {
	return l.Compare(r)
}

func compareAddrBytes(l, r []byte) int {
	expectSize(l, hash.ByteLen)
	expectSize(r, hash.ByteLen)
	return bytes.Compare(l, r)
}

// CompareCollatedStrings compares two UTF-8 byte slices |left| and |right|
// using [sql.WeightScanner] for |collation|.
func CompareCollatedStrings(collation sql.CollationID, left, right []byte) int {
	ls, rs := encodings.BytesToString(left), encodings.BytesToString(right)
	if ls == rs {
		return 0
	}
	if collation.IsUCA() && collation.IsPadSpace() {
		ls = collation.TrimRightSpace(ls)
		rs = collation.TrimRightSpace(rs)
	}
	leftScanner := sql.NewWeightScanner(collation, ls)
	rightScanner := sql.NewWeightScanner(collation, rs)
	return leftScanner.Compare(&rightScanner)
}

func writeRaw(buf, val []byte) {
	expectSize(buf, ByteSize(len(val)))
	copy(buf, val)
}

func writeAddr(buf []byte, v []byte) {
	expectSize(buf, hash.ByteLen)
	copy(buf, v)
}

func readAddr(val []byte) hash.Hash {
	expectSize(val, hash.ByteLen)
	return hash.New(val)
}

func expectSize(buf []byte, sz ByteSize) {
	if ByteSize(len(buf)) != sz {
		panic("byte slice is not of expected size")
	}
}

// stringFromBytes converts a []byte to string without a heap allocation.
func stringFromBytes(b []byte) string {
	return *(*string)(unsafe.Pointer(&b))
}

// Cell is a representation of a subregion for Spatial Indexes
// The first byte encodes the level, which is the size of the region
// The highest level (the square covering all values floats) is 64
// The lowest level (a point) is 0
// The next 16 bytes is the z-value encoding of the minimum point of that subregion
type Cell [cellSize]byte

func compareCell(l, r Cell) int {
	return bytes.Compare(l[:], r[:])
}

func compareCellBytes(l, r []byte) int {
	expectSize(l, cellSize)
	expectSize(r, cellSize)
	return bytes.Compare(l, r)
}

func readCell(val []byte) (res Cell) {
	expectSize(val, cellSize)
	copy(res[:], val[:])
	return
}

func writeCell(buf []byte, v Cell) {
	expectSize(buf, cellSize)
	copy(buf[:], v[:])
}
