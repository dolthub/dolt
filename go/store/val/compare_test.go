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

package val

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/hash"
)

func TestCompareDecimalBytesMatchesReference(t *testing.T) {
	specials := []*apd.Decimal{
		{Form: apd.NaN},
		{Form: apd.Infinite},
		{Form: apd.Infinite, Negative: true},
	}

	literalStrs := []string{
		"0", "-0", "0.0", "-0.00", "0.0000000000", "0e25", "0e-25",
		"1", "-1", "1.0", "1.00", "1.0000000000000000000", "100e-2", "0.01e2",
		"-1.0", "-1.00", "-100e-2",
		"0.0000000000000000001", "0.00000000000000000009",
		"9999999999999999999", "10000000000000000000",
		"18446744073709551615", "18446744073709551616",
		"18446744073709551615.00", "18446744073709551615.01",
		"-18446744073709551615", "-18446744073709551616",
		"1e19", "1e20", "1e-19", "1e-20",
		"5.5729136e3", "2634193746329327479.32030573792e-19",
		// 38-digit and 65-digit MySQL DECIMALs (overlap band and 256-bit stack path)
		"12345678901234567890123456789012345678",
		"12345678901234567890123456789012345678.00",
		"12345678901234567890123456789012345678.01",
		"12345678901234567890123456789012345677.99",
		"-12345678901234567890123456789012345678",
		"-12345678901234567890123456789012345678.00",
		strings.Repeat("9", 65),
		strings.Repeat("9", 65) + ".0000",
		"1" + strings.Repeat("0", 65),
		"-" + strings.Repeat("9", 65),
		// > 256-bit arbitrary precision (fallback path)
		"1" + strings.Repeat("0", 85),
		"1" + strings.Repeat("0", 85) + ".000",
		"1" + strings.Repeat("0", 84) + "1",
		"-1" + strings.Repeat("0", 85),
	}

	encoded := make([][]byte, 0, len(specials)+len(literalStrs)+40)
	for _, d := range specials {
		encoded = append(encoded, encDecimal(d))
	}
	for _, s := range literalStrs {
		encoded = append(encoded, encDecimal(decimalFromString(s)))
	}

	// Add leading-zero-padded representations (e.g. 32-bit vs 64-bit FillBytes)
	baseOne := encDecimal(decimalFromString("1"))
	paddedOne := make([]byte, len(baseOne)+4)
	copy(paddedOne[:5], baseOne[:5])
	copy(paddedOne[9:], baseOne[5:])
	encoded = append(encoded, paddedOne)

	// Add deterministic random decimals across scales and digit counts
	rng := rand.New(rand.NewSource(42))
	for i := 0; i < 60; i++ {
		digits := 1 + rng.Intn(70)
		var sb strings.Builder
		if rng.Intn(2) == 0 {
			sb.WriteByte('-')
		}
		sb.WriteByte(byte('1' + rng.Intn(9)))
		for j := 1; j < digits; j++ {
			sb.WriteByte(byte('0' + rng.Intn(10)))
		}
		exp := rng.Intn(81) - 40
		sb.WriteString(fmt.Sprintf("e%d", exp))
		encoded = append(encoded, encDecimal(decimalFromString(sb.String())))
	}

	for i := range encoded {
		for j := range encoded {
			want := compareDecimal(readDecimal(encoded[i]), readDecimal(encoded[j]))
			got := compareDecimalBytes(encoded[i], encoded[j])
			require.Equal(t, want, got, "mismatch for pair (%d, %d): %v vs %v",
				i, j, readDecimal(encoded[i]), readDecimal(encoded[j]))
		}
	}
}

func TestCompareDateAndDatetimeBytesMatchReference(t *testing.T) {
	dates := [][]byte{
		func() []byte {
			buf := make([]byte, dateSize)
			writeDate(buf, types.ZeroTime)
			return buf
		}(),
		encDate(0, 1, 2),
		encDate(1, 1, 1),
		encDate(1969, 12, 31),
		encDate(1970, 1, 1),
		encDate(2000, 2, 28),
		encDate(2000, 2, 29),
		encDate(2000, 3, 1),
		encDate(2024, 12, 31),
		encDate(9999, 12, 31),
	}
	for i := range dates {
		for j := range dates {
			want := compareDate(readDate(dates[i]), readDate(dates[j]))
			got := compareDateBytes(dates[i], dates[j])
			require.Equal(t, want, got, "date mismatch (%d, %d)", i, j)
		}
	}

	rawTimes := []int64{
		math.MinInt64,
		math.MinInt64 + 1,
		-1_000_000_000_000,
		-1,
		0,
		1,
		time.Date(1999, 11, 1, 1, 1, 1, 0, time.UTC).UnixMicro(),
		time.Date(2026, 12, 10, 15, 55, 1, 999999000, time.UTC).UnixMicro(),
		math.MaxInt64 - 1,
		math.MaxInt64,
	}
	dts := make([][]byte, len(rawTimes))
	for i, us := range rawTimes {
		buf := make([]byte, datetimeSize)
		writeInt64(buf, us)
		dts[i] = buf
	}
	for i := range dts {
		for j := range dts {
			want := compareDatetime(readDatetime(dts[i]), readDatetime(dts[j]))
			got := compareDatetimeBytes(dts[i], dts[j])
			require.Equal(t, want, got, "datetime mismatch (%d, %d)", i, j)
		}
	}
}

func TestCompareStringAddrCellBytesMatchReference(t *testing.T) {
	ctx := context.Background()
	strs := []string{"", "a", "a\x00", "a\x00a", "a\x01", "aa", "ab", "b", "\xff", "\xff\x00"}
	for _, a := range strs {
		for _, b := range strs {
			la, lb := encStr(a), encStr(b)
			want := compareString(readString(la), readString(lb))
			got, err := compare(ctx, Type{Enc: StringEnc}, la, lb, nil)
			require.NoError(t, err)
			require.Equal(t, want, got, "string mismatch %q vs %q", a, b)

			gotB, err := compare(ctx, Type{Enc: ByteStringEnc}, la, lb, nil)
			require.NoError(t, err)
			require.Equal(t, want, gotB, "bytestring mismatch %q vs %q", a, b)
		}
	}

	h1 := hash.Of([]byte("alpha"))
	h2 := hash.Of([]byte("beta"))
	for _, enc := range []Encoding{GeomAddrEnc, BytesAddrEnc, CommitAddrEnc, JSONAddrEnc, StringAddrEnc} {
		got, err := compare(ctx, Type{Enc: enc}, h1[:], h2[:], nil)
		require.NoError(t, err)
		require.Equal(t, compareAddr(h1, h2), got)
	}

	var c1, c2 Cell
	c1[0], c1[16] = 1, 5
	c2[0], c2[16] = 1, 6
	got, err := compare(ctx, Type{Enc: CellEnc}, c1[:], c2[:], nil)
	require.NoError(t, err)
	require.Equal(t, compareCell(c1, c2), got)
}

func TestSingleColFastPathAndPrefixCompare(t *testing.T) {
	ctx := context.Background()

	// Single-column non-nullable Int64 compared both against 1-col and multi-col (PrefixDesc) tuples.
	multiDesc := NewTupleDescriptor(
		Type{Enc: Int64Enc, Nullable: false},
		Type{Enc: StringEnc, Nullable: true},
	)
	prefixDesc := multiDesc.PrefixDesc(1)
	require.Equal(t, fastCmpInt64, prefixDesc.fastCmp)

	mb := NewTupleBuilder(multiDesc, nil)
	mb.PutInt64(0, 100)
	mb.PutString(1, "hello")
	fullTup, err := mb.Build(ctx, testPool)
	require.NoError(t, err)

	pb := NewTupleBuilder(prefixDesc, nil)
	pb.PutInt64(0, 100)
	eqPref, err := pb.Build(ctx, testPool)
	require.NoError(t, err)
	pb.PutInt64(0, 99)
	ltPref, err := pb.Build(ctx, testPool)
	require.NoError(t, err)
	pb.PutInt64(0, 101)
	gtPref, err := pb.Build(ctx, testPool)
	require.NoError(t, err)

	cmp, err := prefixDesc.Compare(ctx, eqPref, fullTup)
	require.NoError(t, err)
	require.Equal(t, 0, cmp)
	cmp, err = prefixDesc.Compare(ctx, ltPref, fullTup)
	require.NoError(t, err)
	require.Equal(t, -1, cmp)
	cmp, err = prefixDesc.Compare(ctx, gtPref, fullTup)
	require.NoError(t, err)
	require.Equal(t, 1, cmp)

	// Single-column String (nullable + prefix against multi-col + EmptyTuple NULL)
	strMultiDesc := NewTupleDescriptor(
		Type{Enc: StringEnc, Nullable: true},
		Type{Enc: Int64Enc, Nullable: false},
	)
	strPrefix := strMultiDesc.PrefixDesc(1)
	require.Equal(t, fastCmpString, strPrefix.fastCmp)

	smb := NewTupleBuilder(strMultiDesc, nil)
	smb.PutString(0, "beta")
	smb.PutInt64(1, 7)
	fullStrTup, err := smb.Build(ctx, testPool)
	require.NoError(t, err)

	smb.PutInt64(1, 7) // field 0 NULL
	nullStrMulti, err := smb.Build(ctx, testPool)
	require.NoError(t, err)

	spb := NewTupleBuilder(strPrefix, nil)
	spb.PutString(0, "beta")
	betaPref, err := spb.Build(ctx, testPool)
	require.NoError(t, err)

	cmp, err = strPrefix.Compare(ctx, betaPref, fullStrTup)
	require.NoError(t, err)
	require.Equal(t, 0, cmp)
	cmp, err = strPrefix.Compare(ctx, EmptyTuple, fullStrTup)
	require.NoError(t, err)
	require.Equal(t, -1, cmp)
	cmp, err = strPrefix.Compare(ctx, EmptyTuple, nullStrMulti)
	require.NoError(t, err)
	require.Equal(t, 0, cmp)

	// Default ColumnOrders unwraps OrderedTupleComparator and activates fastCmp; DESC keeps OrderedTupleComparator.
	ascDesc := NewTupleDescriptorWithArgs(TupleDescriptorArgs{
		ColumnOrders: []sql.IndexColumnOrder{{Descending: false, NullsLast: false}},
	}, Type{Enc: Int64Enc, Nullable: false})
	require.Equal(t, fastCmpInt64, ascDesc.fastCmp)
	_, isDefault := ascDesc.Comparator().(*DefaultTupleComparator)
	require.True(t, isDefault)

	descDesc := NewTupleDescriptorWithArgs(TupleDescriptorArgs{
		ColumnOrders: []sql.IndexColumnOrder{{Descending: true, NullsLast: false}},
	}, Type{Enc: Int64Enc, Nullable: false})
	require.Equal(t, fastCmpNone, descDesc.fastCmp)
	cmp, err = descDesc.Compare(ctx, ltPref, gtPref)
	require.NoError(t, err)
	require.Equal(t, 1, cmp) // DESC reverses order
}

func TestMultiColSequentialVarFieldCompare(t *testing.T) {
	ctx := context.Background()
	desc := NewTupleDescriptor(
		Type{Enc: Int64Enc, Nullable: false},
		Type{Enc: StringEnc, Nullable: true},
		Type{Enc: DecimalEnc, Nullable: true},
		Type{Enc: StringEnc, Nullable: true},
	)
	orderedDesc := NewTupleDescriptorWithArgs(TupleDescriptorArgs{
		ColumnOrders: []sql.IndexColumnOrder{
			{},
			{Descending: true, NullsLast: true},
			{},
			{Descending: true},
		},
	}, desc.Types...)

	build := func(id int64, s1 *string, dec *string, s2 *string) Tuple {
		tb := NewTupleBuilder(desc, nil)
		tb.PutInt64(0, id)
		if s1 != nil {
			tb.PutString(1, *s1)
		}
		if dec != nil {
			tb.PutDecimal(2, decimalFromString(*dec))
		}
		if s2 != nil {
			tb.PutString(3, *s2)
		}
		tup, err := tb.Build(ctx, testPool)
		require.NoError(t, err)
		return tup
	}

	strPtr := func(s string) *string { return &s }
	tups := []Tuple{
		build(1, nil, nil, nil),
		build(1, nil, strPtr("1.50"), nil),
		build(1, strPtr("a"), nil, strPtr("x")),
		build(1, strPtr("a"), strPtr("1.5"), strPtr("x")),
		build(1, strPtr("a"), strPtr("1.50"), strPtr("y")),
		build(1, strPtr("b"), strPtr("0"), nil),
		build(2, nil, nil, nil),
	}

	for i := range tups {
		for j := range tups {
			cmp, err := desc.Compare(ctx, tups[i], tups[j])
			require.NoError(t, err)
			require.Equal(t, compareInt(i, j), cmp, "default mismatch (%d, %d)", i, j)

			// Verify OrderedTupleComparator matches field-by-field CompareValues
			gotOrd, err := orderedDesc.Compare(ctx, tups[i], tups[j])
			require.NoError(t, err)
			wantOrd := 0
			for k, typ := range orderedDesc.Types {
				c, err := orderedDesc.Comparator().CompareValues(ctx, k, tups[i].GetField(k), tups[j].GetField(k), typ)
				require.NoError(t, err)
				if c != 0 {
					wantOrd = c
					break
				}
			}
			require.Equal(t, wantOrd, gotOrd, "ordered mismatch (%d, %d)", i, j)
		}
	}
}

func TestCompareZeroAllocs(t *testing.T) {
	ctx := context.Background()

	decA := encDecimal(decimalFromString("123456.78"))
	decB := encDecimal(decimalFromString("123456.79"))
	decC := encDecimal(decimalFromString("123456.7900"))
	decBigA := encDecimal(decimalFromString("12345678901234567890123456789012345678.12"))
	decBigB := encDecimal(decimalFromString("12345678901234567890123456789012345678.12000"))
	dateA, dateB := encDate(2024, 5, 1), encDate(2025, 6, 2)
	dtA := encDatetime(time.Date(2024, 5, 1, 10, 20, 30, 0, time.UTC))
	dtB := encDatetime(time.Date(2025, 6, 2, 10, 20, 30, 0, time.UTC))
	strA, strB := encStr("alpha"), encStr("beta")
	addrA, addrB := hash.Of([]byte("a")), hash.Of([]byte("b"))

	require.Zero(t, testing.AllocsPerRun(100, func() {
		_, _ = compare(ctx, Type{Enc: DecimalEnc}, decA, decB, nil)
	}), "Decimal same-exp compare must not allocate")
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_, _ = compare(ctx, Type{Enc: DecimalEnc}, decB, decC, nil)
	}), "Decimal diff-exp 64-bit compare must not allocate")
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_, _ = compare(ctx, Type{Enc: DecimalEnc}, decBigA, decBigB, nil)
	}), "Decimal diff-exp 256-bit compare must not allocate")
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_, _ = compare(ctx, Type{Enc: DateEnc}, dateA, dateB, nil)
	}), "Date compare must not allocate")
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_, _ = compare(ctx, Type{Enc: DatetimeEnc}, dtA, dtB, nil)
	}), "Datetime compare must not allocate")
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_, _ = compare(ctx, Type{Enc: StringEnc}, strA, strB, nil)
	}), "String compare must not allocate")
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_, _ = compare(ctx, Type{Enc: BytesAddrEnc}, addrA[:], addrB[:], nil)
	}), "Addr compare must not allocate")
}
