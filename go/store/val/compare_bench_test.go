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
	"testing"
	"time"

	"github.com/dolthub/dolt/go/store/hash"
)

func BenchmarkCompareEncodings(b *testing.B) {
	ctx := context.Background()

	decSameA := encDecimal(decimalFromString("12345678.90"))
	decSameB := encDecimal(decimalFromString("12345678.91"))
	decDiff64A := encDecimal(decimalFromString("123456.78"))
	decDiff64B := encDecimal(decimalFromString("123456.7800"))
	decDiff256A := encDecimal(decimalFromString("12345678901234567890123456789012345678.12"))
	decDiff256B := encDecimal(decimalFromString("12345678901234567890123456789012345678.12000"))
	dateA, dateB := encDate(2024, 5, 1), encDate(2025, 6, 2)
	dtA := encDatetime(time.Date(2024, 5, 1, 10, 20, 30, 0, time.UTC))
	dtB := encDatetime(time.Date(2025, 6, 2, 10, 20, 30, 0, time.UTC))
	strA, strB := encStr("dolt_prolly_tree_key_0001"), encStr("dolt_prolly_tree_key_0002")
	addrA, addrB := hash.Of([]byte("chunk-a")), hash.Of([]byte("chunk-b"))

	b.Run("DecimalSameExp", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = compare(ctx, Type{Enc: DecimalEnc}, decSameA, decSameB, nil)
		}
	})
	b.Run("DecimalDiffExp64", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = compare(ctx, Type{Enc: DecimalEnc}, decDiff64A, decDiff64B, nil)
		}
	})
	b.Run("DecimalDiffExp256", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = compare(ctx, Type{Enc: DecimalEnc}, decDiff256A, decDiff256B, nil)
		}
	})
	b.Run("Date", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = compare(ctx, Type{Enc: DateEnc}, dateA, dateB, nil)
		}
	})
	b.Run("Datetime", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = compare(ctx, Type{Enc: DatetimeEnc}, dtA, dtB, nil)
		}
	})
	b.Run("String", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = compare(ctx, Type{Enc: StringEnc}, strA, strB, nil)
		}
	})
	b.Run("Addr", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = compare(ctx, Type{Enc: BytesAddrEnc}, addrA[:], addrB[:], nil)
		}
	})
}

func BenchmarkTupleDescCompare(b *testing.B) {
	ctx := context.Background()

	intDesc := NewTupleDescriptor(Type{Enc: Int64Enc, Nullable: false})
	ib := NewTupleBuilder(intDesc, nil)
	ib.PutInt64(0, 123456)
	intTupA, _ := ib.Build(ctx, testPool)
	ib.PutInt64(0, 123457)
	intTupB, _ := ib.Build(ctx, testPool)

	strDesc := NewTupleDescriptor(Type{Enc: StringEnc, Nullable: false})
	sb := NewTupleBuilder(strDesc, nil)
	sb.PutString(0, "dolt_prolly_tree_key_0001")
	strTupA, _ := sb.Build(ctx, testPool)
	sb.PutString(0, "dolt_prolly_tree_key_0002")
	strTupB, _ := sb.Build(ctx, testPool)

	decDesc := NewTupleDescriptor(Type{Enc: DecimalEnc, Nullable: false})
	db := NewTupleBuilder(decDesc, nil)
	db.PutDecimal(0, decimalFromString("12345678.90"))
	decTupA, _ := db.Build(ctx, testPool)
	db.PutDecimal(0, decimalFromString("12345678.91"))
	decTupB, _ := db.Build(ctx, testPool)

	multiDesc := NewTupleDescriptor(
		Type{Enc: StringEnc, Nullable: true},
		Type{Enc: StringEnc, Nullable: true},
		Type{Enc: DecimalEnc, Nullable: true},
		Type{Enc: Int64Enc, Nullable: true},
	)
	mb := NewTupleBuilder(multiDesc, nil)
	mb.PutString(0, "same_prefix")
	mb.PutString(1, "same_middle")
	mb.PutDecimal(2, decimalFromString("99.95"))
	mb.PutInt64(3, 10)
	multiTupA, _ := mb.Build(ctx, testPool)
	mb.PutString(0, "same_prefix")
	mb.PutString(1, "same_middle")
	mb.PutDecimal(2, decimalFromString("99.95"))
	mb.PutInt64(3, 11)
	multiTupB, _ := mb.Build(ctx, testPool)

	b.Run("SingleColInt64", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = intDesc.Compare(ctx, intTupA, intTupB)
		}
	})
	b.Run("SingleColString", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = strDesc.Compare(ctx, strTupA, strTupB)
		}
	})
	b.Run("SingleColDecimal", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = decDesc.Compare(ctx, decTupA, decTupB)
		}
	})
	b.Run("MultiCol4VarFields", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = multiDesc.Compare(ctx, multiTupA, multiTupB)
		}
	})
}
