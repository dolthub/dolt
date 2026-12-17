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

package typeinfo

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/types"
)

func TestTypeInfoSuite(t *testing.T) {
	vrw := types.NewMemoryValueStore()
	typeInfoArrays, validTypeValues := generateTypeInfoArrays(t, vrw)
	t.Run("Equals", func(t *testing.T) {
		testTypeInfoEquals(t, typeInfoArrays)
	})
	t.Run("NomsKind", func(t *testing.T) {
		testTypeInfoNomsKind(t, typeInfoArrays, validTypeValues)
	})
	t.Run("ToSqlType", func(t *testing.T) {
		testTypeInfoToSqlType(t, typeInfoArrays)
	})
}

// each TypeInfo in tiArrays is unique, so all equality comparisons should fail when the indices don't match
func testTypeInfoEquals(t *testing.T, tiArrays [][]TypeInfo) {
	for tiArrayIndex, tiArray := range tiArrays {
		t.Run(tiArray[0].ToSqlType().String(), func(t *testing.T) {
			// check this TypeInfo against its own variations, EX: Int16 & Int32
			// a != b should also mean b != a
			for i := range tiArray {
				ti1 := tiArray[i]
				t.Run(ti1.String(), func(t *testing.T) {
					for j := range tiArray {
						ti2 := tiArray[j]
						t.Run(ti2.String(), func(t *testing.T) {
							equality := ti1.Equals(ti2)
							if i == j {
								assert.True(t, equality)
							} else {
								assert.False(t, equality)
							}
						})
					}
				})
			}
			// we just check the first element and assume it'll hold true for the other values
			firstTi := tiArray[0]
			t.Run(fmt.Sprintf(`%v Others`, firstTi), func(t *testing.T) {
				// check this TypeInfo against the other types, EX: Int16 & Float64
				for tiArrayIndex2, tiArray2 := range tiArrays {
					if tiArrayIndex == tiArrayIndex2 {
						// this is the for loop above
						continue
					}
					for _, otherTi := range tiArray2 {
						t.Run(otherTi.String(), func(t *testing.T) {
							equality := firstTi.Equals(otherTi)
							assert.False(t, equality)
						})
					}
				}
			})
		})
	}
}

// smoke test checking that the returned NomsKind is consistent and matches the values.
func testTypeInfoNomsKind(t *testing.T, tiArrays [][]TypeInfo, vaArrays [][]types.Value) {
	for rowIndex, tiArray := range tiArrays {
		t.Run(tiArray[0].ToSqlType().String(), func(t *testing.T) {
			nomsKind := tiArray[0].NomsKind()
			for _, ti := range tiArray {
				t.Run("Equality "+ti.String(), func(t *testing.T) {
					require.Equal(t, nomsKind, ti.NomsKind())
				})
			}
			t.Run("Values "+tiArray[0].NomsKind().String(), func(t *testing.T) {
				for _, val := range vaArrays[rowIndex] {
					require.Equal(t, nomsKind, val.Kind())
				}
			})
		})
	}
}

// smoke test so that there are no obvious panics when returning SQL types
func testTypeInfoToSqlType(t *testing.T, tiArrays [][]TypeInfo) {
	for _, tiArray := range tiArrays {
		t.Run(tiArray[0].ToSqlType().String(), func(t *testing.T) {
			for _, ti := range tiArray {
				t.Run(ti.String(), func(t *testing.T) {
					_ = ti.ToSqlType()
				})
			}
		})
	}
}

var DefaultInlineBlobType = &inlineBlobType{sqlBinaryType: gmstypes.MustCreateBinary(sqltypes.VarBinary, math.MaxUint16)}

// generate unique TypeInfos for each type, and also values that are valid for at least one of the TypeInfos for the matching row
func generateTypeInfoArrays(t *testing.T, vrw types.ValueReadWriter) ([][]TypeInfo, [][]types.Value) {
	return [][]TypeInfo{
			generateBitTypes(t, 16),
			{BoolType},
			{DateType, DatetimeType, TimestampType},
			generateEnumTypes(t, 16),
			{Float32Type, Float64Type},
			{DefaultInlineBlobType},
			{Int8Type, Int16Type, Int24Type, Int32Type, Int64Type},
			{LineStringType},
			{PointType},
			{PolygonType},
			{MultiPointType},
			{MultiLineStringType},
			{MultiPolygonType},
			{GeomCollType},
			{GeometryType},
			generateSetTypes(t, 16),
			{TimeType},
			{Uint8Type, Uint16Type, Uint24Type, Uint32Type, Uint64Type},
			{UuidType},
			append(generateVarStringTypes(t, 12),
				&varStringType{sqlStringType: gmstypes.CreateTinyText(sql.Collation_Default)}, &varStringType{sqlStringType: gmstypes.CreateText(sql.Collation_Default)},
				&varStringType{sqlStringType: gmstypes.CreateMediumText(sql.Collation_Default)}, &varStringType{sqlStringType: gmstypes.CreateLongText(sql.Collation_Default)}),
			{YearType},
		},
		[][]types.Value{
			{types.Uint(1), types.Uint(207), types.Uint(79147), types.Uint(34845728), types.Uint(9274618927)}, // Bit
			{types.Bool(false), types.Bool(true)}, // Bool
			{types.Timestamp(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC)), // Datetime
				types.Timestamp(time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC)),
				types.Timestamp(time.Date(2000, 2, 28, 14, 38, 43, 583395000, time.UTC)),
				types.Timestamp(time.Date(2038, 1, 19, 3, 14, 7, 999999000, time.UTC)),
				types.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC))},
			{types.Uint(1), types.Uint(3), types.Uint(5), types.Uint(7), types.Uint(8)},                                                    // Enum
			{types.Float(1.0), types.Float(65513.75), types.Float(4293902592), types.Float(4.58e71), types.Float(7.172e285)},               // Float
			{types.InlineBlob{0}, types.InlineBlob{21}, types.InlineBlob{1, 17}, types.InlineBlob{72, 42}, types.InlineBlob{21, 122, 236}}, // InlineBlob
			{types.Int(20), types.Int(215), types.Int(237493), types.Int(2035753568), types.Int(2384384576063)},                            // Int
			{types.LineString{SRID: 0, Points: []types.Point{{SRID: 0, X: 1, Y: 2}, {SRID: 0, X: 3, Y: 4}}}},                               // LineString
			{types.Point{SRID: 0, X: 1, Y: 2}}, // Point
			{types.Polygon{SRID: 0, Lines: []types.LineString{{SRID: 0, Points: []types.Point{{SRID: 0, X: 0, Y: 0}, {SRID: 0, X: 0, Y: 1}, {SRID: 0, X: 1, Y: 1}, {SRID: 0, X: 0, Y: 0}}}}}},                                            // Polygon
			{types.MultiPoint{SRID: 0, Points: []types.Point{{SRID: 0, X: 1, Y: 2}, {SRID: 0, X: 3, Y: 4}}}},                                                                                                                             // MultiPoint
			{types.MultiLineString{SRID: 0, Lines: []types.LineString{{SRID: 0, Points: []types.Point{{SRID: 0, X: 0, Y: 0}, {SRID: 0, X: 0, Y: 1}, {SRID: 0, X: 1, Y: 1}, {SRID: 0, X: 0, Y: 0}}}}}},                                    // MultiLineString
			{types.MultiPolygon{SRID: 0, Polygons: []types.Polygon{{SRID: 0, Lines: []types.LineString{{SRID: 0, Points: []types.Point{{SRID: 0, X: 0, Y: 0}, {SRID: 0, X: 0, Y: 1}, {SRID: 0, X: 1, Y: 1}, {SRID: 0, X: 0, Y: 0}}}}}}}}, // MultiPolygon
			{types.GeomColl{SRID: 0, Geometries: []types.Value{types.GeomColl{SRID: 0, Geometries: []types.Value{}}}}},                                                                                                                   // Geometry Collection
			{types.Geometry{Inner: types.Point{SRID: 0, X: 1, Y: 2}}},                                                                                                                      // Geometry holding a Point
			{types.Uint(1), types.Uint(5), types.Uint(64), types.Uint(42), types.Uint(192)},                                                                                                // Set
			{types.Int(0), types.Int(1000000 /*"00:00:01"*/), types.Int(113000000 /*"00:01:53"*/), types.Int(247019000000 /*"68:36:59"*/), types.Int(458830485214 /*"127:27:10.485214"*/)}, // Time
			{types.Uint(20), types.Uint(275), types.Uint(328395), types.Uint(630257298), types.Uint(93897259874)},                                                                          // Uint
			{types.UUID{3}, types.UUID{3, 13}, types.UUID{128, 238, 82, 12}, types.UUID{31, 54, 23, 13, 63, 43}, types.UUID{83, 64, 21, 14, 42, 6, 35, 7, 54, 234, 6, 32, 1, 4, 2, 4}},     // Uuid
			{types.String(""), types.String("a"), types.String("abc"), // VarString
				types.String("abcdefghijklmnopqrstuvwxyz"), types.String("هذا هو بعض نماذج النص التي أستخدمها لاختبار عناصر")},
			{types.Int(1901), types.Int(1950), types.Int(2000), types.Int(2080), types.Int(2155)}, // Year
		}
}

func TestNumericAttributes(t *testing.T) {
	unsignedDecimal := func(precision, scale uint8, zerofill bool) sql.Type {
		typ, err := gmstypes.CreateUnsignedColumnDecimalType(precision, scale, zerofill)
		require.NoError(t, err)
		return typ
	}
	unsignedFloat, err := gmstypes.CreateUnsignedFloatType(sqltypes.Float64)
	require.NoError(t, err)

	tests := []struct {
		typ   sql.Type
		plain sql.Type
	}{
		{typ: gmstypes.MustCreateZerofillNumberType(sqltypes.Uint32, 11), plain: gmstypes.Uint32},
		{typ: gmstypes.MustCreateZerofillNumberType(sqltypes.Uint64, 20), plain: gmstypes.Uint64},
		{typ: gmstypes.MustCreateZerofillNumberType(sqltypes.Uint8, 3), plain: gmstypes.Uint8},
		{typ: gmstypes.MustCreateZerofillNumberType(sqltypes.Float32, 0), plain: gmstypes.Float32},
		{typ: unsignedFloat, plain: gmstypes.Float64},
		{typ: unsignedDecimal(8, 2, true), plain: gmstypes.MustCreateColumnDecimalType(8, 2)},
		{typ: unsignedDecimal(8, 2, false), plain: gmstypes.MustCreateColumnDecimalType(8, 2)},
	}
	for _, test := range tests {
		t.Run(test.typ.String(), func(t *testing.T) {
			ti, err := FromSqlType(test.typ)
			require.NoError(t, err)
			// The attributes are kept, so the type is written to and read from storage with them.
			assert.Equal(t, test.typ.String(), ti.ToSqlType().String())

			plain, err := FromSqlType(test.plain)
			require.NoError(t, err)
			assert.False(t, ti.Equals(plain))
			assert.False(t, plain.Equals(ti))
			// They're stored the same way, so changing between them doesn't rewrite rows.
			assert.Equal(t, plain.Encoding(), ti.Encoding())

			same, err := FromSqlType(test.typ)
			require.NoError(t, err)
			assert.True(t, ti.Equals(same))
		})
	}

	// ZEROFILL integers with different display widths are different types.
	ti11, err := FromSqlType(gmstypes.MustCreateZerofillNumberType(sqltypes.Uint32, 11))
	require.NoError(t, err)
	ti4, err := FromSqlType(gmstypes.MustCreateZerofillNumberType(sqltypes.Uint32, 4))
	require.NoError(t, err)
	assert.False(t, ti11.Equals(ti4))
}
