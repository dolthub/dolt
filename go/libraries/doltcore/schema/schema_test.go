// Copyright 2019 Dolthub, Inc.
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

package schema

import (
	"fmt"
	"reflect"
	strings "strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

const (
	lnColName       = "last"
	fnColName       = "first"
	addrColName     = "address"
	ageColName      = "age"
	titleColName    = "title"
	reservedColName = "reserved"
	lnColTag        = 1
	fnColTag        = 0
	addrColTag      = 6
	ageColTag       = 4
	titleColTag     = 40
	reservedColTag  = 50
)

var pkCols = []Column{
	{Name: lnColName, Tag: lnColTag, Kind: types.StringKind, IsPartOfPK: true, TypeInfo: typeinfo.StringDefaultType},
	{Name: fnColName, Tag: fnColTag, Kind: types.StringKind, IsPartOfPK: true, TypeInfo: typeinfo.StringDefaultType},
}
var nonPkCols = []Column{
	{Name: addrColName, Tag: addrColTag, Kind: types.StringKind, TypeInfo: typeinfo.StringDefaultType},
	{Name: ageColName, Tag: ageColTag, Kind: types.UintKind, TypeInfo: typeinfo.FromKind(types.UintKind)},
	{Name: titleColName, Tag: titleColTag, Kind: types.StringKind, TypeInfo: typeinfo.StringDefaultType},
	{Name: reservedColName, Tag: reservedColTag, Kind: types.StringKind, TypeInfo: typeinfo.StringDefaultType},
}

var allCols = append(append([]Column(nil), pkCols...), nonPkCols...)

func TestNewSchema(t *testing.T) {
	allColColl := NewColCollection(allCols...)
	pkColColl := NewColCollection()

	indexCol := NewIndexCollection(allColColl, pkColColl)

	checkCol := NewCheckCollection()
	_, err := checkCol.AddCheck("chk_age", "age > 0", true, false)
	require.NoError(t, err)

	// Nil ordinals
	sch, err := NewSchema(allColColl, nil, Collation_Default, indexCol, checkCol)
	require.NoError(t, err)
	require.Equal(t, []int{0, 1}, sch.GetPkOrdinals())
	require.Equal(t, Collation_Default, sch.GetCollation())
	require.True(t, sch.Indexes().Equals(indexCol))
	require.True(t, sch.Checks().Equals(checkCol))

	// Set ordinals explicitly
	indexCol.(*indexCollectionImpl).pks = []uint64{fnColTag, lnColTag}
	sch, err = NewSchema(allColColl, []int{1, 0}, Collation_Default, indexCol, checkCol)
	require.NoError(t, err)
	require.Equal(t, []int{1, 0}, sch.GetPkOrdinals())
	require.Equal(t, Collation_Default, sch.GetCollation())
	require.True(t, sch.Indexes().Equals(indexCol))
	require.True(t, sch.Checks().Equals(checkCol))
}

func TestSchema(t *testing.T) {
	colColl := NewColCollection(allCols...)
	schFromCols, err := SchemaFromCols(colColl)
	require.NoError(t, err)

	testSchema("SchemaFromCols", schFromCols, t)

	testKeyColColl := NewColCollection(pkCols...)
	testNonKeyColsColl := NewColCollection(nonPkCols...)
	schFromPKAndNonPKCols, _ := SchemaFromPKAndNonPKCols(testKeyColColl, testNonKeyColsColl)

	testSchema("SchemaFromPKAndNonPKCols", schFromPKAndNonPKCols, t)

	eq := SchemasAreEqual(schFromCols, schFromPKAndNonPKCols)
	assert.True(t, eq, "schemas should be equal")
}

func TestSchemaWithNoPKs(t *testing.T) {
	colColl := NewColCollection(nonPkCols...)
	_, _ = SchemaFromCols(colColl)

	assert.NotPanics(t, func() {
		UnkeyedSchemaFromCols(colColl)
	})
}

func TestGetSharedCols(t *testing.T) {
	colColl := NewColCollection(nonPkCols...)
	sch, _ := SchemaFromCols(colColl)

	names := []string{addrColName, ageColName}
	kinds := []types.NomsKind{types.StringKind, types.UintKind}
	res := GetSharedCols(sch, names, kinds)

	expected := []Column{
		mustGetCol(colColl, addrColName),
		mustGetCol(colColl, ageColName),
	}

	assert.Equal(t, expected, res)
}

func TestSetPkOrder(t *testing.T) {

	// GetPkCols() should always return columns in ordinal order
	// GetAllCols() should always return columns in the defined schema's order
	t.Run("returns the correct GetPkCols() order", func(t *testing.T) {
		allColColl := NewColCollection(allCols...)
		pkColColl := NewColCollection(pkCols...)
		sch, err := SchemaFromCols(allColColl)
		require.NoError(t, err)

		require.Equal(t, allColColl, sch.GetAllCols())
		require.Equal(t, pkColColl, sch.GetPKCols())

		err = sch.SetPkOrdinals([]int{1, 0})
		require.NoError(t, err)

		expectedPkColColl := NewColCollection(pkCols[1], pkCols[0])
		require.Equal(t, expectedPkColColl, sch.GetPKCols())
		require.Equal(t, allColColl, sch.GetAllCols())
	})

	t.Run("Can round-trip", func(t *testing.T) {
		allColColl := NewColCollection(allCols...)
		pkColColl := NewColCollection(pkCols...)
		sch, err := SchemaFromCols(allColColl)
		require.NoError(t, err)

		require.Equal(t, allColColl, sch.GetAllCols())
		require.Equal(t, pkColColl, sch.GetPKCols())

		err = sch.SetPkOrdinals([]int{1, 0})
		require.NoError(t, err)

		err = sch.SetPkOrdinals([]int{0, 1})
		require.NoError(t, err)

		require.Equal(t, allColColl, sch.GetAllCols())
		require.Equal(t, pkColColl, sch.GetPKCols())
	})
}

func mustGetCol(collection *ColCollection, name string) Column {
	col, ok := collection.GetByName(name)
	if !ok {
		panic(fmt.Sprintf("%s not found", name))
	}
	return col
}

func TestIsKeyless(t *testing.T) {
	cc := NewColCollection(allCols...)
	pkSch, err := SchemaFromCols(cc)
	require.NoError(t, err)

	ok := IsKeyless(pkSch)
	assert.False(t, ok)

	cc = NewColCollection(nonPkCols...)

	keylessSch, err := SchemaFromCols(cc)
	assert.NoError(t, err)

	ok = IsKeyless(keylessSch)
	assert.True(t, ok)
}

func TestValidateForInsert(t *testing.T) {
	t.Run("Validate good", func(t *testing.T) {
		colColl := NewColCollection(allCols...)
		assert.NoError(t, ValidateForInsert(colColl))
	})

	t.Run("Name collision", func(t *testing.T) {
		cols := append(allCols, Column{Name: titleColName, Tag: 100, Kind: types.StringKind, TypeInfo: typeinfo.StringDefaultType})
		colColl := NewColCollection(cols...)

		err := ValidateForInsert(colColl)
		assert.Error(t, err)
		assert.Equal(t, err, ErrColNameCollision)
	})

	t.Run("Case insensitive collision", func(t *testing.T) {
		cols := append(allCols, Column{Name: strings.ToUpper(titleColName), Tag: 100, Kind: types.StringKind, TypeInfo: typeinfo.StringDefaultType})
		colColl := NewColCollection(cols...)

		err := ValidateForInsert(colColl)
		assert.Error(t, err)
		assert.Equal(t, err, ErrColNameCollision)
	})

	t.Run("Tag collision", func(t *testing.T) {
		cols := append(allCols, Column{Name: "newCol", Tag: lnColTag, Kind: types.StringKind, TypeInfo: typeinfo.StringDefaultType})
		colColl := NewColCollection(cols...)

		err := ValidateForInsert(colColl)
		assert.Error(t, err)
		assert.Equal(t, err, ErrColTagCollision)
	})

	t.Run("AutoIncrement on integer types should be allowed", func(t *testing.T) {
		// Test that auto_increment validation is no longer enforced at database layer
		// The validation should now be handled by the go-mysql-server layer
		// Only integer types should be allowed per MySQL 8.4.5 behavior
		testCases := []struct {
			name     string
			kind     types.NomsKind
			typeInfo typeinfo.TypeInfo
		}{
			{"INT", types.IntKind, typeinfo.FromKind(types.IntKind)},
			{"UINT", types.UintKind, typeinfo.FromKind(types.UintKind)},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				autoIncCol := Column{
					Name:          "auto_inc_col",
					Tag:           999,
					Kind:          tc.kind,
					IsPartOfPK:    true,
					AutoIncrement: true,
					TypeInfo:      tc.typeInfo,
				}
				cols := []Column{autoIncCol}
				colColl := NewColCollection(cols...)

				// Should not error - validation moved to GMS layer
				err := ValidateForInsert(colColl)
				assert.NoError(t, err, "auto_increment validation should not be enforced at database layer for %s", tc.name)
			})
		}
	})
}

func TestComparePrimaryKeysMergeCompatibility(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12067
	tests := []struct {
		Name     string
		From     Schema
		To       Schema
		Diffable bool
		KeyMap   val.OrdinalMapping
	}{
		{
			Name: "Basic",
			From: MustSchemaFromCols(NewColCollection(
				NewColumn("pk", 0, types.IntKind, true))),
			To: MustSchemaFromCols(NewColCollection(
				NewColumn("pk", 0, types.IntKind, true))),
			Diffable: true,
			KeyMap:   val.OrdinalMapping{0},
		},
		{
			Name: "PK-Column renames",
			From: MustSchemaFromCols(NewColCollection(
				NewColumn("pk", 1, types.IntKind, true))),
			To: MustSchemaFromCols(NewColCollection(
				NewColumn("pk2", 1, types.IntKind, true))),
			Diffable: true,
			KeyMap:   val.OrdinalMapping{0},
		},
		{
			Name: "Only pk ordering should matter for diffability",
			From: MustSchemaFromCols(NewColCollection(
				NewColumn("col1", 0, types.IntKind, false),
				NewColumn("pk", 1, types.IntKind, true))),
			To: MustSchemaFromCols(NewColCollection(
				NewColumn("pk", 1, types.IntKind, true))),
			Diffable: true,
			KeyMap:   val.OrdinalMapping{0},
		},
		{
			Name: "Only pk ordering should matter for diffability - inverse",
			From: MustSchemaFromCols(NewColCollection(
				NewColumn("pk", 1, types.IntKind, true))),
			To: MustSchemaFromCols(NewColCollection(
				NewColumn("col1", 2, types.IntKind, false),
				NewColumn("pk", 1, types.IntKind, true))),
			Diffable: true,
			KeyMap:   val.OrdinalMapping{0},
		},
		{
			Name: "Only pk ordering should matter for diffability - compound",
			From: MustSchemaFromCols(NewColCollection(
				NewColumn("pk1", 0, types.IntKind, true),
				NewColumn("col1", 1, types.IntKind, false),
				NewColumn("pk2", 2, types.IntKind, true))),
			To: MustSchemaFromCols(NewColCollection(
				NewColumn("pk1", 0, types.IntKind, true),
				NewColumn("pk2", 2, types.IntKind, true))),
			Diffable: true,
			KeyMap:   val.OrdinalMapping{0, 1},
		},
		{
			Name: "Tag mismatches",
			From: MustSchemaFromCols(NewColCollection(
				NewColumn("pk", 0, types.IntKind, true))),
			To: MustSchemaFromCols(NewColCollection(
				NewColumn("pk", 1, types.IntKind, true))),
			Diffable: false,
		},
		{
			Name: "PK Ordinal mismatches",
			From: MustSchemaFromCols(NewColCollection(
				NewColumn("pk1", 0, types.IntKind, true),
				NewColumn("pk2", 1, types.IntKind, true))),
			To: MustSchemaFromCols(NewColCollection(
				NewColumn("pk2", 1, types.IntKind, true),
				NewColumn("pk1", 0, types.IntKind, true))),
			Diffable: false,
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			d := ComparePrimaryKeys(test.From, test.To) == PrimaryKeysSameTags
			require.Equal(t, test.Diffable, d)

			// If they are diffable then we should be able to map their schemas from one to another.
			if d {
				keyMap, _, err := MapSchemaBasedOnTagAndName(test.From, test.To)
				require.NoError(t, err)
				require.Equal(t, test.KeyMap, keyMap)
			}
		})
	}
}

func TestComparePrimaryKeysOutcomes(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12067
	primaryKey := func(name string, tag uint64, kind types.NomsKind) Column {
		return NewColumn(name, tag, kind, true)
	}
	newSchema := func(cols ...Column) Schema {
		return MustSchemaFromCols(NewColCollection(cols...))
	}

	tests := []struct {
		Name       string
		From       Schema
		To         Schema
		Comparison PrimaryKeyComparisonType
	}{
		{
			Name:       "same_tags",
			From:       newSchema(primaryKey("pk", 1, types.IntKind)),
			To:         newSchema(primaryKey("pk", 1, types.IntKind)),
			Comparison: PrimaryKeysSameTags,
		},
		{
			Name:       "renamed_column_same_tag",
			From:       newSchema(primaryKey("pk", 1, types.IntKind)),
			To:         newSchema(primaryKey("id", 1, types.IntKind)),
			Comparison: PrimaryKeysSameTags,
		},
		{
			Name:       "retagged_same_name_and_type",
			From:       newSchema(primaryKey("pk", 1, types.IntKind)),
			To:         newSchema(primaryKey("pk", 2, types.IntKind)),
			Comparison: primaryKeysRetagged,
		},
		{
			Name:       "multi_column_retagged_later_column",
			From:       newSchema(primaryKey("a", 1, types.IntKind), primaryKey("b", 2, types.StringKind)),
			To:         newSchema(primaryKey("a", 1, types.IntKind), primaryKey("b", 3, types.StringKind)),
			Comparison: primaryKeysRetagged,
		},
		{
			Name:       "multi_column_different_later_name",
			From:       newSchema(primaryKey("a", 1, types.IntKind), primaryKey("b", 2, types.StringKind)),
			To:         newSchema(primaryKey("a", 1, types.IntKind), primaryKey("c", 3, types.StringKind)),
			Comparison: PrimaryKeysDiffer,
		},
		{
			Name:       "new_tag_different_name",
			From:       newSchema(primaryKey("pk", 1, types.IntKind)),
			To:         newSchema(primaryKey("id", 2, types.IntKind)),
			Comparison: PrimaryKeysDiffer,
		},
		{
			Name:       "new_tag_different_type",
			From:       newSchema(primaryKey("pk", 1, types.IntKind)),
			To:         newSchema(primaryKey("pk", 2, types.StringKind)),
			Comparison: PrimaryKeysDiffer,
		},
		{
			Name:       "different_column_count",
			From:       newSchema(primaryKey("pk", 1, types.IntKind)),
			To:         newSchema(primaryKey("pk", 1, types.IntKind), primaryKey("val", 2, types.IntKind)),
			Comparison: PrimaryKeysDiffer,
		},
		{
			Name:       "keyless_and_keyed",
			From:       newSchema(NewColumn("val", 1, types.IntKind, false)),
			To:         newSchema(primaryKey("pk", 2, types.IntKind)),
			Comparison: PrimaryKeysDiffer,
		},
		{
			// The hidden row id always has KeylessRowIdTag, so key tags cannot differ.
			Name:       "both_keyless",
			From:       newSchema(NewColumn("val", 1, types.IntKind, false)),
			To:         newSchema(NewColumn("val", 2, types.IntKind, false)),
			Comparison: PrimaryKeysSameTags,
		},
		{
			Name:       "nil_and_nil",
			From:       nil,
			To:         nil,
			Comparison: PrimaryKeysDiffer,
		},
		{
			Name:       "names_differ_by_unicode_case_fold",
			From:       newSchema(primaryKey("ς", 1, types.StringKind)),
			To:         newSchema(primaryKey("Σ", 2, types.StringKind)),
			Comparison: PrimaryKeysDiffer,
		},
		{
			Name:       "crossed_tags_between_key_columns",
			From:       newSchema(primaryKey("a", 1, types.IntKind), primaryKey("b", 2, types.IntKind)),
			To:         newSchema(primaryKey("a", 2, types.IntKind), primaryKey("b", 3, types.IntKind)),
			Comparison: PrimaryKeysDiffer,
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			require.Equal(t, test.Comparison, ComparePrimaryKeys(test.From, test.To))
		})
	}
}

func TestComparePrimaryKeysDiffersOnTypeChange(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12067
	// New format compares underlying SQL types
	tests := []struct {
		Name     string
		From     Schema
		To       Schema
		Diffable bool
	}{
		{
			Name: "Int -> String (New Format)",
			From: MustSchemaFromCols(NewColCollection(
				NewColumn("pk", 0, types.IntKind, true))),
			To: MustSchemaFromCols(NewColCollection(
				NewColumn("pk", 0, types.StringKind, true))),
			Diffable: false,
		},
	}

	for _, test := range tests {
		t.Run(test.Name, func(t *testing.T) {
			d := ComparePrimaryKeys(test.From, test.To) == PrimaryKeysSameTags
			require.Equal(t, test.Diffable, d)
		})
	}
}

func testSchema(method string, sch Schema, t *testing.T) {
	validateCols(t, allCols, sch.GetAllCols(), method+"GetAllCols")
	validateCols(t, pkCols, sch.GetPKCols(), method+"GetPKCols")
	validateCols(t, nonPkCols, sch.GetNonPKCols(), method+"GetNonPKCols")

	extracted, err := ExtractAllColNames(sch)
	assert.NoError(t, err)

	expExt := map[uint64]string{
		lnColTag:       lnColName,
		fnColTag:       fnColName,
		ageColTag:      ageColName,
		addrColTag:     addrColName,
		titleColTag:    titleColName,
		reservedColTag: reservedColName,
	}

	if !reflect.DeepEqual(extracted, expExt) {
		t.Error("extracted columns did not match expectation")
	}

	if col, ok := ColFromName(sch, titleColName); !ok {
		t.Error("Failed to get by name")
	} else if col.Tag != titleColTag {
		t.Error("Unexpected tag")
	}

	if col, ok := ColFromTag(sch, titleColTag); !ok {
		t.Error("Failed to get by name")
	} else if col.Name != titleColName {
		t.Error("Unexpected tag")
	}
}

func validateCols(t *testing.T, cols []Column, colColl *ColCollection, msg string) {
	if !reflect.DeepEqual(cols, colColl.cols) {
		t.Error()
	}
}

func TestSchemaReplaceColumnTags(t *testing.T) {
	// https://github.com/dolthub/dolt/pull/11152
	cols := NewColCollection(
		NewColumn("pk1", 1, types.IntKind, true),
		NewColumn("pk2", 2, types.StringKind, true),
		NewColumn("val", 3, types.IntKind, false),
	)
	orig, err := SchemaFromCols(cols)
	require.NoError(t, err)
	require.NoError(t, orig.SetPkOrdinals([]int{1, 0}))
	_, err = orig.Indexes().AddIndexByColTags("val_idx", []uint64{3}, nil, IndexProperties{IsUserDefined: true})
	require.NoError(t, err)

	// Swap tags in one pass and verify the original schema is not mutated.
	swapped, err := orig.ReplaceColumnTags(map[uint64]uint64{1: 2, 2: 1, 3: 30})
	require.NoError(t, err)
	assert.Equal(t, []uint64{1, 2, 3}, orig.GetAllCols().Tags)
	assert.Equal(t, []uint64{3}, orig.Indexes().GetByName("val_idx").IndexedColumnTags())
	assert.Equal(t, []int{1, 0}, orig.GetPkOrdinals())

	assert.Equal(t, []uint64{2, 1, 30}, swapped.GetAllCols().Tags)
	assert.Equal(t, []uint64{30}, swapped.Indexes().GetByName("val_idx").IndexedColumnTags())
	assert.Equal(t, []uint64{30, 1, 2}, swapped.Indexes().GetByName("val_idx").AllTags())
	assert.Equal(t, []int{1, 0}, swapped.GetPkOrdinals())

	// Colliding tags must return ErrColTagCollision.
	_, err = orig.ReplaceColumnTags(map[uint64]uint64{3: 1})
	assert.ErrorIs(t, err, ErrColTagCollision)
}

func TestMapSchemaBasedOnTagAndName(t *testing.T) {
	t.Parallel()

	pk := NewColumn("pk", 1, types.IntKind, true, NotNullConstraint{})
	vCol := NewColumn("v", 2, types.IntKind, false)
	vCol.Virtual = true
	bCol := NewColumn("b", 3, types.IntKind, false)
	cCol := NewColumn("c", 4, types.IntKind, false)
	bVirtual := NewColumn("b", 5, types.IntKind, false)
	bVirtual.Virtual = true

	tests := []struct {
		name     string
		fromCols []Column
		toCols   []Column
		expected val.OrdinalMapping
	}{
		{"virtual column omitted and target remapped", []Column{pk, vCol, bCol}, []Column{pk, vCol, cCol, bCol}, val.OrdinalMapping{1}},
		{"dropped stored column maps to negative one", []Column{pk, vCol, bCol, cCol}, []Column{pk, vCol, cCol}, val.OrdinalMapping{-1, 0}},
		{"stored column changed to virtual maps to negative one", []Column{pk, bCol}, []Column{pk, bVirtual}, val.OrdinalMapping{-1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fromSch := MustSchemaFromCols(NewColCollection(tt.fromCols...))
			toSch := MustSchemaFromCols(NewColCollection(tt.toCols...))
			_, got, err := MapSchemaBasedOnTagAndName(fromSch, toSch)
			require.NoError(t, err)
			require.Equal(t, tt.expected, got)
		})
	}
}

func TestRekeyPlanOrdered(t *testing.T) {
	t.Parallel()

	colA := NewColumn("a", 1, types.IntKind, true, NotNullConstraint{})
	colBNonPK := NewColumn("b", 2, types.IntKind, false)
	colBPK := NewColumn("b", 2, types.IntKind, true, NotNullConstraint{})
	colANonPK := NewColumn("a", 1, types.IntKind, false)
	opts := RekeyOptions{MatchColumnNames: true, IgnoreSecondaryIndexes: true}

	schA := MustSchemaFromCols(NewColCollection(colA, colBNonPK))
	schAB := MustSchemaFromCols(NewColCollection(colA, colBPK))
	schBA, err := NewSchema(NewColCollection(colA, colBPK), []int{1, 0}, Collation_Default, nil, nil)
	require.NoError(t, err)
	schB := MustSchemaFromCols(NewColCollection(colANonPK, colBPK))

	tests := []struct {
		name string
		src  Schema
		dst  Schema
		want bool
	}{
		{"prefix superset primary key", schA, schAB, true},
		{"non-prefix superset primary key", schA, schBA, false},
		{"reordered primary key", schAB, schBA, false},
		{"narrowed primary key", schAB, schA, false},
		{"replaced primary key", schA, schB, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			plan, ok, err := NewRekeyPlan(tt.src, tt.dst, opts)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, tt.want, plan.Ordered())
		})
	}
}
