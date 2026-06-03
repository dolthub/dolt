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

// newRemapInputs builds the schema and tag remap shared by the TestWithRemappedColumnTags subtests.
func newRemapInputs(t *testing.T) (Schema, map[uint64]uint64) {
	t.Helper()
	id, err := NewColumnWithTypeInfo("id", 100, typeinfo.Int64Type, true, "", false, "", NotNullConstraint{})
	require.NoError(t, err)
	region, err := NewColumnWithTypeInfo("region", 101, typeinfo.StringDefaultType, true, "", false, "", NotNullConstraint{})
	require.NoError(t, err)
	val, err := NewColumnWithTypeInfo("val", 102, typeinfo.StringDefaultType, false, "", false, "")
	require.NoError(t, err)
	sch, err := NewSchema(NewColCollection(id, region, val), []int{1, 0}, Collation_utf8mb4_general_ci, nil, nil)
	require.NoError(t, err)
	sch.SetComment("test comment")
	sch.SetTargetRowSize(4096)
	_, err = sch.Checks().AddCheck("val_nonempty", "val <> ''", true, false)
	require.NoError(t, err)
	_, err = sch.Checks().AddCheck("region_nonempty", "region <> ''", true, false)
	require.NoError(t, err)
	_, err = sch.Indexes().AddIndexByColTags("val_idx", []uint64{102}, []uint16{16}, IndexProperties{IsUnique: true, IsUserDefined: true, Comment: "idx comment"})
	require.NoError(t, err)
	_, err = sch.Indexes().AddIndexByColTags("region_val_idx", []uint64{101, 102}, []uint16{0, 8}, IndexProperties{IsUserDefined: true})
	require.NoError(t, err)
	return sch, map[uint64]uint64{100: 200, 102: 202}
}

func TestWithRemappedColumnTags(t *testing.T) {
	// See https://github.com/dolthub/dolt/issues/11007
	t.Run("Rewrites", func(t *testing.T) {
		sch, remap := newRemapInputs(t)
		remapped, err := WithRemappedColumnTags(sch, remap)
		require.NoError(t, err)

		require.Equal(t, 3, remapped.GetAllCols().Size(), "no columns must be dropped during retag")

		gotID, ok := remapped.GetAllCols().GetByName("id")
		require.True(t, ok)
		require.Equal(t, uint64(200), gotID.Tag, "id tag must be remapped")
		_, ok = remapped.GetAllCols().GetByTag(100)
		require.False(t, ok, "old id tag must be gone")

		gotVal, ok := remapped.GetAllCols().GetByName("val")
		require.True(t, ok)
		require.Equal(t, uint64(202), gotVal.Tag, "val tag must be remapped")
		_, ok = remapped.GetAllCols().GetByTag(102)
		require.False(t, ok, "old val tag must be gone")

		gotRegion, ok := remapped.GetAllCols().GetByName("region")
		require.True(t, ok)
		require.Equal(t, uint64(101), gotRegion.Tag, "unremapped region tag must be unchanged")
	})

	t.Run("PreservesPrimaryKeyOrdinals", func(t *testing.T) {
		sch, remap := newRemapInputs(t)
		remapped, err := WithRemappedColumnTags(sch, remap)
		require.NoError(t, err)
		require.Equal(t, []int{1, 0}, remapped.GetPkOrdinals())

		pkCols := remapped.GetPKCols().GetColumns()
		require.Len(t, pkCols, 2)
		require.Equal(t, "region", pkCols[0].Name)
		require.Equal(t, uint64(101), pkCols[0].Tag)
		require.Equal(t, "id", pkCols[1].Name)
		require.Equal(t, uint64(200), pkCols[1].Tag, "PK column must carry the remapped id tag")
	})

	t.Run("PreservesIndexes", func(t *testing.T) {
		sch, remap := newRemapInputs(t)
		wantValProps := sch.Indexes().GetByName("val_idx").Properties()
		wantValPrefix := sch.Indexes().GetByName("val_idx").PrefixLengths()
		wantRegionValProps := sch.Indexes().GetByName("region_val_idx").Properties()
		wantRegionValPrefix := sch.Indexes().GetByName("region_val_idx").PrefixLengths()

		remapped, err := WithRemappedColumnTags(sch, remap)
		require.NoError(t, err)

		valIdx := remapped.Indexes().GetByName("val_idx")
		require.NotNil(t, valIdx)
		require.Equal(t, "val_idx", valIdx.Name())
		require.Equal(t, []uint64{202}, valIdx.IndexedColumnTags(), "single-column index tag must be remapped")
		require.Equal(t, wantValProps, valIdx.Properties(), "index properties must survive the retag")
		require.Equal(t, wantValPrefix, valIdx.PrefixLengths(), "prefix lengths must survive the retag")

		regionValIdx := remapped.Indexes().GetByName("region_val_idx")
		require.NotNil(t, regionValIdx)
		require.Equal(t, []uint64{101, 202}, regionValIdx.IndexedColumnTags(), "multi-column index must remap only the changed tag")
		require.Equal(t, wantRegionValProps, regionValIdx.Properties())
		require.Equal(t, wantRegionValPrefix, regionValIdx.PrefixLengths(), "multi-column index prefix lengths must survive the retag")
	})

	t.Run("PreservesCheckConstraints", func(t *testing.T) {
		sch, remap := newRemapInputs(t)
		remapped, err := WithRemappedColumnTags(sch, remap)
		require.NoError(t, err)

		checks := remapped.Checks().AllChecks()
		require.Len(t, checks, 2, "all check constraints must survive")

		seen := make(map[string]bool, len(checks))
		for _, c := range checks {
			require.True(t, c.Enforced(), "%s must remain enforced", c.Name())
			switch c.Name() {
			case "val_nonempty":
				require.Equal(t, "val <> ''", c.Expression())
			case "region_nonempty":
				require.Equal(t, "region <> ''", c.Expression())
			default:
				t.Fatalf("unexpected check %q after remap", c.Name())
			}
			seen[c.Name()] = true
		}
		require.Len(t, seen, 2, "every check must appear exactly once")
	})

	t.Run("PreservesTableMetadata", func(t *testing.T) {
		sch, remap := newRemapInputs(t)
		remapped, err := WithRemappedColumnTags(sch, remap)
		require.NoError(t, err)

		require.Equal(t, Collation_utf8mb4_general_ci, remapped.GetCollation())
		require.Equal(t, "test comment", remapped.GetComment())
		require.Equal(t, uint16(4096), remapped.GetTargetRowSize())
	})

	t.Run("EmptyRemapReturnsEquivalentSchema", func(t *testing.T) {
		sch, _ := newRemapInputs(t)

		remapped, err := WithRemappedColumnTags(sch, nil)
		require.NoError(t, err)
		require.NotSame(t, sch, remapped, "nil remap must allocate a fresh schema")
		require.Equal(t, sch.GetAllCols().GetColumns(), remapped.GetAllCols().GetColumns())

		remapped, err = WithRemappedColumnTags(sch, map[uint64]uint64{})
		require.NoError(t, err)
		require.NotSame(t, sch, remapped, "empty remap must allocate a fresh schema")
		require.Equal(t, sch.GetAllCols().GetColumns(), remapped.GetAllCols().GetColumns())
	})
}
