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

package dtables

import (
	"context"
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/libraries/doltcore/rowconv"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/val"
)

// ProllyRowConverter converts key and value [val.Tuple] values from |inSchema|
// to |outSchema|. Columns match by tag or name, as rowPlacements describes,
// whether or not they are in the primary key. The output is a [sql.Row].
type ProllyRowConverter struct {
	inSchema         schema.Schema
	outSchema        schema.Schema
	ns               tree.NodeStore
	warnFn           rowconv.WarnFunction
	keyDesc          *val.TupleDesc
	valDesc          *val.TupleDesc
	keyProj          val.OrdinalMapping
	valProj          val.OrdinalMapping
	pkConversions    []fieldConversion
	nonPkConversions []fieldConversion
}

// fieldConversion is the type change of one column between the input and
// output schemas. Both are nil when the column keeps its type or has no place
// in the output.
type fieldConversion struct {
	from, to sql.Type
}

// NewProllyRowConverter returns a ProllyRowConverter that converts |inSch| rows
// into |outSch| rows.
//
// A diff uses it to render each side in its target schema.
func NewProllyRowConverter(ctx *sql.Context, inSch, outSch schema.Schema, warnFn rowconv.WarnFunction, ns tree.NodeStore) (ProllyRowConverter, error) {
	keyProj, valProj, err := rowPlacements(inSch, outSch)
	if err != nil {
		return ProllyRowConverter{}, err
	}

	pkConversions := conversions(inSch.GetPKCols(), outSch, keyProj)
	nonPkConversions := conversions(inSch.GetNonPKCols(), outSch, valProj)

	if len(valProj) != 0 && schema.IsKeyless(inSch) {
		// Adjust for cardinality
		valProj = append(val.OrdinalMapping{-1}, valProj...)
		nonPkConversions = append([]fieldConversion{{}}, nonPkConversions...)
	}

	kd, vd := inSch.GetMapDescriptors(ns)
	return ProllyRowConverter{
		inSchema:         inSch,
		outSchema:        outSch,
		keyProj:          keyProj,
		valProj:          valProj,
		keyDesc:          kd,
		valDesc:          vd,
		pkConversions:    pkConversions,
		nonPkConversions: nonPkConversions,
		warnFn:           warnFn,
		ns:               ns,
	}, nil
}

// rowPlacements returns where each key and value column of |inSch| goes in
// the rows of |outSch|, or -1 when it has no place there.
//
// Key columns match by tag, or else by case-insensitive name and SQL type,
// since a key value of another type has other key bytes. Value columns match
// by name.
//
// Either kind may match a column in or out of the primary key of |outSch|,
// since rekeying one side of a diff moves columns in or out of its key.
func rowPlacements(inSch, outSch schema.Schema) (val.OrdinalMapping, val.OrdinalMapping, error) {
	if inSch.GetAllCols().Size() == 0 {
		// The table is added or dropped on this side, and |outSch| may be nil.
		return val.OrdinalMapping{}, val.OrdinalMapping{}, nil
	}
	outCols := outSch.GetAllCols()
	keyCols := inSch.GetPKCols().GetColumns()
	keyProj := make(val.OrdinalMapping, len(keyCols))
	for i, col := range keyCols {
		j, ok := outCols.TagToIdx[col.Tag]
		if !ok {
			out, isNamed := outCols.GetByNameCaseInsensitive(col.Name)
			if !isNamed {
				// The column is not in |outSch|, so it has no place there.
				j = -1
			} else {
				fromEnc, toEnc := col.TypeInfo.Encoding(), out.TypeInfo.Encoding()
				isMember := fromEnc == toEnc && (fromEnc == val.EnumEnc || fromEnc == val.SetEnc)
				if !out.TypeInfo.ToSqlType().Equals(col.TypeInfo.ToSqlType()) && !isMember {
					return nil, nil, fmt.Errorf("could not map primary key column %s", col.Name)
				}
				j = outCols.TagToIdx[out.Tag]
			}
		}
		keyProj[i] = j
	}

	claimed := make(map[int]bool, len(keyProj))
	for _, j := range keyProj {
		if j != -1 {
			claimed[j] = true
		}
	}

	valCols := inSch.GetNonPKCols().GetColumns()
	valProj := make(val.OrdinalMapping, len(valCols))
	for i, col := range valCols {
		valProj[i] = -1
		if col.Virtual {
			continue
		}
		if out, ok := outCols.GetByName(col.Name); ok {
			cand := outCols.TagToIdx[out.Tag]
			if !claimed[cand] {
				valProj[i] = cand
				claimed[cand] = true
			}
		}
	}
	return keyProj, valProj, nil
}

// conversions returns the input and target SQL types for each column in
// |inCols| whose type differs from its destination in |outSch| (at |proj|).
func conversions(inCols *schema.ColCollection, outSch schema.Schema, proj val.OrdinalMapping) []fieldConversion {
	convs := make([]fieldConversion, len(proj))
	for i, j := range proj {
		if j == -1 {
			continue
		}
		inColType := inCols.GetByIndex(i).TypeInfo.ToSqlType()
		outColType := outSch.GetAllCols().GetByIndex(j).TypeInfo.ToSqlType()
		if !inColType.Equals(outColType) {
			convs[i] = fieldConversion{from: inColType, to: outColType}
		}
	}
	return convs
}

// PutConverted converts the |key| and |value| val.Tuple from |inSchema| to |outSchema|
// and places the converted row in |dstRow|.
func (c ProllyRowConverter) PutConverted(ctx context.Context, key, value val.Tuple, dstRow sql.Row) error {
	err := c.putFields(ctx, key, c.keyProj, c.keyDesc, c.pkConversions, dstRow, true)
	if err != nil {
		return err
	}

	return c.putFields(ctx, value, c.valProj, c.valDesc, c.nonPkConversions, dstRow, false)
}

// putFields converts the fields of |tup| according to |conversions| and places
// them into |dstRow| at the positions given by |proj|.
func (c ProllyRowConverter) putFields(ctx context.Context, tup val.Tuple, proj val.OrdinalMapping, desc *val.TupleDesc, conversions []fieldConversion, dstRow sql.Row, isPk bool) error {
	virtualOffset := 0
	for i, j := range proj {
		if j == -1 {
			nonPkCols := c.inSchema.GetNonPKCols()
			if len(nonPkCols.GetColumns()) > i {
				// Skip over virtual columns in non-pk cols as they are not stored
				if !isPk && nonPkCols.GetByIndex(i).Virtual {
					virtualOffset++
				}
			}

			continue
		}

		f, err := tree.GetField(ctx, desc, i-virtualOffset, tup, c.ns)
		if err != nil {
			return err
		}
		if t := conversions[i].to; t != nil {
			f, err = labelOf(conversions[i].from, f)
			if err != nil {
				return err
			}
			var inRange sql.ConvertInRange
			dstRow[j], inRange, err = t.Convert(ctx, f)
			if (sql.ErrInvalidValue.Is(err) || sql.ErrTruncatedIncorrect.Is(err) ||
				gmstypes.ErrConvertingToEnum.Is(err) || sql.ErrConvertingToSet.Is(err) ||
				sql.ErrInvalidSetValue.Is(err)) && c.warnFn != nil {
				col := c.inSchema.GetAllCols().GetByIndex(i)
				c.warnFn(rowconv.DatatypeCoercionFailureWarningCode, rowconv.DatatypeCoercionFailureWarning, col.Name)
				dstRow[j] = nil
				err = nil
			} else if inRange != sql.InRange && c.warnFn != nil {
				c.warnFn(rowconv.TruncatedOutOfRangeValueWarningCode, rowconv.TruncatedOutOfRangeValueWarning, t, f)
				dstRow[j] = nil
			} else if err != nil {
				return err
			}
		} else {
			dstRow[j] = f
		}
	}
	return nil
}

// labelOf returns the label of the ENUM or SET value |f| of type |inType|, and
// returns any other value unchanged.
func labelOf(inType sql.Type, f interface{}) (interface{}, error) {
	if enum, ok := inType.(sql.EnumType); ok {
		if ord, ok := f.(uint16); ok {
			if ord == 0 {
				return ord, nil
			}
			label, _ := enum.At(int(ord))
			return label, nil
		}
	}
	if set, ok := inType.(sql.SetType); ok {
		if bits, ok := f.(uint64); ok {
			return set.BitsToString(bits)
		}
	}
	return f, nil
}
