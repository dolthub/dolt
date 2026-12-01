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

	"github.com/dolthub/go-mysql-server/sql"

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
	pkTargetTypes    []sql.Type
	nonPkTargetTypes []sql.Type
}

// NewProllyRowConverter returns a ProllyRowConverter that converts |inSch| rows
// into |outSch| rows.
//
// A diff uses it to render each side in its target schema.
func NewProllyRowConverter(ctx *sql.Context, inSch, outSch schema.Schema, warnFn rowconv.WarnFunction, ns tree.NodeStore) (ProllyRowConverter, error) {
	return newProllyRowConverter(ctx, inSch, outSch, nil, warnFn, ns)
}

func newProllyRowConverter(ctx *sql.Context, inSch, outSch schema.Schema, demotedPKs map[uint64]bool, warnFn rowconv.WarnFunction, ns tree.NodeStore) (ProllyRowConverter, error) {
	keyProj, valProj := rowPlacements(inSch, outSch, demotedPKs)

	pkTargetTypes := targetTypes(inSch.GetPKCols(), outSch, keyProj)
	nonPkTargetTypes := targetTypes(inSch.GetNonPKCols(), outSch, valProj)

	if len(valProj) != 0 && schema.IsKeyless(inSch) {
		// Adjust for cardinality
		valProj = append(val.OrdinalMapping{-1}, valProj...)
		nonPkTargetTypes = append([]sql.Type{nil}, nonPkTargetTypes...)
	}

	kd, vd := inSch.GetMapDescriptors(ns)
	return ProllyRowConverter{
		inSchema:         inSch,
		outSchema:        outSch,
		keyProj:          keyProj,
		valProj:          valProj,
		keyDesc:          kd,
		valDesc:          vd,
		pkTargetTypes:    pkTargetTypes,
		nonPkTargetTypes: nonPkTargetTypes,
		warnFn:           warnFn,
		ns:               ns,
	}, nil
}

// rowPlacements returns where each key and value column of inSch goes in
// outSch, or -1 when a column is dropped or virtual.
//
// Key columns match by tag first, then case-insensitively by name (targetTypes
// converts compatible types). Value columns match by exact name first, falling
// back to tag only for primary key columns demoted by rekeying.
func rowPlacements(inSch, outSch schema.Schema, demotedPKs map[uint64]bool) (val.OrdinalMapping, val.OrdinalMapping) {
	if inSch.GetAllCols().Size() == 0 {
		// The table is added or dropped on this side, and outSch may be nil.
		return val.OrdinalMapping{}, val.OrdinalMapping{}
	}
	outCols := outSch.GetAllCols()
	keyCols := inSch.GetPKCols().GetColumns()
	keyProj := make(val.OrdinalMapping, len(keyCols))
	for i, col := range keyCols {
		j, ok := outCols.TagToIdx[col.Tag]
		if !ok {
			out, isNamed := outCols.GetByNameCaseInsensitive(col.Name)
			if !isNamed {
				// The column is not in outSch, so it has no place there.
				j = -1
			} else {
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
	// Fall back to tag matching for demoted primary key columns whose name is
	// absent from outSch (for example, a primary key column that was renamed
	// and moved out of the primary key in the same commit).
	if len(demotedPKs) > 0 {
		for i, col := range valCols {
			if valProj[i] != -1 || col.Virtual || !demotedPKs[col.Tag] {
				continue
			}
			if _, hasName := outCols.GetByName(col.Name); hasName {
				continue
			}
			if cand, ok := outCols.TagToIdx[col.Tag]; ok && !claimed[cand] {
				valProj[i] = cand
				claimed[cand] = true
			}
		}
	}
	return keyProj, valProj
}

// targetTypes returns the target SQL type for each column in inCols whose
// type differs from its destination in outSch (at proj), or nil otherwise.
func targetTypes(inCols *schema.ColCollection, outSch schema.Schema, proj val.OrdinalMapping) []sql.Type {
	out := make([]sql.Type, len(proj))
	for i, j := range proj {
		if j == -1 {
			continue
		}
		inColType := inCols.GetByIndex(i).TypeInfo.ToSqlType()
		outColType := outSch.GetAllCols().GetByIndex(j).TypeInfo.ToSqlType()
		if !inColType.Equals(outColType) {
			out[i] = outColType
		}
	}
	return out
}

func demotedPKTags(origSch, alignedSch schema.Schema) map[uint64]bool {
	if origSch == alignedSch || schema.IsEmpty(origSch) {
		return nil
	}
	var demoted map[uint64]bool
	alignedPKs := alignedSch.GetPKCols()
	for _, col := range origSch.GetPKCols().GetColumns() {
		if _, ok := alignedPKs.TagToIdx[col.Tag]; !ok {
			if demoted == nil {
				demoted = make(map[uint64]bool)
			}
			demoted[col.Tag] = true
		}
	}
	return demoted
}

// PutConverted converts the |key| and |value| val.Tuple from |inSchema| to |outSchema|
// and places the converted row in |dstRow|.
func (c ProllyRowConverter) PutConverted(ctx context.Context, key, value val.Tuple, dstRow sql.Row) error {
	err := c.putFields(ctx, key, c.keyProj, c.keyDesc, c.pkTargetTypes, dstRow, true)
	if err != nil {
		return err
	}

	return c.putFields(ctx, value, c.valProj, c.valDesc, c.nonPkTargetTypes, dstRow, false)
}

func (c ProllyRowConverter) putFields(ctx context.Context, tup val.Tuple, proj val.OrdinalMapping, desc *val.TupleDesc, targetTypes []sql.Type, dstRow sql.Row, isPk bool) error {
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
		if t := targetTypes[i]; t != nil {
			var inRange sql.ConvertInRange
			dstRow[j], inRange, err = t.Convert(ctx, f)
			if (sql.ErrInvalidValue.Is(err) || sql.ErrTruncatedIncorrect.Is(err)) && c.warnFn != nil {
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
