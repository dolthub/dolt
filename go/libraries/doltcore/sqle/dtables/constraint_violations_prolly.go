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
	"encoding/json"

	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/merge"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema/typeinfo"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlutil"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/pool"
	"github.com/dolthub/dolt/go/store/prolly"
	"github.com/dolthub/dolt/go/store/prolly/tree"
	"github.com/dolthub/dolt/go/store/types"
	"github.com/dolthub/dolt/go/store/val"
)

func getDoltConstraintViolationsBaseSqlSchema() sql.Schema {
	return []*sql.Column{
		{Name: "from_root_ish", Type: gmstypes.MustCreateStringWithDefaults(sqltypes.VarChar, 1023), PrimaryKey: false, Nullable: true},
		{Name: "violation_type", Type: gmstypes.MustCreateEnumType([]string{"foreign key", "unique index", "check constraint", "not null"}, sql.Collation_Default), PrimaryKey: true},
	}
}

// GetDoltConstraintViolationsBaseSqlSchema returns the base schema for the dolt_constraint_violations_* system table.
// This is used by Doltgres to update the dolt_constraint_violations_* schema using Doltgres types.
var GetDoltConstraintViolationsBaseSqlSchema = getDoltConstraintViolationsBaseSqlSchema

// getConstraintViolationsSchema returns a table's dolt_constraint_violations system table schema.
func getConstraintViolationsSchema(ctx context.Context, t *doltdb.Table, tn doltdb.TableName, root doltdb.RootValue) (schema.Schema, error) {
	sch, err := t.GetSchema(ctx)
	if err != nil {
		return nil, err
	}

	baseSch := sql.NewPrimaryKeySchema(GetDoltConstraintViolationsBaseSqlSchema())
	baseDoltSch, err := sqlutil.ToDoltSchema(ctx, root, tn, baseSch, root, sql.Collation_Default)
	if err != nil {
		return nil, err
	}
	baseColColl := baseDoltSch.GetAllCols()
	baseCols := baseColColl.GetColumns()

	schSize := sch.GetAllCols().Size()
	if schema.IsKeyless(sch) {
		// Keyless tables have an additional dolt_row_hash column
		schSize += 1
	}

	cols := make([]schema.Column, 0, baseColColl.Size()+schSize)
	cols = append(cols, baseCols[0:2]...)
	infoCol, err := schema.NewColumnWithTypeInfo("violation_info", schema.DoltConstraintViolationsInfoTag, typeinfo.JSONType, true, "", false, "")
	if err != nil {
		return nil, err
	}

	if schema.IsKeyless(sch) {
		// If this is a keyless table, we need to add a new column for the keyless table's generated row hash.
		// We need to add this internal row hash value, in order to guarantee a unique primary key in the
		// constraint violations table.
		cols = append(cols, schema.NewColumn("dolt_row_hash", 0, types.BlobKind, true))
	} else {
		cols = append(cols, sch.GetPKCols().GetColumns()...)
	}
	cols = append(cols, sch.GetNonPKCols().GetColumns()...)
	cols = append(cols, infoCol)

	return schema.NewSchema(schema.NewColCollection(cols...), nil, schema.Collation_Default, nil, nil)
}

func newProllyCVTable(ctx *sql.Context, tblName doltdb.TableName, root doltdb.RootValue, rs RootSetter) (sql.Table, error) {
	var tbl *doltdb.Table
	var err error
	tbl, tblName, err = getTableInsensitiveOrError(ctx, root, tblName)
	if err != nil {
		return nil, err
	}
	cvSch, err := getConstraintViolationsSchema(ctx, tbl, tblName, root)
	if err != nil {
		return nil, err
	}
	sqlSch, err := sqlutil.FromDoltSchema(ctx, "", doltdb.DoltConstViolTablePrefix+tblName.Name, cvSch)
	if err != nil {
		return nil, err
	}

	arts, err := tbl.GetArtifacts(ctx)
	if err != nil {
		return nil, err
	}
	m := durable.ProllyMapFromArtifactIndex(arts)
	return &prollyConstraintViolationsTable{
		tblName: tblName,
		root:    root,
		sqlSch:  sqlSch,
		tbl:     tbl,
		rs:      rs,
		artM:    m,
	}, nil
}

// prollyConstraintViolationsTable is a sql.Table implementation that provides access to the constraint violations that exist
// for a user table for the v1 format.
type prollyConstraintViolationsTable struct {
	tblName doltdb.TableName
	root    doltdb.RootValue
	sqlSch  sql.PrimaryKeySchema
	tbl     *doltdb.Table
	rs      RootSetter
	artM    prolly.ArtifactMap
}

var _ sql.Table = (*prollyConstraintViolationsTable)(nil)
var _ sql.DeletableTable = (*prollyConstraintViolationsTable)(nil)

// Name implements the interface sql.Table.
func (cvt *prollyConstraintViolationsTable) Name() string {
	return doltdb.DoltConstViolTablePrefix + cvt.tblName.Name
}

// String implements the interface sql.Table.
func (cvt *prollyConstraintViolationsTable) String() string {
	return doltdb.DoltConstViolTablePrefix + cvt.tblName.Name
}

// Schema implements the interface sql.Table.
func (cvt *prollyConstraintViolationsTable) Schema(ctx *sql.Context) sql.Schema {
	return cvt.sqlSch.Schema
}

// Collation implements the interface sql.Table.
func (cvt *prollyConstraintViolationsTable) Collation() sql.CollationID {
	return sql.Collation_Default
}

// Partitions implements the interface sql.Table.
func (cvt *prollyConstraintViolationsTable) Partitions(ctx *sql.Context) (sql.PartitionIter, error) {
	return index.SinglePartitionIterFromNomsMap(nil), nil
}

func (cvt *prollyConstraintViolationsTable) PartitionRows(ctx *sql.Context, part sql.Partition) (sql.RowIter, error) {
	idx, err := cvt.tbl.GetArtifacts(ctx)
	if err != nil {
		return nil, err
	}
	m := durable.ProllyMapFromArtifactIndex(idx)
	itr, err := m.IterAllCVs(ctx)
	if err != nil {
		return nil, err
	}
	sch, err := cvt.tbl.GetSchema(ctx)
	if err != nil {
		return nil, err
	}
	kd, vd := sch.GetMapDescriptors(cvt.root.NodeStore())

	// value tuples encoded in ConstraintViolationMeta may
	// violate the not null constraints assumed by fixed access
	kd = kd.WithoutFixedAccess()
	vd = vd.WithoutFixedAccess()

	return prollyCVIter{
		itr: itr,
		sch: sch,
		kd:  kd,
		vd:  vd,
		ns:  cvt.artM.NodeStore(),
	}, nil
}

func (cvt *prollyConstraintViolationsTable) Deleter(context *sql.Context) sql.RowDeleter {
	if err := branch_control.CheckAccess(context, branch_control.Permissions_Write); err != nil {
		return sqlutil.NewStaticErrorEditor(err)
	}
	ed := cvt.artM.Editor()
	p := cvt.artM.Pool()
	kd, _ := cvt.artM.Descriptors()
	kb := val.NewTupleBuilder(kd, ed.NodeStore())

	return &prollyCVDeleter{
		kd:   kd,
		kb:   kb,
		ed:   ed,
		pool: p,
		cvt:  cvt,
	}
}

type prollyCVIter struct {
	itr prolly.ArtifactIter
	sch schema.Schema
	ns  tree.NodeStore
	kd  *val.TupleDesc
	vd  *val.TupleDesc
}

// putValueFields puts the non-primary-key columns of |value|, whose stored fields start at |firstStoredField|, in
// |row| from |rowIdx|, and returns the index in |row| after them. Virtual columns are not stored, so their places are
// left empty.
func (itr prollyCVIter) putValueFields(ctx *sql.Context, row sql.Row, rowIdx int, value val.Tuple, firstStoredField int) (int, error) {
	storedField := firstStoredField
	nonPKCols := itr.sch.GetNonPKCols()
	for nonPKIdx := 0; nonPKIdx < nonPKCols.Size(); nonPKIdx++ {
		if !nonPKCols.GetByIndex(nonPKIdx).Virtual {
			var err error
			if row[rowIdx], err = tree.GetField(ctx, itr.vd, storedField, value, itr.ns); err != nil {
				return 0, err
			}
			storedField++
		}
		rowIdx++
	}
	return rowIdx, nil
}

func (itr prollyCVIter) Next(ctx *sql.Context) (sql.Row, error) {
	art, err := itr.itr.Next(ctx)
	if err != nil {
		return nil, err
	}

	// In addition to the table's columns, the constraint violations table adds
	// three more columns: from_root_ish, violation_type, and violation_info
	additionalColumns := 3
	if schema.IsKeyless(itr.sch) {
		// If this is for a keyless table, then there is no PK in the schema, so we
		// add one additional column for the generated hash. This is necessary for
		// being able to uniquely identify rows in the constraint violations table.
		additionalColumns++
	}

	r := make(sql.Row, itr.sch.GetAllCols().Size()+additionalColumns)
	r[0] = art.SourceRootish.String()
	r[1] = merge.MapCVType(art.ArtType)

	var meta prolly.ConstraintViolationMeta
	err = json.Unmarshal(art.Metadata, &meta)
	if err != nil {
		return nil, err
	}

	o := 2
	if !schema.IsKeyless(itr.sch) {
		for i := 0; i < itr.kd.Count(); i++ {
			r[o+i], err = tree.GetField(ctx, itr.kd, i, art.SourceKey, itr.ns)
			if err != nil {
				return nil, err
			}
		}
		o += itr.kd.Count()

		if o, err = itr.putValueFields(ctx, r, o, meta.Value, 0); err != nil {
			return nil, err
		}
	} else {
		// For a keyless table, we still need a key to uniquely identify the row in the constraint
		// violation table, so we add in the unique hash for the row.
		r[o], err = tree.GetField(ctx, itr.kd, 0, art.SourceKey, itr.ns)
		if err != nil {
			return nil, err
		}
		o += 1

		// The first field of a keyless table's value is its cardinality.
		if o, err = itr.putValueFields(ctx, r, o, meta.Value, 1); err != nil {
			return nil, err
		}
	}

	switch art.ArtType {
	case prolly.ArtifactTypeForeignKeyViol:
		var m merge.FkCVMeta
		err = json.Unmarshal(meta.VInfo, &m)
		if err != nil {
			return nil, err
		}
		r[o] = m
	case prolly.ArtifactTypeUniqueKeyViol:
		var m merge.UniqCVMeta
		err = json.Unmarshal(meta.VInfo, &m)
		if err != nil {
			return nil, err
		}
		r[o] = m
	case prolly.ArtifactTypeNullViol:
		var m merge.NullViolationMeta
		err = json.Unmarshal(meta.VInfo, &m)
		if err != nil {
			return nil, err
		}
		r[o] = m
	case prolly.ArtifactTypeChkConsViol:
		var m merge.CheckCVMeta
		err = json.Unmarshal(meta.VInfo, &m)
		if err != nil {
			return nil, err
		}
		r[o] = m
	default:
		panic("json not implemented for artifact type")
	}

	return r, nil
}

type prollyCVDeleter struct {
	pool pool.BuffPool
	kb   *val.TupleBuilder
	ed   *prolly.ArtifactsEditor
	cvt  *prollyConstraintViolationsTable
	kd   *val.TupleDesc
}

var _ sql.RowDeleter = (*prollyCVDeleter)(nil)

// fillArtifactKeyPrefix writes the common key prefix (pk columns, root hash, artifact type) into |keyBuilder| from row
// |r| for the given |numPks|, |rootHash|, and |artifactType|. Used when building new-format and legacy artifact keys.
func fillArtifactKeyPrefix(ctx *sql.Context, nodeStore tree.NodeStore, keyBuilder *val.TupleBuilder, r sql.Row, numPks int, rootHash hash.Hash, artifactType prolly.ArtifactType) error {
	for i := 0; i < numPks; i++ {
		if err := tree.PutField(ctx, nodeStore, keyBuilder, i, r[i+2]); err != nil {
			return err
		}
	}
	keyBuilder.PutCommitAddr(numPks, rootHash)
	keyBuilder.PutUint8(numPks+1, uint8(artifactType))
	return nil
}

// Delete implements [sql.RowDeleter]. It builds both the new-format key (with violation-info hash) and the
// legacy key (without) so that artifacts written before the multiple-violations-per-row change remain deletable.
func (d *prollyCVDeleter) Delete(ctx *sql.Context, r sql.Row) error {
	numPks := d.kd.Count() - 3
	nodeStore := d.cvt.artM.NodeStore()
	rootHash := hash.Parse(r[0].(string))
	artifactType := merge.UnmapCVType(r[1])

	if err := fillArtifactKeyPrefix(ctx, nodeStore, d.kb, r, numPks, rootHash, artifactType); err != nil {
		return err
	}
	violationInfoBytes, err := json.Marshal(r[len(r)-1])
	if err != nil {
		return err
	}
	d.kb.PutByteString(numPks+2, prolly.ConstraintViolationInfoHash(violationInfoBytes))

	newKey, err := d.kb.Build(ctx, d.pool)
	if err != nil {
		return err
	}
	if err := d.ed.Delete(ctx, newKey); err != nil {
		return err
	}

	// Legacy key (no violation-info hash) for artifacts stored before multiple violations per row.
	legacyDesc := d.kd.PrefixDesc(d.kd.Count() - 1)
	legacyKeyBuilder := val.NewTupleBuilder(legacyDesc, nodeStore)
	if err := fillArtifactKeyPrefix(ctx, nodeStore, legacyKeyBuilder, r, numPks, rootHash, artifactType); err != nil {
		return err
	}
	legacyKey, err := legacyKeyBuilder.Build(ctx, d.pool)
	if err != nil {
		return err
	}
	return d.ed.Delete(ctx, legacyKey)
}

// StatementBegin implements the interface sql.TableEditor. Currently a no-op.
func (d *prollyCVDeleter) StatementBegin(ctx *sql.Context) {}

// DiscardChanges implements the interface sql.TableEditor. Currently a no-op.
func (d *prollyCVDeleter) DiscardChanges(ctx *sql.Context, errorEncountered error) error {
	return nil
}

// StatementComplete implements the interface sql.TableEditor. Currently a no-op.
func (d *prollyCVDeleter) StatementComplete(ctx *sql.Context) error {
	return nil
}

// Close implements the interface sql.RowDeleter.
func (d *prollyCVDeleter) Close(ctx *sql.Context) error {
	arts, err := d.ed.Flush(ctx)
	if err != nil {
		return err
	}

	// TODO: We can delete from more than one table in a single statement. Root
	// updates should be restricted to write session and not individual table
	// editors.

	updatedTbl, err := d.cvt.tbl.SetArtifacts(ctx, durable.ArtifactIndexFromProllyMap(arts))
	if err != nil {
		return err
	}

	updatedRoot, err := d.cvt.root.PutTable(ctx, d.cvt.tblName, updatedTbl)
	if err != nil {
		return err
	}

	return d.cvt.rs.SetRoot(ctx, updatedRoot)
}

func (itr prollyCVIter) Close(ctx *sql.Context) error {
	return nil
}
