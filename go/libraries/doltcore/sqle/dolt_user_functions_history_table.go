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

package sqle

import (
	"io"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
)

// doltUserFunctionsHistoryTable implements the dolt_history_dolt_user_functions system table.
type doltUserFunctionsHistoryTable struct {
	name string
	ddb  *doltdb.DoltDB
	head *doltdb.Commit
	db   Database
}

var _ sql.Table = (*doltUserFunctionsHistoryTable)(nil)
var _ sql.PrimaryKeyTable = (*doltUserFunctionsHistoryTable)(nil)

// DoltUserFunctionsHistoryTable creates a dolt_history_dolt_user_functions table instance.
func DoltUserFunctionsHistoryTable(ddb *doltdb.DoltDB, head *doltdb.Commit, db Database) sql.Table {
	return &doltUserFunctionsHistoryTable{
		name: doltdb.DoltHistoryTablePrefix + doltdb.UserFunctionsTableName,
		ddb:  ddb,
		head: head,
		db:   db,
	}
}

func (ht *doltUserFunctionsHistoryTable) Name() string {
	return ht.name
}

func (ht *doltUserFunctionsHistoryTable) String() string {
	return ht.name
}

func (ht *doltUserFunctionsHistoryTable) Schema(ctx *sql.Context) sql.Schema {
	baseSch := UserFunctionsTableSqlSchema(ctx).Schema
	historySch := make(sql.Schema, 0, len(baseSch)+3)
	for _, col := range baseSch {
		cp := *col
		cp.Source = ht.name
		historySch = append(historySch, &cp)
	}

	historySch = append(historySch,
		&sql.Column{Name: CommitHashCol, Type: CommitHashColType, Nullable: false, PrimaryKey: true, Source: ht.name},
		&sql.Column{Name: CommitterCol, Type: CommitterColType, Nullable: false, Source: ht.name},
		&sql.Column{Name: CommitDateCol, Type: types.Datetime, Nullable: false, Source: ht.name},
	)

	return historySch
}

func (ht *doltUserFunctionsHistoryTable) Collation() sql.CollationID {
	return sql.Collation_Default
}

func (ht *doltUserFunctionsHistoryTable) Partitions(ctx *sql.Context) (sql.PartitionIter, error) {
	cmItr := doltdb.CommitItrForRoots[*sql.Context](ht.ddb, ht.head)
	return &commitPartitioner{cmItr: cmItr}, nil
}

func (ht *doltUserFunctionsHistoryTable) PartitionRows(ctx *sql.Context, partition sql.Partition) (sql.RowIter, error) {
	cp := partition.(*commitPartition)
	return &doltUserFunctionsHistoryRowIter{
		ctx:     ctx,
		ddb:     ht.ddb,
		commit:  cp.cm,
		history: ht,
	}, nil
}

func (ht *doltUserFunctionsHistoryTable) PrimaryKeySchema(ctx *sql.Context) sql.PrimaryKeySchema {
	return sql.PrimaryKeySchema{
		Schema:     ht.Schema(ctx),
		PkOrdinals: []int{0, 5}, // name, commit_hash
	}
}

type doltUserFunctionsHistoryRowIter struct {
	ctx     *sql.Context
	ddb     *doltdb.DoltDB
	commit  *doltdb.Commit
	history *doltUserFunctionsHistoryTable
	rows    []sql.Row
	idx     int
}

func (it *doltUserFunctionsHistoryRowIter) Next(ctx *sql.Context) (sql.Row, error) {
	if it.rows == nil {
		if err := it.loadRows(ctx); err != nil {
			return nil, err
		}
	}

	if it.idx >= len(it.rows) {
		return nil, io.EOF
	}

	row := it.rows[it.idx]
	it.idx++
	return row, nil
}

func (it *doltUserFunctionsHistoryRowIter) loadRows(ctx *sql.Context) error {
	root, err := it.commit.GetRootValue(it.ctx)
	if err != nil {
		return err
	}

	tbl, ok, err := root.GetTable(it.ctx, doltdb.TableName{Name: doltdb.UserFunctionsTableName})
	if err != nil {
		return err
	}
	if !ok {
		it.rows = make([]sql.Row, 0)
		return nil
	}

	commitHash, err := it.commit.HashOf()
	if err != nil {
		return err
	}
	commitMeta, err := it.commit.GetCommitMeta(it.ctx)
	if err != nil {
		return err
	}

	commitHashStr := commitHash.String()
	committerStr := commitMeta.Committer.Name + " <" + commitMeta.Committer.Email + ">"
	commitDate := commitMeta.Committer.Date.Time().UTC()

	sch, err := tbl.GetSchema(it.ctx)
	if err != nil {
		return err
	}

	doltTable, err := NewDoltTable(ctx, doltdb.UserFunctionsTableName, sch, tbl, it.history.db, editor.Options{})
	if err != nil {
		return err
	}

	lockedTable, err := doltTable.LockedToRoot(it.ctx, root)
	if err != nil {
		return err
	}

	partitions, err := lockedTable.Partitions(it.ctx)
	if err != nil {
		return err
	}

	var rows []sql.Row
	for {
		partition, err := partitions.Next(it.ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}

		rowIter, err := lockedTable.PartitionRows(it.ctx, partition)
		if err != nil {
			return err
		}

		for {
			row, err := rowIter.Next(it.ctx)
			if err == io.EOF {
				break
			}
			if err != nil {
				_ = rowIter.Close(it.ctx)
				return err
			}

			sqlRow := make(sql.Row, len(row)+3)
			copy(sqlRow, row)
			sqlRow[len(row)] = commitHashStr
			sqlRow[len(row)+1] = committerStr
			sqlRow[len(row)+2] = commitDate
			rows = append(rows, sqlRow)
		}

		if err = rowIter.Close(it.ctx); err != nil {
			return err
		}
	}

	if err = partitions.Close(it.ctx); err != nil {
		return err
	}

	it.rows = rows
	return nil
}

func (it *doltUserFunctionsHistoryRowIter) Close(ctx *sql.Context) error {
	return nil
}
