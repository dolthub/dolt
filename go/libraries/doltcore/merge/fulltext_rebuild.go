// Copyright 2023 Dolthub, Inc.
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

package merge

import (
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/fulltext"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/index"
	"github.com/dolthub/dolt/go/store/hash"
)

// rebuildableFulltextTable contains a table and schema that should have its Full-Text indexes rebuilt.
type rebuildableFulltextTable struct {
	Name   string
	Table  *doltdb.Table
	Schema schema.Schema
}

// fulltextTablesInRoot returns all Full-Text pseudo-index table names in |root|'s default schema
// by scanning only the "dolt_" prefix range of the table AddressMap in O(log T + #dolt_tables).
func fulltextTablesInRoot(ctx *sql.Context, root doltdb.RootValue) ([]string, error) {
	am, err := root.TableAddressMap(ctx)
	if err != nil {
		return nil, err
	}

	var ftTables []string
	err = am.IterKeyRange(ctx, "dolt_", "dolt`", func(name string, _ hash.Hash) (bool, error) {
		if doltdb.IsFullTextTable(name) {
			ftTables = append(ftTables, name)
		}
		return false, nil
	})
	if err != nil {
		return nil, err
	}

	return ftTables, nil
}

// rebuildFullTextIndexes scans the mergedRoot and, with |rebuild|, rebuilds all of the pseudo-index tables that were
// modified by both roots (ours and theirs), or had parents that were modified by both roots. Without |rebuild|, it
// returns the parent tables it would have rebuilt. It removes orphaned pseudo-index tables either way.
func rebuildFullTextIndexes(ctx *sql.Context, mergedRoot, ourRoot, theirRoot doltdb.RootValue, visitedTables map[string]struct{}, rebuild bool) (doltdb.RootValue, []doltdb.TableName, error) {
	if len(visitedTables) == 0 {
		return mergedRoot, nil, nil
	}

	ftTables, err := fulltextTablesInRoot(ctx, mergedRoot)
	if err != nil {
		return nil, nil, err
	}

	if len(ftTables) == 0 {
		return mergedRoot, nil, nil
	}

	sortedVisited := make([]string, 0, len(visitedTables))
	for tblName := range visitedTables {
		sortedVisited = append(sortedVisited, tblName)
	}
	sort.Strings(sortedVisited)

	var skipped []doltdb.TableName
	var tablesToRebuild []rebuildableFulltextTable
	doNotDeleteTables := make(map[string]struct{})
	checkedParents := make(map[string]struct{}, len(sortedVisited))
	visitedFT := false
	needOrphanCheck := false

	// Only tables in |visitedTables| can differ from |ourRoot| in |mergedRoot|, so only they can satisfy
	// |oursChanged| in tableNeedsFullTextIndexRebuild.
	for _, tblName := range sortedVisited {
		if doltdb.IsFullTextTable(tblName) {
			visitedFT = true
			continue
		}

		checkedParents[tblName] = struct{}{}

		tbl, ok, err := mergedRoot.GetTable(ctx, doltdb.TableName{Name: tblName})
		if err != nil {
			return nil, nil, err
		}

		if !ok {
			if !needOrphanCheck {
				hadFT, err := tableHasFullTextIndexInRoot(ctx, ourRoot, tblName)
				if err != nil {
					return nil, nil, err
				}

				if hadFT {
					needOrphanCheck = true
				}
			}
			continue
		}

		sch, err := tbl.GetSchema(ctx)
		if err != nil {
			return nil, nil, err
		}

		if !sch.Indexes().ContainsFullTextIndex() {
			if !needOrphanCheck && !visitedFT {
				hadFT, err := tableHasFullTextIndexInRoot(ctx, ourRoot, tblName)
				if err != nil {
					return nil, nil, err
				}

				if hadFT {
					needOrphanCheck = true
				}
			}
			continue
		}

		// Also adds items to |doNotDeleteTables|.
		needsRebuild, err := tableNeedsFullTextIndexRebuild(ctx, tblName, tbl, sch, mergedRoot, ourRoot, theirRoot, visitedTables, doNotDeleteTables)
		if err != nil {
			return nil, nil, err
		}

		if needsRebuild && !rebuild {
			skipped = append(skipped, doltdb.TableName{Name: tblName})
		} else if needsRebuild {
			tablesToRebuild = append(tablesToRebuild, rebuildableFulltextTable{
				Name:   tblName,
				Table:  tbl,
				Schema: sch,
			})
		}
	}

	// Now loop over the tables that were visited and rebuild only if they were modified in both roots
	for _, tableToRebuild := range tablesToRebuild {
		mergedRoot, err = rebuildFullTextIndexesForTable(ctx, tableToRebuild, mergedRoot)
		if err != nil {
			return nil, nil, err
		}
	}

	// Check whether any visited Full-Text pseudo-index table in |mergedRoot| is not claimed by a visited parent.
	if !needOrphanCheck && visitedFT {
		for _, ftName := range ftTables {
			if _, wasVisited := visitedTables[ftName]; !wasVisited {
				continue
			}

			if _, claimed := doNotDeleteTables[ftName]; !claimed {
				needOrphanCheck = true
				break
			}
		}
	}

	// Only scan all tables for orphaned pseudo-index tables when a Full-Text index or parent table may have been dropped.
	if needOrphanCheck {
		allTableNames, err := mergedRoot.GetTableNames(ctx, doltdb.DefaultSchemaName, false)
		if err != nil {
			return nil, nil, err
		}

		for _, tblName := range allTableNames {
			if doltdb.IsFullTextTable(tblName) {
				continue
			}

			if _, alreadyChecked := checkedParents[tblName]; alreadyChecked {
				continue
			}

			tbl, ok, err := mergedRoot.GetTable(ctx, doltdb.TableName{Name: tblName})
			if err != nil {
				return nil, nil, err
			}

			if !ok {
				continue
			}

			sch, err := tbl.GetSchema(ctx)
			if err != nil {
				return nil, nil, err
			}

			if !sch.Indexes().ContainsFullTextIndex() {
				continue
			}

			for _, idx := range sch.Indexes().AllIndexes() {
				if !idx.IsFullText() {
					continue
				}

				for _, ftTable := range idx.FullTextProperties().TableNameSlice() {
					doNotDeleteTables[ftTable] = struct{}{}
				}
			}
		}

		for _, ftName := range ftTables {
			if _, doNotDelete := doNotDeleteTables[ftName]; doNotDelete {
				continue
			}

			// TODO: schema name
			mergedRoot, err = mergedRoot.RemoveTables(ctx, true, true, doltdb.TableName{Name: ftName})
			if err != nil {
				return nil, nil, err
			}
		}
	}

	return mergedRoot, skipped, nil
}

func tableHasFullTextIndexInRoot(ctx *sql.Context, root doltdb.RootValue, tblName string) (bool, error) {
	tbl, ok, err := root.GetTable(ctx, doltdb.TableName{Name: tblName})
	if err != nil {
		return false, err
	}

	if !ok {
		return false, nil
	}

	sch, err := tbl.GetSchema(ctx)
	if err != nil {
		return false, err
	}

	return sch.Indexes().ContainsFullTextIndex(), nil
}

func tableNeedsFullTextIndexRebuild(ctx *sql.Context, tblName string, tbl *doltdb.Table, sch schema.Schema,
	mergedRoot, ourRoot, theirRoot doltdb.RootValue,
	visitedTables map[string]struct{}, doNotDeleteTables map[string]struct{}) (bool, error) {
	// Even if the parent table was not visited, we still need to check every pseudo-index table due to potential
	// name overlapping between roots. This also applies to checking whether both ours and theirs have changes.
	_, wasVisited := visitedTables[tblName]

	// The parent table must have changed relative to both roots for a rebuild to be necessary.
	oursChanged, err := tableChangedFromRoot(ctx, tblName, tbl, ourRoot)
	if err != nil {
		return false, err
	}
	theirsChanged, err := tableChangedFromRoot(ctx, tblName, tbl, theirRoot)
	if err != nil {
		return false, err
	}

	// ftDiverged is true when any pseudo-index table differs between ourRoot and theirRoot. If the
	// pseudo-tables are identical in both roots, the three-way merge already produced correct
	// pseudo-tables — any parent-table change was to non-indexed columns (e.g. NULL-body inserts)
	// and no rebuild is needed. When pseudo-tables diverge (different content, or one side renamed
	// the table so the merged schema's names don't exist in the other root), the three-way merge
	// of pseudo-tables may be incomplete and we must rebuild from the merged parent table.
	var ftDiverged bool
	for _, idx := range sch.Indexes().AllIndexes() {
		if !idx.IsFullText() {
			continue
		}
		props := idx.FullTextProperties()
		for _, ftTable := range props.TableNameSlice() {
			doNotDeleteTables[ftTable] = struct{}{}
			if !wasVisited {
				_, wasVisited = visitedTables[ftTable]
			}
			if !ftDiverged {
				ftDiverged, err = tableChangedBetweenRoots(ctx, ftTable, ourRoot, theirRoot)
				if err != nil {
					return false, err
				}
			}
		}
	}

	return wasVisited && oursChanged && theirsChanged && ftDiverged, nil
}

func rebuildFullTextIndexesForTable(ctx *sql.Context, tableToRebuild rebuildableFulltextTable, mergedRoot doltdb.RootValue) (doltdb.RootValue, error) {
	parentTable, err := createFulltextTable(ctx, tableToRebuild.Name, mergedRoot)
	if err != nil {
		return nil, err
	}

	var configTable *fulltextTable
	var tableSet []fulltext.TableSet
	allFTDoltTables := make(map[string]*fulltextTable)
	for _, idx := range tableToRebuild.Schema.Indexes().AllIndexes() {
		if !idx.IsFullText() {
			continue
		}
		props := idx.FullTextProperties()
		// Purge the existing data in each table
		mergedRoot, err = purgeFulltextTableData(ctx, mergedRoot, props.TableNameSlice()...)
		if err != nil {
			return nil, err
		}
		// The config table is shared, and it's not written to during this process
		if configTable == nil {
			configTable, err = createFulltextTable(ctx, props.ConfigTable, mergedRoot)
			if err != nil {
				return nil, err
			}
			allFTDoltTables[props.ConfigTable] = configTable
		}
		positionTable, err := createFulltextTable(ctx, props.PositionTable, mergedRoot)
		if err != nil {
			return nil, err
		}
		docCountTable, err := createFulltextTable(ctx, props.DocCountTable, mergedRoot)
		if err != nil {
			return nil, err
		}
		globalCountTable, err := createFulltextTable(ctx, props.GlobalCountTable, mergedRoot)
		if err != nil {
			return nil, err
		}
		rowCountTable, err := createFulltextTable(ctx, props.RowCountTable, mergedRoot)
		if err != nil {
			return nil, err
		}
		allFTDoltTables[props.PositionTable] = positionTable
		allFTDoltTables[props.DocCountTable] = docCountTable
		allFTDoltTables[props.GlobalCountTable] = globalCountTable
		allFTDoltTables[props.RowCountTable] = rowCountTable
		ftIndex, err := index.ConvertFullTextToSql(ctx, "", tableToRebuild.Name, tableToRebuild.Schema, idx)
		if err != nil {
			return nil, err
		}
		tableSet = append(tableSet, fulltext.TableSet{
			Index:       ftIndex.(fulltext.Index),
			Position:    positionTable,
			DocCount:    docCountTable,
			GlobalCount: globalCountTable,
			RowCount:    rowCountTable,
		})
	}

	// We'll write the entire contents of our table into the Full-Text editor
	ftEditor, err := fulltext.CreateEditor(ctx, parentTable, configTable, tableSet...)
	if err != nil {
		return nil, err
	}
	err = func() error {
		defer ftEditor.Close(ctx)
		ftEditor.StatementBegin(ctx)
		defer ftEditor.StatementComplete(ctx)

		rowIter, err := createRowIterForTable(ctx, tableToRebuild.Table, tableToRebuild.Schema, sql.ColSet{})
		if err != nil {
			return err
		}
		defer rowIter.Close(ctx)

		row, err := rowIter.Next(ctx)
		for ; err == nil; row, err = rowIter.Next(ctx) {
			if err = ftEditor.Insert(ctx, row); err != nil {
				return err
			}
		}
		if err != nil && err != io.EOF {
			return err
		}
		return nil
	}()
	if err != nil {
		return nil, err
	}

	// Update the root with all of the new tables' contents
	for _, ftTable := range allFTDoltTables {
		newTbl, err := ftTable.ApplyToTable(ctx)
		if err != nil {
			return nil, err
		}
		mergedRoot, err = mergedRoot.PutTable(ctx, doltdb.TableName{Name: ftTable.Name()}, newTbl)
		if err != nil {
			return nil, err
		}
	}

	return mergedRoot, nil
}

// createRowIterForTable creates a sql.RowIter for the given table.
func createRowIterForTable(ctx *sql.Context, t *doltdb.Table, sch schema.Schema, columnIds sql.ColSet) (sql.RowIter, error) {
	rowData, err := t.GetRowData(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := durable.ProllyMapFromIndex(rowData)
	if err != nil {
		return nil, err
	}
	rowCount, err := rows.Count()
	if err != nil {
		return nil, err
	}

	iter, err := rows.FetchOrdinalRange(ctx, 0, uint64(rowCount))
	if err != nil {
		return nil, err
	}

	return index.NewProllyRowIterForMap(sch, rows, iter, nil, columnIds), nil
}

// purgeFulltextTableData purges all Full-Text tables with the names given. Ignores any tables that are not Full-Text.
// Also ignores Full-Text config tables. Returns the updated root with the tables purged.
func purgeFulltextTableData(ctx *sql.Context, root doltdb.RootValue, tableNames ...string) (doltdb.RootValue, error) {
	for _, tableName := range tableNames {
		if !doltdb.IsFullTextTable(tableName) {
			continue
		} else if strings.HasSuffix(tableName, "config") {
			// We don't want to purge the config table, we'll just roll with whatever is there for now
			continue
		}
		tbl, ok, err := root.GetTable(ctx, doltdb.TableName{Name: tableName})
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("attempted to purge `%s` during Full-Text merge but it could not be found", tableName)
		}
		sch, err := tbl.GetSchema(ctx)
		if err != nil {
			return nil, err
		}
		rows, err := durable.NewEmptyPrimaryIndex(ctx, tbl.ValueReadWriter(), tbl.NodeStore(), sch)
		if err != nil {
			return nil, err
		}
		tbl, err = tbl.UpdateRows(ctx, rows)
		if err != nil {
			return nil, err
		}
		root, err = root.PutTable(ctx, doltdb.TableName{Name: tableName}, tbl)
		if err != nil {
			return nil, err
		}
	}
	return root, nil
}

// tableChangedBetweenRoots returns whether the given table changed between roots.
func tableChangedBetweenRoots(ctx *sql.Context, tblName string, fromRoot, toRoot doltdb.RootValue) (bool, error) {
	tbl, ok, err := toRoot.GetTable(ctx, doltdb.TableName{Name: tblName})
	if err != nil {
		return false, err
	}
	if !ok {
		return tableChangedFromRoot(ctx, tblName, nil, fromRoot)
	}
	return tableChangedFromRoot(ctx, tblName, tbl, fromRoot)
}

// tableChangedFromRoot returns whether the given table has changed compared to the one found in the given root. If the
// table does not exist in the root, then that counts as a change. A nil `tbl` is valid, which then checks if the table
// exists in the root.
func tableChangedFromRoot(ctx *sql.Context, tblName string, tbl *doltdb.Table, root doltdb.RootValue) (bool, error) {
	// If `tbl` is nil, then we simply check if the table exists in the root
	if tbl == nil {
		return root.HasTable(ctx, doltdb.TableName{Name: tblName})
	}
	fromTbl, ok, err := root.GetTable(ctx, doltdb.TableName{Name: tblName})
	if err != nil {
		return false, err
	}
	if !ok {
		return true, nil
	}
	// If the tables have different hashes, then something has changed. We don't know exactly what has changed, but
	// we'll be conservative and accept any change.
	tblHash, err := tbl.HashOf()
	if err != nil {
		return false, err
	}
	fromHash, err := fromTbl.HashOf()
	if err != nil {
		return false, err
	}
	return !tblHash.Equal(fromHash), nil
}
