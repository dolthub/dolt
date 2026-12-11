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
	"errors"
	"fmt"

	"github.com/dolthub/go-mysql-server/sql"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/schema"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/overrides"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/sqlfmt"
)

var errUnblameableTable = errors.New("unable to generate blame view for table without primary key")

// TODO(elianddb): blame should surface author identity (author, author_email, author_date)
// rather than committer identity. Renaming the output columns is a backward-incompatible
// view schema change.
const (
	// todo: force /*+ JOIN_ORDER(sd,ld) */ for testing consistency
	viewExpressionTemplate = `
				WITH diff_counts
				         AS (SELECT
				                 %s,  -- allDiffPks
				                 d.to_commit,
				                 d.to_commit_date,
				                 d.from_commit,
				                 d.from_commit_date,
				                 d.diff_type,
				                 dl.committer,
				                 dl.email,
				                 dl.message,
				                 dl.commit_order,
				                 dl.parents,
				                 COUNT(*) OVER (
				                     PARTITION BY
				                         %s,  -- diffPksPartitionByExpression
				                         d.to_commit
				                 ) AS parent_diff_count
				             FROM
				                 %s AS d -- diffTableName
				             JOIN
				                 dolt_log AS dl ON dl.commit_hash = d.to_commit
				             WHERE
				                 d.to_commit <> 'WORKING'
				            ),
				     sorted_diffs_by_pk
				         AS (SELECT
				                 %s,  -- allToPks
				                 to_commit,
				                 to_commit_date,
				                 diff_type,
				                 committer,
				                 email,
				                 message,
				                 ROW_NUMBER() OVER (
				                     PARTITION BY 
											%s  -- pksPartitionByExpression
				                     ORDER BY 
											coalesce(to_commit_date, from_commit_date) DESC,
											commit_order DESC
									) row_num
				             FROM
				                 diff_counts
				             WHERE
				                 parents IS NULL
				                 OR parents NOT LIKE '%%, %%'
				                 OR from_commit = ''
				                 OR parent_diff_count >= (LENGTH(parents) - LENGTH(REPLACE(parents, ', ', ''))) / 2 + 1
				            )
				SELECT
				    %s  -- pksSelectExpression
				    sd.to_commit as commit,
				    sd.to_commit_date as commit_date,
				    sd.committer,
				    sd.email,
				    sd.message
				FROM
				    sorted_diffs_by_pk as sd
				WHERE
				    sd.row_num = 1
				    and sd.diff_type <> 'removed'
				ORDER BY 
					%s  -- pksOrderByExpression;
`
)

// NewBlameView returns a view expression for the DOLT_BLAME system view for the specified table.
// The DOLT_BLAME system view is a view on the DOLT_DIFF system table that shows the latest commit
// for each primary key in the specified table.
func NewBlameView(ctx *sql.Context, tableName doltdb.TableName, root doltdb.RootValue) (string, error) {
	var table *doltdb.Table
	var err error
	table, tableName, err = getTableInsensitiveOrError(ctx, root, tableName)
	if err != nil {
		return "", err
	}

	sch, err := table.GetSchema(ctx)
	if err != nil {
		return "", nil
	}

	blameViewExpression, err := createDoltBlameViewExpression(ctx, tableName.Name, sch.GetPKCols().GetColumns())
	if err != nil {
		return "", err
	}

	return blameViewExpression, nil
}

// createDoltBlameViewExpression creates a view expression string to generate the DOLT_BLAME system
// view for the specified table, with the specified primary keys. The DOLT_BLAME system view is built
// from the data in the DOLT_DIFF system table for the same specified table name.
func createDoltBlameViewExpression(ctx *sql.Context, tableName string, pks []schema.Column) (string, error) {
	if len(pks) == 0 {
		return "", errUnblameableTable
	}

	allDiffPks := ""
	diffPksPartitionByExpression := ""
	allToPks := ""
	pksPartitionByExpression := ""
	pksOrderByExpression := ""
	pksSelectExpression := ""

	formatter := overrides.SchemaFormatterFromContext(ctx)
	for i, pk := range pks {
		if i > 0 {
			allDiffPks += ", "
			diffPksPartitionByExpression += ", "
			allToPks += ", "
			pksPartitionByExpression += ", "
			pksOrderByExpression += ", "
		}

		toPk := sqlfmt.QuoteIdentifier(ctx, "to_"+pk.Name)
		fromPk := sqlfmt.QuoteIdentifier(ctx, "from_"+pk.Name)

		allDiffPks += fmt.Sprintf("d.%s, d.%s", toPk, fromPk)
		diffPksPartitionByExpression += fmt.Sprintf("coalesce(d.%s, d.%s)", toPk, fromPk)
		allToPks += toPk
		pksPartitionByExpression += fmt.Sprintf("coalesce(%s, %s)", toPk, fromPk)
		pksOrderByExpression += fmt.Sprintf("sd.%s ASC ", toPk)
		pksSelectExpression += fmt.Sprintf("sd.%s AS %s, ", toPk, formatter.QuoteIdentifier(pk.Name))
	}

	return fmt.Sprintf(viewExpressionTemplate,
		allDiffPks,
		diffPksPartitionByExpression,
		formatter.QuoteIdentifier(doltdb.DoltDiffTablePrefix+tableName),
		allToPks,
		pksPartitionByExpression,
		pksSelectExpression,
		pksOrderByExpression), nil
}
