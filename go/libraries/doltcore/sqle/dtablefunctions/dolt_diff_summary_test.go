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

package dtablefunctions

import (
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/require"
)

func TestPruneDiffSummaryDataChange(t *testing.T) {
	t.Parallel()

	col := func(idx int) sql.Expression {
		c := diffSummaryTableSchema[idx]
		// Use 1-based ColumnId indices to mirror pre-assignExecIndexes plans.
		return expression.NewGetFieldWithTable(idx+1, 1, c.Type, "dolt_diff_summary", "dolt_diff_summary", c.Name, c.Nullable)
	}
	baseNode := func() sql.Node {
		return plan.NewTableAlias("dolt_diff_summary", &DiffSummaryTableFunction{})
	}

	ctx := sql.NewEmptyContext()
	tests := []struct {
		name     string
		plan     sql.Node
		wantSkip bool
	}{
		{
			name:     "projection without data_change skips rekey",
			plan:     plan.NewProject(ctx, []sql.Expression{col(0), col(1), col(2), col(4)}, baseNode()),
			wantSkip: true,
		},
		{
			name:     "projection with data_change keeps rekey",
			plan:     plan.NewProject(ctx, []sql.Expression{col(0), col(3)}, baseNode()),
			wantSkip: false,
		},
		{
			name:     "filter on diff_type without data_change skips rekey",
			plan:     plan.NewProject(ctx, []sql.Expression{col(0)}, plan.NewFilter(ctx, expression.NewEquals(col(2), expression.NewLiteral("modified", types.Text)), baseNode())),
			wantSkip: true,
		},
		{
			name:     "filter on data_change keeps rekey",
			plan:     plan.NewProject(ctx, []sql.Expression{col(0)}, plan.NewFilter(ctx, expression.NewEquals(col(3), expression.NewLiteral(true, types.Boolean)), baseNode())),
			wantSkip: false,
		},
		{
			name:     "unprojected table alias keeps rekey",
			plan:     baseNode(),
			wantSkip: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := sql.NewEmptyContext()
			out, _, err := PruneDiffSummaryDataChange(ctx, nil, tt.plan, nil, nil, nil)
			require.NoError(t, err)

			var got *DiffSummaryTableFunction
			transform.InspectWithOpaque(ctx, out, func(_ *sql.Context, n sql.Node) bool {
				if ds, ok := n.(*DiffSummaryTableFunction); ok {
					got = ds
					return false
				}
				return true
			})
			require.NotNil(t, got)
			require.Equal(t, tt.wantSkip, got.skipDataChange)
		})
	}
}
