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

package merge_test

import (
	"context"
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	ast "github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/merge"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/overrides"
)

// tildeArrowParser stands in for an integrator's parser: it accepts a "~>" operator that the MySQL parser rejects.
type tildeArrowParser struct {
	*sql.MysqlParser
}

func (p tildeArrowParser) ParseSimple(query string) (ast.Statement, error) {
	return p.MysqlParser.ParseSimple(strings.ReplaceAll(query, "~>", "="))
}

func TestColumnsFromCheckDefinition(t *testing.T) {
	ctx := sql.NewEmptyContext()
	nonMySQLCheck := &sql.CheckDefinition{Name: "chk", CheckExpression: "(`body` ~> 'left')", Enforced: true}

	t.Run("MySQL expression", func(t *testing.T) {
		cols, err := merge.ColumnsFromCheckDefinition(ctx, &sql.CheckDefinition{
			Name:            "chk",
			CheckExpression: "((`a` > 0) and (`b`->>'$.left' <> 'forbidden'))",
			Enforced:        true,
		})
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, cols)
	})

	t.Run("non-MySQL expression without a parser override", func(t *testing.T) {
		_, err := merge.ColumnsFromCheckDefinition(ctx, nonMySQLCheck)
		require.Error(t, err)
	})

	t.Run("non-MySQL expression with the engine's parser override", func(t *testing.T) {
		original := overrides.EngineOverridesFromContext
		t.Cleanup(func() { overrides.EngineOverridesFromContext = original })
		overrides.EngineOverridesFromContext = func(context.Context) sql.EngineOverrides {
			return sql.EngineOverrides{Builder: sql.BuilderOverrides{Parser: tildeArrowParser{sql.NewMysqlParser()}}}
		}

		cols, err := merge.ColumnsFromCheckDefinition(ctx, nonMySQLCheck)
		require.NoError(t, err)
		require.Equal(t, []string{"body"}, cols)
	})
}
