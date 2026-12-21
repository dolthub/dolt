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

package commands_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/server"
	"github.com/dolthub/go-mysql-server/sql"
	vitessmysql "github.com/dolthub/vitess/go/mysql"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/cmd/dolt/cli"
	"github.com/dolthub/dolt/go/cmd/dolt/commands"
	"github.com/dolthub/dolt/go/cmd/dolt/commands/engine"
	"github.com/dolthub/dolt/go/cmd/dolt/commands/sqlserver"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle"
	"github.com/dolthub/dolt/go/libraries/utils/argparser"
)

type hideTableProvider struct {
	*sqle.DoltDatabaseProvider
	hiddenTable string
}

func (p *hideTableProvider) Database(ctx *sql.Context, name string) (sql.Database, error) {
	db, err := p.DoltDatabaseProvider.Database(ctx, name)
	if err != nil {
		return nil, err
	}

	if doltDB, ok := db.(sqle.Database); ok {
		return &hideTableDB{Database: doltDB, hiddenTable: p.hiddenTable}, nil
	}

	return db, nil
}

type hideTableDB struct {
	sqle.Database
	hiddenTable string
}

func (db *hideTableDB) GetTableInsensitive(ctx *sql.Context, tblName string) (sql.Table, bool, error) {
	if strings.EqualFold(tblName, db.hiddenTable) {
		return nil, false, nil
	}

	return db.Database.GetTableInsensitive(ctx, tblName)
}

func (db *hideTableDB) GetTableInsensitiveAsOf(ctx *sql.Context, tblName string, asOf interface{}) (sql.Table, bool, error) {
	if strings.EqualFold(tblName, db.hiddenTable) {
		return nil, false, nil
	}

	return db.Database.GetTableInsensitiveAsOf(ctx, tblName, asOf)
}

func TestDiffSkipsMissingSystemTable(t *testing.T) {
	ctx := t.Context()
	dEnv := sqle.CreateTestEnv()
	defer func() { require.NoError(t, dEnv.Close()) }()

	sqlEngine, dbName, err := engine.NewSqlEngineForEnv(ctx, dEnv)
	require.NoError(t, err)
	defer func() { require.NoError(t, sqlEngine.Close()) }()

	sqlCtx, err := sqlEngine.NewLocalContext(ctx)
	require.NoError(t, err)
	defer sql.SessionEnd(sqlCtx.Session)

	sqlCtx.SetCurrentDatabase(dbName)
	for _, stmt := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t VALUES (1, 10)",
		"CALL DOLT_COMMIT('-Am', 'seed')",
		"INSERT INTO t VALUES (2, 20)",
		"COMMIT",
	} {
		_, err = cli.GetRowsForSql(sqlEngine, sqlCtx, stmt)
		require.NoError(t, err)
	}

	// Simulate an older server that does not recognize dolt_user_functions.
	cat := sqlEngine.GetUnderlyingEngine().Analyzer.Catalog
	provider, ok := cat.DbProvider.(*sqle.DoltDatabaseProvider)
	require.True(t, ok)
	cat.DbProvider = &hideTableProvider{
		DoltDatabaseProvider: provider,
		hiddenTable:          doltdb.UserFunctionsTableName,
	}

	runDiff := func(t *testing.T, lateBind cli.LateBindQueryist) string {
		t.Helper()

		cliCtx, verr := cli.NewCliContext(argparser.NewEmptyResults(), dEnv.Config, dEnv.FS, lateBind)
		require.Nil(t, verr)

		var out bytes.Buffer
		origOut := cli.CliOut
		cli.CliOut = &out
		defer func() { cli.CliOut = origOut }()

		code := commands.DiffCmd{}.Exec(ctx, "dolt diff", []string{"-r", "sql"}, dEnv, cliCtx)
		require.Equal(t, 0, code)
		return out.String()
	}

	t.Run("embedded engine returning sql.ErrTableNotFound", func(t *testing.T) {
		_, err := cli.GetRowsForSql(sqlEngine, sqlCtx, "SHOW CREATE TABLE dolt_user_functions AS OF 'HEAD'")
		require.True(t, sql.ErrTableNotFound.Is(err), "expected sql.ErrTableNotFound, got %v", err)

		lateBind := func(ctx context.Context, _ ...cli.LateBindQueryistOption) (cli.LateBindQueryistResult, error) {
			sCtx, err := sqlEngine.NewLocalContext(ctx)
			if err != nil {
				return cli.LateBindQueryistResult{}, err
			}
			sCtx.SetCurrentDatabase(dbName)

			return cli.LateBindQueryistResult{
				Queryist: sqlEngine,
				Context:  sCtx,
				Closer:   func() { sql.SessionEnd(sCtx.Session) },
			}, nil
		}

		out := runDiff(t, lateBind)
		require.Contains(t, out, "INSERT INTO `t` (`id`,`v`) VALUES (2,20);")
	})

	t.Run("remote sql-server returning MySQL error 1146", func(t *testing.T) {
		port, err := sql.GetEmptyPort()
		require.NoError(t, err)

		sessionBuilder := func(ctx context.Context, conn *vitessmysql.Conn, addr string) (sql.Session, error) {
			baseSession, err := sql.BaseSessionFromConnectionWithVariables(ctx, conn, addr, sqlEngine.GetUnderlyingEngine().Variables())
			if err != nil {
				return nil, err
			}

			return sqlEngine.NewDoltSession(ctx, baseSession)
		}

		srv, err := server.NewServer(
			server.Config{
				Protocol: "tcp",
				Address:  fmt.Sprintf("127.0.0.1:%d", port),
			},
			sqlEngine.GetUnderlyingEngine(),
			sqlEngine.ContextFactory,
			sessionBuilder,
			nil,
		)
		require.NoError(t, err)

		go func() { _ = srv.Start() }()
		defer func() { _ = srv.Close() }()

		lateBind, err := sqlserver.BuildConnectionStringQueryist(
			ctx,
			dEnv.FS,
			&cli.UserPassword{Username: "root"},
			argparser.NewEmptyResults(),
			"127.0.0.1",
			port,
			sqlserver.QueryistTLSMode_Disabled,
			dbName,
			"Test User",
			"test@test.com",
			nil,
		)
		require.NoError(t, err)

		// Verify the server actually returns wire-protocol MySQL error 1146 for dolt_user_functions.
		bound, err := lateBind(ctx)
		require.NoError(t, err)
		_, err = cli.GetRowsForSql(bound.Queryist, bound.Context, "SHOW CREATE TABLE dolt_user_functions AS OF 'HEAD'")
		bound.Closer()

		var driverErr *mysqldriver.MySQLError
		require.True(t, errors.As(err, &driverErr), "expected *mysql.MySQLError, got %T: %v", err, err)
		require.Equal(t, uint16(vitessmysql.ERNoSuchTable), driverErr.Number)

		lateBindDiff, err := sqlserver.BuildConnectionStringQueryist(
			ctx,
			dEnv.FS,
			&cli.UserPassword{Username: "root"},
			argparser.NewEmptyResults(),
			"127.0.0.1",
			port,
			sqlserver.QueryistTLSMode_Disabled,
			dbName,
			"Test User",
			"test@test.com",
			nil,
		)
		require.NoError(t, err)

		out := runDiff(t, lateBindDiff)
		require.Contains(t, out, "INSERT INTO `t` (`id`,`v`) VALUES (2,20);")
	})
}
