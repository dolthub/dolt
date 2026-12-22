// Copyright 2021 Dolthub, Inc.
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

package enginetest

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/sql"
	gmstypes "github.com/dolthub/go-mysql-server/sql/types"

	"github.com/dolthub/dolt/go/libraries/doltcore/env"
)

// fileUrl returns a file:// URL path.
func fileUrl(path string) string {
	path = filepath.Join(os.TempDir(), path)
	return "file://" + filepath.ToSlash(filepath.Clean(path))
}

// awsUrl returns an aws:// URL with the given dynamo table, S3 bucket, and database path.
func awsUrl(dynamoTable, s3Bucket, path string) string {
	return fmt.Sprintf("aws://[%s:%s]/%s", dynamoTable, s3Bucket, path)
}

var DoltBackupProcedureScripts = []queries.ScriptTest{
	{
		Name: "dolt_backup add",
		SetUpScript: []string{
			fmt.Sprintf("call dolt_backup('add', 'bak1', '%s');", fileUrl("dolt_backup1")),
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    fmt.Sprintf("call dolt_backup('add', 'bak2', '%s');", fileUrl("dolt_backup2")),
				Expected: []sql.Row{{0}},
			},
			{
				Query: "select * from dolt_backups order by name;",
				Expected: []sql.Row{
					{"bak1", fileUrl("dolt_backup1"), gmstypes.JSONDocument{Val: map[string]interface{}{}}},
					{"bak2", fileUrl("dolt_backup2"), gmstypes.JSONDocument{Val: map[string]interface{}{}}},
				},
			},
			{
				// Invalid URLs are accepted but will fail when used in 'sync'.
				Query:    "call dolt_backup('add', 'bak3', 'invalid://url');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "select * from dolt_backups order by name",
				Expected: []sql.Row{
					{"bak1", fileUrl("dolt_backup1"), gmstypes.JSONDocument{Val: map[string]interface{}{}}},
					{"bak2", fileUrl("dolt_backup2"), gmstypes.JSONDocument{Val: map[string]interface{}{}}},
					{"bak3", "invalid://url", gmstypes.JSONDocument{Val: map[string]interface{}{}}},
				},
			},
			{
				Query:    fmt.Sprintf("call dolt_backup('add', 'aws_params', '%s', '--aws-region=<region>', '--aws-creds-type=file', '--aws-creds-file=<file>', '--aws-creds-profile=<profile>');", awsUrl("test-dynamo", "test-bucket", "testdb-params")),
				Expected: []sql.Row{{0}},
			},
			{
				Query:    fmt.Sprintf("call dolt_backup('add', 'aws_partial', '%s', '--aws-region=eu-west-1', '--aws-creds-profile=<profile>');", awsUrl("test-dynamo", "test-bucket", "testdb-partial")),
				Expected: []sql.Row{{0}},
			},
			{
				Query: "select * from dolt_backups where url like 'aws://%' order by name;",
				Expected: []sql.Row{
					{
						"aws_params",
						awsUrl("test-dynamo", "test-bucket", "testdb-params"),
						gmstypes.JSONDocument{
							Val: map[string]interface{}{
								"aws-region":        "<region>",
								"aws-creds-type":    "file",
								"aws-creds-file":    "<file>",
								"aws-creds-profile": "<profile>",
							},
						},
					},
					{
						"aws_partial",
						awsUrl("test-dynamo", "test-bucket", "testdb-partial"),
						gmstypes.JSONDocument{
							Val: map[string]interface{}{
								"aws-creds-profile": "<profile>",
								"aws-region":        "eu-west-1",
							},
						},
					},
				},
			},
			{
				Query:       fmt.Sprintf("call dolt_backup('add', 'aws_conflict', '%s', '--aws-region=<region>', '--aws-creds-type=file', '--aws-creds-file=<file>', '--aws-creds-profile=<profile>');", awsUrl("test-dynamo", "test-bucket", "testdb-params")),
				ExpectedErr: env.ErrRemoteAddressConflict,
			},
			{
				Query:          fmt.Sprintf("call dolt_backup('add', 'aws_conflict', '%s', '--aws-creds-type=<err>');", awsUrl("test-dynamo", "test-bucket", "testdb-params")),
				ExpectedErrStr: "<err> is not a valid option for 'aws-creds-type'. valid options are: role|env|file",
			},
			{
				Query:          "call dolt_backup('add', 'bak2');",
				ExpectedErrStr: "usage: dolt_backup('add', 'name', 'url', ['--aws-region=<region>'], ['--aws-creds-type=<type>'], ['--aws-creds-file=<file>'], ['--aws-creds-profile=<profile>'])",
			},
			{
				Query:          "call dolt_backup('add');",
				ExpectedErrStr: "usage: dolt_backup('add', 'name', 'url', ['--aws-region=<region>'], ['--aws-creds-type=<type>'], ['--aws-creds-file=<file>'], ['--aws-creds-profile=<profile>'])",
			},
			{
				Query:          fmt.Sprintf("call dolt_backup('add', 'bak1', '%s');", fileUrl("dolt_backup1")),
				ExpectedErrStr: "backup 'bak1' already exists",
			},
			{
				Query:          fmt.Sprintf("call dolt_backup('add', '', '%s');", fileUrl("dolt_backup2")),
				ExpectedErrStr: "backup name '' is invalid",
			},
			{
				Query:          "call dolt_backup('add', 'bak2', '');",
				ExpectedErrStr: "backup URL '' is invalid",
			},
			{
				Query:          fmt.Sprintf("call dolt_backup('add', 'backup with spaces', '%s');", fileUrl("dolt_backup2")),
				ExpectedErrStr: "backup name 'backup with spaces' is invalid",
			},
			{
				Query:          fmt.Sprintf("call dolt_backup('add', 'backup/slash', '%s');", fileUrl("dolt_backup2")),
				ExpectedErrStr: "backup name 'backup/slash' is invalid",
			},
		},
	},
	{
		Name: "dolt_backup remove",
		SetUpScript: []string{
			fmt.Sprintf("call dolt_backup('add', 'bak1', '%s');", fileUrl("dolt_backup1")),
			fmt.Sprintf("call dolt_backup('add', 'bak2', '%s');", fileUrl("dolt_backup2")),
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "select * from dolt_backups order by name;",
				Expected: []sql.Row{
					{"bak1", fileUrl("dolt_backup1"), gmstypes.JSONDocument{Val: map[string]interface{}{}}},
					{"bak2", fileUrl("dolt_backup2"), gmstypes.JSONDocument{Val: map[string]interface{}{}}},
				},
			},
			{
				Query:    "call dolt_backup('rm', 'bak2');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "select * from dolt_backups order by name;",
				Expected: []sql.Row{
					{"bak1", fileUrl("dolt_backup1"), gmstypes.JSONDocument{Val: map[string]interface{}{}}},
				},
			},
			{
				Query:    fmt.Sprintf("call dolt_backup('add', 'bak2', '%s');", fileUrl("dolt_backup2")),
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "call dolt_backup('remove', 'bak1');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "select * from dolt_backups;",
				Expected: []sql.Row{
					{"bak2", fileUrl("dolt_backup2"), gmstypes.JSONDocument{Val: map[string]interface{}{}}},
				},
			},
			{
				Query:    "create table t (t text);",
				Expected: []sql.Row{{gmstypes.OkResult{}}},
			},
			{
				// Testing that remove only affects the dolt_backups table, but keeps the original backup intact.
				Query:    "call dolt_backup('sync', 'bak2')",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "call dolt_backup('remove', 'bak2');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select * from dolt_backups;",
				Expected: []sql.Row{},
			},
			{
				Query:    "drop table t;",
				Expected: []sql.Row{{gmstypes.OkResult{}}},
			},
			{
				Query:    fmt.Sprintf("call dolt_backup('restore', '%s', 'restored_db');", fileUrl("dolt_backup2")),
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select * from restored_db.t;",
				Expected: []sql.Row{},
			},
			{
				Query:          "call dolt_backup('remove', 'nonexistent');",
				ExpectedErrStr: "backup 'nonexistent' not found",
			},
			{
				Query:          "call dolt_backup('remove');",
				ExpectedErrStr: "usage: dolt_backup('remove', 'name')",
			},
			{
				Query:          "call dolt_backup('remove', 'bak1', 'extra');",
				ExpectedErrStr: "usage: dolt_backup('remove', 'name')",
			},
			{
				Query:          "call dolt_backup('remove', '');",
				ExpectedErrStr: "backup '' not found",
			},
		},
	},
	{
		Name: "dolt_backup sync",
		SetUpScript: []string{
			fmt.Sprintf("call dolt_backup('add', 'bak1', '%s');", fileUrl("dolt_backup1")),
			"create table t(a int primary key, b int);",
			"insert into t values (1, 100), (2, 200);",
			"call dolt_add('t');",
			"call dolt_commit('-m', 'initial commit');",
			"call dolt_backup('add', 'invalid_backup', 'invalid://url');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call dolt_backup('sync', 'bak1');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 100}, {2, 200}},
			},
			{
				Query:          "call dolt_backup('sync', 'nonexistent');",
				ExpectedErrStr: "backup 'nonexistent' not found",
			},
			{
				Query:          "call dolt_backup('sync');",
				ExpectedErrStr: "usage: dolt_backup('sync', 'name')",
			},
			{
				Query:          "call dolt_backup('sync', 'dolt_backup1', 'extra');",
				ExpectedErrStr: "usage: dolt_backup('sync', 'name')",
			},
			{
				Query:          "call dolt_backup('sync', 'invalid_backup');",
				ExpectedErrStr: "unknown url scheme: 'invalid'",
			},
			{
				Query:          "call dolt_backup('sync', '');",
				ExpectedErrStr: "backup '' not found",
			},
		},
	},
	{
		Name: "dolt_backup sync-url",
		SetUpScript: []string{
			fmt.Sprintf("call dolt_backup('add', 'bak1', '%s');", fileUrl("dolt_backup1")),
			"create table t(a int primary key, b int);",
			"insert into t values (1, 100), (2, 200);",
			"call dolt_add('t');",
			"call dolt_commit('-m', 'initial commit');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    fmt.Sprintf("call dolt_backup('sync-url', '%s');", fileUrl("dolt_backup2")),
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 100}, {2, 200}},
			},
			{
				Query:    fmt.Sprintf("call dolt_backup('sync-url', '%s');", fileUrl("dolt_backup1")),
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select * from t;",
				Expected: []sql.Row{{1, 100}, {2, 200}},
			},
			{
				Query:          "call dolt_backup('sync-url');",
				ExpectedErrStr: "usage: dolt_backup('sync-url', 'remote_url', ['--aws-region=<region>'], ['--aws-creds-type=<type>'], ['--aws-creds-file=<file>'], ['--aws-creds-profile=<profile>'])",
			},
			{
				Query:          "call dolt_backup('sync-url', '', 'extra');",
				ExpectedErrStr: "usage: dolt_backup('sync-url', 'remote_url', ['--aws-region=<region>'], ['--aws-creds-type=<type>'], ['--aws-creds-file=<file>'], ['--aws-creds-profile=<profile>'])",
			},
			{
				Query:          "call dolt_backup('sync-url', 'invalid://url');",
				ExpectedErrStr: "unknown url scheme: 'invalid'",
			},
			{
				Query:          "call dolt_backup('sync-url', '');",
				ExpectedErrStr: "backup URL '' is invalid",
			},
		},
	},
	{
		Name: "dolt_backup restore",
		SetUpScript: []string{
			fmt.Sprintf("call dolt_backup('add', 'dolt_backup1', '%s');", fileUrl("dolt_backup1")),
			"call dolt_backup('sync', 'dolt_backup1');",
			"create table t(a int primary key, b int);",
			"insert into t values (1, 100), (2, 200);",
			"call dolt_add('t');",
			"call dolt_commit('-m', 'restore this commit');",
			fmt.Sprintf("call dolt_backup('add', 'dolt_backup2', '%s');", fileUrl("dolt_backup2")),
			"call dolt_backup('sync', 'dolt_backup2');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    fmt.Sprintf("call dolt_backup('restore', '%s', 'restored_db');", fileUrl("dolt_backup2")),
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select * from restored_db.t order by a;",
				Expected: []sql.Row{{1, 100}, {2, 200}},
			},
			{
				Query:    "select message from restored_db.dolt_log order by commit_order;",
				Expected: []sql.Row{{"Initialize data repository"}, {"checkpoint enginetest database mydb"}, {"restore this commit"}},
			},
			{
				Query:          "call dolt_backup('restore');",
				ExpectedErrStr: "usage: dolt_backup('restore', 'remote_url', 'new_db_name', ['--force'], ['--aws-region=<region>'], ['--aws-creds-type=<type>'], ['--aws-creds-file=<file>'], ['--aws-creds-profile=<profile>'])",
			},
			{
				Query:          fmt.Sprintf("call dolt_backup('restore', '%s');", fileUrl("dolt_backup1")),
				ExpectedErrStr: "usage: dolt_backup('restore', 'remote_url', 'new_db_name', ['--force'], ['--aws-region=<region>'], ['--aws-creds-type=<type>'], ['--aws-creds-file=<file>'], ['--aws-creds-profile=<profile>'])",
			},
			{
				Query:          fmt.Sprintf("call dolt_backup('restore', '%s', 'restored_db');", fileUrl("dolt_backup2")),
				ExpectedErrStr: "database 'restored_db' already exists, use '--force' to overwrite",
			},
			{
				Query:    fmt.Sprintf("call dolt_backup('restore', '%s', 'restored_db', '--force');", fileUrl("dolt_backup1")),
				Expected: []sql.Row{{0}},
			},
			{
				Query:       "select * from restored_db.t",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:    "select message from restored_db.dolt_log order by commit_order;",
				Expected: []sql.Row{{"Initialize data repository"}, {"checkpoint enginetest database mydb"}},
			},
			{
				Query:          "call dolt_backup('restore', 'invalid://url', 'restored_db2');",
				ExpectedErrStr: "unknown url scheme: 'invalid'",
			},
		},
	},
	{
		// Git remotes pass the remote name to the git command line, so it must not look like an option.
		Name: "dolt_clone, dolt_remote and dolt_backup reject invalid remote names",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          fmt.Sprintf("call dolt_clone('--remote', '--upload-pack=false', '%s', 'clone_remote_names');", fileUrl("dolt_remote_names")),
				ExpectedErrStr: env.ErrInvalidRemoteName.Error(),
			},
			{
				Query:          fmt.Sprintf("call dolt_clone('--remote', '-origin', '%s', 'clone_remote_names');", fileUrl("dolt_remote_names")),
				ExpectedErrStr: env.ErrInvalidRemoteName.Error(),
			},
			{
				Query:          fmt.Sprintf("call dolt_remote('add', '--', '-origin', '%s');", fileUrl("dolt_remote_names")),
				ExpectedErrStr: env.ErrInvalidRemoteName.Error(),
			},
			{
				Query:       fmt.Sprintf("call dolt_backup('add', '--', '-origin', '%s');", fileUrl("dolt_remote_names")),
				ExpectedErr: env.ErrBackupInvalidName,
			},
		},
	},
	{
		// A database name is also a directory, so these must fail before anything touches disk. --force is only used
		// with names that do not exist, so that a regression cannot delete anything.
		Name: "dolt_clone and dolt_backup restore reject invalid database names",
		SetUpScript: []string{
			fmt.Sprintf("call dolt_backup('sync-url', '%s');", fileUrl("dolt_backup_names")),
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          fmt.Sprintf(`call dolt_clone('%s', 'my\\db');`, fileUrl("dolt_clone_names_src")),
				ExpectedErrStr: `Incorrect database name 'my\db'`,
			},
			{
				Query:       fmt.Sprintf("call dolt_clone('%s', '..');", fileUrl("dolt_clone_names_src")),
				ExpectedErr: sql.ErrWrongDBName,
			},
			{
				Query:       fmt.Sprintf("call dolt_clone('%s', '.');", fileUrl("dolt_clone_names_src")),
				ExpectedErr: sql.ErrWrongDBName,
			},
			{
				Query:       fmt.Sprintf("call dolt_clone('%s', '');", fileUrl("dolt_clone_names_src")),
				ExpectedErr: sql.ErrWrongDBName,
			},
			{
				Query:       fmt.Sprintf("call dolt_clone('%s', '../dolt_clone_names_dest');", fileUrl("dolt_clone_names_src")),
				ExpectedErr: sql.ErrWrongDBName,
			},
			{
				Query:       fmt.Sprintf("call dolt_clone('%s', '%s');", fileUrl("dolt_clone_names_src"), filepath.ToSlash(filepath.Join(os.TempDir(), "dolt_clone_names_dest"))),
				ExpectedErr: sql.ErrWrongDBName,
			},
			{
				Query:       fmt.Sprintf("call dolt_backup('restore', '%s', '..');", fileUrl("dolt_backup_names")),
				ExpectedErr: sql.ErrWrongDBName,
			},
			{
				Query:       fmt.Sprintf("call dolt_backup('restore', '%s', '');", fileUrl("dolt_backup_names")),
				ExpectedErr: sql.ErrWrongDBName,
			},
			{
				Query:       fmt.Sprintf(`call dolt_backup('restore', '%s', '..\\dolt_restore_names_dest', '--force');`, fileUrl("dolt_backup_names")),
				ExpectedErr: sql.ErrWrongDBName,
			},
			{
				Query:       fmt.Sprintf("call dolt_backup('restore', '%s', '%s', '--force');", fileUrl("dolt_backup_names"), filepath.ToSlash(filepath.Join(os.TempDir(), "dolt_restore_names_dest"))),
				ExpectedErr: sql.ErrWrongDBName,
			},
			{
				Query:    fmt.Sprintf("call dolt_backup('restore', '%s', 'restored_ok');", fileUrl("dolt_backup_names")),
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "dolt_backup error",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          fmt.Sprintf("call dolt_backup('invalid', 'dolt_backup1', '%s');", fileUrl("dolt_backup1")),
				ExpectedErrStr: "unrecognized dolt_backup parameter 'invalid'",
			},
			{
				Query:          "call dolt_backup();",
				ExpectedErrStr: "use 'dolt_backups' table to list backups",
			},
			{
				Query:          "call dolt_backup('--verbose');",
				ExpectedErrStr: "use 'dolt_backups' table to list backups",
			},
		},
	},
	{
		Name: "dolt_backup transactional operations",
		SetUpScript: []string{
			"create table t(a int primary key);",
			"insert into t values (2);",
			`CREATE PROCEDURE transaction_backup_ops()
BEGIN
	START TRANSACTION;
	INSERT INTO t VALUES (1);
	
	CALL dolt_backup('add', 'txn_bak', '` + fileUrl("txn_backup") + `');
	
	CALL dolt_backup('sync', 'txn_bak');
	CALL dolt_backup('sync-url', '` + fileUrl("txn_backup_url") + `');
	CALL dolt_backup('restore', '` + fileUrl("txn_backup") + `', 'restored_txn_db');
	
	CALL dolt_backup('remove', 'txn_bak');
	
	COMMIT;
END`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call transaction_backup_ops();",
				Expected: []sql.Row{{gmstypes.OkResult{}}},
			},
			{
				Query: "select * from restored_txn_db.t;",
				// [actions.SyncRoots] copies the roots the database holds. A row written
				// by an open transaction is not yet part of those roots.
				Expected: []sql.Row{{2}},
			},
			{
				Query:    fmt.Sprintf("call dolt_backup('restore', '%s', 'restored_txn_url_db');", fileUrl("txn_backup_url")),
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "select * from restored_txn_url_db.t;",
				Expected: []sql.Row{{2}},
			},
			{
				Query: "select * from t;",
				// The restore creates a database, which commits the caller's transaction.
				// Its row is part of the roots from that point on.
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select count(*) from dolt_backups where name='txn_bak';",
				Expected: []sql.Row{{0}},
			},
		},
	},
	backupRestoreOverWriterScript("dolt_backup restore --force from a trigger on the database it restores over",
		"trigger_backup",
		"call dolt_backup('restore', '"+fileUrl("trigger_backup")+"', 'mydb', '--force')"),
	backupRestoreOverWriterScript("dolt_backup restore --force from a procedure that a trigger on the restored database calls",
		"trigger_proc_backup",
		"call restore_mydb()",
		"create procedure restore_mydb() call dolt_backup('restore', '"+fileUrl("trigger_proc_backup")+"', 'mydb', '--force')"),
	{
		Name: "dolt_backup restore --force over the current database",
		SetUpScript: []string{
			"create table t (a int primary key);",
			"insert into t values (1);",
			"call dolt_commit('-Am', 'init');",
			fmt.Sprintf("call dolt_backup('add', 'bak', '%s');", fileUrl("force_current_backup")),
			"call dolt_backup('sync', 'bak');",
			"insert into t values (2);",
			"call dolt_commit('-am', 'after backup');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// The missing backup is found before the database is dropped.
				Query:          fmt.Sprintf("call dolt_backup('restore', '%s', 'mydb', '--force');", fileUrl("force_current_backup_missing")),
				ExpectedErrStr: fmt.Sprintf("no backup found at '%s'", fileUrl("force_current_backup_missing")),
			},
			{
				Query:    "select * from t order by a;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:            "set autocommit = 0;",
				SkipResultsCheck: true,
			},
			{
				Query:    "insert into t values (3);",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
			{
				Query:          fmt.Sprintf("call dolt_backup('restore', '%s', 'mydb', '--force');", fileUrl("force_current_backup")),
				ExpectedErrStr: "cannot restore over database 'mydb' while the current transaction is writing to it",
			},
			{
				Query:            "rollback;",
				SkipResultsCheck: true,
			},
			{
				Query:    fmt.Sprintf("call dolt_backup('restore', '%s', 'mydb', '--force');", fileUrl("force_current_backup")),
				Expected: []sql.Row{{0}},
			},
			{
				Query:            "commit;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from t order by a;",
				Expected: []sql.Row{{1}},
			},
		},
	},
}

// backupRestoreOverWriterScript returns a script in which an INSERT on mydb.t fires a trigger that runs |restore|, a
// forced restore of a backup of mydb over mydb, with autocommit on and off. |setup| runs before the trigger is created.
func backupRestoreOverWriterScript(name, backup, restore string, setup ...string) queries.ScriptTest {
	restoreErr := "cannot restore over database 'mydb' while the current transaction is writing to it"
	return queries.ScriptTest{
		Name: name,
		SetUpScript: append(append([]string{
			"create table t (a int primary key);",
			"create table t2 (a int primary key);",
			"insert into t values (1);",
			"call dolt_commit('-Am', 'init');",
			fmt.Sprintf("call dolt_backup('add', 'bak', '%s');", fileUrl(backup)),
			"call dolt_backup('sync', 'bak');",
			"insert into t values (2);",
			"call dolt_commit('-am', 'after backup');",
		}, setup...),
			`create trigger trg after insert on t for each row
begin
	insert into t2 values (new.a);
	`+restore+`;
end`,
		),
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "insert into t values (4);",
				ExpectedErrStr: restoreErr,
			},
			{
				Query:    "select * from t order by a;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select * from t2;",
				Expected: []sql.Row{},
			},
			{
				Query:            "set autocommit = 0;",
				SkipResultsCheck: true,
			},
			{
				Query:          "insert into t values (4);",
				ExpectedErrStr: restoreErr,
			},
			{
				Query:            "commit;",
				SkipResultsCheck: true,
			},
			{
				Query:    "select * from t order by a;",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "select * from t2;",
				Expected: []sql.Row{},
			},
			{
				Query:    "select message from dolt_log order by commit_order desc limit 1;",
				Expected: []sql.Row{{"after backup"}},
			},
		},
	}
}

var DoltProcedureTests = []queries.ScriptTest{
	{
		// https://github.com/dolthub/dolt/issues/12356
		Name: "CALL in an explicit transaction keeps the transaction's earlier writes",
		SetUpScript: []string{
			"create table t (id int primary key);",
			"insert into t values (1), (2);",
			"create procedure p() select 1;",
			"create procedure p_commit() begin insert into t values (10); call dolt_commit('-Am', 'in proc'); end;",
			"call dolt_commit('-Am', 'init');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "delete from t where id = 1;",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
			{
				Query:    "call p();",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "select count(*) from t;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "insert into t values (3);",
				Expected: []sql.Row{{gmstypes.NewOkResult(1)}},
			},
			{
				// dolt_commit in the procedure commits the caller's transaction, including the writes before the CALL.
				Query:            "call p_commit();",
				SkipResultsCheck: true,
			},
			{
				Query:    "select message from dolt_log limit 1;",
				Expected: []sql.Row{{"in proc"}},
			},
			{
				Query:    "select id from t as of 'HEAD' order by id;",
				Expected: []sql.Row{{2}, {3}, {10}},
			},
			{
				Query:    "select count(*) from dolt_status;",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "dolt_commit in a loop",
		SetUpScript: []string{
			"create table t(a int primary key auto_increment, b int);",
			"call dolt_commit('-Am', 'new table');",
			`create procedure commit_many()
begin
  declare i int default 1;
	commits: loop
		insert into t(b) values (i);
		call dolt_commit('-am', concat('inserted row ', cast (i as char)));
		if i >= 10 then
			leave commits;
		end if;
		set i = i + 1;
	end loop commits;
end
`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call commit_many();",
				SkipResultsCheck: true, // return value is a bit odd, needs investigation
			},
			{
				Query:    "select * from t",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5}, {6, 6}, {7, 7}, {8, 8}, {9, 9}, {10, 10}},
			},
			{
				Query:    "select count(*) from dolt_log;",
				Expected: []sql.Row{{13}}, // init, setup for test harness, initial commit in setup script, 10 commits in procedure
			},
			{
				Query:    "select * from t as of `HEAD~5`",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5}},
			},
		},
	},
	{
		Name: "dolt_branch in a loop",
		SetUpScript: []string{
			"create table t(a int primary key auto_increment, b int);",
			"call dolt_commit('-Am', 'new table');",
			`create procedure branches()
begin
  declare i int default 1;
	commits: loop
		insert into t(b) values (i);
		call dolt_branch(concat('branch', i));
		if i >= 4 then
			leave commits;
		end if;
		set i = i + 1;
	end loop commits;
end
`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call branches();",
				SkipResultsCheck: true, // return value is a bit odd, needs investigation
			},
			{
				Query:    "select name from dolt_branches order by 1",
				Expected: []sql.Row{{"branch1"}, {"branch2"}, {"branch3"}, {"branch4"}, {"main"}},
			},
			{
				Query:    "select * from t order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}},
			},
		},
	},
	{
		Name: "dolt_branch in a loop, insert after branch",
		SetUpScript: []string{
			"create table t(a int primary key auto_increment, b int);",
			"call dolt_commit('-Am', 'new table');",
			`create procedure branches()
begin
  declare i int default 1;
	commits: loop
		call dolt_branch(concat('branch', i));
		insert into t(b) values (i);
		if i >= 4 then
			leave commits;
		end if;
		set i = i + 1;
	end loop commits;
end
`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call branches();",
				SkipResultsCheck: true, // return value is a bit odd, needs investigation
			},
			{
				Query:    "select name from dolt_branches order by 1",
				Expected: []sql.Row{{"branch1"}, {"branch2"}, {"branch3"}, {"branch4"}, {"main"}},
			},
			{
				Query:    "select * from t order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}},
			},
		},
	},
	{
		Name: "dolt_branch in conditional chain",
		SetUpScript: []string{
			"create table t(a int primary key auto_increment, b int);",
			"call dolt_commit('-Am', 'new table');",
			`create procedure branches()
begin
  declare i int default 1;
	commits: loop
		if i = 1 then
			insert into t(b) values (i);
			call dolt_branch('branch1');
		elseif i = 2 then
			call dolt_branch('branch2');
			insert into t(b) values (i);
		elseif i = 3 then
			insert into t(b) values (i);
			call dolt_branch('branch3');
		else 
			call dolt_branch('branch4');
			insert into t(b) values (i);
		end if;
		if i >= 4 then
			leave commits;
		end if;
		set i = i + 1;
	end loop commits;
end
`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call branches();",
				SkipResultsCheck: true, // return value is a bit odd, needs investigation
			},
			{
				Query:    "select name from dolt_branches order by 1",
				Expected: []sql.Row{{"branch1"}, {"branch2"}, {"branch3"}, {"branch4"}, {"main"}},
			},
			{
				Query:    "select * from t order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}},
			},
		},
	},
	{
		Name: "dolt_branch in case statement",
		SetUpScript: []string{
			"create table t(a int primary key auto_increment, b int);",
			"call dolt_commit('-Am', 'new table');",
			`create procedure branches()
begin
  declare i int default 1;
	commits: loop
		case i
	  when 1 then
			insert into t(b) values (i);
			call dolt_branch('branch1');
		when 2 then
			call dolt_branch('branch2');
			insert into t(b) values (i);
		when 3 then
			insert into t(b) values (i);
			call dolt_branch('branch3');
		else 
			call dolt_branch('branch4');
			insert into t(b) values (i);
		end case;
		if i >= 4 then
			leave commits;
		end if;
		set i = i + 1;
	end loop commits;
end
`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call branches();",
				SkipResultsCheck: true, // return value is a bit odd, needs investigation
			},
			{
				Query:    "select name from dolt_branches order by 1",
				Expected: []sql.Row{{"branch1"}, {"branch2"}, {"branch3"}, {"branch4"}, {"main"}},
			},
			{
				Query:    "select * from t order by 1",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}},
			},
		},
	},
	{
		// As with COMMIT in MySQL, a trigger can't call dolt_branch, which ends the transaction. This used to lose the
		// trigger's writes (#7737).
		Name: "dolt_branch in trigger",
		SetUpScript: []string{
			"create table t(a int primary key auto_increment, b int);",
			"create table t2(a int primary key auto_increment, b int);",
			"call dolt_commit('-Am', 'new table');",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: `create trigger branch_trigger after insert on t for each row
begin
  declare i int default 1;
	commits: loop
		case i
	  when 1 then
			insert into t2(b) values (i);
			call dolt_branch('branch1');
		when 2 then
			call dolt_branch('branch2');
			insert into t2(b) values (i);
		when 3 then
			insert into t2(b) values (i);
			call dolt_branch('branch3');
		else 
			call dolt_branch('branch4');
			insert into t2(b) values (i);
		end case;
		if i >= 4 then
			leave commits;
		end if;
		set i = i + 1;
	end loop commits;
end
`,
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:    "select name from dolt_branches order by 1",
				Expected: []sql.Row{{"main"}},
			},
		},
	},
	{
		Name: "checkout new branch, insert, and commit in procedure",
		SetUpScript: []string{
			"create table t(a int primary key auto_increment, b int);",
			"call dolt_commit('-Am', 'new table');",
			`create procedure edit_on_branch()
begin
	call dolt_checkout('-b', 'branch1');
	insert into t(b) values (100);
	call dolt_commit('-am', 'new row');
	call dolt_checkout('main');
end
`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call edit_on_branch();",
				SkipResultsCheck: true, // return value is a bit odd, needs investigation
			},
			{
				Query:    "select active_branch()",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t order by 1",
				Expected: []sql.Row{},
			},
			{
				Query:    "select name from dolt_branches order by 1",
				Expected: []sql.Row{{"branch1"}, {"main"}},
			},
			{
				Query:    "select * from `mydb/branch1`.t order by 1",
				Expected: []sql.Row{{1, 100}},
			},
		},
	},
	// https://github.com/dolthub/dolt/issues/6152
	{
		Name:        "Test the empty dolt_procedures table",
		SetUpScript: []string{},
		Assertions: []queries.ScriptTestAssertion{
			{Query: "SELECT COUNT(*) FROM dolt_procedures", Expected: []sql.Row{{int64(0)}}},
		},
	},
	{
		Name: "checkout existing branch and commit in procedure",
		SetUpScript: []string{
			"create table t(a int primary key auto_increment, b int);",
			"call dolt_commit('-Am', 'new table');",
			"call dolt_branch('branch1');",
			`create procedure edit_on_branch()
begin
	call dolt_checkout('branch1');
	insert into t(b) values (100);
	call dolt_commit('-am', 'new row');
	call dolt_checkout('main');
end
`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call edit_on_branch();",
				SkipResultsCheck: true, // return value is a bit odd, needs investigation
			},
			{
				Query:    "select active_branch()",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t order by 1",
				Expected: []sql.Row{},
			},
			{
				Query:    "select name from dolt_branches order by 1",
				Expected: []sql.Row{{"branch1"}, {"main"}},
			},
			{
				Query:    "select * from `mydb/branch1`.t order by 1",
				Expected: []sql.Row{{1, 100}},
			},
		},
	},
	{
		Name: "merge in procedure",
		SetUpScript: []string{
			"create table t(a int primary key auto_increment, b int);",
			"call dolt_commit('-Am', 'new table');",
			"call dolt_branch('branch1');",
			"insert into t(a, b) values (1, 100);",
			"call dolt_commit('-am', 'new row');",
			"call dolt_checkout('branch1');",
			"insert into t(a, b) values (2, 200);",
			"call dolt_commit('-am', 'new row on branch1');",
			"call dolt_checkout('main');",
			`create procedure merge_branch(branchName varchar(255))
begin
	call dolt_checkout(branchName);
	call dolt_merge('--no-ff', 'main');
	call dolt_checkout('main');
end
`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:            "call merge_branch('branch1');",
				SkipResultsCheck: true, // return value is a bit odd, needs investigation
			},
			{
				Query:    "select active_branch()",
				Expected: []sql.Row{{"main"}},
			},
			{
				Query:    "select * from t order by 1",
				Expected: []sql.Row{{1, 100}},
			},
			{
				Query:    "select name from dolt_branches order by 1",
				Expected: []sql.Row{{"branch1"}, {"main"}},
			},
			{
				Query:    "select * from `mydb/branch1`.t order by 1",
				Expected: []sql.Row{{1, 100}, {2, 200}},
			},
		},
	},

	{
		Name: "create and call procedure which exceeds 1024 bytes",
		SetUpScript: []string{
			`CREATE PROCEDURE long_proc()
BEGIN
  DECLARE long_text TEXT;
  SET long_text = CONCAT(
			'Lorem ipsum dolor sit amet, consectetur adipiscing elit. ',
			'Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. ',
			'Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris ',
			'nisi ut aliquip ex ea commodo consequat. Duis aute irure dolor in ',
			'reprehenderit in voluptate velit esse cillum dolore eu fugiat nulla pariatur. ',
			'Excepteur sint occaecat cupidatat non proident, sunt in culpa qui officia ',
			'deserunt mollit anim id est laborum.',
			'Lorem ipsum dolor sit amet, consectetur adipiscing elit. ',
			'Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. ',
			'Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris ',
			'nisi ut aliquip ex ea commodo consequat. Duis aute irure dolor in ',
			'reprehenderit in voluptate velit esse cillum dolore eu fugiat nulla pariatur. ',
			'Excepteur sint occaecat cupidatat non proident, sunt in culpa qui officia ',
			'deserunt mollit anim id est laborum.',
			'Lorem ipsum dolor sit amet, consectetur adipiscing elit. ',
			'Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. ',
			'Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris ',
			'nisi ut aliquip ex ea commodo consequat. Duis aute irure dolor in ',
			'reprehenderit in voluptate velit esse cillum dolore eu fugiat nulla pariatur. ',
			'Excepteur sint occaecat cupidatat non proident, sunt in culpa qui officia ',
			'deserunt mollit anim id est laborum.');
  SELECT SHA2(long_text,256) AS checksum, LENGTH(long_text) AS length;
END
`,
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "call long_proc();",
				Expected: []sql.Row{{"a702e99e5ee2dc03095bb2efd58e28330b6ea085d036249de82977a5c0dbb4be", 1335}},
			},
		},
	},
	{
		Name: "dolt_commit with --branch flag",
		SetUpScript: []string{
			"create table t(a int primary key, b int);",
			"insert into t values (1, 100);",
			"call dolt_commit('-Am', 'initial commit');",
			"call dolt_branch('br1');",
			"call dolt_checkout('br1');",
			"insert into t values (2, 200);",
			"call dolt_checkout('main');",
			"insert into t values (3, 300);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_commit('--branch', 'nonexistent', '-a', '-m', 'commit to nonexistent branch');",
				ExpectedErrStr: "Could not load database mydb/nonexistent",
			},
			{
				Query:       "call dolt_commit('--branch', 'br1', '-a', '-m', 'commit on br1 from main');",
				ExpectedErr: nil,
			},
			{
				// verify commit didn't change our current branch.
				Query:    "select active_branch()",
				Expected: []sql.Row{{"main"}},
			},
			{
				// Verify that commit didn't change the content of the main branch.
				Query:    "select * from t order by a",
				Expected: []sql.Row{{1, 100}, {3, 300}},
			},
			{
				// Verify that main branch is still dirty (has uncommitted changes).
				Query:    "select table_name from dolt_status where staged = 0",
				Expected: []sql.Row{{"t"}},
			},
			{
				// Verify that br1 is not dirty (no uncommitted changes).
				Query:    "select table_name from `mydb/br1`.dolt_status where staged = 0",
				Expected: []sql.Row{},
			},
			{
				// Verify that br1 contains the committed data.
				Query:    "select * from `mydb/br1`.t order by a",
				Expected: []sql.Row{{1, 100}, {2, 200}},
			},
		},
	},
	{
		Name: "dolt_commit and dolt_add with --branch flag from revision-qualified database",
		SetUpScript: []string{
			"create table t(a int primary key, b int);",
			"insert into t values (1, 100);",
			"call dolt_commit('-Am', 'initial commit');",
			"call dolt_branch('br1');",
			"insert into `mydb/br1`.t values (2, 200);",
			"insert into t values (3, 300);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "use `mydb/main`;",
				Expected: []sql.Row{},
			},
			{
				Query:    "call dolt_add('--branch', 'br1', 't');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:       "call dolt_commit('--branch', 'br1', '-m', 'commit on br1 from mydb/main');",
				ExpectedErr: nil,
			},
			{
				Query:    "select * from `mydb/br1`.t as of 'HEAD' order by a;",
				Expected: []sql.Row{{1, 100}, {2, 200}},
			},
			{
				Query:    "select message from `mydb/br1`.dolt_log limit 1;",
				Expected: []sql.Row{{"commit on br1 from mydb/main"}},
			},
			{
				Query:    "select * from t order by a;",
				Expected: []sql.Row{{1, 100}, {3, 300}},
			},
			{
				Query:    "use `mydb@main`;",
				Expected: []sql.Row{},
			},
			{
				Query:            "insert into `mydb/br1`.t values (4, 400);",
				SkipResultsCheck: true,
			},
			{
				Query:       "call dolt_commit('--branch', 'br1', '-am', 'commit on br1 from mydb@main');",
				ExpectedErr: nil,
			},
			{
				Query:    "select * from `mydb/br1`.t as of 'HEAD' order by a;",
				Expected: []sql.Row{{1, 100}, {2, 200}, {4, 400}},
			},
			{
				Query:    "select message from `mydb/br1`.dolt_log limit 1;",
				Expected: []sql.Row{{"commit on br1 from mydb@main"}},
			},
		},
	},
	{
		Name: "dolt_add with --branch flag",
		SetUpScript: []string{
			"create table t(a int primary key, b int);",
			"insert into t values (1, 100);",
			"call dolt_commit('-Am', 'initial commit');",
			"call dolt_branch('br1');",
			"call dolt_checkout('br1');",
			"insert into t values (2, 200);",
			"call dolt_checkout('main');",
			"insert into t values (3, 300);",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "call dolt_add('--branch', 'nonexistent', 't');",
				ExpectedErrStr: "Could not load database mydb/nonexistent",
			},
			{
				Query:    "call dolt_add('--branch', 'br1', 't');",
				Expected: []sql.Row{{0}},
			},
			{
				// verify add didn't change our current branch.
				Query:    "select active_branch()",
				Expected: []sql.Row{{"main"}},
			},
			{
				// Verify that main branch still has unstaged changes
				Query:    "select table_name from dolt_status where staged = 0",
				Expected: []sql.Row{{"t"}},
			},
			{
				// Verify that br1 has staged changes from the add operation
				Query:    "select table_name from `mydb/br1`.dolt_status where staged = 1",
				Expected: []sql.Row{{"t"}},
			},
			{
				// Verify that br1 contains the expected data
				Query:    "select * from `mydb/br1`.t order by a",
				Expected: []sql.Row{{1, 100}, {2, 200}},
			},
			{
				// Verify that main still contains its data
				Query:    "select * from t order by a",
				Expected: []sql.Row{{1, 100}, {3, 300}},
			},
		},
	},
}
