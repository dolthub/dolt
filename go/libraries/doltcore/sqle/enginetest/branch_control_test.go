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

package enginetest

import (
	"testing"

	"github.com/dolthub/go-mysql-server/enginetest"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/mysql_db"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/dolt/go/libraries/doltcore/branch_control"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
)

// BranchControlTest is used to define a test using the branch control system. The root account is used with any queries
// in the SetUpScript.
type BranchControlTest struct {
	Name        string
	SetUpScript []string
	Assertions  []BranchControlTestAssertion
}

// BranchControlTestAssertion is within a BranchControlTest to assert functionality.
type BranchControlTestAssertion struct {
	ExpectedErr    *errors.Kind
	User           string
	Host           string
	Query          string
	ExpectedErrStr string
	Expected       []sql.Row
}

// BranchControlBlockTest are tests for quickly verifying that a command is blocked before the appropriate entry is
// added to the "dolt_branch_control" table. The `TestUserSetUpScripts` are automatically run before every test,
// therefore any set up here is essentially appended to `TestUserSetUpScripts`. In addition, the test user is
// `testuser`@`localhost`.
type BranchControlBlockTest struct {
	ExpectedErr *errors.Kind
	Name        string
	Query       string
	SkipMessage string
	SetUpScript []string
}

// TestUserSetUpScripts creates a user named "testuser@localhost", and grants them privileges on all databases and
// tables. In addition, creates a committed table named "test" with a single value, along with a mirror branch named
// "other".
var TestUserSetUpScripts = []string{
	"DELETE FROM dolt_branch_control WHERE user = '%';",
	"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
	"CREATE USER testuser@localhost;",
	"GRANT ALL ON *.* TO testuser@localhost;",
	"REVOKE SUPER ON *.* FROM testuser@localhost;",
	"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
	"INSERT INTO test VALUES (1, 1);",
	"CALL DOLT_ADD('-A');",
	"CALL DOLT_COMMIT('-m', 'setup commit');",
	"CALL DOLT_BRANCH('other');",
}

// foreignKeySetUpScript creates tables with foreign keys on main. Writes to any table in a foreign key relationship are
// routed through GetForeignKeyEditor rather than the table's Inserter/Updater/Deleter, so these tables exercise that path.
var foreignKeySetUpScript = []string{
	"CREATE TABLE parent (id BIGINT PRIMARY KEY, v BIGINT);",
	"CREATE TABLE child (id BIGINT PRIMARY KEY, parent_id BIGINT, FOREIGN KEY (parent_id) REFERENCES parent(id) ON DELETE CASCADE ON UPDATE CASCADE);",
	"CREATE TABLE rparent (id BIGINT PRIMARY KEY);",
	"CREATE TABLE rchild (id BIGINT PRIMARY KEY, pid BIGINT, v BIGINT, FOREIGN KEY (pid) REFERENCES rparent(id) ON DELETE RESTRICT);",
	"CREATE TABLE tree (id BIGINT PRIMARY KEY, parent_id BIGINT, FOREIGN KEY (parent_id) REFERENCES tree(id) ON DELETE CASCADE);",
	"INSERT INTO parent VALUES (1, 1), (2, 2), (3, 3);",
	"INSERT INTO child VALUES (10, 1), (30, 3);",
	"INSERT INTO rparent VALUES (1), (2);",
	"INSERT INTO rchild VALUES (1, 1, 1);",
	"INSERT INTO tree VALUES (1, NULL), (2, 1);",
}

// otherForeignKeySetUpScript creates tables with foreign keys on the "other" branch.
var otherForeignKeySetUpScript = []string{
	"CALL DOLT_CHECKOUT('other');",
	"CREATE TABLE parent (id BIGINT PRIMARY KEY, v BIGINT);",
	"CREATE TABLE child (id BIGINT PRIMARY KEY, parent_id BIGINT, FOREIGN KEY (parent_id) REFERENCES parent(id) ON DELETE CASCADE ON UPDATE CASCADE);",
	"INSERT INTO parent VALUES (1, 1), (2, 2), (3, 3);",
	"INSERT INTO child VALUES (10, 1), (30, 3);",
	"CALL DOLT_CHECKOUT('main');",
}

var BranchControlBlockTests = []BranchControlBlockTest{
	{
		Name:        "INSERT",
		Query:       "INSERT INTO test VALUES (2, 2);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "INSERT on branch db",
		Query:       "INSERT INTO `mydb/other`.test VALUES (2, 2);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "REPLACE",
		Query:       "REPLACE INTO test VALUES (2, 2);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "UPDATE",
		Query:       "UPDATE test SET pk = 2;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "UPDATE on branch db",
		Query:       "UPDATE `mydb/other`.test SET pk = 2;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		// A no-op UPDATE never calls RowUpdater.Update, so the permission error
		// must still surface when the statement editor is closed.
		Name:        "no-op UPDATE",
		Query:       "UPDATE test SET v1 = v1 WHERE pk = 1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE",
		Query:       "DELETE FROM test WHERE pk >= 0;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE from branch table",
		Query:       "DELETE FROM `mydb/other`.test WHERE pk >= 0;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		// A DELETE that matches no rows never calls RowDeleter.Delete, so the
		// permission error must still surface when the statement editor is closed.
		Name:        "DELETE without matching rows",
		Query:       "DELETE FROM test WHERE pk = 0;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "TRUNCATE",
		Query:       "TRUNCATE TABLE test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE AUTO_INCREMENT",
		SetUpScript: []string{
			"CREATE TABLE test2(pk BIGINT PRIMARY KEY AUTO_INCREMENT);",
		},
		Query:       "ALTER TABLE test2 AUTO_INCREMENT = 20;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE ADD CHECK",
		Query:       "ALTER TABLE test ADD CONSTRAINT check_1 CHECK (pk > 0);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE DROP CHECK",
		SetUpScript: []string{
			"ALTER TABLE test ADD CONSTRAINT check_1 CHECK (pk > 0);",
		},
		Query:       "ALTER TABLE test DROP CHECK check_1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE ALTER COLUMN SET DEFAULT",
		Query:       "ALTER TABLE test ALTER COLUMN v1 SET DEFAULT (5);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE ALTER COLUMN DROP DEFAULT",
		SetUpScript: []string{
			"ALTER TABLE test ALTER COLUMN v1 SET DEFAULT (5);",
		},
		Query:       "ALTER TABLE test ALTER COLUMN v1 DROP DEFAULT;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE ADD FOREIGN KEY",
		SetUpScript: []string{
			"ALTER TABLE test ADD INDEX idx_v1 (v1);",
			"CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 BIGINT UNIQUE);",
		},
		Query:       "ALTER TABLE test2 ADD CONSTRAINT fk_1 FOREIGN KEY (v1) REFERENCES test (v1);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE DROP FOREIGN KEY",
		SetUpScript: []string{
			"ALTER TABLE test ADD INDEX idx_v1 (v1);",
			"CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 BIGINT UNIQUE, CONSTRAINT fk_1 FOREIGN KEY (v1) REFERENCES test (v1));",
		},
		Query:       "ALTER TABLE test2 DROP FOREIGN KEY fk_1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE ADD INDEX",
		Query:       "ALTER TABLE test ADD INDEX idx_v1 (v1);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE DROP INDEX",
		SetUpScript: []string{
			"ALTER TABLE test ADD INDEX idx_v1 (v1);",
		},
		Query:       "ALTER TABLE test DROP INDEX idx_v1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE RENAME INDEX",
		SetUpScript: []string{
			"ALTER TABLE test ADD INDEX idx_v1 (v1);",
		},
		Query:       "ALTER TABLE test RENAME INDEX idx_v1 TO idx_v1_new;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE ADD PRIMARY KEY",
		SetUpScript: []string{
			"CREATE TABLE test2 (v1 BIGINT, v2 BIGINT);",
		},
		Query:       "ALTER TABLE test2 ADD PRIMARY KEY (v1, v2);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE DROP PRIMARY KEY",
		Query:       "ALTER TABLE test DROP PRIMARY KEY;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE RENAME",
		Query:       "ALTER TABLE test RENAME TO test_new;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "RENAME TABLE",
		Query:       "RENAME TABLE test TO test_new;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE ADD COLUMN",
		Query:       "ALTER TABLE test ADD COLUMN v2 BIGINT;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE DROP COLUMN",
		Query:       "ALTER TABLE test DROP COLUMN v1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE CHANGE COLUMN",
		Query:       "ALTER TABLE test CHANGE COLUMN v1 v1_new BIGINT;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE MODIFY COLUMN",
		Query:       "ALTER TABLE test MODIFY COLUMN v1 TINYINT;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE RENAME COLUMN",
		Query:       "ALTER TABLE test RENAME COLUMN v1 TO v1_new;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE INDEX",
		Query:       "CREATE INDEX idx_v1 ON test (v1);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "DROP INDEX",
		SetUpScript: []string{
			"CREATE INDEX idx_v1 ON test (v1);",
		},
		Query:       "DROP INDEX idx_v1 ON test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE VIEW",
		Query:       "CREATE VIEW view_1 AS SELECT * FROM TEST;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "DROP VIEW",
		SetUpScript: []string{
			"CREATE VIEW view_1 AS SELECT * FROM TEST;",
		},
		Query:       "DROP VIEW view_1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE TRIGGER",
		Query:       "CREATE TRIGGER trigger_1 BEFORE INSERT ON test FOR EACH ROW SET NEW.v1 = 4;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "DROP TRIGGER",
		SetUpScript: []string{
			"CREATE TRIGGER trigger_1 BEFORE INSERT ON test FOR EACH ROW SET NEW.v1 = 4;",
		},
		Query:       "DROP TRIGGER trigger_1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE TABLE",
		Query:       "CREATE TABLE test2 (pk BIGINT PRIMARY KEY, v1 BIGINT);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE TABLE LIKE",
		Query:       "CREATE TABLE test2 LIKE test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE TABLE AS SELECT",
		Query:       "CREATE TABLE test2 AS SELECT * FROM test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DROP TABLE",
		Query:       "DROP TABLE test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE PROCEDURE",
		Query:       "CREATE PROCEDURE testabc(x DOUBLE, y DOUBLE) SELECT x*y;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "DROP PROCEDURE",
		SetUpScript: []string{
			"CREATE PROCEDURE testabc(x DOUBLE, y DOUBLE) SELECT x*y;",
		},
		Query:       "DROP PROCEDURE testabc;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "INSERT SELECT",
		Query:       "INSERT INTO test SELECT pk + 100, v1 FROM test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "INSERT ON DUPLICATE KEY UPDATE",
		Query:       "INSERT INTO test VALUES (1, 1) ON DUPLICATE KEY UPDATE v1 = 50;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "UPDATE with JOIN",
		Query:       "UPDATE test t1 JOIN test t2 ON t1.pk = t2.pk SET t1.v1 = 5;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE with JOIN",
		Query:       "DELETE t1 FROM test t1 JOIN test t2 ON t1.pk = t2.pk;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE CONVERT TO CHARACTER SET",
		Query:       "ALTER TABLE test CONVERT TO CHARACTER SET utf8mb4;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE EVENT",
		Query:       "CREATE EVENT ev1 ON SCHEDULE EVERY 1 DAY DO INSERT INTO test VALUES (99, 99);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "DROP EVENT",
		SetUpScript: []string{
			"CREATE EVENT ev1 ON SCHEDULE EVERY 1 DAY DO INSERT INTO test VALUES (99, 99);",
		},
		Query:       "DROP EVENT ev1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER EVENT",
		SetUpScript: []string{
			"CREATE EVENT ev1 ON SCHEDULE EVERY 1 DAY DO INSERT INTO test VALUES (99, 99);",
		},
		Query:       "ALTER EVENT ev1 DISABLE;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	// Dolt Procedures
	{
		Name: "DOLT_ADD",
		SetUpScript: []string{
			"INSERT INTO test VALUES (2, 2);",
		},
		Query:       "CALL DOLT_ADD('-A');",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{ // Normal DOLT_BRANCH is tested in BranchControlTests
		Name:        "DOLT_BRANCH Force Copy",
		Query:       "CALL DOLT_BRANCH('-f', '-c', 'main', 'other');",
		ExpectedErr: branch_control.ErrCannotDeleteBranch,
	},
	{
		Name: "DOLT_BRANCH Force Move",
		SetUpScript: []string{
			"INSERT INTO dolt_branch_control VALUES ('%', 'newother', 'testuser', 'localhost', 'write');",
		},
		Query:       "CALL DOLT_BRANCH('-f', '-m', 'other', 'newother');",
		ExpectedErr: branch_control.ErrCannotDeleteBranch,
	},
	{
		Name:        "DOLT_BRANCH Force Create",
		Query:       "CALL DOLT_BRANCH('-f', 'other', 'HEAD');",
		ExpectedErr: branch_control.ErrCannotDeleteBranch,
	},
	{
		Name:        "DOLT_BRANCH Force Orphan",
		Query:       "CALL DOLT_BRANCH('--orphan', '-f', 'other');",
		ExpectedErr: branch_control.ErrCannotDeleteBranch,
	},
	{
		Name:        "DOLT_BRANCH Set Upstream",
		Query:       "CALL DOLT_BRANCH('other', '--set-upstream-to', 'main');",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DOLT_BRANCH Set Upstream of current branch",
		Query:       "CALL DOLT_BRANCH('--set-upstream-to', 'other');",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DOLT_CHECKOUT Force Create",
		Query:       "CALL DOLT_CHECKOUT('-B', 'other', 'HEAD');",
		ExpectedErr: branch_control.ErrCannotDeleteBranch,
	},
	{
		Name:        "DOLT_BRANCH Delete",
		Query:       "CALL DOLT_BRANCH('-d', 'other');",
		ExpectedErr: branch_control.ErrCannotDeleteBranch,
	},
	{
		Name:        "DOLT_CLEAN",
		Query:       "CALL DOLT_CLEAN();",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "DOLT_COMMIT",
		SetUpScript: []string{
			"INSERT INTO test VALUES (2, 2);",
			"CALL DOLT_ADD('-A');",
		},
		Query:       "CALL DOLT_COMMIT('-m', 'message');",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DOLT_CONFLICTS_RESOLVE",
		Query:       "CALL DOLT_CONFLICTS_RESOLVE('--ours', '.');",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "DOLT_MERGE",
		SetUpScript: []string{
			"INSERT INTO test VALUES (2, 2);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'message');",
			"CALL DOLT_CHECKOUT('other');",
		},
		Query:       "CALL DOLT_MERGE('main');",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DOLT_RESET",
		Query:       "CALL DOLT_RESET();",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DOLT_REVERT",
		Query:       "CALL DOLT_REVERT('HEAD');",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DOLT_VERIFY_CONSTRAINTS",
		Query:       "CALL DOLT_VERIFY_CONSTRAINTS('-a');",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE on FK parent",
		SetUpScript: foreignKeySetUpScript,
		Query:       "DELETE FROM parent WHERE id = 2;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE on FK parent with ON DELETE CASCADE",
		SetUpScript: foreignKeySetUpScript,
		Query:       "DELETE FROM parent WHERE id = 3;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE on FK parent without matching rows",
		SetUpScript: foreignKeySetUpScript,
		Query:       "DELETE FROM parent WHERE id = 999;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE on FK parent with ON DELETE RESTRICT",
		SetUpScript: foreignKeySetUpScript,
		Query:       "DELETE FROM rparent WHERE id = 2;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE JOIN on FK parent and child",
		SetUpScript: foreignKeySetUpScript,
		Query:       "DELETE parent, child FROM parent JOIN child ON child.parent_id = parent.id WHERE parent.id = 3;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "UPDATE on FK parent with ON UPDATE CASCADE",
		SetUpScript: foreignKeySetUpScript,
		Query:       "UPDATE parent SET id = 100 WHERE id = 1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "no-op UPDATE on FK parent",
		SetUpScript: foreignKeySetUpScript,
		Query:       "UPDATE parent SET v = v WHERE id = 1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "INSERT on FK child",
		SetUpScript: foreignKeySetUpScript,
		Query:       "INSERT INTO child VALUES (20, 1);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "INSERT SELECT on FK child",
		SetUpScript: foreignKeySetUpScript,
		Query:       "INSERT INTO child SELECT 40, id FROM parent WHERE id = 1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "UPDATE on FK child",
		SetUpScript: foreignKeySetUpScript,
		Query:       "UPDATE child SET parent_id = 3 WHERE id = 10;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "UPDATE JOIN on FK child",
		SetUpScript: foreignKeySetUpScript,
		Query:       "UPDATE child c JOIN parent p ON c.parent_id = p.id SET c.parent_id = 3 WHERE p.id = 1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "REPLACE on FK child",
		SetUpScript: foreignKeySetUpScript,
		Query:       "REPLACE INTO child VALUES (10, 3);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "INSERT ON DUPLICATE KEY UPDATE on FK child",
		SetUpScript: foreignKeySetUpScript,
		Query:       "INSERT INTO child VALUES (10, 3) ON DUPLICATE KEY UPDATE parent_id = 3;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "INSERT on self-referential FK table",
		SetUpScript: foreignKeySetUpScript,
		Query:       "INSERT INTO tree VALUES (3, 1);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE on self-referential FK table",
		SetUpScript: foreignKeySetUpScript,
		Query:       "DELETE FROM tree WHERE id = 1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE ADD FOREIGN KEY",
		SetUpScript: foreignKeySetUpScript,
		Query:       "ALTER TABLE rchild ADD CONSTRAINT fk_new FOREIGN KEY (v) REFERENCES parent(id);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
}

var BranchControlOtherDbBlockTests = []BranchControlBlockTest{
	{
		Name:        "INSERT",
		Query:       "INSERT INTO `mydb/other`.test VALUES (2, 2);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "REPLACE",
		Query:       "REPLACE INTO `mydb/other`.test VALUES (2, 2);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "UPDATE",
		Query:       "UPDATE `mydb/other`.test SET pk = 2;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE",
		Query:       "DELETE FROM `mydb/other`.test WHERE pk >= 0;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "TRUNCATE",
		Query:       "TRUNCATE TABLE `mydb/other`.test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE AUTO_INCREMENT",
		SetUpScript: []string{
			"CREATE TABLE `mydb/other`.test2(pk BIGINT PRIMARY KEY AUTO_INCREMENT);",
		},
		Query:       "ALTER TABLE `mydb/other`.test2 AUTO_INCREMENT = 20;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE ADD CHECK",
		Query:       "ALTER TABLE `mydb/other`.test ADD CONSTRAINT check_1 CHECK (pk > 0);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE DROP CHECK",
		SetUpScript: []string{
			"ALTER TABLE `mydb/other`.test ADD CONSTRAINT check_1 CHECK (pk > 0);",
		},
		Query:       "ALTER TABLE `mydb/other`.test DROP CHECK check_1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE ALTER COLUMN SET DEFAULT",
		Query:       "ALTER TABLE `mydb/other`.test ALTER COLUMN v1 SET DEFAULT (5);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE ALTER COLUMN DROP DEFAULT",
		SetUpScript: []string{
			"ALTER TABLE `mydb/other`.test ALTER COLUMN v1 SET DEFAULT (5);",
		},
		Query:       "ALTER TABLE `mydb/other`.test ALTER COLUMN v1 DROP DEFAULT;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE ADD FOREIGN KEY",
		SetUpScript: []string{
			"ALTER TABLE `mydb/other`.test ADD INDEX idx_v1 (v1);",
			"CREATE TABLE `mydb/other`.test2 (pk BIGINT PRIMARY KEY, v1 BIGINT UNIQUE);",
		},
		Query:       "ALTER TABLE `mydb/other`.test2 ADD CONSTRAINT fk_1 FOREIGN KEY (v1) REFERENCES `mydb/other`.test (v1);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE DROP FOREIGN KEY",
		SetUpScript: []string{
			"ALTER TABLE `mydb/other`.test ADD INDEX idx_v1 (v1);",
			"CREATE TABLE `mydb/other`.test2 (pk BIGINT PRIMARY KEY, v1 BIGINT UNIQUE, CONSTRAINT fk_1 FOREIGN KEY (v1) REFERENCES `mydb/other`.test (v1));",
		},
		Query:       "ALTER TABLE `mydb/other`.test2 DROP FOREIGN KEY fk_1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE ADD INDEX",
		Query:       "ALTER TABLE `mydb/other`.test ADD INDEX idx_v1 (v1);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE DROP INDEX",
		SetUpScript: []string{
			"ALTER TABLE `mydb/other`.test ADD INDEX idx_v1 (v1);",
		},
		Query:       "ALTER TABLE `mydb/other`.test DROP INDEX idx_v1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE RENAME INDEX",
		SetUpScript: []string{
			"ALTER TABLE `mydb/other`.test ADD INDEX idx_v1 (v1);",
		},
		Query:       "ALTER TABLE `mydb/other`.test RENAME INDEX idx_v1 TO idx_v1_new;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "ALTER TABLE ADD PRIMARY KEY",
		SetUpScript: []string{
			"CREATE TABLE `mydb/other`.test2 (v1 BIGINT, v2 BIGINT);",
		},
		Query:       "ALTER TABLE `mydb/other`.test2 ADD PRIMARY KEY (v1, v2);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE DROP PRIMARY KEY",
		Query:       "ALTER TABLE `mydb/other`.test DROP PRIMARY KEY;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE RENAME",
		Query:       "ALTER TABLE `mydb/other`.test RENAME TO test_new;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
		SkipMessage: "https://github.com/dolthub/dolt/issues/6078",
	},
	{
		Name:        "RENAME TABLE",
		Query:       "RENAME TABLE `mydb/other`.test TO test_new;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
		SkipMessage: "https://github.com/dolthub/dolt/issues/6078",
	},
	{
		Name:        "ALTER TABLE ADD COLUMN",
		Query:       "ALTER TABLE `mydb/other`.test ADD COLUMN v2 BIGINT;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE DROP COLUMN",
		Query:       "ALTER TABLE `mydb/other`.test DROP COLUMN v1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE CHANGE COLUMN",
		Query:       "ALTER TABLE `mydb/other`.test CHANGE COLUMN v1 v1_new BIGINT;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE MODIFY COLUMN",
		Query:       "ALTER TABLE `mydb/other`.test MODIFY COLUMN v1 TINYINT;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "ALTER TABLE RENAME COLUMN",
		Query:       "ALTER TABLE `mydb/other`.test RENAME COLUMN v1 TO v1_new;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE INDEX",
		Query:       "CREATE INDEX idx_v1 ON `mydb/other`.test (v1);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name: "DROP INDEX",
		SetUpScript: []string{
			"CREATE INDEX idx_v1 ON `mydb/other`.test (v1);",
		},
		Query:       "DROP INDEX idx_v1 ON `mydb/other`.test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE VIEW",
		Query:       "CREATE VIEW view_1 AS SELECT * FROM `mydb/other`.test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
		SkipMessage: "https://github.com/dolthub/dolt/issues/6078",
	},
	{
		Name: "DROP VIEW",
		SetUpScript: []string{
			"CREATE VIEW view_1 AS SELECT * FROM `mydb/other`.test;",
		},
		Query:       "DROP VIEW view_1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
		SkipMessage: "https://github.com/dolthub/dolt/issues/6078",
	},
	{
		Name:        "CREATE TRIGGER",
		Query:       "CREATE TRIGGER trigger_1 BEFORE INSERT ON `mydb/other`.test FOR EACH ROW SET NEW.v1 = 4;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
		SkipMessage: "https://github.com/dolthub/dolt/issues/6078",
	},
	{
		Name: "DROP TRIGGER",
		SetUpScript: []string{
			"CREATE TRIGGER trigger_1 BEFORE INSERT ON `mydb/other`.test FOR EACH ROW SET NEW.v1 = 4;",
		},
		Query:       "DROP TRIGGER `mydb/other`.trigger_1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
		SkipMessage: "https://github.com/dolthub/dolt/issues/6078",
	},
	{
		Name:        "CREATE TABLE",
		Query:       "CREATE TABLE `mydb/other`.test2 (pk BIGINT PRIMARY KEY, v1 BIGINT);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "CREATE TABLE LIKE",
		Query:       "CREATE TABLE `mydb/other`.test2 LIKE `mydb/other`.test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
		SkipMessage: "https://github.com/dolthub/dolt/issues/6078",
	},
	{
		Name:        "CREATE TABLE AS SELECT",
		Query:       "CREATE TABLE `mydb/other`.test2 AS SELECT * FROM `mydb/other`.test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DROP TABLE",
		Query:       "DROP TABLE `mydb/other`.test;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE on FK parent",
		SetUpScript: otherForeignKeySetUpScript,
		Query:       "DELETE FROM `mydb/other`.parent WHERE id = 2;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "DELETE on FK parent with ON DELETE CASCADE",
		SetUpScript: otherForeignKeySetUpScript,
		Query:       "DELETE FROM `mydb/other`.parent WHERE id = 3;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "UPDATE on FK parent with ON UPDATE CASCADE",
		SetUpScript: otherForeignKeySetUpScript,
		Query:       "UPDATE `mydb/other`.parent SET id = 100 WHERE id = 1;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "INSERT on FK child",
		SetUpScript: otherForeignKeySetUpScript,
		Query:       "INSERT INTO `mydb/other`.child VALUES (20, 1);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "UPDATE on FK child",
		SetUpScript: otherForeignKeySetUpScript,
		Query:       "UPDATE `mydb/other`.child SET parent_id = 3 WHERE id = 10;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "REPLACE on FK child",
		SetUpScript: otherForeignKeySetUpScript,
		Query:       "REPLACE INTO `mydb/other`.child VALUES (10, 3);",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
	{
		Name:        "INSERT ON DUPLICATE KEY UPDATE on FK child",
		SetUpScript: otherForeignKeySetUpScript,
		Query:       "INSERT INTO `mydb/other`.child VALUES (10, 3) ON DUPLICATE KEY UPDATE parent_id = 3;",
		ExpectedErr: branch_control.ErrIncorrectPermissions,
	},
}

var BranchControlTests = []BranchControlTest{
	{
		Name: "Namespace entries block dolt_checkout from creating a branch",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"INSERT INTO dolt_branch_namespace_control VALUES ('%', 'locked%', 'root', 'localhost');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_CHECKOUT('-b', 'lockedbranch');",
				ExpectedErr: branch_control.ErrCannotCreateBranch,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_CHECKOUT('-B', 'lockedbranch');",
				ExpectedErr: branch_control.ErrCannotCreateBranch,
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT name FROM dolt_branches WHERE name LIKE 'locked%';",
				Expected: []sql.Row{},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('-b', 'openbranch');",
				Expected: []sql.Row{{0, "Switched to branch 'openbranch'"}},
			},
		},
	},
	{
		Name: "Namespace entries block",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
		},
		Assertions: []BranchControlTestAssertion{
			{ // Empty table, all branches are allowed
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('otherbranch1');",
				Expected: []sql.Row{{0}},
			},
			{ // Prefix "other" is now locked by root
				User:  "root",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_namespace_control VALUES ('%', 'other%', 'root', 'localhost');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_BRANCH('otherbranch2');",
				ExpectedErr: branch_control.ErrCannotCreateBranch,
			},
			{ // Allow testuser to use the "other" prefix
				User:  "root",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_namespace_control VALUES ('%', 'other%', 'testuser', 'localhost');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('otherbranch2');",
				Expected: []sql.Row{{0}},
			},
			{ // Create a longer match, which takes precedence over shorter matches
				User:  "root",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_namespace_control VALUES ('%', 'otherbranch%', 'root', 'localhost');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{ // Matches both "other%" and "otherbranch%", but "otherbranch%" wins by being the longer match
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_BRANCH('otherbranch3');",
				ExpectedErr: branch_control.ErrCannotCreateBranch,
			},
			{ // This doesn't match the longer rule, so testuser has access the namespace
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('other3');",
				Expected: []sql.Row{{0}},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_namespace_control VALUES ('%', 'otherbranch%', 'testuser', 'localhost');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('otherbranch3');",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "Require admin to modify tables",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER a@localhost;",
			"CREATE USER b@localhost;",
			"GRANT ALL ON *.* TO a@localhost;",
			"REVOKE SUPER ON *.* FROM a@localhost;",
			"GRANT ALL ON *.* TO b@localhost;",
			"REVOKE SUPER ON *.* FROM b@localhost;",
			"INSERT INTO dolt_branch_control VALUES ('%', 'other', 'a', 'localhost', 'write'), ('%', 'prefix%', 'a', 'localhost', 'admin')",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:        "a",
				Host:        "localhost",
				Query:       "DELETE FROM dolt_branch_control WHERE branch = 'other';",
				ExpectedErr: branch_control.ErrDeletingRow,
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "DELETE FROM dolt_branch_control WHERE branch = 'other';",
				ExpectedErr: branch_control.ErrDeletingRow,
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "DELETE FROM dolt_branch_control WHERE branch = 'prefix%';",
				ExpectedErr: branch_control.ErrDeletingRow,
			},
			{
				User:  "a",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_control VALUES ('%', 'prefix1%', 'b', 'localhost', 'write');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "DELETE FROM dolt_branch_control WHERE branch = 'prefix1%';",
				ExpectedErr: branch_control.ErrDeletingRow,
			},
			{ // Must have permission on the new name as well
				User:        "a",
				Host:        "localhost",
				Query:       "UPDATE dolt_branch_control SET branch = 'other1' WHERE user = 'b' AND branch = 'prefix1%';",
				ExpectedErr: branch_control.ErrUpdatingToRow,
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "UPDATE dolt_branch_control SET permissions = 'admin' WHERE user = 'b' AND branch = 'prefix1%';",
				ExpectedErr: branch_control.ErrUpdatingRow,
			},
			{
				User:  "a",
				Host:  "localhost",
				Query: "UPDATE dolt_branch_control SET permissions = 'admin' WHERE user = 'b' AND branch = 'prefix1%';",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				User:  "b",
				Host:  "localhost",
				Query: "DELETE FROM dolt_branch_control WHERE branch = 'prefix1%';",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('%', 'prefix1%', 'b', 'localhost', 'admin');",
				ExpectedErr: branch_control.ErrInsertingAccessRow,
			},
			{ // Since "a" has admin on "prefix%", they can also insert into the namespace table
				User:  "a",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_namespace_control VALUES ('%', 'prefix___', 'a', 'localhost');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_namespace_control VALUES ('%', 'prefix', 'b', 'localhost');",
				ExpectedErr: branch_control.ErrInsertingNamespaceRow,
			},
			{
				User:  "a",
				Host:  "localhost",
				Query: "UPDATE dolt_branch_namespace_control SET branch = 'prefix%';",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				User:        "a",
				Host:        "localhost",
				Query:       "UPDATE dolt_branch_namespace_control SET branch = 'other';",
				ExpectedErr: branch_control.ErrUpdatingToRow,
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "DELETE FROM dolt_branch_namespace_control WHERE branch = 'prefix%';",
				ExpectedErr: branch_control.ErrDeletingRow,
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "UPDATE dolt_branch_namespace_control SET branch = 'anything';",
				ExpectedErr: branch_control.ErrUpdatingRow,
			},
		},
	},
	{
		Name: "Deleting entries works",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY);",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser', 'localhost_1', 'write');",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser', 'localhost_2', 'write');",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser', 'localhost', 'write');",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser', 'localhost_3', 'write');",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser', 'localhost_4', 'write');",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser', 'localhost_5', 'write');",
			"DELETE FROM dolt_branch_control WHERE host IN ('localhost_2', 'localhost_3');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"%", "%", "testuser", "localhost_1", "write"},
					{"%", "%", "testuser", "localhost", "write"},
					{"%", "%", "testuser", "localhost_4", "write"},
					{"%", "%", "testuser", "localhost_5", "write"},
				},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "INSERT INTO test VALUES (1);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "DELETE FROM dolt_branch_control WHERE host = 'localhost_5';",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"%", "%", "testuser", "localhost_1", "write"},
					{"%", "%", "testuser", "localhost", "write"},
					{"%", "%", "testuser", "localhost_4", "write"},
				},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "INSERT INTO test VALUES (2);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "DELETE FROM dolt_branch_control WHERE host = 'localhost_1';",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"%", "%", "testuser", "localhost", "write"},
					{"%", "%", "testuser", "localhost_4", "write"},
				},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "INSERT INTO test VALUES (3);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "DELETE FROM dolt_branch_control WHERE host = 'localhost_4';",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"%", "%", "testuser", "localhost", "write"},
				},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "INSERT INTO test VALUES (4);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "DELETE FROM dolt_branch_control WHERE user = 'testuser' AND host = 'localhost';",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{},
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO test VALUES (5);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "DELETE FROM dolt_branch_control;",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:     "root",
				Host:     "localhost",
				Query:    "SELECT * FROM dolt_branch_control;",
				Expected: []sql.Row{},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', '%', 'admin');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control;",
				Expected: []sql.Row{
					{"%", "%", "root", "%", "admin"},
				},
			},
		},
	},
	{
		Name: "Subset entries count as duplicates",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"INSERT INTO dolt_branch_control VALUES ('%', 'prefix', 'testuser', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'prefix1%', 'testuser', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'prefix2_', 'testuser', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'prefix3_', 'testuser', 'localhost', 'admin');",
		},
		Assertions: []BranchControlTestAssertion{
			{ // The pre-existing "prefix1%" entry will cover ALL possible matches of "prefix1sub%", so we treat it as a duplicate
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('%', 'prefix1sub%', 'testuser', 'localhost', 'admin');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{ // The ending "%" fully covers "_", so we also treat it as a duplicate
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('%', 'prefix1_', 'testuser', 'localhost', 'admin');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{ // This is the reverse of the above case, so this is NOT a duplicate (although the original is now a subset)
				User:  "root",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_control VALUES ('%', 'prefix2%', 'testuser', 'localhost', 'admin');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"%", "prefix", "testuser", "localhost", "admin"},
					{"%", "prefix1%", "testuser", "localhost", "admin"},
					{"%", "prefix2_", "testuser", "localhost", "admin"},
					{"%", "prefix2%", "testuser", "localhost", "admin"},
					{"%", "prefix3_", "testuser", "localhost", "admin"},
				},
			},
			{ // Sanity checks to ensure that straight-up duplicates are also caught
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('%', 'prefix', 'testuser', 'localhost', 'admin');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('%', 'prefix1%', 'testuser', 'localhost', 'admin');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('%', 'prefix3_', 'testuser', 'localhost', 'admin');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{ // Verify that creating branches also skips adding an entry if it would be a subset
				User:  "root",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'root';",
				Expected: []sql.Row{
					{"%", "%", "root", "localhost", "admin"},
				},
			},
			{
				User:     "root",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('new_root_branch');",
				Expected: []sql.Row{{0}},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'root';",
				Expected: []sql.Row{
					{"%", "%", "root", "localhost", "admin"},
				},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/10352
		Name: "Rebase respects existing branch control privileges",
		SetUpScript: []string{
			"create table tbl (i int);",
			"insert into tbl values (42);",
			"call dolt_commit('-A','-m', 'initial data');",
			"call dolt_branch('branch1');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%','%','root','%', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('%','branch1','testuser','%', 'write');",
			"call dolt_commit('--allow-empty', '-m', 'empty');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT * FROM dolt_branch_control WHERE user = 'testuser' and branch = 'branch1';",
				Expected: []sql.Row{{"%", "branch1", "testuser", "%", "write"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "call dolt_checkout('branch1');",
				Expected: []sql.Row{{0, "Switched to branch 'branch1'"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "insert into tbl values (23);",
				Expected: []sql.Row{{types.OkResult{Info: nil, RowsAffected: 0x1, InsertID: 0x0}}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "call dolt_commit('-a', '-m', 'user1 change');",
				Expected: []sql.Row{{doltCommit}},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "call dolt_rebase('--interactive', 'main');",
				Expected: []sql.Row{
					{0, "interactive rebase started on branch dolt_rebase_branch1; adjust the rebase plan in the dolt_rebase table, then continue rebasing by calling dolt_rebase('--continue')"},
				},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "call dolt_rebase('--continue');",
				Expected: []sql.Row{{0, "Successfully rebased and updated refs/heads/branch1"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT * FROM dolt_branch_control WHERE user = 'testuser' and branch = 'branch1';",
				Expected: []sql.Row{{"%", "branch1", "testuser", "%", "write"}},
			},
		},
	},
	{
		Name: "Rebase working branch requires permissions on the rebased branch",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%','%','root','%','admin');",
			"CREATE USER alice@localhost;",
			"GRANT ALL ON *.* TO alice@localhost;",
			"CREATE USER bob@localhost;",
			"GRANT ALL ON *.* TO bob@localhost;",
			"INSERT INTO dolt_branch_control VALUES ('%','main','alice','%','write');",
			// bob can write every branch except main.
			"INSERT INTO dolt_branch_control VALUES ('%','%','bob','%','write');",
			"INSERT INTO dolt_branch_control VALUES ('%','main','bob','%','read');",
			"CREATE TABLE t (pk int primary key);",
			"CALL dolt_commit('-Am', 'base');",
			"INSERT INTO t VALUES (1);",
			"CALL dolt_commit('-am', 'c1');",
			"INSERT INTO t VALUES (2);",
			"CALL dolt_commit('-am', 'c2');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:  "alice",
				Host:  "localhost",
				Query: "CALL dolt_rebase('-i', 'HEAD~2');",
				Expected: []sql.Row{
					{0, "interactive rebase started on branch dolt_rebase_main; adjust the rebase plan in the dolt_rebase table, then continue rebasing by calling dolt_rebase('--continue')"},
				},
			},
			{
				User:     "bob",
				Host:     "localhost",
				Query:    "SELECT count(*) FROM dolt_rebase WHERE action = 'pick';",
				Expected: []sql.Row{{2}},
			},
			{
				User:        "bob",
				Host:        "localhost",
				Query:       "UPDATE dolt_rebase SET action = 'drop';",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "bob",
				Host:        "localhost",
				Query:       "DELETE FROM dolt_rebase;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "bob",
				Host:        "localhost",
				Query:       "CALL dolt_commit('--allow-empty', '-m', 'bob');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "bob",
				Host:        "localhost",
				Query:       "CALL dolt_rebase('--continue');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "bob",
				Host:        "localhost",
				Query:       "CALL dolt_rebase('--abort');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "bob",
				Host:        "localhost",
				Query:       "CALL dolt_branch('-D', 'dolt_rebase_main');",
				ExpectedErr: branch_control.ErrCannotDeleteBranch,
			},
			{
				User:        "bob",
				Host:        "localhost",
				Query:       "CALL dolt_branch('-f', '-m', 'dolt_rebase_main', 'renamed');",
				ExpectedErr: branch_control.ErrCannotDeleteBranch,
			},
			{
				User:        "bob",
				Host:        "localhost",
				Query:       "CALL dolt_branch('-f', '-c', 'main', 'dolt_rebase_main');",
				ExpectedErr: branch_control.ErrCannotDeleteBranch,
			},
			{
				User:     "bob",
				Host:     "localhost",
				Query:    "SELECT count(*) FROM dolt_rebase WHERE action = 'pick';",
				Expected: []sql.Row{{2}},
			},
			{
				User:     "alice",
				Host:     "localhost",
				Query:    "UPDATE dolt_rebase SET action = 'reword', commit_message = 'c2 reworded' WHERE commit_message = 'c2';",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				User:     "alice",
				Host:     "localhost",
				Query:    "CALL dolt_rebase('--continue');",
				Expected: []sql.Row{{0, "Successfully rebased and updated refs/heads/main"}},
			},
			{
				User:     "alice",
				Host:     "localhost",
				Query:    "SELECT message FROM dolt_log LIMIT 2;",
				Expected: []sql.Row{{"c2 reworded"}, {"c1"}},
			},
		},
	},
	{
		Name: "Creating branch creates new entry",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('otherbranch');",
				Expected: []sql.Row{{0}},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"mydb", "otherbranch", "testuser", "localhost", "admin"},
				},
			},
		},
	},
	{
		Name: "Renaming branch creates new entry",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"CALL DOLT_BRANCH('otherbranch');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'otherbranch', 'testuser', 'localhost', 'write');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"%", "otherbranch", "testuser", "localhost", "write"},
				},
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_BRANCH('-f', '-m', 'otherbranch', 'newbranch');",
				ExpectedErr: branch_control.ErrCannotDeleteBranch,
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('-m', 'otherbranch', 'newbranch');",
				Expected: []sql.Row{{0}},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"%", "otherbranch", "testuser", "localhost", "write"},  // Original entry remains
					{"mydb", "newbranch", "testuser", "localhost", "admin"}, // New entry is scoped specifically to db
				},
			},
		},
	},
	{
		Name: "Copying branch creates new entry",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"CALL DOLT_BRANCH('otherbranch');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{},
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_BRANCH('-f', '-c', 'otherbranch', 'newbranch');",
				ExpectedErr: branch_control.ErrCannotDeleteBranch,
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('-c', 'otherbranch', 'newbranch');",
				Expected: []sql.Row{{0}},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"mydb", "newbranch", "testuser", "localhost", "admin"},
				},
			},
		},
	},
	{
		Name: "Recreated branch does not inherit the entries of a deleted branch",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY);",
			"CALL DOLT_COMMIT('-Am', 'setup');",
			"CREATE USER alice@localhost;",
			"GRANT ALL ON *.* TO alice@localhost;",
			"CREATE USER bob@localhost;",
			"GRANT ALL ON *.* TO bob@localhost;",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "alice",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('feat');",
				Expected: []sql.Row{{0}},
			},
			{
				User:     "alice",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('-D', 'feat');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM dolt_branch_control WHERE branch = 'feat';",
				Expected: []sql.Row{},
			},
			{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('feat');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "SELECT * FROM dolt_branch_control WHERE branch = 'feat';",
				Expected: []sql.Row{
					{"mydb", "feat", "bob", "localhost", "admin"},
				},
			},
			{
				User:        "alice",
				Host:        "localhost",
				Query:       "INSERT INTO `mydb/feat`.test VALUES (1);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "alice",
				Host:        "localhost",
				Query:       "CALL DOLT_BRANCH('-D', 'feat');",
				ExpectedErr: branch_control.ErrCannotDeleteBranch,
			},
			{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('-m', 'feat', 'feat2');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "SELECT * FROM dolt_branch_control WHERE branch LIKE 'feat%';",
				Expected: []sql.Row{
					{"mydb", "feat2", "bob", "localhost", "admin"},
				},
			},
		},
	},
	{
		Name: "Recreated branches do not keep the entries of deleted branches",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY);",
			"CALL DOLT_COMMIT('-Am', 'setup');",
			"CALL DOLT_BRANCH('src');",
			"CREATE USER alice@localhost;",
			"GRANT ALL ON *.* TO alice@localhost;",
			"CREATE USER bob@localhost;",
			"GRANT ALL ON *.* TO bob@localhost;",
			"INSERT INTO dolt_branch_control VALUES ('%', 'src', 'bob', 'localhost', 'write');",
			"CALL DOLT_BRANCH('b1');",
			"CALL DOLT_BRANCH('b2');",
			"CALL DOLT_BRANCH('b3');",
			"CALL DOLT_BRANCH('b4');",
			"INSERT INTO dolt_branch_control VALUES ('mydb', 'b1', 'alice', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('mydb', 'b2', 'alice', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('mydb', 'b3', 'alice', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('mydb', 'b4', 'alice', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('mydb', 'b1', 'carol', 'localhost', 'write');",
			// Entries for patterns do not refer to any one branch, so they are kept.
			"INSERT INTO dolt_branch_control VALUES ('%', 'b1', 'alice', 'localhost', 'admin');",
			"CALL DOLT_BRANCH('-D', 'b1');",
			"CALL DOLT_BRANCH('-D', 'b2');",
			"CALL DOLT_BRANCH('-D', 'b3');",
			"CALL DOLT_BRANCH('-D', 'b4');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('b1');",
				Expected: []sql.Row{{0}},
			},
			{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('-c', 'src', 'b2');",
				Expected: []sql.Row{{0}},
			},
			{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('-b', 'b3');",
				Expected: []sql.Row{{0, "Switched to branch 'b3'"}},
			},
			{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('-m', 'src', 'b4');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "SELECT * FROM dolt_branch_control WHERE branch LIKE 'b%' ORDER BY branch, `database`;",
				Expected: []sql.Row{
					{"%", "b1", "alice", "localhost", "admin"},
					{"mydb", "b1", "bob", "localhost", "admin"},
					{"mydb", "b2", "bob", "localhost", "admin"},
					{"mydb", "b3", "bob", "localhost", "admin"},
					{"mydb", "b4", "bob", "localhost", "admin"},
				},
			},
			{
				User:        "alice",
				Host:        "localhost",
				Query:       "INSERT INTO `mydb/b2`.test VALUES (1);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		Name: "Creator admin entries match only the created branch",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY);",
			"CALL DOLT_COMMIT('-Am', 'setup');",
			"CREATE USER al_ice@localhost;",
			"GRANT ALL ON *.* TO al_ice@localhost;",
			"CREATE USER 'al-ice'@localhost;",
			"GRANT ALL ON *.* TO 'al-ice'@localhost;",
			"INSERT INTO dolt_branch_control VALUES ('mydb', 'main', 'al_ice', 'localhost', 'write');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "al_ice",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('feat_1');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_BRANCH('feat-1');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "SELECT * FROM dolt_branch_control WHERE branch LIKE 'feat%';",
				Expected: []sql.Row{
					{"mydb", `feat\_1`, `al\_ice`, "localhost", "admin"},
				},
			},
			{
				User:     "al_ice",
				Host:     "localhost",
				Query:    "INSERT INTO `mydb/feat_1`.test VALUES (1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				User:        "al_ice",
				Host:        "localhost",
				Query:       "INSERT INTO `mydb/feat-1`.test VALUES (1);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "al-ice",
				Host:        "localhost",
				Query:       "INSERT INTO `mydb/feat_1`.test VALUES (1);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "al_ice",
				Host:        "localhost",
				Query:       "CALL DOLT_BRANCH('-D', 'feat-1');",
				ExpectedErr: branch_control.ErrCannotDeleteBranch,
			},
			{
				User:     "al_ice",
				Host:     "localhost",
				Query:    `INSERT INTO dolt_branch_control VALUES ('mydb', 'feat\\_1', 'bob', '%', 'write');`,
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				User:        "al_ice",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('mydb', 'feat_1', 'bob', '%', 'write');",
				ExpectedErr: branch_control.ErrInsertingAccessRow,
			},
			{
				User:     "al_ice",
				Host:     "localhost",
				Query:    `INSERT INTO dolt_branch_namespace_control VALUES ('mydb', 'feat\\_1', 'bob', '%');`,
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
		},
	},
	{
		Name: "Failed statements leave dolt_branch_control unchanged",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"CALL DOLT_BRANCH('a');",
			"CALL DOLT_BRANCH('b');",
			"CALL DOLT_BRANCH('c');",
			"INSERT INTO dolt_branch_control VALUES ('mydb', 'a', 'testuser', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('mydb', 'a', 'u1', '%', 'write'), ('mydb', 'b', 'u1', '%', 'write');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				Query:       "INSERT INTO dolt_branch_control VALUES ('mydb', 'c', 'u1', '%', 'write'), ('mydb', 'a', 'u1', '%', 'write');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "SELECT branch, permissions FROM dolt_branch_control WHERE user = 'u1' ORDER BY branch;",
				Expected: []sql.Row{{"a", "write"}, {"b", "write"}},
			},
			{
				Query:       "UPDATE dolt_branch_control SET branch = 'c' WHERE user = 'u1';",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "SELECT branch, permissions FROM dolt_branch_control WHERE user = 'u1' ORDER BY branch;",
				Expected: []sql.Row{{"a", "write"}, {"b", "write"}},
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "DELETE FROM dolt_branch_control WHERE user = 'u1';",
				ExpectedErr: branch_control.ErrDeletingRow,
			},
			{
				Query:    "SELECT branch, permissions FROM dolt_branch_control WHERE user = 'u1' ORDER BY branch;",
				Expected: []sql.Row{{"a", "write"}, {"b", "write"}},
			},
			{
				// testuser may replace the row for a, but not the one for b
				User:        "testuser",
				Host:        "localhost",
				Query:       "REPLACE INTO dolt_branch_control VALUES ('mydb', 'a', 'u1', '%', 'read'), ('mydb', 'b', 'u1', '%', 'read');",
				ExpectedErr: branch_control.ErrInsertingAccessRow,
			},
			{
				Query:    "SELECT branch, permissions FROM dolt_branch_control WHERE user = 'u1' ORDER BY branch;",
				Expected: []sql.Row{{"a", "write"}, {"b", "write"}},
			},
			{
				Query:    "INSERT IGNORE INTO dolt_branch_control VALUES ('mydb', 'c', 'u1', '%', 'write'), ('mydb', 'a', 'u1', '%', 'write');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "SELECT branch, permissions FROM dolt_branch_control WHERE user = 'u1' ORDER BY branch;",
				Expected: []sql.Row{{"a", "write"}, {"b", "write"}, {"c", "write"}},
			},
		},
	},
	{
		Name: "Failed statements leave dolt_branch_namespace_control unchanged",
		SetUpScript: []string{
			"INSERT INTO dolt_branch_namespace_control VALUES ('mydb', 'a', 'u1', '%'), ('mydb', 'b', 'u1', '%');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				Query:       "INSERT INTO dolt_branch_namespace_control VALUES ('mydb', 'c', 'u1', '%'), ('mydb', 'a', 'u1', '%');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "SELECT branch FROM dolt_branch_namespace_control WHERE user = 'u1' ORDER BY branch;",
				Expected: []sql.Row{{"a"}, {"b"}},
			},
			{
				Query:       "UPDATE dolt_branch_namespace_control SET branch = 'c' WHERE user = 'u1';",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "SELECT branch FROM dolt_branch_namespace_control WHERE user = 'u1' ORDER BY branch;",
				Expected: []sql.Row{{"a"}, {"b"}},
			},
		},
	},
	{
		Name: "Entries for exactly one branch require the branch to exist",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER bob@localhost;",
			"GRANT ALL ON *.* TO bob@localhost;",
			"CALL DOLT_BRANCH('feat');",
			"CALL DOLT_BRANCH('feat_1');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				Query:       "INSERT INTO dolt_branch_control VALUES ('mydb', 'nope', 'u1', '%', 'write');",
				ExpectedErr: branch_control.ErrNoSuchBranch,
			},
			{
				Query:       "INSERT INTO dolt_branch_control VALUES ('nodb', 'main', 'u1', '%', 'write');",
				ExpectedErr: branch_control.ErrNoSuchDatabase,
			},
			{
				// Users who may not add the entry learn nothing about which branches exist
				User:        "bob",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('mydb', 'nope', 'u1', '%', 'write');",
				ExpectedErr: branch_control.ErrInsertingAccessRow,
			},
			{
				Query:    "INSERT INTO dolt_branch_control VALUES ('mydb', 'nope%', 'u1', '%', 'write'), ('%', 'nope', 'u1', '%', 'write');",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "INSERT INTO dolt_branch_control VALUES ('MyDB', 'FEAT', 'u1', '%', 'write');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    `INSERT INTO dolt_branch_control VALUES ('mydb', 'feat\\_1', 'u1', '%', 'write'), ('mydb', 'feat_2', 'u1', '%', 'write');`,
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:       "UPDATE dolt_branch_control SET branch = 'missing' WHERE branch = 'feat' AND user = 'u1';",
				ExpectedErr: branch_control.ErrNoSuchBranch,
			},
			{
				Query:    "UPDATE dolt_branch_control SET permissions = 'admin' WHERE branch = 'feat' AND user = 'u1';",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			{
				Query:       "INSERT INTO dolt_branch_control VALUES ('mydb', 'feat', 'u2', '%', 'write'), ('mydb', 'nope', 'u2', '%', 'write');",
				ExpectedErr: branch_control.ErrNoSuchBranch,
			},
			{
				Query:    "CALL DOLT_BRANCH('-D', 'feat');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "CALL DOLT_BRANCH('-D', 'feat_1');",
				Expected: []sql.Row{{0}},
			},
			{
				Query: "SELECT `database`, branch, user FROM dolt_branch_control WHERE user LIKE 'u%' ORDER BY branch, `database`;",
				Expected: []sql.Row{
					{"mydb", "feat_2", "u1"},
					{"%", "nope", "u1"},
					{"mydb", "nope%", "u1"},
				},
			},
		},
	},
	{
		Name: "Entries for exactly one database require the database to exist",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE DATABASE olddb;",
			"CREATE USER alice@localhost;",
			"GRANT ALL ON *.* TO alice@localhost;",
			"INSERT INTO dolt_branch_control VALUES ('olddb', 'main', 'alice', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('olddb', '%', 'bob', 'localhost', 'write');",
			// Entries for database patterns do not refer to any one database, so they are kept
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'dave', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('olddb%', '%', 'erin', 'localhost', 'write');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				Query:       "INSERT INTO dolt_branch_control VALUES ('newdb', '%', 'bob', 'localhost', 'write');",
				ExpectedErr: branch_control.ErrNoSuchDatabase,
			},
			{
				Query:       "INSERT INTO dolt_branch_control VALUES ('newdb', 'main', 'bob', 'localhost', 'write');",
				ExpectedErr: branch_control.ErrNoSuchDatabase,
			},
			{
				Query:       "UPDATE dolt_branch_control SET `database` = 'newdb' WHERE user = 'bob';",
				ExpectedErr: branch_control.ErrNoSuchDatabase,
			},
			{
				Query:    "DROP DATABASE olddb;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "SELECT `database`, user FROM dolt_branch_control WHERE user <> 'root' ORDER BY user;",
				Expected: []sql.Row{
					{"%", "dave"},
					{"olddb%", "erin"},
				},
			},
			{
				Query:       "INSERT INTO dolt_branch_control VALUES ('olddb', '%', 'bob', 'localhost', 'write');",
				ExpectedErr: branch_control.ErrNoSuchDatabase,
			},
			{
				Query:    "CREATE DATABASE olddb;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				User:        "alice",
				Host:        "localhost",
				Query:       "CREATE TABLE olddb.test (pk BIGINT PRIMARY KEY);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				Query:    "INSERT INTO dolt_branch_control VALUES ('olddb', '%', 'bob', 'localhost', 'write');",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				// Undropping a database does not restore the entries that dropping it removed
				Query:    "DROP DATABASE olddb;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "CALL DOLT_UNDROP('olddb');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM dolt_branch_control WHERE `database` = 'olddb';",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "Proper database scoping",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE DATABASE dba;", // Implicitly creates "main" branch
			"CREATE DATABASE dbb;", // Implicitly creates "main" branch
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"USE dba;",
			"CALL DOLT_BRANCH('other');",
			"USE dbb;",
			"CALL DOLT_BRANCH('other');",
			"INSERT INTO dolt_branch_control VALUES ('dba', 'main', 'testuser', 'localhost', 'write'), " +
				"('dbb', 'other', 'testuser', 'localhost', 'write');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "USE dba;",
				Expected: []sql.Row{},
			},
			{ // On "dba"."main", which we have permissions for
				User:  "testuser",
				Host:  "localhost",
				Query: "CREATE TABLE test (pk BIGINT PRIMARY KEY);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "DROP TABLE test;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{ // On "dba"."other", which we do not have permissions for
				User:        "testuser",
				Host:        "localhost",
				Query:       "CREATE TABLE test (pk BIGINT PRIMARY KEY);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "USE dbb;",
				Expected: []sql.Row{},
			},
			{ // On "dbb"."main", which we do not have permissions for
				User:        "testuser",
				Host:        "localhost",
				Query:       "CREATE TABLE test (pk BIGINT PRIMARY KEY);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{ // On "dbb"."other", which we do not have permissions for
				User:  "testuser",
				Host:  "localhost",
				Query: "CREATE TABLE test (pk BIGINT PRIMARY KEY);",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
		},
	},
	{
		Name: "Admin privileges do not give implicit branch permissions",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			// Even though root already has all privileges, this makes the test logic a bit more explicit
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost WITH GRANT OPTION;",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CREATE TABLE test (pk BIGINT PRIMARY KEY);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_BRANCH('-m', 'main', 'newbranch');",
				ExpectedErr: branch_control.ErrCannotDeleteBranch,
			},
			{ // Anyone can create a branch as long as it's not blocked by dolt_branch_namespace_control
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('newbranch');",
				Expected: []sql.Row{{0}},
			},
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"mydb", "newbranch", "testuser", "localhost", "admin"},
				},
			},
		},
	},
	{
		Name: "Database-level admin privileges allow scoped table modifications",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE DATABASE dba;",
			"CREATE DATABASE dbb;",
			"CREATE USER a@localhost;",
			"GRANT ALL ON dba.* TO a@localhost WITH GRANT OPTION;",
			"CREATE USER b@localhost;",
			"GRANT ALL ON dbb.* TO b@localhost WITH GRANT OPTION;",
			// Currently, dolt system tables are scoped to the current database, so this is a workaround for that
			"GRANT ALL ON mydb.* TO a@localhost;",
			"GRANT ALL ON mydb.* TO b@localhost;",
			"USE dba;",
			"CALL DOLT_BRANCH('dummy1');",
			"USE dbb;",
			"CALL DOLT_BRANCH('dummy6');",
			"USE mydb;",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:  "a",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_control VALUES ('dba', 'dummy1', '%', '%', 'write');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:        "a",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('db_', 'dummy2', '%', '%', 'write');",
				ExpectedErr: branch_control.ErrInsertingAccessRow,
			},
			{
				User:        "a",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('dbb', 'dummy3', '%', '%', 'write');",
				ExpectedErr: branch_control.ErrInsertingAccessRow,
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('dba', 'dummy4', '%', '%', 'write');",
				ExpectedErr: branch_control.ErrInsertingAccessRow,
			},
			{
				User:        "b",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('db_', 'dummy5', '%', '%', 'write');",
				ExpectedErr: branch_control.ErrInsertingAccessRow,
			},
			{
				User:  "b",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_control VALUES ('dbb', 'dummy6', '%', '%', 'write');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "GRANT SUPER ON *.* TO a@localhost WITH GRANT OPTION;",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
			{
				User:  "a",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_control VALUES ('db_', 'dummy7', '%', '%', 'write');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control;",
				Expected: []sql.Row{
					{"%", "%", "root", "localhost", "admin"},
					{"dba", "dummy1", "%", "%", "write"},
					{"dbb", "dummy6", "%", "%", "write"},
					{"db_", "dummy7", "%", "%", "write"},
				},
			},
		},
	},
	{
		Name: "Cannot insert an exact match even with elevated permissions",
		Assertions: []BranchControlTestAssertion{
			{
				User:        "root",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('%', '%', '%', '%', 'admin');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{ // This will fail if the above succeeded, so kind of a redundant check but ultimately harmless
				User:  "root",
				Host:  "localhost",
				Query: "DELETE FROM dolt_branch_control WHERE permissions='admin';",
				Expected: []sql.Row{
					{types.NewOkResult(0)},
				},
			},
		},
	},
	{
		// Each branch-level dolt procedure gated with Permissions_Write should
		// reject a merge-only user. The existing "Merge permission allows merge
		// but blocks other writes" case already covers dolt_add / dolt_reset /
		// dolt_clean / dolt_revert; this case rounds out the rest of the
		// Write-gated procedures whose MySQL privilege requirements are
		// satisfied by GRANT ALL minus SUPER. dolt_undrop is intentionally not
		// listed — it operates on databases, not branches, and is gated by
		// MySQL SUPER at the grants layer rather than by branch_control.
		Name: "Merge permission blocks Write-gated dolt procedures (no SUPER)",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_CHERRY_PICK('deadbeef');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_REBASE('--interactive', 'HEAD');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_RM('test');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_STASH('push');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_VERIFY_CONSTRAINTS();",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		// Same as the case above, but the procedures here require MySQL SUPER
		// in addition to their branch_control gate. Grant SUPER in the setup
		// so the rejection comes from branch_control rather than the MySQL
		// grants layer.
		Name: "Merge permission blocks Write-gated dolt procedures (SUPER required)",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_BACKUP('add', 'b1', 'file:///tmp/dolt-bc-test');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_FETCH('origin');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_GC();",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_PULL('origin');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_PUSH('origin', 'main');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_REMOTE('add', 'r1', 'http://example.com/r1');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_UPDATE_COLUMN_TAG('test', 'v1', 99999);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		// Read-only procedures should be callable by a user with only read
		// permission on the branch. Adds explicit coverage so a regression
		// that accidentally gates one of these would surface here.
		Name: "Read permission allows read-only dolt procedures",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'read');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_COUNT_COMMITS('--from', 'HEAD', '--to', 'HEAD');",
				Expected: []sql.Row{{uint64(0), uint64(0)}},
			},
		},
	},
	{
		// Writes to user-space dolt system tables (dolt_docs, dolt_ignore,
		// dolt_query_catalog, dolt_tests) all flow through
		// createWriteableSystemTable, which is gated by Permissions_Write.
		// dolt_workspace_<t> and dolt_constraint_violations_<t> are also
		// gated but require a complex setup to populate non-empty rows; they
		// are intentionally not exercised here.
		Name: "Merge permission blocks writes to user-space dolt system tables",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_docs VALUES ('README', '# hello');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_ignore VALUES ('tmp_*', true);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_query_catalog VALUES ('q1', 1, 'count', 'SELECT count(*) FROM test', '');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_tests VALUES ('t1', NULL, 'SELECT 1', 'expected_single_value', '==', '1');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		// dolt_workspace_<t> and dolt_constraint_violations_<t> have distinct
		// per-method writer logic (not the createWriteableSystemTable shared
		// helper), so each writer factory needs its own assertion. Rows must
		// be present for the static-error to surface, so the setup creates
		// real workspace entries and a real constraint violation first.
		// ConflictRootObjectTable.Deleter/Updater are also gated with
		// Permissions_Write but are not exercised here — constructing a
		// root-object conflict (vs a row conflict) needs setup that doesn't
		// exist in the core engine tests. The gate matches the pattern used
		// by the other writers in this case, so a regression on root-object
		// writers would still be caught by code review against this file.
		Name: "Merge permission blocks writes to per-table artifact system tables",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			// Constraint-violation setup: a unique-index conflict produced by
			// a merge with @@dolt_force_transaction_commit so the violation
			// persists. Done first because the merge resets the working set.
			"CREATE TABLE cv (a INT, b INT, UNIQUE INDEX (a));",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial');",
			"CALL DOLT_CHECKOUT('-b', 'side');",
			"INSERT INTO cv VALUES (1, 2);",
			"CALL DOLT_COMMIT('-am', 'cv side');",
			"CALL DOLT_CHECKOUT('main');",
			"INSERT INTO cv VALUES (1, 3);",
			"CALL DOLT_COMMIT('-am', 'cv main');",
			"CALL DOLT_CHECKOUT('side');",
			"SET @@dolt_force_transaction_commit = 1;",
			"CALL DOLT_MERGE('main');", // produces dolt_constraint_violations_cv rows
			// Now create an unstaged change so dolt_workspace_test has rows.
			"INSERT INTO test VALUES (2, 2);",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			// dolt_workspace_<t>.Deleter
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "DELETE FROM dolt_workspace_test WHERE id = 0;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			// dolt_workspace_<t>.Updater
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "UPDATE dolt_workspace_test SET staged = TRUE WHERE id = 0;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			// dolt_constraint_violations_<t>.Deleter (only writer this table has)
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "DELETE FROM dolt_constraint_violations_cv;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		// Effectively read-only system tables: their writers always return a
		// "read-only" error from Insert/Update/Delete, regardless of
		// branch_control. This case pins that behavior so a refactor that
		// accidentally makes them writable would also have to add a proper
		// branch_control gate to pass.
		Name: "Read-only dolt system tables reject writes for merge permission",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:           "testuser",
				Host:           "localhost",
				Query:          "INSERT INTO dolt_branches (name, hash) SELECT 'newbranch', hash FROM dolt_branches WHERE name = 'main';",
				ExpectedErrStr: "the dolt_branches table is read-only; use the dolt_branch stored procedure to edit remotes",
			},
			{
				User:           "testuser",
				Host:           "localhost",
				Query:          "DELETE FROM dolt_branches WHERE name = 'other';",
				ExpectedErrStr: "the dolt_branches table is read-only; use the dolt_branch stored procedure to edit remotes",
			},
			{
				User:           "testuser",
				Host:           "localhost",
				Query:          "INSERT INTO dolt_remotes (name, url, fetch_specs, params) VALUES ('r1', 'http://example.com/r1', '[]', '{}');",
				ExpectedErrStr: "the dolt_remotes table is read-only; use the dolt_remote stored procedure to edit remotes",
			},
		},
	},
	{
		Name: "Merge permission allows merge but blocks other writes",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			// Give testuser merge permission on 'other' branch
			"INSERT INTO dolt_branch_control VALUES ('%', 'other', 'testuser', 'localhost', 'merge');",
			// Add more data on main so other can FF merge
			"INSERT INTO test VALUES (2, 2);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'second commit on main');",
		},
		Assertions: []BranchControlTestAssertion{
			// Verify the merge permission entry is visible in the table
			{
				User:  "testuser",
				Host:  "localhost",
				Query: "SELECT * FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{"%", "other", "testuser", "localhost", "merge"},
				},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			// Merge permission allows reading
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 1}},
			},
			// Merge permission blocks writes
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO test VALUES (3, 3);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "UPDATE test SET v1 = 10 WHERE pk = 1;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "DELETE FROM test WHERE pk = 1;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CREATE TABLE test2 (pk BIGINT PRIMARY KEY);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "DROP TABLE test;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_ADD('-A');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_RESET();",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_CLEAN();",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_REVERT();",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			// Merge permission allows create branch
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('new_branch');",
				Expected: []sql.Row{{0}},
			},
			// DOLT_TAG is AdminOnly
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_TAG('v0');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			// Merge permission allows DOLT_MERGE (FF merge)
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_MERGE('main');",
				Expected: []sql.Row{{doltCommit, 1, 0, "merge successful"}},
			},
			// After merge, the merged data is visible
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			// Merge permission allows DOLT_COMMIT
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_COMMIT('--allow-empty', '-m', 'msg');",
				Expected: []sql.Row{{doltCommit}},
			},
		},
	},
	{
		Name: "Merge permission allows non-fast-forward merge (creates merge commit)",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			// Make a diverging commit on 'other' so a merge from main will be non-fast-forward
			"CALL DOLT_CHECKOUT('other');",
			"INSERT INTO test VALUES (2, 2);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit on other');",
			// Return to main and make another commit so main and other have diverged
			"CALL DOLT_CHECKOUT('main');",
			"INSERT INTO test VALUES (3, 3);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit on main');",
			// Give testuser merge permission on 'other'
			"INSERT INTO dolt_branch_control VALUES ('%', 'other', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_MERGE('main');",
				Expected: []sql.Row{{doltCommit, 0, 0, "merge successful"}},
			},

			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
		},
	},
	{
		// DOLT_CHECKOUT has two forms:
		//   DOLT_CHECKOUT('<branch>') — switches the current session's branch (read-ish)
		//   DOLT_CHECKOUT('<table>')  — restores <table>'s working set from HEAD, discarding
		//                               uncommitted changes (a write to the working set)
		// A user with only read or merge permission on main should be able to switch
		// branches, but should not be able to clear working-set changes on main.
		Name: "Merge permission allows DOLT_CHECKOUT('<branch>') but blocks DOLT_CHECKOUT('<table>')",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			// Dirty working set on main that a checkout-of-table would clear.
			"UPDATE test SET v1 = 2 WHERE pk = 1;",
			// testuser has only merge permission on main.
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			// Switching branches is allowed.
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('main');",
				Expected: []sql.Row{{0, "Switched to branch 'main'"}},
			},
			// Clearing a table's working-set changes is a write — should be rejected.
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_CHECKOUT('test');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		// Same scenario as the merge-permission case above, but with read-only
		// permission. Switching branches should still work; clearing working-set
		// changes on a table should still be rejected.
		Name: "Read permission allows DOLT_CHECKOUT('<branch>') but blocks DOLT_CHECKOUT('<table>')",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			"UPDATE test SET v1 = 2 WHERE pk = 1;",
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'read');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('main');",
				Expected: []sql.Row{{0, "Switched to branch 'main'"}},
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_CHECKOUT('test');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		Name: "Merge permission allows merge with conflicts",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			// Make conflicting changes: both branches modify the same row with different values
			"CALL DOLT_CHECKOUT('other');",
			"UPDATE test SET v1 = 100 WHERE pk = 1;",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit on other');",
			"CALL DOLT_CHECKOUT('main');",
			"UPDATE test SET v1 = 200 WHERE pk = 1;",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit on main');",
			// Give testuser merge permission on 'other'
			"INSERT INTO dolt_branch_control VALUES ('%', 'other', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SET @@dolt_allow_commit_conflicts = 1;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_MERGE('main');",
				Expected: []sql.Row{{"", 0, 1, "conflicts found"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT count(*) FROM dolt_conflicts;",
				Expected: []sql.Row{{int64(1)}},
			},
			// Merge permission lets the user edit conflicted rows via
			// dolt_conflicts_<t> and resolve them.
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "UPDATE dolt_conflicts_test SET our_v1 = 50 WHERE our_pk = 1;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}}},
			},
			// The UPDATE on the conflicts table writes through to the source
			// table.
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT v1 FROM test WHERE pk = 1;",
				Expected: []sql.Row{{int64(50)}},
			},
			// DOLT_CONFLICTS_RESOLVE clears the conflict marker.
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CONFLICTS_RESOLVE('--ours', 'test');",
				Expected: []sql.Row{{0}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT count(*) FROM dolt_conflicts;",
				Expected: []sql.Row{{int64(0)}},
			},
			// And the merge-only user can finalize the merge.
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_COMMIT('-am', 'resolved');",
				Expected: []sql.Row{{doltCommit}},
			},
			// Writes to the source table directly remain rejected — only the
			// dolt_conflicts_<t> path is open to merge-permission callers.
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "UPDATE test SET v1 = 100 WHERE pk = 1;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		Name: "Merge permission allows DELETE from dolt_conflicts_<t> to resolve conflicts",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			"CALL DOLT_CHECKOUT('other');",
			"UPDATE test SET v1 = 100 WHERE pk = 1;",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit on other');",
			"CALL DOLT_CHECKOUT('main');",
			"UPDATE test SET v1 = 200 WHERE pk = 1;",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'commit on main');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'other', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SET @@dolt_allow_commit_conflicts = 1;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_MERGE('main');",
				Expected: []sql.Row{{"", 0, 1, "conflicts found"}},
			},
			// Merge-only user can DELETE the conflict row directly. This keeps
			// "our" values on the underlying table.
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "DELETE FROM dolt_conflicts_test;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT count(*) FROM dolt_conflicts;",
				Expected: []sql.Row{{int64(0)}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT v1 FROM test WHERE pk = 1;",
				Expected: []sql.Row{{int64(100)}},
			},
		},
	},
	{
		Name: "Merge permission does not allow conflicts writes outside an active merge",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'other', 'testuser', 'localhost', 'merge');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			// No merge is in flight, so the merge-only user cannot resolve
			// conflicts via the procedure. (Direct UPDATE/DELETE on
			// dolt_conflicts_<t> match zero rows when there are no conflicts,
			// so they short-circuit before the writer factory's error
			// surfaces — that's the same behavior as a no-op DELETE on a
			// regular table under the existing WritableDoltTable gate.)
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_CONFLICTS_RESOLVE('--ours', 'test');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			// Direct writes to the source table remain rejected.
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO test VALUES (2, 2);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		Name: "Read-only user cannot merge",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			// No merge permission given; testuser is read-only on 'other'
			"INSERT INTO test VALUES (2, 2);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'second commit on main');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			// Can read
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 1}},
			},
			// Cannot write
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO test VALUES (3, 3);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			// Cannot merge without merge permission
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_MERGE('main');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		Name: "Merge permission on specific branch does not apply to other branches",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"REVOKE SUPER ON *.* FROM testuser@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'initial commit');",
			"CALL DOLT_BRANCH('other');",
			"CALL DOLT_BRANCH('third');",
			// Give testuser merge permission only on 'other', not on 'third'
			"INSERT INTO dolt_branch_control VALUES ('%', 'other', 'testuser', 'localhost', 'merge');",
			"INSERT INTO test VALUES (2, 2);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'second commit on main');",
		},
		Assertions: []BranchControlTestAssertion{
			// Merge works on 'other' where testuser has merge permission
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			},
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_MERGE('main');",
				Expected: []sql.Row{{doltCommit, 1, 0, "merge successful"}},
			},
			// Merge fails on 'third' where testuser has no merge permission
			{
				User:     "testuser",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('third');",
				Expected: []sql.Row{{0, "Switched to branch 'third'"}},
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "CALL DOLT_MERGE('main');",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		Name: "Mixed any match operator (single, prefix, postfix)",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('%wy', 'prefix%', '%', '%', 'write');",
			"INSERT INTO dolt_branch_control VALUES ('%wy', 'mask%', '%', '%', 'write');",
			"CREATE TABLE test (pk BIGINT);",
			"CREATE USER testuser@localhost;",
			"GRANT SELECT, INSERT ON *.* TO testuser@localhost;",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:  "root",
				Host:  "localhost",
				Query: "INSERT INTO test VALUES (5);",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO test VALUES (6);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
		},
	},
	{
		Name: "Allow restrictions and supersets",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', '%', '%', 'write');",
			"CREATE USER testuser@localhost;",
			"CREATE USER testuser2@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"GRANT ALL ON *.* TO testuser2@localhost;",
		},
		Assertions: []BranchControlTestAssertion{
			{ // This is a strict subset and should be blocked
				User:        "root",
				Host:        "localhost",
				Query:       "INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', '%', 'write');",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{ // This is a restriction
				User:  "root",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', '%', 'read');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{ // This is a superset
				User:  "root",
				Host:  "localhost",
				Query: "INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser2', '%', 'admin');",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{
				User:  "root",
				Host:  "localhost",
				Query: "DELETE FROM dolt_branch_control WHERE user = 'testuser';",
				Expected: []sql.Row{
					{types.NewOkResult(1)},
				},
			},
			{ // Set to a restriction using UPDATE
				User:  "root",
				Host:  "localhost",
				Query: `UPDATE dolt_branch_control SET user = 'testuser', permissions = 'read' WHERE user = 'testuser2';`,
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{ // Set to a superset using UPDATE
				User:  "root",
				Host:  "localhost",
				Query: "UPDATE dolt_branch_control SET user = 'testuser2', permissions = 'admin' WHERE user = 'testuser';",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{ // Ensure that we still block strict subsets
				User:        "root",
				Host:        "localhost",
				Query:       "UPDATE dolt_branch_control SET permissions = 'write' WHERE user = 'testuser2';",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
		},
	},
	{
		Name: "Read permission does not allow writes through foreign key handling",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"CREATE USER testuser@localhost;",
			"GRANT ALL ON *.* TO testuser@localhost;",
			"CREATE USER testuser2@localhost;",
			"GRANT ALL ON *.* TO testuser2@localhost;",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser', 'localhost', 'read');",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser2', 'localhost', 'write');",
			"CREATE TABLE parent (id BIGINT PRIMARY KEY, v BIGINT);",
			"CREATE TABLE child (id BIGINT PRIMARY KEY, parent_id BIGINT, FOREIGN KEY (parent_id) REFERENCES parent(id) ON DELETE CASCADE ON UPDATE CASCADE);",
			"INSERT INTO parent VALUES (1, 1), (2, 2), (3, 3);",
			"INSERT INTO child VALUES (10, 1), (30, 3);",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_COMMIT('-m', 'setup commit');",
		},
		Assertions: []BranchControlTestAssertion{
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "DELETE FROM parent WHERE id = 2;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "DELETE FROM parent WHERE id = 3;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "UPDATE parent SET id = 100 WHERE id = 1;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO child VALUES (20, 1);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "UPDATE child SET parent_id = 3 WHERE id = 10;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "REPLACE INTO child VALUES (10, 3);",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "INSERT INTO child VALUES (10, 3) ON DUPLICATE KEY UPDATE parent_id = 3;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:        "testuser",
				Host:        "localhost",
				Query:       "DELETE FROM `mydb/main`.parent WHERE id = 2;",
				ExpectedErr: branch_control.ErrIncorrectPermissions,
			},
			{
				User:     "root",
				Host:     "localhost",
				Query:    "SELECT * FROM parent ORDER BY id;",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				User:     "root",
				Host:     "localhost",
				Query:    "SELECT * FROM child ORDER BY id;",
				Expected: []sql.Row{{10, 1}, {30, 3}},
			},
			{
				User:     "root",
				Host:     "localhost",
				Query:    "SELECT * FROM dolt_status;",
				Expected: []sql.Row{},
			},
			{
				User:     "testuser2",
				Host:     "localhost",
				Query:    "DELETE FROM parent WHERE id = 3;",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				User:  "testuser2",
				Host:  "localhost",
				Query: "UPDATE parent SET id = 100 WHERE id = 1;",
				Expected: []sql.Row{
					{types.OkResult{RowsAffected: 1, Info: plan.UpdateInfo{Matched: 1, Updated: 1}}},
				},
			},
			{
				User:     "testuser2",
				Host:     "localhost",
				Query:    "INSERT INTO child VALUES (20, 2);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				User:     "root",
				Host:     "localhost",
				Query:    "SELECT * FROM parent ORDER BY id;",
				Expected: []sql.Row{{2, 2}, {100, 1}},
			},
			{
				User:     "root",
				Host:     "localhost",
				Query:    "SELECT * FROM child ORDER BY id;",
				Expected: []sql.Row{{10, 100}, {20, 2}},
			},
		},
	},
}

// workingSetWriteProcedureCalls are calls of procedures that require branch_control write and a SQL write privilege:
// they change the current branch's working set, delete or overwrite a branch, or set a branch's upstream. They expect a committed table named
// "test" and branches named "other" and "feature".
var workingSetWriteProcedureCalls = []string{
	"CALL DOLT_RESET('--hard');",
	"CALL DOLT_RESET();",
	"CALL DOLT_CLEAN();",
	"CALL DOLT_STASH('push', 'stash1');",
	"CALL DOLT_ADD('-A');",
	"CALL DOLT_RM('test');",
	"CALL DOLT_CHECKOUT('test');",
	"CALL DOLT_CHECKOUT('other', '--', 'test');",
	"CALL DOLT_REVERT('HEAD');",
	"CALL DOLT_CHERRY_PICK('feature');",
	"CALL DOLT_REBASE('-i', 'other');",
	"CALL DOLT_SQUASH_HISTORY();",
	"CALL DOLT_VERIFY_CONSTRAINTS();",
	"CALL DOLT_CONFLICTS_RESOLVE('--ours', 'test');",
	"CALL DOLT_BRANCH('-d', 'other');",
	"CALL DOLT_BRANCH('-D', 'other');",
	"CALL DOLT_BRANCH('-m', 'other', 'renamed');",
	"CALL DOLT_BRANCH('-f', 'other', 'feature');",
	"CALL DOLT_BRANCH('-c', '-f', 'feature', 'other');",
	"CALL DOLT_CHECKOUT('-B', 'other');",
	"CALL DOLT_BRANCH('other', '--set-upstream-to', 'main');",
}

// mergeProcedureCalls are calls gated on branch_control merge, which need a SQL write privilege unless the caller is
// limited to merge.
var mergeProcedureCalls = []string{
	"CALL DOLT_COMMIT('-am', 'commit pending row');",
	"CALL DOLT_COMMIT_ALL('-am', 'commit pending row');",
	"CALL DOLT_MERGE('feature');",
}

// deniedProcedureAssertions returns an assertion that each of |calls| fails for |user|@localhost with |errKind|.
func deniedProcedureAssertions(user string, errKind *errors.Kind, calls []string) []BranchControlTestAssertion {
	assertions := make([]BranchControlTestAssertion, len(calls))
	for i, call := range calls {
		assertions[i] = BranchControlTestAssertion{
			User:        user,
			Host:        "localhost",
			Query:       call,
			ExpectedErr: errKind,
		}
	}
	return assertions
}

// procedureWritePrivilegeSetUp leaves an uncommitted row (2, 2) on main, a committed row (1, 1), a branch "other" at
// the first commit and a branch "feature" with one more commit adding (3, 3).
var procedureWritePrivilegeSetUp = []string{
	"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
	"INSERT INTO test VALUES (1, 1);",
	"CALL DOLT_COMMIT('-Am', 'initial commit');",
	"CALL DOLT_BRANCH('other');",
	"CALL DOLT_CHECKOUT('-b', 'feature');",
	"INSERT INTO test VALUES (3, 3);",
	"CALL DOLT_COMMIT('-am', 'feature commit');",
	"CALL DOLT_CHECKOUT('main');",
	"INSERT INTO test VALUES (2, 2);",
}

var ProcedureWritePrivilegeTests = []BranchControlTest{
	{
		Name: "SELECT and EXECUTE with the default branch_control row cannot call write procedures",
		SetUpScript: append(append([]string{}, procedureWritePrivilegeSetUp...),
			"CREATE USER bob@localhost;",
			"GRANT SELECT, EXECUTE ON mydb.* TO bob@localhost;",
		),
		Assertions: append(append(deniedProcedureAssertions("bob", sql.ErrPrivilegeCheckFailed, append(append([]string{}, workingSetWriteProcedureCalls...), mergeProcedureCalls...)),
			BranchControlTestAssertion{
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			BranchControlTestAssertion{
				Query:    "SELECT name FROM dolt_branches ORDER BY name;",
				Expected: []sql.Row{{"feature"}, {"main"}, {"other"}},
			}),
			// Creating a new branch and switching branches need no SQL write privilege.
			BranchControlTestAssertion{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('bob1');",
				Expected: []sql.Row{{0}},
			},
			BranchControlTestAssertion{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('-b', 'bob2');",
				Expected: []sql.Row{{0, "Switched to branch 'bob2'"}},
			},
			BranchControlTestAssertion{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('main');",
				Expected: []sql.Row{{0, "Switched to branch 'main'"}},
			},
		),
	},
	{
		Name: "ALL on the database can call write procedures",
		SetUpScript: append(append([]string{}, procedureWritePrivilegeSetUp...),
			"CREATE USER alice@localhost;",
			"GRANT ALL ON mydb.* TO alice@localhost;",
		),
		Assertions: []BranchControlTestAssertion{
			{
				User:     "alice",
				Host:     "localhost",
				Query:    "CALL DOLT_ADD('-A');",
				Expected: []sql.Row{{0}},
			},
			{
				User:     "alice",
				Host:     "localhost",
				Query:    "CALL DOLT_RESET('--hard');",
				Expected: []sql.Row{{0}},
			},
			{
				User:     "alice",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('-f', 'other', 'feature');",
				Expected: []sql.Row{{0}},
			},
			{
				User:     "alice",
				Host:     "localhost",
				Query:    "CALL DOLT_BRANCH('-D', 'other');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name: "INSERT on a single table satisfies the write privilege",
		SetUpScript: append(append([]string{}, procedureWritePrivilegeSetUp...),
			"CREATE TABLE other_table (pk BIGINT PRIMARY KEY);",
			"CREATE USER erin@localhost;",
			"GRANT SELECT, EXECUTE ON mydb.* TO erin@localhost;",
			"GRANT INSERT ON mydb.other_table TO erin@localhost;",
		),
		Assertions: []BranchControlTestAssertion{
			{
				User:     "erin",
				Host:     "localhost",
				Query:    "CALL DOLT_RESET('--hard');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name: "write privileges granted through a role count",
		SetUpScript: append(append([]string{}, procedureWritePrivilegeSetUp...),
			"CREATE ROLE writer;",
			"GRANT DELETE ON mydb.* TO writer;",
			"CREATE USER dave@localhost;",
			"GRANT SELECT, EXECUTE ON mydb.* TO dave@localhost;",
		),
		Assertions: []BranchControlTestAssertion{
			{
				User:        "dave",
				Host:        "localhost",
				Query:       "CALL DOLT_ADD('-A');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				Query:    "GRANT writer TO dave@localhost;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				User:     "dave",
				Host:     "localhost",
				Query:    "CALL DOLT_ADD('-A');",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "write privileges on another database do not count",
		SetUpScript: append(append([]string{}, procedureWritePrivilegeSetUp...),
			"CREATE DATABASE otherdb;",
			"CREATE USER carol@localhost;",
			"GRANT SELECT, EXECUTE ON mydb.* TO carol@localhost;",
			"GRANT INSERT, UPDATE, DELETE ON otherdb.* TO carol@localhost;",
		),
		Assertions: []BranchControlTestAssertion{
			{
				User:        "carol",
				Host:        "localhost",
				Query:       "CALL DOLT_RESET('--hard');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
		},
	},
	{
		Name: "dolt_procedures_require_write_privilege disables the SQL write privilege check",
		SetUpScript: append(append([]string{}, procedureWritePrivilegeSetUp...),
			"CREATE USER bob@localhost;",
			"GRANT SELECT, EXECUTE ON mydb.* TO bob@localhost;",
		),
		Assertions: []BranchControlTestAssertion{
			{
				Query:    "SELECT @@GLOBAL.dolt_procedures_require_write_privilege;",
				Expected: []sql.Row{{int8(1)}},
			},
			{
				User:        "bob",
				Host:        "localhost",
				Query:       "CALL DOLT_RESET('--hard');",
				ExpectedErr: sql.ErrPrivilegeCheckFailed,
			},
			{
				Query:    "SET GLOBAL dolt_procedures_require_write_privilege = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				User:     "bob",
				Host:     "localhost",
				Query:    "CALL DOLT_RESET('--hard');",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 1}},
			},
		},
	},
	{
		Name: "an explicit merge row overrides the default row for a merge-only user",
		SetUpScript: append(append([]string{}, procedureWritePrivilegeSetUp...),
			"CALL DOLT_COMMIT('-am', 'commit pending row');",
			"INSERT INTO dolt_branch_control VALUES ('mydb', 'main', 'merger', 'localhost', 'merge');",
			"CREATE USER merger@localhost;",
			"GRANT SELECT, EXECUTE ON mydb.* TO merger@localhost;",
		),
		Assertions: append(append(deniedProcedureAssertions("merger", branch_control.ErrIncorrectPermissions, []string{
			"CALL DOLT_RESET('--hard', 'HEAD~1');",
		}),
			BranchControlTestAssertion{
				User:     "merger",
				Host:     "localhost",
				Query:    "CALL DOLT_MERGE('feature');",
				Expected: []sql.Row{{doltCommit, 0, 0, "merge successful"}},
			},
			BranchControlTestAssertion{
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			// The default row gives merger write on other branches, which needs a SQL write privilege.
			BranchControlTestAssertion{
				User:     "merger",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('other');",
				Expected: []sql.Row{{0, "Switched to branch 'other'"}},
			}),
			deniedProcedureAssertions("merger", sql.ErrPrivilegeCheckFailed, []string{
				"CALL DOLT_MERGE('feature');",
				"CALL DOLT_COMMIT('--allow-empty', '-m', 'empty');",
			})...),
	},
	{
		Name: "merge-only user can merge and commit without a SQL write privilege",
		SetUpScript: []string{
			"DELETE FROM dolt_branch_control WHERE user = '%';",
			"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'merger', 'localhost', 'merge');",
			"INSERT INTO dolt_branch_control VALUES ('%', 'feature/%', 'merger', 'localhost', 'write');",
			"CREATE USER merger@localhost;",
			"GRANT SELECT, EXECUTE ON mydb.* TO merger@localhost;",
			"CREATE TABLE test (pk BIGINT PRIMARY KEY, v1 BIGINT);",
			"INSERT INTO test VALUES (1, 1);",
			"CALL DOLT_COMMIT('-Am', 'initial commit');",
			"CALL DOLT_CHECKOUT('-b', 'feature/conflict');",
			"UPDATE test SET v1 = 100 WHERE pk = 1;",
			"CALL DOLT_COMMIT('-am', 'conflicting commit');",
			"CALL DOLT_CHECKOUT('main');",
			"CALL DOLT_CHECKOUT('-b', 'feature/other');",
			"UPDATE test SET v1 = 300 WHERE pk = 1;",
			"CALL DOLT_COMMIT('-am', 'other conflicting commit');",
			"CALL DOLT_CHECKOUT('main');",
			"UPDATE test SET v1 = 200 WHERE pk = 1;",
			"CALL DOLT_COMMIT('-am', 'main commit');",
			"CALL DOLT_CHECKOUT('-b', 'feature/ff');",
			"INSERT INTO test VALUES (2, 2);",
			"CALL DOLT_COMMIT('-am', 'ff commit');",
			"CALL DOLT_CHECKOUT('main');",
		},
		Assertions: append(append(deniedProcedureAssertions("merger", branch_control.ErrIncorrectPermissions, []string{
			"CALL DOLT_RESET('--hard');",
			"CALL DOLT_CLEAN();",
			"CALL DOLT_STASH('push', 'stash1');",
			"CALL DOLT_ADD('-A');",
			"CALL DOLT_CONFLICTS_RESOLVE('--ours', 'test');",
		}),
			BranchControlTestAssertion{
				User:     "merger",
				Host:     "localhost",
				Query:    "CALL DOLT_MERGE('feature/ff');",
				Expected: []sql.Row{{doltCommit, 1, 0, "merge successful"}},
			},
			BranchControlTestAssertion{
				User:     "merger",
				Host:     "localhost",
				Query:    "SET @@dolt_allow_commit_conflicts = 1;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			BranchControlTestAssertion{
				User:     "merger",
				Host:     "localhost",
				Query:    "CALL DOLT_MERGE('feature/conflict');",
				Expected: []sql.Row{{"", 0, 1, "conflicts found"}},
			},
			BranchControlTestAssertion{
				User:     "merger",
				Host:     "localhost",
				Query:    "CALL DOLT_CONFLICTS_RESOLVE('--ours', 'test');",
				Expected: []sql.Row{{0}},
			},
			BranchControlTestAssertion{
				User:     "merger",
				Host:     "localhost",
				Query:    "CALL DOLT_COMMIT('-am', 'resolved');",
				Expected: []sql.Row{{doltCommit}},
			},
			BranchControlTestAssertion{
				Query:    "SELECT * FROM test ORDER BY pk;",
				Expected: []sql.Row{{1, 200}, {2, 2}},
			},
			// Write on feature/% without a SQL write privilege grants nothing, including merge and commit.
			BranchControlTestAssertion{
				User:     "merger",
				Host:     "localhost",
				Query:    "CALL DOLT_CHECKOUT('feature/other');",
				Expected: []sql.Row{{0, "Switched to branch 'feature/other'"}},
			}),
			deniedProcedureAssertions("merger", sql.ErrPrivilegeCheckFailed, []string{
				"CALL DOLT_RESET('--hard');",
				"CALL DOLT_BRANCH('-d', 'feature/ff');",
				"CALL DOLT_MERGE('main');",
				"CALL DOLT_COMMIT('--allow-empty', '-m', 'empty');",
			})...),
	},
}

type databaseChangeRecordingSession struct {
	sql.Session
	changes []string
}

func (s *databaseChangeRecordingSession) SetCurrentDatabase(name string) {
	s.changes = append(s.changes, name)
	s.Session.SetCurrentDatabase(name)
}

func TestDoltCommitAllChecksEveryBranch(t *testing.T) {
	for _, query := range []string{
		"CALL dolt_commit_all('-am', 'denied')",
		"CALL dolt_commit('-am', 'denied')",
		"COMMIT",
	} {
		t.Run(query, func(t *testing.T) {
			harness := newDoltHarness(t)
			defer harness.Close()
			engine, err := harness.NewEngine(t)
			require.NoError(t, err)
			defer engine.Close()
			ctx := enginetest.NewContext(harness)
			ctx.WithClient(sql.Client{
				User:    "root",
				Address: "localhost",
			})
			engine.EngineAnalyzer().Catalog.MySQLDb.AddRootAccount()
			engine.EngineAnalyzer().Catalog.MySQLDb.SetPersister(&mysql_db.NoopPersister{})
			for _, query := range append(append([]string{}, TestUserSetUpScripts...),
				"INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'merge')",
				"SET autocommit = 0",
				"INSERT INTO test VALUES (2, 2)",
				"INSERT INTO `mydb/other`.test VALUES (3, 3)") {
				enginetest.RunQueryWithContext(t, engine, harness, ctx, query)
			}
			ctx = ctx.WithClient(sql.Client{
				User:    "testuser",
				Address: "localhost",
			})
			enginetest.RunQueryWithContext(t, engine, harness, ctx, "SET @@dolt_multi_branch_commit=1")
			enginetest.RunQueryWithContext(t, engine, harness, ctx, "SET @@dolt_transaction_commit=1")
			sess := dsess.DSessFromSess(ctx.Session)
			recorder := &databaseChangeRecordingSession{
				Session: sess.Session,
			}
			sess.Session = recorder
			enginetest.AssertErrWithCtx(t, engine, harness, ctx, query, nil, branch_control.ErrIncorrectPermissions)
			require.Empty(t, recorder.changes, "permission checks must not switch databases, even temporarily")
			enginetest.TestQueryWithContext(t, ctx, engine, harness, "SELECT database()", []sql.Row{
				{"mydb"},
			}, nil, nil, nil)
			ctx = ctx.WithClient(sql.Client{
				User:    "root",
				Address: "localhost",
			})
			for _, dbName := range []string{
				"mydb",
				"mydb/other",
			} {
				enginetest.TestQueryWithContext(t, ctx, engine, harness, "SELECT * FROM `"+dbName+"`.test AS OF 'HEAD'", []sql.Row{
					{1, 1},
				}, nil, nil, nil)
			}
			enginetest.RunQueryWithContext(t, engine, harness, ctx, query)
			require.Empty(t, recorder.changes, "successful batch preparation must not switch databases")
			enginetest.TestQueryWithContext(t, ctx, engine, harness, "SELECT * FROM test AS OF 'HEAD'", []sql.Row{
				{1, 1},
				{2, 2},
			}, nil, nil, nil)
			enginetest.TestQueryWithContext(t, ctx, engine, harness, "SELECT * FROM `mydb/other`.test AS OF 'HEAD'", []sql.Row{
				{1, 1},
				{3, 3},
			}, nil, nil, nil)
		})
	}
}

func TestBranchControl(t *testing.T) {
	runBranchControlTests(t, BranchControlTests)
}

func TestProcedureWritePrivileges(t *testing.T) {
	runBranchControlTests(t, ProcedureWritePrivilegeTests)
}

func runBranchControlTests(t *testing.T, tests []BranchControlTest) {
	for _, test := range tests {
		harness := newDoltHarness(t)
		defer harness.Close()
		t.Run(test.Name, func(t *testing.T) {
			engine, err := harness.NewEngine(t)
			require.NoError(t, err)
			defer engine.Close()

			ctx := enginetest.NewContext(harness)
			ctx.WithClient(sql.Client{
				User:    "root",
				Address: "localhost",
			})
			engine.EngineAnalyzer().Catalog.MySQLDb.AddRootAccount()
			engine.EngineAnalyzer().Catalog.MySQLDb.SetPersister(&mysql_db.NoopPersister{})

			for _, statement := range test.SetUpScript {
				enginetest.RunQueryWithContext(t, engine, harness, ctx, statement)
			}

			for _, assertion := range test.Assertions {
				user := assertion.User
				host := assertion.Host
				if user == "" {
					user = "root"
				}
				if host == "" {
					host = "localhost"
				}
				ctx = ctx.WithClient(sql.Client{
					User:    user,
					Address: host,
				})

				if assertion.ExpectedErr != nil {
					t.Run(assertion.Query, func(t *testing.T) {
						enginetest.AssertErrWithCtx(t, engine, harness, ctx, assertion.Query, nil, assertion.ExpectedErr)
					})
				} else if assertion.ExpectedErrStr != "" {
					t.Run(assertion.Query, func(t *testing.T) {
						enginetest.AssertErrWithCtx(t, engine, harness, ctx, assertion.Query, nil, nil, assertion.ExpectedErrStr)
					})
				} else {
					t.Run(assertion.Query, func(t *testing.T) {
						enginetest.TestQueryWithContext(t, ctx, engine, harness, assertion.Query, assertion.Expected, nil, nil, nil)
					})
				}
			}
		})
	}
}

func TestBranchControlBlocks(t *testing.T) {
	for _, test := range BranchControlBlockTests {
		t.Run(test.Name, func(t *testing.T) {
			if test.SkipMessage != "" {
				t.Skip(test.SkipMessage)
			}

			harness := newDoltHarness(t)
			defer harness.Close()

			engine, err := harness.NewEngine(t)
			require.NoError(t, err)
			defer engine.Close()

			rootCtx := enginetest.NewContext(harness)
			rootCtx.WithClient(sql.Client{
				User:    "root",
				Address: "localhost",
			})
			engine.EngineAnalyzer().Catalog.MySQLDb.AddRootAccount()
			engine.EngineAnalyzer().Catalog.MySQLDb.SetPersister(&mysql_db.NoopPersister{})

			for _, statement := range append(TestUserSetUpScripts, test.SetUpScript...) {
				enginetest.RunQueryWithContext(t, engine, harness, rootCtx, statement)
			}

			userCtx := enginetest.NewContextWithClient(harness, sql.Client{
				User:    "testuser",
				Address: "localhost",
			})
			enginetest.AssertErrWithCtx(t, engine, harness, userCtx, test.Query, nil, test.ExpectedErr)

			addUserQuery := "INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'write'), ('%', 'other', 'testuser', 'localhost', 'write');"
			addUserQueryResults := []sql.Row{{types.NewOkResult(2)}}
			enginetest.TestQueryWithContext(t, rootCtx, engine, harness, addUserQuery, addUserQueryResults, nil, nil, nil)

			_, iter, _, err := engine.Query(userCtx, test.Query)
			if err == nil {
				_, err = sql.RowIterToRows(userCtx, iter)
			}
			assert.NoError(t, err)
		})
	}

	// These tests are run with permission on main but not other
	for _, test := range BranchControlOtherDbBlockTests {
		t.Run("OtherDB_"+test.Name, func(t *testing.T) {
			if test.SkipMessage != "" {
				t.Skip(test.SkipMessage)
			}

			harness := newDoltHarness(t)
			defer harness.Close()

			engine, err := harness.NewEngine(t)
			require.NoError(t, err)
			defer engine.Close()

			rootCtx := enginetest.NewContext(harness)
			rootCtx.WithClient(sql.Client{
				User:    "root",
				Address: "localhost",
			})
			engine.EngineAnalyzer().Catalog.MySQLDb.AddRootAccount()
			engine.EngineAnalyzer().Catalog.MySQLDb.SetPersister(&mysql_db.NoopPersister{})

			for _, statement := range append(TestUserSetUpScripts, test.SetUpScript...) {
				enginetest.RunQueryWithContext(t, engine, harness, rootCtx, statement)
			}

			addUserQuery := "INSERT INTO dolt_branch_control VALUES ('%', 'main', 'testuser', 'localhost', 'write');"
			addUserQueryResults := []sql.Row{{types.NewOkResult(1)}}
			enginetest.TestQueryWithContext(t, rootCtx, engine, harness, addUserQuery, addUserQueryResults, nil, nil, nil)

			userCtx := enginetest.NewContextWithClient(harness, sql.Client{
				User:    "testuser",
				Address: "localhost",
			})
			enginetest.AssertErrWithCtx(t, engine, harness, userCtx, test.Query, nil, test.ExpectedErr)

			addUserQuery = "INSERT INTO dolt_branch_control VALUES ('%', 'other', 'testuser', 'localhost', 'write');"
			addUserQueryResults = []sql.Row{{types.NewOkResult(1)}}
			enginetest.TestQueryWithContext(t, rootCtx, engine, harness, addUserQuery, addUserQueryResults, nil, nil, nil)

			_, iter, _, err := engine.Query(userCtx, test.Query)
			if err == nil {
				_, err = sql.RowIterToRows(userCtx, iter)
			}
			assert.NoError(t, err)
		})
	}
}

// TestInformationSchemaDoesNotBypassBranchControl is a regression
// test for a cache pollution bug where a SELECT against
// information_schema in a fresh user session would let the next write
// in that session bypass branch_control.
//
// The root cause was that a select against information_Schema.columns
// or tables would DoltDatabaseProvider.AllDatabases and would
// populate the session cache with sqle.DoltTable instances that
// embedded the wrong Database instance (non revision-scoped). This
// was fixed by rebinding Table values to the correct Database
// instance anytime we pull them out of the cache.
//
// The setup must run in a separate session from the writer's session
// so that the table cache is genuinely cold when the writer queries
// information_schema. Otherwise the SetUpScript's CREATE TABLE warms
// the cache with the revisioned db and the pollution path is never
// exercised.  TestBranchControl shares a session between setup and
// assertions, so this test doesn't fit that harness.
func TestInformationSchemaDoesNotBypassBranchControl(t *testing.T) {
	harness := newDoltHarness(t)
	defer harness.Close()

	engine, err := harness.NewEngine(t)
	require.NoError(t, err)
	defer engine.Close()

	rootCtx := enginetest.NewContext(harness)
	rootCtx.WithClient(sql.Client{User: "root", Address: "localhost"})
	engine.EngineAnalyzer().Catalog.MySQLDb.AddRootAccount()
	engine.EngineAnalyzer().Catalog.MySQLDb.SetPersister(&mysql_db.NoopPersister{})

	setup := []string{
		"DELETE FROM dolt_branch_control WHERE user = '%';",
		"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
		"CREATE USER testuser@localhost;",
		"GRANT SELECT, INSERT, UPDATE, DELETE ON *.* TO testuser@localhost;",
		"CREATE TABLE vals (id INT PRIMARY KEY, val INT);",
	}
	for _, q := range setup {
		enginetest.RunQueryWithContext(t, engine, harness, rootCtx, q)
	}

	// Cases differ only in which information_schema table primes the cache;
	// both produce the same un-revisioned WritableDoltTable for `vals` in
	// the session cache. Each case gets its own fresh writer session so
	// nothing pre-warms the cache with a revisioned db.
	cases := []struct {
		name      string
		readQuery string
	}{
		{"information_schema.columns", "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = 'mydb' AND table_name = 'vals';"},
		{"information_schema.tables", "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'mydb' AND table_name = 'vals';"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			userCtx := enginetest.NewContextWithClient(harness, sql.Client{
				User:    "testuser",
				Address: "localhost",
			})

			// Read first to make the cache pollution happen.
			_, iter, _, err := engine.Query(userCtx, c.readQuery)
			require.NoError(t, err)
			_, err = sql.RowIterToRows(userCtx, iter)
			require.NoError(t, err)

			// Pre-fix the first write silently succeeded.
			enginetest.AssertErrWithCtx(t, engine, harness, userCtx,
				"INSERT INTO vals VALUES (1, 1);", nil, branch_control.ErrIncorrectPermissions)
			// Control: the second write at the (now-changed) root would
			// have been caught even pre-fix. Asserting it pins behavior
			// against future regressions that flip the polarity.
			enginetest.AssertErrWithCtx(t, engine, harness, userCtx,
				"INSERT INTO vals VALUES (2, 2);", nil, branch_control.ErrIncorrectPermissions)
		})
	}
}

// TestBranchControlForeignKeyIndexNotLeaked verifies that a user without write permission cannot leave behind the index
// that ALTER TABLE ... ADD FOREIGN KEY creates before it adds the foreign key itself. The statement fails either way, but
// inside an explicit transaction the index used to remain in the working set and was persisted on COMMIT.
func TestBranchControlForeignKeyIndexNotLeaked(t *testing.T) {
	harness := newDoltHarness(t)
	defer harness.Close()

	engine, err := harness.NewEngine(t)
	require.NoError(t, err)
	defer engine.Close()

	rootCtx := enginetest.NewContext(harness)
	rootCtx.WithClient(sql.Client{User: "root", Address: "localhost"})
	engine.EngineAnalyzer().Catalog.MySQLDb.AddRootAccount()
	engine.EngineAnalyzer().Catalog.MySQLDb.SetPersister(&mysql_db.NoopPersister{})

	for _, q := range []string{
		"DELETE FROM dolt_branch_control WHERE user = '%';",
		"INSERT INTO dolt_branch_control VALUES ('%', '%', 'root', 'localhost', 'admin');",
		"INSERT INTO dolt_branch_control VALUES ('%', '%', 'testuser', 'localhost', 'read');",
		"CREATE USER testuser@localhost;",
		"GRANT ALL ON *.* TO testuser@localhost;",
		"CREATE TABLE p (id BIGINT PRIMARY KEY);",
		"CREATE TABLE c (id BIGINT PRIMARY KEY, pid BIGINT);",
		"CALL DOLT_ADD('-A');",
		"CALL DOLT_COMMIT('-m', 'setup commit');",
	} {
		enginetest.RunQueryWithContext(t, engine, harness, rootCtx, q)
	}

	userCtx := enginetest.NewContextWithClient(harness, sql.Client{User: "testuser", Address: "localhost"})
	enginetest.RunQueryWithContext(t, engine, harness, userCtx, "BEGIN;")
	enginetest.AssertErrWithCtx(t, engine, harness, userCtx,
		"ALTER TABLE c ADD CONSTRAINT fkx FOREIGN KEY (pid) REFERENCES p(id);", nil, branch_control.ErrIncorrectPermissions)
	enginetest.RunQueryWithContext(t, engine, harness, userCtx, "COMMIT;")

	enginetest.TestQueryWithContext(t, rootCtx, engine, harness,
		"SELECT index_name FROM information_schema.statistics WHERE table_schema = 'mydb' AND table_name = 'c';",
		[]sql.Row{{"PRIMARY"}}, nil, nil, nil)
	enginetest.TestQueryWithContext(t, rootCtx, engine, harness, "SELECT * FROM dolt_status;", []sql.Row{}, nil, nil, nil)
}
