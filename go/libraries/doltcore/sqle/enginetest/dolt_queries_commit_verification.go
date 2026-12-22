// Copyright 2025 Dolthub, Inc.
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
	"regexp"

	"github.com/dolthub/go-mysql-server/enginetest/queries"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
	"github.com/dolthub/go-mysql-server/testutils"

	"github.com/dolthub/dolt/go/store/hash"
)

// commitHashValidator validates commit hash format (32 character hex)
type commitHashValidator struct{}

var _ testutils.CustomValueValidator = &commitHashValidator{}

func (chv *commitHashValidator) Validate(val interface{}) (bool, error) {
	h, ok := val.(string)
	if !ok {
		return false, nil
	}

	_, ok = hash.MaybeParse(h)
	return ok, nil
}

// successfulRebaseMessageValidator validates successful rebase message format
type successfulRebaseMessageValidator struct{}

var _ testutils.CustomValueValidator = &successfulRebaseMessageValidator{}
var successfulRebaseRegex = regexp.MustCompile(`^Successfully rebased.*`)

func (srmv *successfulRebaseMessageValidator) Validate(val interface{}) (bool, error) {
	message, ok := val.(string)
	if !ok {
		return false, nil
	}
	return successfulRebaseRegex.MatchString(message), nil
}

var commitHash = &commitHashValidator{}
var successfulRebaseMessage = &successfulRebaseMessageValidator{}

var DoltCommitVerificationScripts = []queries.ScriptTest{
	{
		Name: "test verification system variables exist and have correct defaults",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "SHOW GLOBAL VARIABLES LIKE 'dolt_commit_verification_groups'",
				Expected: []sql.Row{
					{"dolt_commit_verification_groups", ""},
				},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "test verification system variables can be set",
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "SET GLOBAL dolt_commit_verification_groups = '*'",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "SHOW GLOBAL VARIABLES LIKE 'dolt_commit_verification_groups'",
				Expected: []sql.Row{
					{"dolt_commit_verification_groups", "*"},
				},
			},
			{
				Query:    "SET GLOBAL dolt_commit_verification_groups = 'unit,integration'",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "SHOW GLOBAL VARIABLES LIKE 'dolt_commit_verification_groups'",
				Expected: []sql.Row{
					{"dolt_commit_verification_groups", "unit,integration"},
				},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit verification enabled - all tests pass",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com'), (2, 'Bob', 'bob@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_count', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '2'), " +
				"('test_alice_exists', 'unit', 'SELECT COUNT(*) FROM users WHERE name = \"Alice\"', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query: "CALL dolt_commit('-m', 'Commit with passing tests')",
				ExpectedColumns: sql.Schema{
					{Name: "hash", Type: types.LongText, Nullable: false},
				},
				Expected: []sql.Row{{commitHash}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit verification enabled - tests fail, commit aborted",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com'), (2, 'Bob', 'bob@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_count', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '2'), " +
				"('test_will_fail', 'integration', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '999')",
			"CALL dolt_add('.')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-m', 'Commit that should fail verification')",
				ExpectedErrStr: "commit verification failed: test_will_fail (Assertion failed: expected_single_value equal to 999, got 2)",
			},
			{
				Query:    "CALL dolt_commit('--skip-verification','-m', 'skip verification')",
				Expected: []sql.Row{{commitHash}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit with test verification - specific test groups",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = 'unit'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com'), (2, 'Bob', 'bob@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_count', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '2'), " +
				"('test_will_fail', 'integration', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '999')",
			"CALL dolt_add('.')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_commit('-m', 'Commit with unit tests only')",
				Expected: []sql.Row{{commitHash}},
			},
			{
				Query:            "SET GLOBAL dolt_commit_verification_groups = 'integration'",
				SkipResultsCheck: true,
			},
			{
				Query:          "CALL dolt_commit('--allow-empty', '--amend', '-m', 'fail please')",
				ExpectedErrStr: "commit verification failed: test_will_fail (Assertion failed: expected_single_value equal to 999, got 2)",
			},
			{
				Query:    "CALL dolt_commit('--allow-empty', '--amend', '--skip-verification', '-m', 'skip the tests')",
				Expected: []sql.Row{{commitHash}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "cherry-pick with test verification enabled - test pass, then test fails",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_user_count_update', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'add test')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"UPDATE dolt_tests SET assertion_value = '2' WHERE test_name = 'test_user_count_update'",
			"CALL dolt_add('.')",
			"call dolt_commit_hash_out(@commit_1_hash,'--skip-verification', '-m', 'Add Bob and update test')",
			"INSERT INTO users VALUES (3, 'Charlie', 'chuck@exampl.com')",
			"CALL dolt_add('.')",
			"call dolt_commit_hash_out(@commit_2_hash,'--skip-verification', '-m', 'Add Charlie')",
			"CALL dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// Verify that tests _can_ pass by cherry-picking the first commit, which adds Bob and updates the test to expect 2 users.
				Query:    "CALL dolt_cherry_pick(@commit_1_hash)",
				Expected: []sql.Row{{commitHash, int64(0), int64(0), int64(0)}},
			},
			{
				Query:          "CALL dolt_cherry_pick(@commit_2_hash)",
				ExpectedErrStr: "commit verification failed: test_user_count_update (Assertion failed: expected_single_value equal to 2, got 3)",
			},
			{
				// users table is staged (merged content with charlie added is preserved)
				Query:    "SELECT staged FROM dolt_status WHERE table_name = 'users'",
				Expected: []sql.Row{{uint64(1)}},
			},
			{
				// --abort restores clean state, with Bob in the table (from first cherry-pick).
				Query:            "CALL dolt_cherry_pick('--abort')",
				SkipResultsCheck: true,
			},
			{
				Query:    "SELECT COUNT(*) FROM users",
				Expected: []sql.Row{{int64(2)}},
			},
			{},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "cherry-pick with test verification enabled - tests fail, leaves dirty state",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_count', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('-m', 'Initial commit')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"CALL dolt_add('.')",
			"call dolt_commit_hash_out(@commit_hash,'--skip-verification', '-m', 'Add Bob but dont update test')",
			"CALL dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// Verification fails; returns specific error, dirty state preserved via explicit CommitTransaction
				Query:          "CALL dolt_cherry_pick(@commit_hash)",
				ExpectedErrStr: "commit verification failed: test_users_count (Assertion failed: expected_single_value equal to 1, got 2)",
			},
			{
				// users table should be staged (cherry-pick changes are preserved by the committed transaction)
				Query:    "SELECT staged FROM dolt_status WHERE table_name = 'users'",
				Expected: []sql.Row{{uint64(1)}},
			},
			{
				// --continue without fixing still fails with specific error, dirty state preserved
				Query:          "CALL dolt_cherry_pick('--continue')",
				ExpectedErrStr: "commit verification failed: test_users_count (Assertion failed: expected_single_value equal to 1, got 2)",
			},
			{
				// Abort restores clean state
				Query:            "CALL dolt_cherry_pick('--abort')",
				SkipResultsCheck: true,
			},
			{
				// After abort, workspace is clean
				Query:    "SELECT COUNT(*) FROM dolt_status",
				Expected: []sql.Row{{int64(0)}},
			},
			{
				// Now cherry-pick succeeds with --skip-verification
				Query:    "CALL dolt_cherry_pick('--skip-verification', @commit_hash)",
				Expected: []sql.Row{{commitHash, int64(0), int64(0), int64(0)}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "cherry-pick with test verification enabled - fix data and --continue succeeds",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_count', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('-m', 'Initial commit')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"CALL dolt_add('.')",
			"call dolt_commit_hash_out(@commit_hash,'--skip-verification', '-m', 'Add Bob but dont update test')",
			"CALL dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// Verification fails; returns specific error, dirty state preserved via explicit CommitTransaction
				Query:          "CALL dolt_cherry_pick(@commit_hash)",
				ExpectedErrStr: "commit verification failed: test_users_count (Assertion failed: expected_single_value equal to 1, got 2)",
			},
			{
				// Fix the test to match the new row count and stage
				Query:            "UPDATE dolt_tests SET assertion_value = '2' WHERE test_name = 'test_users_count'",
				SkipResultsCheck: true,
			},
			{
				Query:            "CALL dolt_add('.')",
				SkipResultsCheck: true,
			},
			{
				// --continue now passes verification and creates the commit
				Query:    "CALL dolt_cherry_pick('--continue')",
				Expected: []sql.Row{{commitHash, int64(0), int64(0), int64(0)}},
			},
			{
				// Workspace is clean after successful --continue
				Query:    "SELECT COUNT(*) FROM dolt_status",
				Expected: []sql.Row{{int64(0)}},
			},
			{
				// Both users are present
				Query:    "SELECT COUNT(*) FROM users",
				Expected: []sql.Row{{int64(2)}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "rebase with test verification enabled - tests pass",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_count', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('-m', 'Initial commit')",
			"DELETE FROM users where id = 1",
			"INSERT INTO users VALUES (1, 'Zed', 'zed@example.com')",
			"CALL dolt_commit('-am', 'drop Alice, add Zed')", // tests still pass here.
			"CALL dolt_checkout('-b', 'feature', 'HEAD~1')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"UPDATE dolt_tests SET assertion_value = '2' WHERE test_name = 'test_users_count'",
			"CALL dolt_add('.')",
			"CALL dolt_commit('-m', 'Add Bob and update test')",
			"INSERT INTO users VALUES (3, 'Charlie', 'charlie@example.com')",
			"UPDATE dolt_tests SET assertion_value = '3' WHERE test_name = 'test_users_count'",
			"CALL dolt_add('.')",
			"CALL dolt_commit('-m', 'Add Charlie, update test')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_rebase('main')",
				Expected: []sql.Row{{int64(0), successfulRebaseMessage}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},

	{
		Name: "rebase with test verification enabled - tests fail, aborted",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_count', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('-m', 'Initial commit')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"UPDATE dolt_tests SET assertion_value = '2' WHERE test_name = 'test_users_count'",
			"CALL dolt_add('.')",
			"CALL dolt_commit('-m', 'Add Bob but dont update test')",
			"CALL dolt_checkout('main')",
			"INSERT INTO users VALUES (3, 'Charlie', 'charlie@example.com')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Charlie')", // this will trip the existing test.
			"CALL dolt_checkout('feature')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_rebase('main')",
				ExpectedErrStr: "commit verification failed: test_users_count (Assertion failed: expected_single_value equal to 2, got 3)",
			},
			{
				Query:    "CALL dolt_rebase('--abort')",
				Expected: []sql.Row{{0, "Interactive rebase aborted"}},
			},
			{
				Query:    "CALL dolt_rebase('--skip-verification', 'main')",
				Expected: []sql.Row{{int64(0), successfulRebaseMessage}},
			},
			{
				Query: "select * from dolt_test_run('*')",
				Expected: []sql.Row{
					{"test_users_count", "unit", "SELECT COUNT(*) FROM users", "FAIL", "Assertion failed: expected_single_value equal to 2, got 3"},
				},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "interactive rebase with --skip-verification flag should persist across continue operations",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_count', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Initial commit')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Bob but dont update test')", // This will cause test to fail
			"INSERT INTO users VALUES (3, 'Charlie', 'charlie@example.com')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Charlie')",
			"CALL dolt_checkout('main')",
			"INSERT INTO users VALUES (4, 'David', 'david@example.com')", // Add a commit to main to create divergence
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add David on main')",
			"CALL dolt_checkout('feature')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_rebase('--interactive', '--skip-verification', 'main')",
				Expected: []sql.Row{{0, "interactive rebase started on branch dolt_rebase_feature; adjust the rebase plan in the dolt_rebase table, then continue rebasing by calling dolt_rebase('--continue')"}},
			},
			{
				Query:    "CALL dolt_rebase('--continue')", // This should NOT require --skip-verification flag but should still skip tests
				Expected: []sql.Row{{int64(0), successfulRebaseMessage}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "test verification with no dolt_tests errors",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"CALL dolt_add('.')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-m', 'Commit without dolt_tests table')",
				ExpectedErrStr: "failed to run dolt_test_run for group *: could not find tests for argument: *",
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "test verification with mixed test groups - only specified groups run",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = 'unit'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com'), (2, 'Bob', 'bob@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_unit', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '2'), " +
				"('test_users_integration', 'integration', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '999')",
			"CALL dolt_add('.')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_commit('-m', 'Commit with unit tests only - should pass')",
				Expected: []sql.Row{{commitHash}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "test verification error message includes test details",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com'), (2, 'Bob', 'bob@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_specific_failure', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '999')",
			"CALL dolt_add('.')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-m', 'Commit with specific test failure')",
				ExpectedErrStr: "commit verification failed: test_specific_failure (Assertion failed: expected_single_value equal to 999, got 2)",
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "merge with test verification enabled - tests pass",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_alice_exists', 'unit', 'SELECT COUNT(*) FROM users WHERE name = \"Alice\"', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('-m', 'Initial commit')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_bob_exists', 'unit', 'SELECT COUNT(*) FROM users WHERE name = \"Bob\"', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Bob')",
			"CALL dolt_checkout('main')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_merge('feature')",
				Expected: []sql.Row{{commitHash, int64(1), int64(0), "merge successful"}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "merge with test verification enabled - tests fail, leaves dirty state",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_will_fail', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '999')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Initial commit with failing test')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Bob')",
			"CALL dolt_checkout('main')",
			"INSERT INTO users VALUES (3, 'Charlie', 'charlie@example.com')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Charlie to force non-FF merge')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// Verification fails; returns verification failure in message field with no SQL error
				// so dirty merge state is preserved (transaction commits).
				Query:    "CALL dolt_merge('feature')",
				Expected: []sql.Row{{"", int64(0), int64(0), "commit verification failed: test_will_fail (Assertion failed: expected_single_value equal to 999, got 3)"}},
			},
			{
				// users table is staged (merged content with Bob added is preserved)
				Query:    "SELECT staged FROM dolt_status WHERE table_name = 'users'",
				Expected: []sql.Row{{uint64(1)}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "merge with test verification enabled - fix data and dolt_commit succeeds",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_users_count', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '1')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('-m', 'Initial commit')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Bob but dont update test')",
			"CALL dolt_checkout('main')",
			"INSERT INTO users VALUES (3, 'Charlie', 'charlie@example.com')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Charlie to force non-FF merge')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				// Verification fails; returns verification failure in message field with no SQL error
				// so dirty merge state is preserved (transaction commits).
				Query:    "CALL dolt_merge('feature')",
				Expected: []sql.Row{{"", int64(0), int64(0), "commit verification failed: test_users_count (Assertion failed: expected_single_value equal to 1, got 3)"}},
			},
			{
				// dolt_commit without fixing still fails with verification error; dirty state still preserved
				Query:          "CALL dolt_commit('-m', 'Complete merge without fixing')",
				ExpectedErrStr: "commit verification failed: test_users_count (Assertion failed: expected_single_value equal to 1, got 3)",
			},
			{
				// users table is still staged (dirty state was not lost by the failed dolt_commit)
				Query:    "SELECT staged FROM dolt_status WHERE table_name = 'users'",
				Expected: []sql.Row{{uint64(1)}},
			},
			{
				// Fix the test expectation to match the merged user count
				Query:            "UPDATE dolt_tests SET assertion_value = '3' WHERE test_name = 'test_users_count'",
				SkipResultsCheck: true,
			},
			{
				Query:            "CALL dolt_add('.')",
				SkipResultsCheck: true,
			},
			{
				// Now dolt_commit succeeds and creates a merge commit
				Query:    "CALL dolt_commit('-m', 'Complete merge after fixing test')",
				Expected: []sql.Row{{commitHash}},
			},
			{
				// Workspace is clean after successful merge commit
				Query:    "SELECT COUNT(*) FROM dolt_status",
				Expected: []sql.Row{{int64(0)}},
			},
			{
				// All three users are present after merge
				Query:    "SELECT COUNT(*) FROM users",
				Expected: []sql.Row{{int64(3)}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "merge with --skip-verification flag bypasses verification",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, email VARCHAR(100))",
			"INSERT INTO users VALUES (1, 'Alice', 'alice@example.com')",
			"INSERT INTO dolt_tests (test_name, test_group, test_query, assertion_type, assertion_comparator, assertion_value) VALUES " +
				"('test_will_fail', 'unit', 'SELECT COUNT(*) FROM users', 'expected_single_value', '==', '999')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Initial commit with failing test')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO users VALUES (2, 'Bob', 'bob@example.com')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Bob')",
			"CALL dolt_checkout('main')",
			"INSERT INTO users VALUES (3, 'Charlie', 'charlie@example.com')",
			"CALL dolt_add('.')",
			"CALL dolt_commit('--skip-verification', '-m', 'Add Charlie to force non-FF merge')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_merge('--skip-verification', 'feature')",
				Expected: []sql.Row{{commitHash, int64(0), int64(0), "merge successful"}},
			},
			{
				Query: "select * from dolt_test_run('*')",
				Expected: []sql.Row{
					{"test_will_fail", "unit", "SELECT COUNT(*) FROM users", "FAIL", "Assertion failed: expected_single_value equal to 999, got 3"},
				},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit verification refuses unstaged changes",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"INSERT INTO t VALUES (3)",
			"CALL dolt_add('t')",
			"DELETE FROM t WHERE id = 3",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-m', 'three rows')",
				ExpectedErrStr: "cannot run commit verification with unstaged changes; commit or stash them first, or use --skip-verification",
			},
			{
				Query:    "SELECT count(*) FROM t",
				Expected: []sql.Row{{int64(2)}},
			},
			{
				Query:    "SELECT count(*) FROM t AS OF 'STAGED'",
				Expected: []sql.Row{{int64(3)}},
			},
			{
				Query:    "SELECT count(*) FROM t AS OF 'HEAD'",
				Expected: []sql.Row{{int64(2)}},
			},
			{
				Query:    "CALL dolt_commit('--skip-verification', '-m', 'three rows')",
				Expected: []sql.Row{{commitHash}},
			},
			{
				Query:    "SELECT count(*) FROM t AS OF 'HEAD'",
				Expected: []sql.Row{{int64(3)}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit verification refuses unstaged changes even when staged changes pass",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"INSERT INTO t VALUES (3)",
			"DELETE FROM t WHERE id = 1",
			"CALL dolt_add('t')",
			"INSERT INTO t VALUES (4)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-m', 'two rows')",
				ExpectedErrStr: "cannot run commit verification with unstaged changes; commit or stash them first, or use --skip-verification",
			},
			{
				Query:            "CALL dolt_add('t')",
				SkipResultsCheck: true,
			},
			{
				Query:          "CALL dolt_commit('-m', 'three rows')",
				ExpectedErrStr: "commit verification failed: cnt (Assertion failed: expected_single_value equal to 2, got 3)",
			},
			{
				Query:            "DELETE FROM t WHERE id = 4",
				SkipResultsCheck: true,
			},
			{
				Query:    "CALL dolt_commit('-am', 'two rows')",
				Expected: []sql.Row{{commitHash}},
			},
			{
				Query:    "SELECT * FROM t AS OF 'HEAD' ORDER BY id",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:    "SELECT count(*) FROM dolt_status",
				Expected: []sql.Row{{int64(0)}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit verification refuses unstaged dolt_tests changes",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"INSERT INTO t VALUES (3)",
			"CALL dolt_add('t')",
			"UPDATE dolt_tests SET assertion_value = '3'",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-m', 'test not staged')",
				ExpectedErrStr: "cannot run commit verification with unstaged changes; commit or stash them first, or use --skip-verification",
			},
			{
				Query:    "CALL dolt_commit('-am', 'test staged')",
				Expected: []sql.Row{{commitHash}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit verification refuses new tables left out by -a",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"CREATE TABLE u (id INT PRIMARY KEY)",
			"INSERT INTO dolt_tests VALUES ('u_empty', 'g', 'SELECT count(*) FROM u', 'expected_single_value', '==', '0')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-am', 'u is untracked')",
				ExpectedErrStr: "cannot run commit verification with unstaged changes; commit or stash them first, or use --skip-verification",
			},
			{
				Query:    "CALL dolt_commit('-Am', 'u is added')",
				Expected: []sql.Row{{commitHash}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit verification allows new ignored tables",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"INSERT INTO dolt_ignore VALUES ('scratch_%', 1)",
			"CALL dolt_commit('-Am', 'ignore scratch tables')",
			"CREATE TABLE scratch_t (id INT PRIMARY KEY)",
			"INSERT INTO scratch_t VALUES (1)",
			"INSERT INTO t VALUES (3)",
			"DELETE FROM t WHERE id = 1",
			"CALL dolt_add('t')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_commit('-m', 'two rows')",
				Expected: []sql.Row{{commitHash}},
			},
			{
				Query:    "SELECT count(*) FROM scratch_t",
				Expected: []sql.Row{{int64(1)}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit verification with autocommit off keeps the open transaction's changes",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"SET autocommit = 0",
			"INSERT INTO t VALUES (3)",
			"CALL dolt_add('t')",
			"DELETE FROM t WHERE id IN (1, 3)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-m', 'three rows')",
				ExpectedErrStr: "cannot run commit verification with unstaged changes; commit or stash them first, or use --skip-verification",
			},
			{
				Query:    "SELECT * FROM t",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "SELECT * FROM t AS OF 'STAGED' ORDER BY id",
				Expected: []sql.Row{{1}, {2}, {3}},
			},
			{
				Query:            "COMMIT",
				SkipResultsCheck: true,
			},
			{
				Query:    "SELECT * FROM t",
				Expected: []sql.Row{{2}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "unstaged changes are allowed when commit verification is off",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"SET GLOBAL dolt_commit_verification_groups = ''",
			"INSERT INTO t VALUES (3)",
			"CALL dolt_add('t')",
			"INSERT INTO t VALUES (4)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:    "CALL dolt_commit('-m', 'three rows')",
				Expected: []sql.Row{{commitHash}},
			},
			{
				Query:    "SELECT count(*) FROM t AS OF 'HEAD'",
				Expected: []sql.Row{{int64(3)}},
			},
			{ // Test harness bleeds GLOBAL variable changes across tests, so reset after each test.
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "revert with commit verification refuses unstaged changes in other tables",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"CREATE TABLE other (id INT PRIMARY KEY)",
			"CREATE TABLE notes (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"INSERT INTO other VALUES (1)",
			"CALL dolt_commit('-am', 'other row')",
			"INSERT INTO notes VALUES (1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_revert('HEAD')",
				ExpectedErrStr: "cannot run commit verification with unstaged changes; commit or stash them first, or use --skip-verification",
			},
			{
				Query:            "CALL dolt_revert('--skip-verification', 'HEAD')",
				SkipResultsCheck: true,
			},
			{
				Query:    "SELECT message FROM dolt_log LIMIT 1",
				Expected: []sql.Row{{"Revert \"other row\""}},
			},
			{
				Query:    "SELECT count(*) FROM other",
				Expected: []sql.Row{{int64(0)}},
			},
			{
				Query:    "SELECT table_name, staged FROM dolt_status",
				Expected: []sql.Row{{"notes", uint64(0)}},
			},
			{
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "merge with commit verification refuses unstaged changes until they are stashed",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"CREATE TABLE other (id INT PRIMARY KEY)",
			"CREATE TABLE notes (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"CALL dolt_checkout('-b', 'feature')",
			"INSERT INTO other VALUES (1)",
			"CALL dolt_commit('-am', 'feature row')",
			"CALL dolt_checkout('main')",
			"UPDATE t SET id = 3 WHERE id = 2",
			"CALL dolt_commit('-am', 'main row')",
			"INSERT INTO notes VALUES (1)",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_merge('feature')",
				ExpectedErrStr: "cannot run commit verification with unstaged changes; commit or stash them first, or use --skip-verification",
			},
			{
				Query:            "CALL dolt_stash('push', 'wip')",
				SkipResultsCheck: true,
			},
			{
				Query:    "CALL dolt_merge('feature')",
				Expected: []sql.Row{{commitHash, int64(0), int64(0), "merge successful"}},
			},
			{
				Query:            "CALL dolt_stash('pop', 'wip')",
				SkipResultsCheck: true,
			},
			{
				Query:    "SELECT (SELECT count(*) FROM other), (SELECT count(*) FROM notes)",
				Expected: []sql.Row{{int64(1), int64(1)}},
			},
			{
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "commit verification reports unresolved conflicts before unstaged changes",
		SetUpScript: []string{
			"SET GLOBAL dolt_commit_verification_groups = '*'",
			"SET dolt_allow_commit_conflicts = on",
			"CREATE TABLE t (id INT PRIMARY KEY, v INT)",
			"INSERT INTO t VALUES (1, 1), (2, 2)",
			"INSERT INTO dolt_tests VALUES ('cnt', 'g', 'SELECT count(*) FROM t', 'expected_single_value', '==', '2')",
			"CALL dolt_commit('-Am', 'base')",
			"CALL dolt_checkout('-b', 'feature')",
			"UPDATE t SET v = 10 WHERE id = 1",
			"CALL dolt_commit('-am', 'feature v')",
			"CALL dolt_checkout('main')",
			"UPDATE t SET v = 20 WHERE id = 1",
			"CALL dolt_commit('-am', 'main v')",
			"CALL dolt_merge('feature')",
		},
		Assertions: []queries.ScriptTestAssertion{
			{
				Query:          "CALL dolt_commit('-m', 'merge with conflicts')",
				ExpectedErrStr: "error: the table(s) t are in conflict",
			},
			{
				Query:            "SET GLOBAL dolt_commit_verification_groups = ''",
				SkipResultsCheck: true,
			},
		},
	},
}
