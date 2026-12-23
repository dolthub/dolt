#!/usr/bin/env bats
load $BATS_TEST_DIRNAME/helper/common.bash
load $BATS_TEST_DIRNAME/helper/query-server-common.bash

# Suite of tests to validate restrictions on procedure privileges.

# working dir will be test_db, which has a single database: mydb
make_test_db_and_users() {
  rm -rf test_db
  mkdir test_db
  cd test_db

  mkdir mydb
  cd mydb
  dolt init
  cd ..

  ## All tests need a user, or two.
  dolt sql -q "CREATE USER neil@localhost IDENTIFIED BY 'pwd'"
  dolt sql -q "CREATE USER mike@localhost IDENTIFIED BY 'pwd'"
}

# working dir will be dolt_repo$$
delete_test_repo() {
    cd ..
    rm -rf test_db
}

setup() {
    setup_no_dolt_init
    make_test_db_and_users
}

teardown() {
    stop_sql_server 1
    delete_test_repo
    teardown_common
}

@test "sql-procedure-privs: smoke test" {
    dolt sql -q "GRANT SELECT ON mydb.* TO neil@localhost"
    dolt sql -q "GRANT EXECUTE ON mydb.* TO mike@localhost"

    dolt -u neil -p pwd sql -q "select * from dolt_log()"

    run dolt -u neil -p pwd sql -q "call dolt_branch('br1')"
    [ $status -eq 1 ]
    [[ $output =~ "command denied to user 'neil'@'localhost" ]] || false

    dolt -u mike -p pwd sql -q "select * from dolt_log()"
    dolt -u mike -p pwd sql -q "call dolt_branch('br1')"

    run dolt -u mike -p pwd sql -q "call dolt_gc()"
    [ $status -eq 1 ]
    [[ $output =~ "command denied to user 'mike'@'localhost" ]] || false

    # Admin procedure privs must be granted explicitly
    dolt sql -q "GRANT EXECUTE ON PROCEDURE mydb.dolt_gc TO mike@localhost"
    dolt -u mike -p pwd sql -q "call dolt_gc()"
}

mike_blocked_check() {
    run dolt -u mike -p pwd sql -q "call $1"
    [ $status -eq 1 ]
    [[ $output =~ "command denied to user 'mike'@'localhost" ]] || false
}

@test "sql-procedure-privs: admin procedures all block" {
    # Execute privs on a DB does not grant admin procedure privs
    dolt sql -q "GRANT EXECUTE ON mydb.* TO mike@localhost"

    mike_blocked_check "dolt_backup('sync','foo')"
    mike_blocked_check "dolt_clone('file:///myDatabasesDir/database/.dolt/noms')"
    mike_blocked_check "dolt_fetch('origin')"
    mike_blocked_check "dolt_gc()"
    mike_blocked_check "dolt_pull('origin')"
    mike_blocked_check "dolt_purge_dropped_databases()"
    mike_blocked_check "dolt_remote('add','origin1','Dolthub/museum-collections')"
    mike_blocked_check "dolt_undrop('foo')"
    mike_blocked_check "dolt_stats_gc()"
    mike_blocked_check "dolt_stats_timers(1000000000, 1000000000)"

    # Verify non-admin procedures are executable, not an exhaustive list tho.
    dolt -u mike -p pwd sql -q "call dolt_branch('br1')"
    dolt -u mike -p pwd sql -q "call dolt_checkout('br1')"
    dolt -u mike -p pwd sql -q "call dolt_stats_info()"
}

@test "sql-procedure-privs: direct execute privs are let through" {
    # Execute privs on a DB does not grant admin procedure privs
    dolt sql -q "GRANT EXECUTE ON PROCEDURE mydb.dolt_gc TO neil@localhost"
    dolt -u neil -p pwd sql -q "call dolt_gc()"

    run dolt -u neil -p pwd sql -q "call dolt_fetch('origin')"
    [ $status -eq 1 ]
    [[ $output =~ "command denied to user 'neil'@'localhost" ]] || false

    # since no db privs exist, this user should not be able to do non-admin procedures
    run dolt -u neil -p pwd sql -q "call dolt_branch('br1')"
    [ $status -eq 1 ]
    [[ $output =~ "command denied to user 'neil'@'localhost" ]] || false
}

@test "sql-procedure-privs: grant option works as explicit grant" {
  # Give Mike grant, but not execute perms. Verify he can grant to Neil, but can't execute.
  dolt sql -q "GRANT GRANT OPTION ON PROCEDURE mydb.dolt_gc TO mike@localhost"
  # Being able to grant access does not give you access
  mike_blocked_check "dolt_gc()"

  run dolt -u neil -p pwd sql -q "call dolt_gc()"
  [ $status -eq 1 ]
  [[ $output =~ "Access denied for user 'neil'@'localhost' to database 'mydb'" ]] || false

  dolt -u mike -p pwd sql -q "GRANT EXECUTE ON PROCEDURE mydb.dolt_gc TO neil@localhost"

  dolt -u neil -p pwd sql -q "call dolt_gc()"
}

@test "sql-procedure-privs: grant option at DB level does not give admin grant priviliges" {
  # Give Mike grant, but non-execute perms. Verify he can grant to Neil, but can't execute.
  dolt sql -q "GRANT GRANT OPTION ON mydb.* TO mike@localhost"
  # Being able to grant access does not give you access
  mike_blocked_check "dolt_gc()"

  run dolt -u mike -p pwd sql -q "GRANT EXECUTE ON PROCEDURE mydb.dolt_gc TO neil@localhost"
  [ $status -eq 1 ]
  [[ $output =~ "command denied to user 'mike'@'localhost" ]] || false
}

@test "sql-procedure-privs: grant option at DB level works for non-admin procedures" {
  dolt sql -q "GRANT GRANT OPTION ON mydb.* TO mike@localhost"
  mike_blocked_check "dolt_branch('br1')"

  run dolt -u neil -p pwd sql -q "call dolt_branch('br1')"
  [ $status -eq 1 ]
  [[ $output =~ "Access denied for user 'neil'@'localhost' to database 'mydb'" ]] || false

  dolt -u mike -p pwd sql -q "GRANT EXECUTE ON PROCEDURE mydb.dolt_branch TO neil@localhost"
  dolt -u neil -p pwd sql -q "call dolt_branch('br1')"
}

@test "sql-procedure-privs: non-dolt procedure execution" {
  dolt sql <<SQL
DELIMITER //
CREATE PROCEDURE user_proc()
BEGIN
    SELECT 'hello cruel world';
END//
SQL

  dolt sql -q "GRANT GRANT OPTION ON mydb.* TO mike@localhost"
  mike_blocked_check "user_proc()"

  run dolt -u neil -p pwd sql -q "call user_proc()"
  [ $status -eq 1 ]
  [[ $output =~ "Access denied for user 'neil'@'localhost' to database 'mydb'" ]] || false

  dolt -u mike -p pwd sql -q "GRANT EXECUTE ON PROCEDURE mydb.user_proc TO neil@localhost"
  dolt -u neil -p pwd sql -q "call user_proc()"
}

@test "sql-procedure-privs: procedures that write to a branch require a SQL write privilege" {
    cd mydb
    dolt sql -q "create table t (pk int primary key)"
    dolt commit -Am "create t"
    dolt sql -q "call dolt_checkout('-b', 'feature'); insert into t values (10); call dolt_commit('-am', 'feature row');"
    cd ..

    dolt sql -q "CREATE USER alice@localhost IDENTIFIED BY 'pwd'"
    dolt sql -q "CREATE USER merger@localhost IDENTIFIED BY 'pwd'"
    dolt sql -q "GRANT SELECT, INSERT, UPDATE, DELETE, EXECUTE ON mydb.* TO alice@localhost"
    dolt sql -q "GRANT SELECT, EXECUTE ON mydb.* TO mike@localhost"
    dolt sql -q "GRANT SELECT, EXECUTE ON mydb.* TO merger@localhost"
    # The default branch_control row gives mike and alice write on every branch; merger may only merge into main.
    dolt sql -q "INSERT INTO dolt_branch_control VALUES ('mydb', 'main', 'merger', '%', 'merge')"

    # The privileges file created above has no root account for the readiness probe to use.
    SQL_USER=alice DOLT_REMOTE_PASSWORD=pwd start_sql_server mydb

    dolt -u alice -p pwd --use-db mydb sql -q "insert into t values (1)"

    # mike has EXECUTE but no write privilege, so he cannot discard alice's uncommitted row.
    # The default row's write implies merge, so committing and merging need a write privilege too.
    for call in "dolt_reset('--hard')" "dolt_clean()" "dolt_stash('push', 'mike')" "dolt_checkout('t')" "dolt_commit('-am', 'mike')" "dolt_merge('feature')"; do
        run dolt -u mike -p pwd --use-db mydb sql -q "call $call"
        [ $status -ne 0 ]
        [[ $output =~ "command denied to user 'mike'" ]] || false
    done

    run dolt -u alice -p pwd --use-db mydb sql -r csv -q "select pk from t order by pk"
    [ $status -eq 0 ]
    [ "${lines[1]}" = "1" ]

    # A merge-only account can still commit and merge into main, but not discard working changes.
    run dolt -u merger -p pwd --use-db mydb sql -q "call dolt_reset('--hard')"
    [ $status -ne 0 ]
    [[ $output =~ "does not have the correct permissions" ]] || false

    dolt -u merger -p pwd --use-db mydb sql -q "call dolt_commit('-am', 'commit alice row')"
    dolt -u merger -p pwd --use-db mydb sql -q "call dolt_merge('feature')"

    run dolt -u alice -p pwd --use-db mydb sql -r csv -q "select pk from t as of 'HEAD' order by pk"
    [ $status -eq 0 ]
    [ "${lines[1]}" = "1" ]
    [ "${lines[2]}" = "10" ]

    # Turning off dolt_procedures_require_write_privilege restores the EXECUTE-only behavior.
    dolt sql -q "SET @@GLOBAL.dolt_procedures_require_write_privilege = 0"
    dolt -u alice -p pwd --use-db mydb sql -q "insert into t values (2)"
    dolt -u mike -p pwd --use-db mydb sql -q "call dolt_reset('--hard')"

    run dolt -u alice -p pwd --use-db mydb sql -r csv -q "select count(*) from t where pk = 2"
    [ $status -eq 0 ]
    [ "${lines[1]}" = "0" ]
}

# TODO - Alter Routine Grants can be created and revoked (tested in enginetests), but we can't
# actually alter any routines in a meaningful way, so until we can there is nothing to test.
