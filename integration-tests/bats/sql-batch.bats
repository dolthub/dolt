#!/usr/bin/env bats
load $BATS_TEST_DIRNAME/helper/common.bash

# Batch mode no longer does much but these tests are preserved as additional
# coverage of general sql command functionality

setup() {
    setup_common
    dolt sql <<SQL
CREATE TABLE test (
  pk bigint NOT NULL,
  c1 bigint,
  c2 bigint,
  c3 bigint,
  c4 bigint,
  c5 bigint,
  PRIMARY KEY (pk)
);
SQL
}

teardown() {
    assert_feature_version
    teardown_common
}

@test "sql-batch: dolt sql -b and -batch are a valid commands" {
    run dolt sql -b -q "insert into test values (0,0,0,0,0,0)"
    [ "$status" -eq 0 ]

    dolt sql -batch -q "insert into test values (1,0,0,0,0,0)"
    run dolt sql -b -q "select * from test" 
    [ "$status" -eq 0 ]
    [[ "$output" =~ " 0 " ]] || false
    [[ "$output" =~ " 1 " ]] || false
}

@test "sql-batch: Piped SQL files interpreted in batch mode" {
    dolt sql -b <<SQL
insert into test values (0,0,0,0,0,0);
insert into test values (1,0,0,0,0,0);
SQL
}

@test "sql-batch: script commits up until error" {
    run dolt sql -b <<SQL
insert into test values (0,0,0,0,0,0);
insert into test values (1,0,0,0,0,0);
insert into test values (a,b,c);
insert into test values (2,0,0,0,0,0); -- will not run
SQL
    [ "$status" -eq 1 ]
    [[ "$output" =~ "error on line 3 for query" ]] || false

    run dolt sql -q "select count(*) from test" -r csv
    [ "$status" -eq 0 ]
    [[ "$output" =~ "2" ]] || false
}

@test "sql-batch: Line number and bad query displayed on error in batch sql" {
    run dolt sql -b <<SQL
insert into test values (0,0,0,0,0,0);
insert into test values (1,0,0,0,0,0);
insert into test values poop;
SQL
    [ "$status" -ne 0 ]
    [[ "$output" =~ "error on line 3 for query" ]] || false
    [[ "$output" =~ "insert into test values poop" ]] || false

    run dolt sql -b <<SQL
insert into test values (2,0,0,0,0,0);

insert into test values (3,0,
0,0,0,0);

insert into 
test values (4,0,0,0,0,0)
;

insert into 
test values 
poop;

insert into test values (3,0,0,0,0,0);
SQL
    [ "$status" -ne 0 ]
    [[ "$output" =~ "error on line 10 for query" ]] || false
    [[ "$output" =~ "poop" ]] || false
}

@test "sql-batch: sql dolt_reset('--hard') function" {
    mkdir test && cd test && dolt init
    dolt sql -b <<SQL
CREATE TABLE test (
    pk int PRIMARY KEY,
    c0 int
);
SQL
    dolt add -A && dolt commit -m "added table test"

    run dolt status
    [ "$status" -eq 0 ]
    [[ "$output" =~ "working tree clean" ]] || false

    dolt sql -b <<SQL
INSERT INTO test VALUES (1,1);
SQL
    run dolt status
    [ "$status" -eq 0 ]
    [[ "$output" =~ "test" ]] || false

   dolt sql -b <<SQL
call dolt_reset('--hard');
SQL

    run dolt status
    [ "$status" -eq 0 ]
    [[ "$output" =~ "working tree clean" ]] || false

    dolt sql -b <<SQL
INSERT INTO test VALUES (1,1);
call dolt_reset('--hard');
SQL

    run dolt status
    [ "$status" -eq 0 ]
    [[ "$output" =~ "working tree clean" ]] || false
}

@test "sql-batch: batch mode detects subqueries and decides not to do batch insert." {
  # create the second table.
  dolt sql -b << SQL
CREATE TABLE test2 (
  pk bigint NOT NULL,
  c1 bigint NOT NULL,
  PRIMARY KEY (pk)
);
SQL

  run dolt status
  [ "$status" -eq 0 ]

  # Create the table and base subquery on recently inserted row.
  run dolt sql -b << SQL
INSERT INTO TEST VALUES (1,1,1,1,1,1);
INSERT INTO TEST2 VALUES (2,2);
INSERT INTO TEST2 VALUES (1, (SELECT c1 FROM TEST WHERE c1=1));
SQL

  [ "$status" -eq 0 ]

  run dolt sql -r csv -q "select * from test2 ORDER BY pk"
  [[ "$output" =~ "pk,c1" ]] || false
  [[ "$output" =~ "1,1" ]] || false
  [[ "$output" =~ "2,2" ]] || false
}

@test "sql-batch: delete and insert batching" {
  run dolt sql -b -r csv << SQL
INSERT INTO TEST VALUES (1,1,1,1,1,1);
INSERT INTO TEST VALUES (2,1,1,1,1,1);
INSERT INTO TEST VALUES (3,1,1,1,1,1);
SELECT * FROM TEST;
DELETE FROM TEST WHERE pk = 1;
DELETE FROM TEST WHERE pk = 2;
SELECT * FROM TEST;
INSERT INTO TEST VALUES (4,1,1,1,1,1);
INSERT INTO TEST VALUES (5,1,1,1,1,1);
INSERT INTO TEST VALUES (6,1,1,1,1,1);
DELETE FROM TEST WHERE pk=3;
DELETE FROM TEST WHERE pk=4;
INSERT INTO TEST VALUES (7,1,1,1,1,1);
INSERT INTO TEST VALUES (8,1,1,1,1,1);
INSERT INTO TEST VALUES (9,1,1,1,1,1);
SQL
  [ "$status" -eq 0 ]

  EXPECTED=$(echo -e "pk\n5\n6\n7\n8\n9")
  run dolt sql -r csv -q 'SELECT pk FROM TEST ORDER BY pk;'
  [ "$status" -eq 0 ]
  [[ "$output" =~ "$EXPECTED" ]] || false
}

@test "sql-batch: backslash commands run and report errors in batch mode" {
    # https://github.com/dolthub/dolt/issues/12065
    for input in '\notacommand' '\notacommand; select 1'; do
        run bash -c "printf '%s\n' '$input' | dolt sql"
        [ "$status" -eq 1 ]
        [[ "$output" =~ "Unknown command: \\notacommand." ]] || false
        [[ ! "$output" =~ "syntax error" ]] || false
        [[ ! "$output" =~ "| 1 |" ]] || false
    done

    for cmd in '\edit' '\pager' '\g' '\G' '\c'; do
        run bash -c "printf '%s\n' '$cmd' | dolt sql"
        [ "$status" -eq 1 ]
        [[ "$output" =~ "$cmd runs only in the interactive shell" ]] || false
    done

    run bash -c "printf '%s\n' 'create table MARK (pk int primary key); \\ls' | dolt sql"
    [ "$status" -eq 0 ]
    [[ "$output" =~ "Tables in working set:" ]] || false
    [[ "$output" =~ "MARK" ]] || false

    run bash -c "printf '%s\n' '\\ls' '\\status' | dolt sql"
    [ "$status" -eq 0 ]
    [[ "$output" =~ "Tables in working set:" ]] || false
    [[ "$output" =~ "MARK" ]] || false
    [[ "$output" =~ "On branch" ]] || false

    run bash -c "printf '%s\n' 'select 7 as seven; \\ls' | dolt sql"
    [ "$status" -eq 0 ]
    [[ "${lines[1]}" =~ "seven" ]] || false
    [[ "$output" =~ "Tables in working set:" ]] || false
}

@test "sql-batch: mid-statement backslashes are not commands and hash comments work" {
    # https://github.com/dolthub/dolt/issues/12065
    run bash -c "printf '%s\n' 'select 42 as answer # ; \\ls' ';' | dolt sql"
    [ "$status" -eq 0 ]
    [[ "$output" =~ "| 42     |" ]] || false
    [[ ! "$output" =~ "Tables in working set" ]] || false

    run bash -c "printf '%s\n' 'select 1 \\ls;' | dolt sql"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "syntax error" ]] || false
    [[ ! "$output" =~ "Tables in working set" ]] || false
}

@test "sql-batch: statements split like the mysql client" {
    # A quote in a hash comment does not open a string.
    run bash -c "printf '%s\n' \"select 42 as answer # don't\" ';' 'select 43 as next;' | dolt sql"
    [ "$status" -eq 0 ]
    [[ "$output" =~ "| 42     |" ]] || false
    [[ "$output" =~ "| 43   |" ]] || false

    # -- starts a comment only before whitespace.
    run bash -c "printf '%s\n' 'select 1--1 as d;' 'select 9 as nine;' | dolt sql"
    [ "$status" -eq 0 ]
    [[ "$output" =~ "| 2 |" ]] || false
    [[ "$output" =~ "| 9    |" ]] || false

    # The parser agrees, so an update using 5--1 keeps its where clause.
    cat > acct.sql <<'SQL'
create table acct (id int primary key, bal int);
insert into acct values (1,10),(2,20),(3,30);
update acct set bal=5--1 where id=1;
SQL
    run dolt sql < acct.sql
    [ "$status" -eq 0 ]
    run dolt sql -r csv -q "select * from acct order by id"
    [ "$status" -eq 0 ]
    [[ "$output" =~ "1,6" ]] || false
    [[ "$output" =~ "2,20" ]] || false
    [[ "$output" =~ "3,30" ]] || false

    # A backslash in backticks is not an escape.
    cat > backtick.sql <<'SQL'
select 5 as `a\`;
select 6 as six;
SQL
    run dolt sql < backtick.sql
    [ "$status" -eq 0 ]
    [[ "$output" =~ "| 5  |" ]] || false
    [[ "$output" =~ "| 6   |" ]] || false
}
