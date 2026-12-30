#!/usr/bin/env bats
load $BATS_TEST_DIRNAME/helper/common.bash

setup() {
    setup_common
}

teardown() {
    assert_feature_version
    teardown_common
}

@test "primary-key-changes: add primary key using null values" {
    dolt sql -q "create table t(pk int, val int)"
    dolt sql -q "INSERT INTO t (val) VALUES (1)"
    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (pk)"
    [ "$status" -eq 1 ]
}

@test "primary-key-changes: add single primary key" {
    dolt sql -q "create table t(pk int, val int)"
    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (pk)"
    [ "$status" -eq 0 ]

    dolt sql -q "INSERT INTO t VALUES (1,1),(2,2),(3,3)"
    run dolt sql -q "SELECT * FROM t" -r csv
    [ "$status" -eq 0 ]
    [[ "$output" =~ "1,1" ]] || false
    [[ "$output" =~ "2,2" ]] || false
    [[ "$output" =~ "3,3" ]] || false

    run dolt sql -q "INSERT INTO t VALUES (2,4)"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "duplicate primary key" ]] || false
}

@test "primary-key-changes: add composite primary key" {
    dolt sql -q "create table t(pk int, val int)"
    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (pk, val)"
    [ "$status" -eq 0 ]

    dolt sql -q "INSERT INTO t VALUES (1,1),(2,2),(3,3)"
    run dolt sql -q "SELECT * FROM t" -r csv
    [ "$status" -eq 0 ]
    [[ "$output" =~ "1,1" ]] || false
    [[ "$output" =~ "2,2" ]] || false
    [[ "$output" =~ "3,3" ]] || false

    run dolt sql -q "INSERT INTO t VALUES (2, 2)"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "duplicate primary key" ]] || false

    run dolt sql -q "INSERT INTO t VALUES (2, 3)"
    [ "$status" -eq 0 ]

    run dolt sql -q "SELECT * FROM t" -r csv
    [ "$status" -eq 0 ]
    [[ "$output" =~ "1,1" ]] || false
    [[ "$output" =~ "2,2" ]] || false
    [[ "$output" =~ "2,3" ]] || false
    [[ "$output" =~ "3,3" ]] || false

    run dolt sql -q "SELECT COUNT(*) FROM t" -r csv
    [[ "$output" =~ "4" ]] || false
}

@test "primary-key-changes: can delete single primary key" {
    dolt sql -q "create table t(pk int, val int, PRIMARY KEY(pk))"
    run dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
    [ "$status" -eq 0 ]

    dolt sql -q "INSERT INTO t VALUES (1,1),(2,2),(2,2)"
    dolt sql -q "SELECT * FROM t order by pk" -r csv
    run dolt sql -q "SELECT * FROM t order by pk" -r csv
    [ "$status" -eq 0 ]
    [[ "${lines[1]}" =~ "1,1" ]] || false
    [[ "${lines[2]}" =~ '2,2' ]] || false
    [[ "${lines[3]}" =~ '2,2' ]] || false

    run dolt sql -q "INSERT INTO t VALUES (2, 2)"
    [ "$status" -eq 0 ]

    dolt sql -q "drop table t"
    dolt sql -q "create table t(pk int, val int, PRIMARY KEY(pk))"
    dolt sql -q "insert into t values (1, 1)"
    dolt sql -q "alter table t drop primary key"

    run dolt sql -q "SELECT * FROM t" -r csv
    [ "$status" -eq 0 ]
    [[ "$output" =~ "1,1" ]] || false

    run dolt sql -q "describe t;"
    ! [[ "$output" =~ "PRI" ]] || false
}

@test "primary-key-changes: can delete composite primary key" {
    dolt sql -q "create table t(pk int, val int, PRIMARY KEY(pk, val))"
    run dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
    [ "$status" -eq 0 ]

    dolt sql -q "INSERT INTO t VALUES (1,1),(2,2),(2,2)"
    run dolt sql -q "SELECT * FROM t ORDER BY pk" -r csv
    [ "$status" -eq 0 ]
    [[ "${lines[1]}" =~ "1,1" ]] || false
    [[ "${lines[2]}" =~ "2,2" ]] || false
    [[ "${lines[3]}" =~ "2,2" ]] || false

    run dolt sql -q "describe t;"
    ! [[ "$output" =~ "PRI" ]] || false
}

@test "primary-key-changes: run through some add and drop primary key operations" {
    dolt sql -q "create table t(pk int, val int, PRIMARY KEY(pk, val))"
    run dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
    [ "$status" -eq 0 ]

    dolt sql -q "INSERT INTO t VALUES (1,1),(2,2)"
    run dolt sql -q "SELECT * FROM t" -r csv
    [ "$status" -eq 0 ]
    [[ "$output" =~ "1,1" ]] || false
    [[ "$output" =~ "2,2" ]] || false

    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (pk)"
    [ "$status" -eq 0 ]

    run dolt sql -q "INSERT INTO t values (1, 5)"
    [ "$status" -eq 1 ]

    dolt sql -q "INSERT INTO t VALUES (3,3)"
    run dolt sql -q "SELECT * FROM t" -r csv
    [ "$status" -eq 0 ]
    [[ "$output" =~ "1,1" ]] || false
    [[ "$output" =~ "2,2" ]] || false
    [[ "$output" =~ "3,3" ]] || false
}

@test "primary-key-changes: add an index after dropping a key, and then recreate the key" {
   dolt sql -q "create table t(pk int, val int, primary key (pk, val));"
   dolt sql -q "insert into t values (1,1);"
   run dolt sql -q "alter table t drop primary key;"
   [ "$status" -eq 0 ]

   run dolt sql -q "select * from t;" -r csv
   [ "$status" -eq 0 ]
   [[ "$output" =~ "1,1" ]] || false

   run dolt sql -q "alter table t add primary key (pk, val);"
   [ "$status" -eq 0 ]

   run dolt sql -q "select * from t;" -r csv
   [ "$status" -eq 0 ]
   [[ "$output" =~ "1,1" ]] || false

   run dolt sql -q "alter table t drop primary key;"
   [ "$status" -eq 0 ]

   run dolt sql -q "select * from t;" -r csv
   [ "$status" -eq 0 ]
   [[ "$output" =~ "1,1" ]] || false

   run dolt sql -q "alter table t add index (val);"
   [ "$status" -eq 0 ]

   run dolt sql -q "alter table t add primary key (pk);"
   [  "$status" -eq 0 ]
}

@test "primary-key-changes: alter table on keyless column with duplicates throws an error" {
    dolt sql -q "create table t(pk int, val int)"
    dolt sql -q "insert into t values (1,1),(1,1)"

    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (pk, val)"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "duplicate primary key given: [1,1]" ]] || false

    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (pk)"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "duplicate primary key given: [1]" ]] || false
}

@test "primary-key-changes: dropping a primary key still preserves secondary indexes" {
    dolt sql -q "create table t(pk int PRIMARY KEY, val1 int, val2 int);"
    dolt sql -q "alter table t add index (val2)"

    dolt sql -q "insert into t values (1,1,1), (2,2,2)"
    run dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
    [ "$status" -eq 0 ]

    run dolt sql -q "SELECT * FROM t ORDER BY pk" -r csv
    [[ "$output" =~ "1,1,1" ]] || false
    [[ "$output" =~ "2,2,2" ]] || false

    run dolt sql -q "INSERT INTO t VALUES (3, 3, 3)"
    [ "$status" -eq 0 ]

    run dolt sql -q "SELECT * FROM t ORDER BY pk" -r csv
    [[ "$output" =~ "1,1,1" ]] || false
    [[ "$output" =~ "2,2,2" ]] || false
    [[ "$output" =~ "3,3,3" ]] || false

    run dolt sql -q "describe t"
    [ "$status" -eq 0 ]
    [[ "$output" =~ "MUL" ]] || false
}

@test "primary-key-changes: drop on table with no primary key correctly errors" {
     dolt sql -q "create table t(pk int, val1 int, val2 int);"

     run dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
     [ "$status" -eq 1 ]
     [[ "$output" =~ "error: can't drop 'PRIMARY'; check that column/key exists" ]] || false
}

@test "primary-key-changes: drop primary key with auto increment throws an error" {
    dolt sql -q "create table t(pk int PRIMARY KEY AUTO_INCREMENT, val1 int, val2 int)"
    run dolt sql -q "alter table t drop primary key"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "error: incorrect table definition: there can be only one auto column and it must be defined as a key" ]] || false
}

@test "primary-key-changes: ff merge with primary key schema differences correctly works" {
    dolt sql -q "create table t(pk int PRIMARY KEY, val1 int, val2 int)"
    dolt add .
    dolt sql -q "INSERT INTO t values (1,1,1)"

    dolt commit -am "cm1"
    dolt checkout -b test
    dolt sql -q "ALTER TABLE t drop PRIMARY key"
    dolt add .
    dolt commit -am "cm2"
    dolt checkout main

    run dolt merge test -m "merge other"
    [ "$status" -eq 0 ]

    run dolt sql -q "describe t;"
    ! [[ "$output" =~ 'PRI' ]] || false
}

@test "primary-key-changes: merge on branch with primary key dropped throws an error" {
    dolt sql -q "create table t(pk int PRIMARY KEY, val1 int, val2 int)"
    dolt add .
    dolt sql -q "INSERT INTO t values (1,1,1)"
    dolt commit -am "cm1"
    dolt checkout -b test

    dolt sql -q "ALTER TABLE t drop PRIMARY key"
    dolt add .

    run dolt status
    [[ "$output" =~ 'Changes to be committed' ]] || false
    [[ "$output" =~ ([[:space:]]*modified:[[:space:]]*t) ]] || false
    ! [[ "$output" =~ 'deleted' ]] || false
    ! [[ "$output" =~ 'new table' ]] || false

    dolt commit -m "cm2"
    dolt checkout main

    dolt sql -q "INSERT INTO t values (2,2,2)"
    dolt commit -am "cm3"

    run dolt merge test -m "merge other"
    [ "$status" -eq 1 ]
    [[ "$output" =~ 'error: cannot merge because table t has different primary keys' ]] || false
}

@test "primary-key-changes: merge on branch with primary key added throws an error" {
    dolt sql -q "create table t(pk int, val1 int, val2 int)"
    dolt add .
    dolt sql -q "INSERT INTO t values (1,1,1)"
    dolt commit -am "cm1"
    dolt checkout -b test

    dolt sql -q "ALTER TABLE t add PRIMARY key (pk)"
    dolt add .

    run dolt status
    [[ "$output" =~ 'Changes to be committed' ]] || false
    [[ "$output" =~ ([[:space:]]*modified:[[:space:]]*t) ]] || false
    ! [[ "$output" =~ 'deleted' ]] || false
    ! [[ "$output" =~ 'new table' ]] || false

    dolt commit -m "cm2"
    dolt checkout main

    dolt sql -q "INSERT INTO t values (2,2,2)"
    dolt commit -am "cm3"

    run dolt merge test -m "merge other"
    [ "$status" -eq 1 ]
    [[ "$output" =~ 'error: cannot merge because table t has different primary keys' ]] || false
}

@test "primary-key-changes: merge on branches with different primary key from ancestor throws an error" {
    dolt sql -q "create table t(pk int, val1 int, val2 int)"
    dolt add .
    dolt sql -q "INSERT INTO t values (1,1,1)"
    dolt commit -am "cm1"
    dolt checkout -b test

    dolt sql -q "ALTER TABLE t add PRIMARY key (pk)"
    dolt add .

    run dolt status
    [[ "$output" =~ 'Changes to be committed' ]] || false
    [[ "$output" =~ ([[:space:]]*modified:[[:space:]]*t) ]] || false
    ! [[ "$output" =~ 'deleted' ]] || false
    ! [[ "$output" =~ 'new table' ]] || false

    dolt commit -m "cm2"
    dolt checkout main

    dolt sql -q "ALTER TABLE t add PRIMARY key (pk)"
    dolt sql -q "INSERT INTO t values (2,2,2)"
    dolt commit -am "cm3"

    run dolt merge test -m "merge other"
    [ "$status" -eq 1 ]

    [[ "$output" =~ 'error: cannot merge because table t has different primary keys' ]] || false
}

@test "primary-key-changes: diff on primary key schema change shows schema level diff but does not show row level diff" {
    dolt sql -q "CREATE TABLE t (pk int PRIMARY KEY, val int)"
    dolt add .
    dolt sql -q "INSERT INTO t VALUES (1, 1)"
    dolt commit -am "cm1"

    run dolt sql -q "ALTER TABLE t DROP PRIMARY key"
    [ "$status" -eq 0 ]

    dolt diff
    run dolt diff
    [ "$status" -eq 0 ]
    [[ "$output" =~ '-  `val` int,' ]] || false
    [[ "$output" =~ '-  PRIMARY KEY (`pk`)' ]] || false
    [[ "$output" =~ '+  `val` int' ]] || false

    # Make sure there is no data diff
    dolt diff --data
    run dolt diff --data
    [ "$status" -eq 0 ]
    [[ "$output" =~ "Primary key sets differ between revisions for table 't', skipping data diff" ]] || false
}

@test "primary-key-changes: diff on composite schema" {
    dolt sql -q "CREATE TABLE t (pk int PRIMARY KEY, val int)"
    dolt add .
    dolt sql -q "INSERT INTO t VALUES (1, 1)"
    dolt commit -am "cm1"

    run dolt sql -q "ALTER TABLE t DROP PRIMARY key"
    [ "$status" -eq 0 ]

    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (pk, val)"
    [ "$status" -eq 0 ]

    dolt diff
    run dolt diff
    [ "$status" -eq 0 ]
    [[ "$output" =~ '-  `val` int,' ]] || false
    [[ "$output" =~ '-  PRIMARY KEY (`pk`)' ]] || false
    [[ "$output" =~ '+  `val` int NOT NULL,' ]] || false
    [[ "$output" =~ '+  PRIMARY KEY (`pk`,`val`)' ]] || false

    # Make sure there is not a data diff or stat diff
    dolt diff --data
    run dolt diff --data
    [ "$status" -eq 0 ]
    [[ "$output" =~ "Primary key sets differ between revisions for table 't', skipping data diff" ]] || false

    # The stat pairs rows by the new primary key, and no row changed.
    run dolt diff --stat
    [ "$status" -eq 0 ]
    [[ "$output" =~ "No data changes" ]] || false

    dolt add .

    run dolt status
    [[ "$output" =~ 'Changes to be committed' ]] || false
    [[ "$output" =~ ([[:space:]]*modified:[[:space:]]*t) ]] || false
    ! [[ "$output" =~ 'deleted' ]] || false
    ! [[ "$output" =~ 'new table' ]] || false

    dolt commit -am "add changes"
    run dolt status
    [[ "$output" =~ "nothing to commit, working tree clean" ]] || false
}

@test "primary-key-changes: dolt diff on working set shows correct status diff" {

    dolt sql -q "CREATE TABLE t (pk int PRIMARY KEY, val int)"
    dolt sql -q "INSERT INTO t VALUES (1, 1)"
    run dolt sql -q "ALTER TABLE t DROP PRIMARY key"
    [ "$status" -eq 0 ]

    run dolt status
    [[ "$output" =~ 'Untracked tables' ]] || false
    [[ "$output" =~ ([[:space:]]*new table:[[:space:]]*t) ]] || false
    ! [[ "$output" =~ 'deleted' ]] || false
    ! [[ "$output" =~ 'modified' ]] || false

    dolt diff
    run dolt diff
    [[ "$output" =~ 'added table' ]] || false
}

@test "primary-key-changes: dolt diff table returns top-down diff until schema change" {
    dolt sql -q "CREATE TABLE t (pk int PRIMARY KEY, val int)"
    dolt sql -q "INSERT INTO t VALUES (1, 1)"

    dolt add .
    dolt commit -m "cm1"

    dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
    dolt sql -q "INSERT INTO t values (2,2)"

    dolt add .
    dolt commit -m "cm2"

    # run the diff command and validate the appropriate warning is there
    run dolt sql << SQL
SELECT COUNT(*) from dolt_diff_t;
SHOW WARNINGS;
SQL
    [ "$status" -eq 0 ]
    [[ "$output" =~ '| 0' ]] || false
    [[ "$output" =~ 'cannot render full diff between commits' ]] || false

    dolt sql -q "INSERT INTO t values (3,3)"
    dolt commit -am "cm3"

    dolt sql -q "INSERT INTO t values (4,4)"
    dolt commit -am "cm4"

    run dolt sql << SQL
SELECT COUNT(DISTINCT to_commit) from dolt_diff_t;
SHOW WARNINGS;
SQL
    [ "$status" -eq 0 ]
    [[ "$output" =~ '| 2' ]] || false
    [[ "$output" =~ 'cannot render full diff between commits' ]] || false

    run dolt sql -q "SELECT to_val,to_pk,from_val,from_pk FROM dolt_diff_t" -r csv
    [[ "$output" =~ '3,3,' ]] || false
    [[ "$output" =~ '4,4,' ]] || false
}

@test "primary-key-changes: test whether dolt_commit_diff correctly returns a diff whether there is or isn't a schema change" {
    dolt sql -q "CREATE TABLE t (pk int PRIMARY KEY, val int)"
    dolt add .
    dolt commit -am "cm0"

    dolt sql -q "INSERT INTO t VALUES (1, 1)"
    dolt commit -am "cm1"

    dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
    dolt sql -q "INSERT INTO t values (2,2)"
    dolt commit -am "cm2"

    dolt sql -q "INSERT INTO t values (3,3)"
    dolt commit -am "cm3"

    dolt sql -q "INSERT INTO t values (4,4)"
    dolt commit -am "cm4"

    # run the diff command and validate the appropriate warning is there
    run dolt sql << SQL
SELECT COUNT(DISTINCT to_commit) from dolt_commit_diff_t where from_commit=HASHOF('HEAD~3') and to_commit=HASHOF('HEAD');
SHOW WARNINGS;
SQL
    [ "$status" -eq 0 ]
    [[ "$output" =~ '| 0' ]] || false
    [[ "$output" =~ 'cannot render full diff between commits' ]] || false
    
    run dolt sql -q "SELECT to_val,to_pk,from_val,from_pk from dolt_commit_diff_t where from_commit=HASHOF('HEAD~2') and to_commit=HASHOF('HEAD');" -r csv
    [[ "$output" =~ '3,3,,' ]] || false
    [[ "$output" =~ '4,4,,' ]] || false
}

@test "primary-key-changes: error dropping foreign key when used as a child in Fk relationship" {
    dolt sql -q "CREATE TABLE child(pk int primary key)"
    dolt sql -q "CREATE TABLE parent(pk int primary key, val int);"
    dolt sql -q "ALTER TABLE parent ADD CONSTRAINT myfk FOREIGN KEY (val) REFERENCES child (pk);"

    run dolt sql -q "ALTER TABLE child DROP PRIMARY KEY"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "error: can't drop index 'PRIMARY': needed in foreign key constraint" ]] || false
}

@test "primary-key-changes: dolt constraints verify works gracefully with schema violations" {

    dolt sql -q "CREATE table t (pk int primary key, val int)"
    dolt add .
    dolt commit -am "cm1"

    dolt sql -q "alter table t drop primary key"
    dolt sql -q "alter table t add index myidx (val)"
    dolt sql -q "create table parent(pk int primary key)"
    dolt sql -q "alter table parent add constraint fk FOREIGN KEY (pk) REFERENCES t (val);"

    run dolt constraints verify
    [ "$status" -eq 0 ]
    [[ "$output" = "" ]] || false
}

@test "primary-key-changes: add/drop primary key in different order" {
    dolt sql -q "CREATE table t (pk int primary key, val int)"
    dolt add .
    dolt commit -am "cm1"

    dolt sql -q "alter table t drop primary key"
    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (val, pk)"
    [ "$status" -eq 0 ]

    # Try a different table
    dolt sql -q "CREATE table t2 (pk int primary key, val1 int, val2 int)"
    dolt sql -q "INSERT INTO t2 VALUES (1, 2, 2), (2, 2, 2)"
    dolt sql -q "alter table t2 drop primary key"
    run dolt sql -q "ALTER TABLE t2 ADD PRIMARY KEY (val2, val1)"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "duplicate primary key given: [2,2]" ]] || false
}

@test "primary-key-changes: add primary key on column that doesn't exist errors appropriately" {
    dolt sql -q "CREATE table t (pk int, val int)"
    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (pk1)"

    [ "$status" -eq 1 ]
    [[ "$output" =~ "key column 'pk1' doesn't exist in table" ]] || false
}

@test "primary-key-changes: same primary key set in different order is detected and blocked on merge" {
    dolt sql -q "CREATE table t (pk int, val int, primary key (pk, val))"
    dolt add .
    dolt commit -am "cm1"

    dolt checkout -b test
    dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (val, pk);"
    [ "$status" -eq 0 ]

    dolt commit -am "cm2"
    run dolt status
    [[ "$output" =~ "nothing to commit, working tree clean" ]] || false

    dolt checkout main

    dolt diff
    run dolt diff test
    # Assert schema diff shows both PK orderings somewhere in the output (regex matches, no order dependency)
    [[ "$output" == *"PRIMARY KEY (\`pk\`,\`val\`)"* ]] || false
    [[ "$output" == *"PRIMARY KEY (\`val\`,\`pk\`)"* ]] || false
    # And assert we have both added and removed PK lines present
    [[ "$output" == *"-  PRIMARY KEY ("* ]] || false
    [[ "$output" == *"+  PRIMARY KEY ("* ]] || false

    dolt sql -q "INSERT INTO t VALUES (1,1)"
    dolt commit -am "insert"

    # Row-level diff should succeed even if PK order differs
    run dolt diff --data test
    [ "$status" -eq 0 ]
    [[ ! "$output" =~ "Primary key sets differ between revisions for table 't'" ]] || false

    run dolt merge test -m "merge other"
    [ "$status" -eq 1 ]
    [[ "$output" =~ 'error: cannot merge because table t has different primary keys' ]] || false

    run dolt sql -q "call dolt_merge('test')"
    [ "$status" -eq 1 ]
    [[ "$output" =~ 'error: cannot merge because table t has different primary keys' ]] || false

}

@test "primary-key-changes: correct diff is returned even with a new added column" {

    dolt sql -q "CREATE table t (pk int, val int, primary key (pk, val))"
    dolt add .
    dolt commit -am "cm1"

    dolt checkout -b test
    dolt sql -q "ALTER TABLE t ADD val2 int"
    dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (val2, pk);"
    [ "$status" -eq 0 ]

    dolt commit -am "cm2"
    run dolt status
    [[ "$output" =~ "nothing to commit, working tree clean" ]] || false

    dolt checkout main

    dolt diff test
    run dolt diff test
    [[ "$output" =~ '-  PRIMARY KEY (`val2`,`pk`)' ]] || false
    [[ "$output" =~ '+  PRIMARY KEY (`pk`,`val`)' ]] || false
}

@test "primary-key-changes: column with duplicates throws an error when added as pk" {
    dolt sql -q "CREATE table t (pk int, val int)"
    dolt add .
    dolt sql -q "INSERT INTO t VALUES (1,1),(2,1)"
    dolt commit -am "cm1"

    run dolt sql -q "ALTER TABLE t ADD PRIMARY KEY (val);"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "duplicate primary key given: [1]" ]] || false
}

@test "primary-key-changes: can drop pk with supporting backup index" {
    dolt sql -q "CREATE table t1 (pk int, val int, primary key (pk, val), key `backup` (pk, val))"
    dolt sql -q "CREATE table c1 (pk int, val int, foreign key (pk, val) references t1 (pk, val))"
    dolt sql -q "alter table t1 drop primary key"

    dolt sql -q "CREATE table t2 (pk int, val int, primary key (pk, val), key `backup` (val))"
    dolt sql -q "CREATE table c2 (pk int, val int, foreign key (val) references t2 (val))"
    dolt sql -q "alter table t2 drop primary key"

    dolt sql -q "CREATE table t3 (pk int, val int, primary key (val, pk), key `backup` (pk))"
    dolt sql -q "CREATE table c3 (pk int, val int, foreign key (val) references t3 (val))"
    run dolt sql -q "alter table t3 drop primary key"
    [ "$status" -eq 1 ]
}

@test "primary-key-changes: foreign key lookup switch to backup index" {
    dolt sql -q "CREATE table t (pk int, val int, primary key (pk, val), key `backup` (val))"
    dolt sql -q "CREATE table c (pk int, val int, foreign key (val) references t (val))"
    dolt sql -q "insert into t values (1,1), (2,2)"
    dolt sql -q "insert into c values (1,1), (2,2)"
    dolt sql -q "alter table t drop primary key"

    run dolt sql -q "select * from c where val = 2" -r csv
    [ $status -eq 0 ]
    [[ "$output" =~ "2,2" ]] || false
}

@test "primary-key-changes: can't add a primary key on a column containing NULLs" {
    dolt sql -q "create table t (pk int, c1 int)"
    dolt sql -q "insert into t values (NULL, NULL)"
    run dolt sql -q "alter table t add primary key(pk)"
    [ $status -eq 1 ]
}

@test "primary-key-changes: create table with primary key adds not null constraint" {
    dolt sql -q "create table t (pk int primary key)"
    run dolt sql -q "show create table t"
    [ $status -eq 0 ]
    [[ "$output" =~ "NOT NULL" ]] || false
}

@test "primary-key-changes: adding primary key also adds not null constraint" {
    dolt sql -q "create table t (pk int)"
    dolt sql -q "alter table t add primary key (pk)"
    run dolt sql -q "show create table t"
    [ $status -eq 0 ]
    [[ "$output" =~ "NOT NULL" ]] || false
}

@test "primary-key-changes: dropping primary key retains not null constraint" {
    dolt sql -q "create table t (pk1 int, pk2 int, c1 int)"
    dolt sql -q "alter table t add primary key (pk1, pk2)"
    dolt sql -q "alter table t drop primary key"
    run dolt sql -q "show create table t"
    [ $status -eq 0 ]
    [[ "$output" =~ "`pk1` int NOT NULL" ]] || false
    [[ "$output" =~ "`pk2` int NOT NULL" ]] || false
    [[ ! "$output" =~ "PRIMARY KEY" ]] || false

    dolt sql -q "show create table t" > res.txt
    run grep 'NOT NULL' res.txt
    [ "$status" -eq 0 ]
    [ "${#lines[@]}" -eq 2 ]
}

@test "primary-key-changes: creating table with null and primary key column throws error" {
    run dolt sql -q "create table t (pk int null primary key)"
    [ $status -eq 1 ]
}

@test "primary-key-changes: creating table with null and primary key column throws error again" {
    run dolt sql -q "create table t (pk int null, primary key(pk))"
    [ $status -eq 1 ]
}

@test "primary-key-changes: can't modify column with conflicting constraints" {
    dolt sql -q "create table t (pk int)"
    run dolt sql -q "alter table t modify (pk int null primary key)"
    [ $status -eq 1 ]
}

@test "primary-key-changes: can't add column with conflicting constraints" {
    dolt sql -q "create table t (c0 int)"
    run dolt sql -q "alter table t add (pk int null primary key)"
    [ $status -eq 1 ]
}

@test "primary-key-changes: can add primary keys on db.table named tables" {
    dolt sql <<SQL
create database mydb;
create table mydb.test(pk int, c1 int);
alter table mydb.test add primary key(pk);
SQL
    run dolt sql -q "show create table mydb.test"
    [ $status -eq 0 ]
    [[ "$output" =~ "PRIMARY KEY" ]] || false
}

@test "primary-key-changes: can add and drop primary keys on keyless db.table named tables" {
    dolt sql -q "CREATE DATABASE mydb"
    dolt sql -q "CREATE TABLE mydb.test(pk INT, c1 VARCHAR(10), c2 BIGINT, c3 INT)"
    dolt sql -q "ALTER TABLE mydb.test ADD PRIMARY KEY(pk, c1)"
    run dolt sql -q "SHOW CREATE TABLE mydb.test"
    [ $status -eq 0 ]
    [[ "$output" =~ "PRIMARY KEY (\`pk\`,\`c1\`)" ]] || false

    dolt sql -q "ALTER TABLE mydb.test DROP PRIMARY KEY"
    run dolt sql -q "SHOW CREATE TABLE mydb.test"
    [ $status -eq 0 ]
    [[ ! "$output" =~ "PRIMARY KEY" ]] || false

    dolt sql -q "SHOW CREATE TABLE mydb.test" > output.txt
    run grep 'NOT NULL' output.txt
    [ "$status" -eq 0 ]
    [ "${#lines[@]}" -eq 2 ]
}

@test "primary-key-changes: can drop and add multiple primary keys on db.table named tables" {
    dolt sql -q "CREATE DATABASE mydb"
    dolt sql -q "CREATE TABLE mydb.test(pk INT PRIMARY KEY, c1 INT, c2 BIGINT, c3 INT)"
    dolt sql -q "ALTER TABLE mydb.test DROP PRIMARY KEY"
    dolt sql -q "SHOW CREATE TABLE mydb.test" > output.txt

    run grep 'NOT NULL' output.txt
    [ "$status" -eq 0 ]
    [ "${#lines[@]}" -eq 1 ]

    dolt sql -q "ALTER TABLE mydb.test ADD PRIMARY KEY(c1, c2)"
    run dolt sql -q "SHOW CREATE TABLE mydb.test"
    [ $status -eq 0 ]
    [[ "$output" =~ "PRIMARY KEY (\`c1\`,\`c2\`)" ]] || false

    dolt sql -q "SHOW CREATE TABLE mydb.test" > output.txt
    run grep 'NOT NULL' output.txt
    [ "$status" -eq 0 ]
    [ "${#lines[@]}" -eq 3 ]
}

@test "primary-key-changes: diff --stat json and stderr warnings on keyed to keyless change" {
    dolt sql -q "CREATE TABLE t (a INT PRIMARY KEY, b INT); INSERT INTO t VALUES (1, 10), (2, 20);"
    dolt commit -Am "init"

    dolt sql -q "ALTER TABLE t DROP PRIMARY KEY"
    dolt commit -Am "drop pk"

    dolt diff --stat --result-format=json HEAD~1 HEAD > out.json 2> err.txt
    run cat out.json
    [ "$status" -eq 0 ]
    [[ "$output" =~ '"stats":{"rows_added":2,"rows_deleted":2,"rows_modified":null,"rows_unmodified":null,"cells_added":null,"cells_deleted":null,"cells_modified":null}' ]] || false
    ! [[ "$output" =~ "Warning (Code 1105):" ]] || false

    [ "$(cat err.txt)" = "Warning (Code 1105): primary key of table t changed between commits HEAD~1 and HEAD: no common key column exists, so all rows are reported as removed and added" ]

    dolt diff --summary HEAD~1 HEAD > out.txt 2> err.txt
    run cat out.txt
    [[ "$output" =~ "| t          | modified  | 1           | 1             |" ]] || false
    [ ! -s err.txt ]

    # each affected table is warned about exactly once
    dolt sql -q "CREATE TABLE t2 (a INT PRIMARY KEY); INSERT INTO t2 VALUES (1); ALTER TABLE t ADD PRIMARY KEY (a)"
    dolt commit -Am "add t2"
    dolt sql -q "ALTER TABLE t DROP PRIMARY KEY; ALTER TABLE t2 DROP PRIMARY KEY"
    for tables in "" "t t2"; do
        dolt diff --stat $tables >/dev/null 2> err.txt
        [ "$(wc -l < err.txt)" -eq 2 ]
        [ "$(grep -c "primary key of table t changed" err.txt)" -eq 1 ]
        [ "$(grep -c "primary key of table t2 changed" err.txt)" -eq 1 ]
    done
}

@test "primary-key-changes: fast-forward merge and log --stat succeed with warning on incompatible pk type change" {
    dolt sql -q "CREATE TABLE bad (a INT PRIMARY KEY, v INT); INSERT INTO bad VALUES (1, 10); CREATE TABLE good (a INT PRIMARY KEY, v INT); INSERT INTO good VALUES (1, 10);"
    dolt commit -Am "init"

    dolt checkout -b feat
    dolt sql -q "ALTER TABLE bad MODIFY COLUMN a BIGINT; INSERT INTO good VALUES (2, 20);"
    dolt commit -am "change pk type and update good"

    dolt checkout main
    run dolt merge feat
    [ "$status" -eq 0 ]
    [[ "$output" =~ "good" ]] || false
    [[ "$output" =~ "Warning: could not count row changes: error running diff stats query: failed to compute diff stat for table bad: primary key set changed: column a is int on the from side and bigint on the to side, so rows cannot be paired across the change" ]] || false

    run dolt log --stat
    [ "$status" -eq 0 ]
    [[ "$output" =~ "change pk type and update good" ]] || false
    [[ "$output" =~ "init" ]] || false
    [[ "$output" =~ "good" ]] || false
    ! [[ "$output" =~ "bad |" ]] || false
    [[ "$output" =~ "Warning: could not count row changes: error running diff stats query: failed to compute diff stat for table bad: primary key set changed: column a is int on the from side and bigint on the to side, so rows cannot be paired across the change" ]] || false

    # diff --stat fails for the incompatible table but still prints the others
    for tables in "" "bad good"; do
        run dolt diff --stat HEAD~1 HEAD $tables
        [ "$status" -eq 1 ]
        [[ "$output" =~ "diff --dolt a/good b/good" ]] || false
        [[ "$output" =~ "1 Row Added" ]] || false
        ! [[ "$output" =~ "No data changes" ]] || false
        [[ "$output" =~ "failed to compute diff stat for table bad: primary key set changed: column a is int on the from side and bigint on the to side, so rows cannot be paired across the change" ]] || false
    done
}

@test "primary-key-changes: diff --schema -r sql emits view changes and diff -r sql preserves table order" {
    dolt sql <<SQL
CREATE TABLE a (id INT PRIMARY KEY);
CREATE TABLE b (id INT PRIMARY KEY, FOREIGN KEY (id) REFERENCES a(id));
CREATE VIEW v AS SELECT 1;
SQL
    dolt commit -Am "base"

    dolt sql <<SQL
ALTER TABLE a ADD COLUMN v INT;
INSERT INTO a VALUES (1, 2);
INSERT INTO b VALUES (1);
CREATE OR REPLACE VIEW v AS SELECT 2;
SQL

    run dolt diff --schema -r sql
    [ "$status" -eq 0 ]
    [[ "$output" =~ "DROP VIEW \`v\`;" ]] || false
    [[ "$output" =~ "CREATE OR REPLACE VIEW v AS SELECT 2;" ]] || false

    for tables in "" "b a"; do
        run dolt diff -r sql $tables
        [ "$status" -eq 0 ]
        a_line=$(echo "$output" | grep -n "INSERT INTO \`a\`" | cut -d: -f1)
        b_line=$(echo "$output" | grep -n "INSERT INTO \`b\`" | cut -d: -f1)
        [ "$a_line" -lt "$b_line" ]
    done
}

@test "primary-key-changes: diff -r sql fails instead of writing a data patch across a primary key change" {
    dolt sql <<SQL
CREATE TABLE t (a INT PRIMARY KEY, b INT NOT NULL);
INSERT INTO t VALUES (1, 2), (2, 2);
CREATE TABLE renamed (a INT PRIMARY KEY, b INT NOT NULL);
SQL
    dolt commit -Am "base"
    dolt sql <<SQL
UPDATE t SET b = 4 WHERE a = 2;
ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b);
ALTER TABLE renamed RENAME COLUMN a TO c;
INSERT INTO renamed VALUES (1, 1);
SQL

    # b was not unique before the update, so the patch would add the key too early
    run dolt diff -r sql t
    [ "$status" -eq 1 ]
    [[ "$output" =~ "Primary key sets differ between revisions for table 't', skipping data diff" ]] || false
    ! [[ "$output" =~ "INSERT INTO" ]] || false

    run dolt diff --schema -r sql t
    [ "$status" -eq 0 ]
    [[ "$output" =~ "ADD PRIMARY KEY (b);" ]] || false

    # renaming a key column does not change the key
    run dolt diff -r sql renamed
    [ "$status" -eq 0 ]
    [[ "$output" =~ "INSERT INTO" ]] || false
}

@test "primary-key-changes: diff stats across a primary key change write nothing to storage" {
    dolt sql <<SQL
CREATE TABLE t (a INT PRIMARY KEY, b INT NOT NULL, v INT);
CREATE TABLE other (id INT PRIMARY KEY);
INSERT INTO t WITH RECURSIVE s(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM s WHERE n < 99) SELECT x.n * 100 + y.n, 10000 - x.n * 100 - y.n, 0 FROM s x, s y;
SQL
    dolt commit -Am "base"
    # edit first, so storage never holds the old rows under the new key
    dolt sql -q "UPDATE t SET v = 1; ALTER TABLE t DROP PRIMARY KEY, ADD PRIMARY KEY (b, a)"

    # the insert persists any chunks the diffs leave behind in the same process
    insert="INSERT INTO other VALUES (1)"
    cp -r .dolt without_diffs
    dolt sql -q "$insert"
    want=$(wc -c < .dolt/noms/vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv)
    rm -rf .dolt && mv without_diffs .dolt
    dolt sql -q "SELECT * FROM dolt_diff_summary('HEAD', 'WORKING'); SELECT * FROM dolt_diff_stat('HEAD', 'WORKING'); $insert"
    [ "$(wc -c < .dolt/noms/vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv)" -eq "$want" ]
}
