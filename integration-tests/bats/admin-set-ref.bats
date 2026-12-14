#!/usr/bin/env bats
load $BATS_TEST_DIRNAME/helper/common.bash

setup() {
    setup_common
}

teardown() {
    teardown_common
}

# Asserts that the named branch does not exist in the current repository.
assert_branch_absent() {
    run dolt branch --list "$1"
    [ "$status" -eq 0 ]
    [[ ! "$output" =~ "$1" ]] || false
}

@test "admin-set-ref: set-ref --branch sets the branch and exits 0" {
    h=`get_head_commit`

    run dolt admin set-ref --branch feature --to "$h"
    [ "$status" -eq 0 ]

    run dolt branch --list feature
    [ "$status" -eq 0 ]
    [[ "$output" =~ "feature" ]] || false
}

@test "admin-set-ref: set-ref rejects --branch together with --remote-name and exits 1" {
    h=`get_head_commit`

    run dolt admin set-ref --branch feature --remote-name origin --remote-branch main --to "$h"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "mutually exclusive" ]] || false
    [[ ! "$output" =~ "panic" ]] || false
    assert_branch_absent feature
}

@test "admin-set-ref: set-ref rejects --branch together with --remote-branch and exits 1" {
    h=`get_head_commit`

    run dolt admin set-ref --branch feature --remote-branch main --to "$h"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "mutually exclusive" ]] || false
    [[ ! "$output" =~ "panic" ]] || false
    assert_branch_absent feature
}

@test "admin-set-ref: set-ref rejects --remote-name without --remote-branch and exits 1" {
    h=`get_head_commit`

    run dolt admin set-ref --remote-name origin --to "$h"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "--remote-name and --remote-branch must both be supplied" ]] || false
    [[ "$output" =~ "--remote-name" ]] || false
    [[ ! "$output" =~ "--branch-name" ]] || false
    [[ ! "$output" =~ "panic" ]] || false
}

@test "admin-set-ref: set-ref rejects --remote-branch without --remote-name and exits 1" {
    h=`get_head_commit`

    run dolt admin set-ref --remote-branch main --to "$h"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "--remote-name and --remote-branch must both be supplied" ]] || false
    [[ ! "$output" =~ "panic" ]] || false
}

@test "admin-set-ref: set-ref with no ref flag reports an error and exits 1" {
    h=`get_head_commit`

    run dolt admin set-ref --to "$h"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "either --branch or --remote-name and --remote-branch must be supplied" ]] || false
    [[ ! "$output" =~ "panic" ]] || false
}

@test "admin-set-ref: set-ref without --to reports an error and exits 1" {
    run dolt admin set-ref --branch feature
    [ "$status" -eq 1 ]
    [[ "$output" =~ "--to must be a valid commit hash" ]] || false
    [[ ! "$output" =~ "panic" ]] || false
    assert_branch_absent feature
}

@test "admin-set-ref: set-ref with an invalid --to hash reports an error and exits 1" {
    run dolt admin set-ref --branch feature --to not-a-hash
    [ "$status" -eq 1 ]
    [[ "$output" =~ "--to must be a valid commit hash" ]] || false
    [[ ! "$output" =~ "panic" ]] || false
    assert_branch_absent feature
}
