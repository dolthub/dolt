#!/usr/bin/env bats
load $BATS_TEST_DIRNAME/helper/common.bash

setup() {
    setup_common
    dolt branch side
    dolt --branch side commit --allow-empty -m "different head"
}

teardown() {
    teardown_common
}

@test "get_head_commit returns full hashes without color for current and named branches" {
    export NO_COLOR=1
    current=$(dolt sql -r csv -q "SELECT HASHOF('HEAD')" | tail -n 1)
    side=$(dolt sql -r csv -q "SELECT HASHOF('side')" | tail -n 1)
    [ "${#current}" -eq 32 ]
    [ "${#side}" -eq 32 ]
    [ "$current" != "$side" ]
    [ "$(get_head_commit)" = "$current" ]
    [ "$(get_head_commit side)" = "$side" ]
}
