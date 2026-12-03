#!/usr/bin/env bats
load $BATS_TEST_DIRNAME/helper/common.bash

setup() {
    setup_common
    mkdir no-dolt-dir-$$
    cd no-dolt-dir-$$
}

teardown() {
    cd ../
    teardown_common
    rm -rf $BATS_TMPDIR/no-dolt-dir-$$
    teardown_tcp_tarpit
}

@test "no-repo: checking we have a dolt executable available" {
    command -v dolt
}

@test "no-repo: invoking dolt with no arguments" {
    run dolt
    [ "$status" -eq 1 ]
    [ "${lines[0]}" = "Valid commands for dolt are" ]

    # Check help output for supported commands
    [[ "$output" =~ "init - Create an empty Dolt data repository." ]] || false
    [[ "$output" =~ "status - Show the working tree status." ]] || false
    [[ "$output" =~ "add - Add table changes to the list of staged table changes." ]] || false
    [[ "$output" =~ "diff - Diff a table." ]] || false
    [[ "$output" =~ "reset - Remove table changes from the list of staged table changes." ]] || false
    [[ "$output" =~ "clean - Remove untracked tables from working set." ]] || false
    [[ "$output" =~ "commit - Record changes to the repository." ]] || false
    [[ "$output" =~ "sql - Run a SQL query against tables in repository." ]] || false
    [[ "$output" =~ "sql-server - Start a MySQL-compatible server." ]] || false
    [[ "$output" =~ "log - Show commit logs." ]] || false
    [[ "$output" =~ "branch - Create, list, edit, delete branches." ]] || false
    [[ "$output" =~ "checkout - Checkout a branch or overwrite a table from HEAD." ]] || false
    [[ "$output" =~ "merge - Merge a branch." ]] || false
    [[ "$output" =~ "conflicts - Commands for viewing and resolving merge conflicts." ]] || false
    [[ "$output" =~ "cherry-pick - Apply the changes introduced by an existing commit." ]] || false
    [[ "$output" =~ "revert - Undo the changes introduced in a commit." ]] || false
    [[ "$output" =~ "clone - Clone from a remote data repository." ]] || false
    [[ "$output" =~ "fetch - Update the database from a remote data repository." ]] || false
    [[ "$output" =~ "pull - Fetch from a dolt remote data repository and merge." ]] || false
    [[ "$output" =~ "push - Push to a dolt remote." ]] || false
    [[ "$output" =~ "config - Dolt configuration." ]] || false
    [[ "$output" =~ "remote - Manage set of tracked repositories." ]] || false
    [[ "$output" =~ "backup - Manage a set of server backups." ]] || false
    [[ "$output" =~ "login - Login to a dolt remote host." ]] || false
    [[ "$output" =~ "creds - Commands for managing credentials." ]] || false
    [[ "$output" =~ "ls - List tables in the working set." ]] || false
    [[ "$output" =~ "schema - Commands for showing and importing table schemas." ]] || false
    [[ "$output" =~ "table - Commands for copying, renaming, deleting, and exporting tables." ]] || false
    [[ "$output" =~ "tag - Create, list, delete tags." ]] || false
    [[ "$output" =~ "blame - Show what revision and author last modified each row of a table." ]] || false
    [[ "$output" =~ "constraints - Commands for handling constraints." ]] || false
    [[ "$output" =~ "read-tables - Fetch table(s) at a specific commit into a new dolt repo" ]] || false
    [[ "$output" =~ "gc - Cleans up unreferenced data from the repository." ]] || false
    [[ "$output" =~ "filter-branch - Edits the commit history using the provided query." ]] || false
    [[ "$output" =~ "merge-base - Find the common ancestor of two commits." ]] || false
    [[ "$output" =~ "version - Displays the version for the Dolt binary." ]] || false
    [[ "$output" =~ "dump - Export all tables in the working set into a file." ]] || false
}

@test "no-repo: dolt --help exits 0" {
    run dolt --help
    [ "$status" -eq 0 ]
    [ "${lines[0]}" = "Valid commands for dolt are" ]

    # Check help output for supported commands (spotcheck)
    [[ "$output" =~ "init - Create an empty Dolt data repository." ]] || false
    [[ "$output" =~ "status - Show the working tree status." ]] || false
}

@test "no-repo: check all commands for valid help text" {
    # pipe all commands to a file
    # cut -s suppresses the line if it doesn't contain the delim
    dolt | awk -F ' - ' '/ - / {print $1}' > all_raw.txt
    sed "s/ //g" all_raw.txt > all.txt

    # filter out commands without "-h"
    cat all.txt \
        | sed "s/version//g"   \
        > commands.txt

    touch subcommands.txt

    cat commands.txt | while IFS= read -r cmd;
    do
        if [ -z "$cmd" ]; then
            continue
        fi

        run dolt "$cmd" -h
        [ "$status" -eq 0 ]

        if [[ "$output" =~ "Valid commands for dolt $cmd are" ]]; then
            echo "$output" | awk -F ' - ' "/ - / {print \"$cmd\", \$1}" >> subcommands.txt
            continue
        fi

        [[ "$output" =~ "NAME" ]] || false
        [[ "$output" =~ "DESCRIPTION" ]] || false
    done

    cat subcommands.txt | while IFS= read -r cmd;
    do
        if [ -z "$cmd" ]; then
            continue
        fi

        run dolt $cmd -h

        [ "$status" -eq 0 ]

        [[ "$output" =~ "NAME" ]] || false
        [[ "$output" =~ "DESCRIPTION" ]] || false
    done

}

@test "no-repo: testing dolt version output" {
    run dolt version
    [ "$status" -eq 0 ]
    regex='dolt version [0-9]+.[0-9]+.[0-9]+'
    [[ "$output" =~ $regex ]] || false
    [[ ! "$output" =~ "database storage format" ]] || false
}

@test "no-repo: dolt version does not need write permissions" {
    chmod 555 .
    dolt version
    chmod 755 .
}

@test "no-repo: dolt version does not fail on empty .dolt dir" {
    mkdir .dolt
    run dolt version
    [ "$status" -eq 0 ]
}

@test "no-repo: dolt version prints out of date warning" {
    echo "3.0.0" > $DOLT_ROOT_PATH/.dolt/version_check.txt

    run dolt version
    [ "$status" -eq 0 ]
    [[ "$output" =~ "Warning: you are on an old version of Dolt" ]] || false
}

@test "no-repo: dolt version ahead of saved version does not print warning" {
    echo "1.27.0" > $DOLT_ROOT_PATH/.dolt/version_check.txt

    run dolt version
    [ "$status" -eq 0 ]
    [[ ! "$output" =~ "Warning: you are on an old version of Dolt" ]] || false
}

@test "no-repo: dolt version with bad version_check.txt does not print error" {
    echo "bad version" > $DOLT_ROOT_PATH/.dolt/version_check.txt

    run dolt version
    [ "$status" -eq 0 ]
    [[ ! "$output" =~ "failed to parse version number" ]] || false
}

@test "no-repo: disabling version check suppresses out of date warning" {
    echo "3.0.0" > $DOLT_ROOT_PATH/.dolt/version_check.txt
    dolt config --global --add versioncheck.disabled true

    run dolt version
    [ "$status" -eq 0 ]
    [[ ! "$output" =~ "Warning: you are on an old version of Dolt" ]] || false
}

@test "no-repo: disable version check warning only appears once" {
    echo "3.0.0" > $DOLT_ROOT_PATH/.dolt/version_check.txt

    run dolt version
    [ "$status" -eq 0 ]
    [[ "$output" =~ "Warning: you are on an old version of Dolt" ]] || false
    [[ "$output" =~ "To disable this warning, run 'dolt config --global --add versioncheck.disabled true'" ]] || false

    run dolt version
    [ "$status" -eq 0 ]
    [[ "$output" =~ "Warning: you are on an old version of Dolt" ]] || false
    [[ ! "$output" =~ "To disable this warning, run 'dolt config --global --add versioncheck.disabled true'" ]] || false
}

# Tests for dolt commands outside of a dolt repository
NOT_VALID_REPO_ERROR="The current directory is not a valid dolt repository."
@test "no-repo: dolt status outside of a dolt repository" {
    run dolt status
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt add outside of a dolt repository" {
    run dolt add
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt reset outside of a dolt repository" {
    run dolt reset
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt commit outside of a dolt repository" {
    run dolt commit
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt log outside of a dolt repository" {
    run dolt log
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt diff outside of a dolt repository" {
    run dolt diff
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt merge outside of a dolt repository" {
    run dolt merge
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt branch outside of a dolt repository" {
    run dolt branch
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt sql outside of a dolt repository" {
    run dolt sql -q "show databases"
    [ "$status" -eq 0 ]
}

@test "no-repo: dolt sql statements with no databases" {
    run dolt sql -q "show tables"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "no database selected" ]] || false

    run dolt sql -q "create table a (a int primary key)"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "no database selected" ]] || false

    run dolt sql -q "show triggers"
    [ "$status" -eq 1 ]
    [[ "$output" =~ "no database selected" ]] || false
}

@test "no-repo: dolt checkout outside of a dolt repository" {
    run dolt checkout
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt remote outside of a dolt repository" {
    run dolt remote
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt push outside of a dolt repository" {
    run dolt push
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt pull outside of a dolt repository" {
    run dolt pull
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt fetch outside of a dolt repository" {
    run dolt fetch
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt ls outside of a dolt repository" {
    run dolt ls
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt table outside of a dolt repository" {
    run dolt table
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "Valid commands for dolt table are" ]
    # Check help output for supported commands
    [[ "$output" =~ "import -" ]] || false
    [[ "$output" =~ "export -" ]] || false
    [[ "$output" =~ "rm -" ]] || false
    [[ "$output" =~ "mv -" ]] || false
    [[ "$output" =~ "cp -" ]] || false
}

@test "no-repo: dolt table import outside of a dolt repository" {
    run dolt table import
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt table rm outside of a dolt repository" {
    run dolt table rm
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt table mv outside of a dolt repository" {
    run dolt table mv
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt table cp outside of a dolt repository" {
    run dolt table cp
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt schema show outside of a dolt repository" {
    run dolt schema show
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "$NOT_VALID_REPO_ERROR" ]
}

@test "no-repo: dolt conflicts outside of a dolt repository" {
    run dolt conflicts
    [ "$status" -ne 0 ]
    [ "${lines[0]}" = "Valid commands for dolt conflicts are" ]
    # Check help output for supported commands
    [[ "$output" =~ "cat -" ]] || false
    [[ "$output" =~ "resolve -" ]] || false
}

@test "no-repo: initializing a dolt repository" {
    mkdir dolt-repo-$$-new
    cd dolt-repo-$$-new
    run dolt init
    [ "$status" -eq 0 ]
    [[ "$output" =~ "Successfully initialized dolt data repository." ]] || false
    [ -d .dolt ]
    [ -d .dolt/noms ]
    [ -f .dolt/config.json ]
    [ -f .dolt/repo_state.json ]
    [ ! -f README.md ]
    [ ! -f LICENSE.md ]
    cd ../
    rm -rf $BATS_TMPDIR/dolt-repo-$$-new
}

@test "no-repo: dolt init should not stomp existing LICENSE.md and README.md" {
    echo "greatest README ever" > README.md
    echo "greatest LICENSE ever" > LICENSE.md
    dolt init
    grep "greatest README ever" README.md
    grep "greatest LICENSE ever" LICENSE.md
}

@test "no-repo: all versions of help work outside a repository" {
    dolt checkout --help
    run dolt checkout -help
    [ "$status" -eq 0 ]
    [[ ! "$output" =~ "{{.LessThan}}" ]] || false
    run dolt checkout help
    [ "$status" -ne 0 ]
}

@test "no-repo: don't panic if invalid HOME" {
    DOLT_ROOT_PATH=
    HOME=/this/is/garbage
    run dolt status
    [ "$status" -eq 1 ]
    [[ ! "$output" =~ "panic" ]] || false
    [[ "$output" =~ "Failed to load the HOME directory" ]] || false
}

@test "no-repo: dolt login exits when receiving SIGINT" {
    dolt login & # run this in the background
    PID=$! # capture background PID
    sleep 1 # Wait a sec
    kill -SIGINT $PID # Send SIGINT (CTRL + C) to PID
    sleep 1 # Wait another sec
    run grep -q 'dolt' <(ps) # Ensure no process named dolt is running
    [ "$output" == "" ]
    run kill -9 $PID # Kill process if it doesn't pass
}

@test "no-repo: check that we correctly parse args when connecting with a username that matches a subcommand" {
    run dolt --user ls sql -q "select 1"

    [ "$status" -eq 0 ]
    [[ "$output" =~ "1" ]] || false
}

@test "no-repo: check that we error on commands with no subcommand" {
    run dolt --user admin

    [ "$status" -eq 1 ]
    [[ "$output" =~ "No valid dolt subcommand found. See 'dolt --help' for usage." ]] || false
}

@test "no-repo: check that we error on invalid subcommand" {
    run dolt --user admin notarealcommand

    [ "$status" -eq 1 ]
    [[ "$output" =~ "Unknown Command notarealcommand" ]] || false
}

# Removes all access to a directory. chmod has no effect on Windows, so deny access with an ACL there.
deny_all_access() {
    if [ "$IS_WINDOWS" == true ]; then
        MSYS2_ARG_CONV_EXCL='*' icacls "$(cygpath -w "$1")" /deny "$USERNAME:(OI)(CI)F" >/dev/null
    else
        chmod 000 "$1"
    fi
}

# Leaves a directory traversable but neither listable nor writable.
allow_traverse_only() {
    if [ "$IS_WINDOWS" == true ]; then
        MSYS2_ARG_CONV_EXCL='*' icacls "$(cygpath -w "$1")" /deny "$USERNAME:(OI)(CI)(RD,W)" >/dev/null
    else
        chmod 000 "$1"
        chmod a+x "$1"
    fi
}

# Windows reports "Access is denied." where other platforms say "permission denied".
permission_denied='permission denied|Access is denied'

@test "no-repo: the global dolt directory is not accessible due to permissions" {
    noPermissionsDir=$(mktemp -d -t noPermissions-XXXX)
    deny_all_access "$noPermissionsDir"
    DOLT_ROOT_PATH=$noPermissionsDir

    run dolt version
    [ "$status" -eq 1 ]
    [[ "$output" =~ "Failed to load the global config" ]] || false
    [[ "$output" =~ $permission_denied ]] || false

    run dolt sql
    [ "$status" -eq 1 ]
    [[ "$output" =~ "Failed to load the global config" ]] || false
    [[ "$output" =~ $permission_denied ]] || false

    run dolt sql-server
    [ "$status" -eq 1 ]
    [[ "$output" =~ "Failed to load the global config" ]] || false
    [[ "$output" =~ $permission_denied ]] || false
}

@test "no-repo: the global dolt directory is accessible, but not writable" {
    noPermissionsDir=$(mktemp -d -t noPermissions-XXXX)
    allow_traverse_only "$noPermissionsDir"
    DOLT_ROOT_PATH=$noPermissionsDir

    run dolt version
    [ "$status" -eq 1 ]
    [[ "$output" =~ "Failed to load the global config" ]] || false
    [[ "$output" =~ $permission_denied ]] || false

    run dolt sql
    [ "$status" -eq 1 ]
    [[ "$output" =~ "Failed to load the global config" ]] || false
    [[ "$output" =~ $permission_denied ]] || false

    run dolt sql-server
    [ "$status" -eq 1 ]
    [[ "$output" =~ "Failed to load the global config" ]] || false
    [[ "$output" =~ $permission_denied ]] || false
}

with_http_proxy_env() {
    # httpproxy.FromEnvironment checks both exports.
    export https_proxy="http://$1:$2"
    export HTTPS_PROXY="http://$1:$2"
}

assert_failed_http_version_check() {
    run dolt version
    [ "$status" -eq 0 ]
    [[ "$output" =~ "dolt version "[0-9]+.[0-9]+.[0-9]+ ]] || false
    [[ "$output" =~ "Warning: unable to query latest released Dolt version" ]] || false
    [ -f "$DOLT_ROOT_PATH/.dolt/version_check.txt" ]

    run dolt version
    [ "$status" -eq 0 ]
    [[ ! "$output" =~ "Warning: unable to query latest released Dolt version" ]] || false
}

@test "no-repo: dolt version records failed check and does not retry on unreachable network" {
    # https://github.com/dolthub/dolt/issues/12021
    rm -f "$DOLT_ROOT_PATH"/.dolt/version_check.txt
    with_http_proxy_env "127.0.0.1" "$(definePORT)"

    assert_failed_http_version_check
}

# Start a passive TCP listening socket that accepts 3-way handshake, but never
# responds to any data sent.
# Globals:
#   TARPIT_PID
#   TARPIT_READY
# Arguments:
#   1: tarpit_host
#   2: tarpit_port
setup_tcp_tarpit() {
    TARPIT_HOST="$1"
    TARPIT_PORT="$2"
    with_http_proxy_env "$TARPIT_HOST" "$TARPIT_PORT"

    TARPIT_READY="$BATS_TEST_TMPDIR/tarpit$$.ready"
    # Windows python cannot resolve a Git Bash path such as /tmp/x.
    local python_ready_path="$TARPIT_READY"
    if [ "$IS_WINDOWS" == true ]; then
        python_ready_path=$(cygpath -m "$TARPIT_READY")
    fi
    python - <<EOF >/dev/null 2>&1 3>&- &
import socket
import threading

s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(('$TARPIT_HOST', $TARPIT_PORT))
s.listen(1)
open('$python_ready_path', 'w').close()
threading.Event().wait()
EOF
    TARPIT_PID=$!

    wait_for_file "$TARPIT_READY"
}

teardown_tcp_tarpit() {
    if [ -n "${TARPIT_PID:-}" ]; then
        kill "$TARPIT_PID" 2>/dev/null || true
        wait "$TARPIT_PID" 2>/dev/null || true
        TARPIT_PID=""
    fi
    rm -f "${TARPIT_READY:-}"
}

@test "no-repo: dolt version records failed check and does not retry on slow proxy" {
    # https://github.com/dolthub/dolt/issues/12021
    rm -f "$DOLT_ROOT_PATH"/.dolt/version_check.txt
    setup_tcp_tarpit "127.0.0.1" "$(definePORT)"

    START=$SECONDS
    assert_failed_http_version_check
    ELAPSED=$((SECONDS - START))
    [ "$ELAPSED" -ge 3 ] # versionHTTPTimeout
    # The second version check must skip HTTP request after a cached fail.
    [ "$ELAPSED" -lt 6 ]
}

@test "no-repo: DOLT_DISABLE_VERSION_CHECKS suppresses out of date warning" {
    # https://github.com/dolthub/dolt/issues/12479
    rm -f "$DOLT_ROOT_PATH"/.dolt/version_check.txt
    with_http_proxy_env "127.0.0.1" "$(definePORT)"

    run env DOLT_DISABLE_VERSION_CHECKS=1 dolt version
    [ "$status" -eq 0 ]
    [[ ! "$output" =~ "Warning: unable to query latest released Dolt version" ]] || false
    [ ! -f "$DOLT_ROOT_PATH/.dolt/version_check.txt" ]

    echo "3.0.0" > $DOLT_ROOT_PATH/.dolt/version_check.txt

    for val in 1 true TRUE t; do
        run env DOLT_DISABLE_VERSION_CHECKS="$val" dolt version
        [ "$status" -eq 0 ]
        [[ ! "$output" =~ "Warning: you are on an old version of Dolt" ]] || false
    done

    for val in 0 false f invalid; do
        run env DOLT_DISABLE_VERSION_CHECKS="$val" dolt version
        [ "$status" -eq 0 ]
        [[ "$output" =~ "Warning: you are on an old version of Dolt" ]] || false
    done

    dolt config --global --add versioncheck.disabled true
    run env DOLT_DISABLE_VERSION_CHECKS=false dolt version
    [ "$status" -eq 0 ]
    [[ ! "$output" =~ "Warning: you are on an old version of Dolt" ]] || false
}
