source "${BASH_SOURCE[0]%/*}/windows-compat.bash"
source "${BASH_SOURCE[0]%/*}/local-remote.bash"

if [ -z "${IS_MAC+x}" ]; then
    IS_MAC=false
    [ "$(uname)" = "Darwin" ] && IS_MAC=true
fi

if [ -z "$BATS_TMPDIR" ]; then
    export BATS_TMPDIR=$HOME/batstmp/
    mkdir $BATS_TMPDIR
fi

export DOLT_CONTEXT_VALIDATION_ENABLED=true
export DOLT_ENABLE_DYNAMIC_ASSERTS=true

# Every dolt command that isn't init/config/send-metrics spawns a detached, untracked
# `dolt send-metrics` child process on exit to flush usage events (see flushEventsDir in
# cmd/dolt/dolt.go). That process can still be reading/writing/locking files under the
# global config dir after the parent dolt command (or a killed sql-server) has exited,
# racing with a test's teardown removing that same directory. Disable it for bats runs.
export DOLT_DISABLE_EVENT_FLUSH=true

nativebatsdir() { echo `nativepath $BATS_TEST_DIRNAME/$1`; }
batshelper() { echo `nativebatsdir helper/$1`; }

stash_current_dolt_user() {
    export STASHED_DOLT_USER_NAME=`dolt config --global --get user.name`
    export STASHED_DOLT_USER_EMAIL=`dolt config --global --get user.email`
}

restore_stashed_dolt_user() {
    dolt config --global --add user.name "$STASHED_DOLT_USER_NAME"
    dolt config --global --add user.email "$STASHED_DOLT_USER_EMAIL"
    unset STASHED_DOLT_USER_NAME STASHED_DOLT_USER_EMAIL
}

set_dolt_user() {
    dolt config --global --add user.name "$1" > /dev/null 2>&1
    dolt config --global --add user.email "$2" > /dev/null 2>&1
}

unset_dolt_user() {
  dolt config --global --unset user.name
  dolt config --global --unset user.email
}

current_dolt_user_name() {
    dolt config --global --get user.name
}

current_dolt_user_email() {
    dolt config --global --get user.email
}

# get_head_commit returns the commit hash for the current HEAD
# optionally takes a branch name as an argument to get the head commit of that branch
get_head_commit() {
  branch=$1
  if [ -z "$branch" ]; then
    dolt log -n 1 | grep -m 1 commit | cut -c 13-44
  else
    dolt --branch "$branch" log -n 1 | grep -m 1 commit | cut -c 13-44
  fi
}

dolt_log_in_PST() {
    TZ=PST+8 dolt log -n1
}

setup_no_dolt_init() {
    # Ensure locally installed dolt (via `go install`) takes precedence
    export PATH=~/go/bin:$PATH
    cd $BATS_TMPDIR
    
    # remove directory if exists
    # reruns recycle pids
    rm -rf "dolt-repo-$$"

    # Append the directory name with the pid of the calling process so
    # multiple tests can be run in parallel on the same machine
    mkdir "dolt-repo-$$"
    cd "dolt-repo-$$"

    if [ -z "$DOLT_TEST_RETRIES" ]; then
        export BATS_TEST_RETRIES="$DOLT_TEST_RETRIES"
    fi

    # Our tests use a mix of root and dolt users, and the CLI
    # commands which authenticate will block for user input if we don't
    # set DOLT_CLI_PASSWORD - so we set it to the empty string by default.
    # The DOLT_SILENCE_USER_REQ_FOR_TESTING environment variable is to skip
    # a check which errors out if a password is presented but no user is specified.
    # The combination of these two flags allows us to avoid altering hundreds
    # of existing tests which predate the authentication restrictions added
    # during the cli -> sql migration.
    export DOLT_CLI_PASSWORD=""
    export DOLT_SILENCE_USER_REQ_FOR_TESTING="Y"
}

assert_feature_version() {
    run dolt version --feature
    # Tests that don't end in a valid dolt dir will fail the above
    # command, don't check its output in that case
    if [ "$status" -eq 0 ]; then
        [[ "$output" =~ "feature version: 7" ]] || exit 1
    else
      # Clear status to avoid BATS failing if this is the last run command
      status=0
    fi
}

setup_common() {
    setup_no_dolt_init
    dolt init
    setup_remote_server
}

teardown_common() {
    # rm -rf can fail with a "directory not empty" error in some cases. This seems to be a misleading
    # error message; the real error is that a file is still in use. Instead of waiting longer for
    # any processes to finish, we just ignore any error removing temp files and use 'true' as the last
    # command in this function to ensure that teardown_common doesn't fail a test just because we
    # couldn't delete any temporary test files.
    teardown_remote_server
    rm -rf "$BATS_TMPDIR/dolt-repo-$$"
    true
}

log_status_eq() {
    if ! [ "$status" -eq $1 ]; then
        echo "status: expected $1, received $status"
        printf "output:\n$output"
        exit 1
    fi
}

log_output_has() {
    if ! [[ "$output" =~ $1 ]]; then
        echo "output did not have $1"
        printf "output:\n$output"
        exit 1
    fi
}

# Removes all access to a file or directory. chmod has no effect on Windows, so deny access with an ACL there.
deny_all_access() {
    if [ "$IS_WINDOWS" == true ]; then
        local rights="F"
        if [ -d "$1" ]; then
            rights="(OI)(CI)F"
        fi
        MSYS2_ARG_CONV_EXCL='*' icacls "$(cygpath -w "$1")" /deny "$USERNAME:$rights" >/dev/null
    else
        chmod 000 "$1"
    fi
}

# Makes a directory and everything in it read-only. allow_write_access undoes it.
# On Windows this names each write right: the generic W right also covers rights that reading needs.
deny_write_access() {
    if [ "$IS_WINDOWS" == true ]; then
        MSYS2_ARG_CONV_EXCL='*' icacls "$(cygpath -w "$1")" /deny "$USERNAME:(OI)(CI)(WD,AD,WEA,WA,DE,DC)" >/dev/null
    else
        chmod -R a-w "$1"
    fi
}

allow_write_access() {
    if [ "$IS_WINDOWS" == true ]; then
        MSYS2_ARG_CONV_EXCL='*' icacls "$(cygpath -w "$1")" /remove:d "$USERNAME" >/dev/null
    else
        chmod -R u+w "$1"
    fi
}

# Windows reports "Access is denied." where other platforms say "permission denied".
permission_denied='permission denied|Access is denied'

parquet() {
  if [ -z "$PARQUET_RUNTIME_JAR" ]; then
    echo "must supply PARQUET_RUNTIME_JAR to use parquet cli"
    exit 1
  else
    out=$(hadoop jar "$PARQUET_RUNTIME_JAR" org.apache.parquet.cli.Main "$@")
    echo "$out"
  fi
}

wait_for_file() {
  local file="$1"
  local retries="${2:-40}"
  local interval="${3:-0.1}"

  for ((i=0; i<retries; i++)); do
    if [ -f "$file" ]; then
      return 0
    fi
    sleep "$interval"
  done

  echo "Timed out waiting for file: $file"
  return 1
}

# get_memory_kb(<PID>) returns the resident memory or working set size in KB
# for the specified process PID.
#
# Arguments:
#   $1 - process PID
# Outputs:
#   STDOUT - process memory in KB
get_memory_kb() {
    pid="$1"

    if [ "$IS_WINDOWS" == true ]; then
        winpid="$pid"
        if [ -f "/proc/$pid/winpid" ]; then
            winpid=$(cat "/proc/$pid/winpid")
        fi
        tasklist //FI "PID eq $winpid" //FO CSV //NH | awk -F'","' '{print $5}' | tr -d '", K\r'
    else
        ps -o rss= -p "$pid" | tr -d ' '
    fi
}

nativevar DOLT_ROOT_PATH $BATS_TMPDIR/config-$$ /p
dolt config --global --add metrics.disabled true > /dev/null 2>&1
set_dolt_user "Bats Tests" "bats@email.fake" 
