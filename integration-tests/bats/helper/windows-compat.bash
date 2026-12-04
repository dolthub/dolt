nativepath() { echo "$1"; }
nativevar() { eval export "$1"="$2"; }
skiponwindows() { :; }
# Prints the command dolt should run to execute the given bash script.
scriptcommand() { echo "$1"; }
# Prints a file:// URL for the given path that dolt resolves to the same place as this shell.
fileurl() { echo "file://$1"; }

IS_WINDOWS=${IS_WINDOWS:-false}
WINDOWS_BASE_DIR=${WINDOWS_BASE_DIR:-/mnt/c}

# Detect WSL: it mounts the Windows drive at /mnt/c but runs a Linux kernel.
# /proc/version contains "microsoft" or "WSL" in WSL environments.
IS_WSL=false
if grep -qi microsoft /proc/version 2>/dev/null || grep -qi wsl /proc/version 2>/dev/null; then
    IS_WSL=true
fi

if { [ -d "$WINDOWS_BASE_DIR"/Windows/System32 ] && [ "$IS_WSL" == false ]; } || [ "$IS_WINDOWS" == true ]; then
    IS_WINDOWS=true
    if [ ! -d "$WINDOWS_BASE_DIR"/batstmp ]; then
        mkdir "$WINDOWS_BASE_DIR"/batstmp
    fi
    # Several helpers source this file. Create the temp dir only once, so paths already built from
    # BATS_TMPDIR, such as DOLT_ROOT_PATH in common.bash, stay valid.
    if [ -z "${WINDOWS_BATS_TMPDIR:-}" ]; then
        WINDOWS_BATS_TMPDIR=`TMPDIR="$WINDOWS_BASE_DIR"/batstmp mktemp -d -t dolt-bats-tests-XXXXXX`
    fi
    BATS_TMPDIR=$WINDOWS_BATS_TMPDIR
    export BATS_TMPDIR
    nativepath() {
        wslpath -w "$1"
    }
    nativevar() {
        eval export "$1"="$2"
        export WSLENV="$1$3"
    }
    skiponwindows() {
        skip "$1"
    }
    # Windows cannot execute a script directly, so run it through bash.
    scriptcommand() {
        echo "bash $1"
    }
    # Git Bash paths such as /tmp/x mean nothing to dolt.exe when embedded in a URL.
    fileurl() {
        echo "file:///$(cygpath -m "$1")"
    }
fi
