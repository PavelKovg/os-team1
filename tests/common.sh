#!/bin/bash
# tests/common.sh - helpers shared by every test script.
# It is SOURCED by the other scripts ( . tests/common.sh ), not run on its own.
#
# What it gives you:
#   - the repository root, the port, the team number (override with PORT=... TEAM=...)
#   - c ...            run ./client against the test server (with a 5 s safety timeout)
#   - start_server / start_worker K / wait_port / stop_all
#   - row / pass / fail / check / summary   (pass-fail bookkeeping)
#   - wait_state, fd_count, zombies_of, is_alive, now_ms
#
# Every test runs the server in its OWN temporary folder, so the server's
# jobs.log and out/ never touch your repository and every run starts clean.
# Set KEEP=1 to keep that folder (logs!) after the run.

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-5000}"
TEAM="${TEAM:-1}"                         # job ids look like T<TEAM>-<n>
WORKDIR="$(mktemp -d /tmp/jobrunner-test.XXXXXX)"

SERVER_PID=""
WORKER_PID=""
BG_PIDS=""                                # helper processes to kill on exit

# ---------------------------------------------------------------- running things

# The client, exactly as the assignment writes it:  $C = ./client 127.0.0.1 5000
# "timeout" makes sure a broken server can hang a test for 5 s, not forever.
c() { timeout "${CLIENT_TIMEOUT:-5}" "$ROOT/client" "$HOST" "$PORT" "$@"; }

now_ms() { echo $(( $(date +%s%N) / 1000000 )); }

build() { ( cd "$ROOT" && make ) >"$WORKDIR/make.log" 2>&1; }

# wait_port [seconds]: wait until something accepts connections on $PORT.
wait_port() {
    local tries=$(( ${1:-5} * 10 )) i
    for ((i = 0; i < tries; i++)); do
        if (exec 3<>"/dev/tcp/$HOST/$PORT") 2>/dev/null; then return 0; fi
        sleep 0.1
    done
    return 1
}

# start_server: runs ./server <port> inside $WORKDIR (jobs.log and out/ live there).
start_server() {
    ( cd "$WORKDIR" && exec "$ROOT/server" "$PORT" ) >>"$WORKDIR/server.log" 2>&1 &
    SERVER_PID=$!
}

# start_worker [K]: runs ./worker <host> <port> <K>
start_worker() {
    ( cd "$WORKDIR" && exec "$ROOT/worker" "$HOST" "$PORT" "${1:-1}" ) >>"$WORKDIR/worker.log" 2>&1 &
    WORKER_PID=$!
}

# start_system [K]: server + worker, and wait until the worker has registered.
start_system() {
    start_server
    wait_port 5 || { echo "server did not start listening on port $PORT"; return 1; }
    start_worker "${1:-1}"
    sleep 1
}

kill_quiet() {                            # kill_quiet <pid>...  (no "Killed" noise)
    local p
    for p in "$@"; do
        [ -n "$p" ] || continue
        kill -9 "$p" 2>/dev/null
        { wait "$p"; } 2>/dev/null
    done
}

stop_all() {
    kill_quiet $SERVER_PID $WORKER_PID $BG_PIDS
    SERVER_PID=""; WORKER_PID=""; BG_PIDS=""
}

cleanup() {
    stop_all
    if [ -z "$KEEP" ]; then
        rm -rf "$WORKDIR"
    else
        echo "logs kept in $WORKDIR"
    fi
}
trap cleanup EXIT

# ---------------------------------------------------------------- looking at processes

proc_state() {                            # one-letter state of a pid, empty if gone
    [ -r "/proc/$1/stat" ] || return 0
    sed 's/^.*) //' "/proc/$1/stat" | cut -d' ' -f1
}

is_alive() {                              # alive = exists and is not a zombie
    local s; s="$(proc_state "$1")"
    [ -n "$s" ] && [ "$s" != "Z" ]
}

fd_count() {                              # how many files a process has open
    ls "/proc/$1/fd" 2>/dev/null | wc -l
}

zombies_of() {                            # zombies whose parent is the given pid
    ps -o pid=,ppid=,stat=,comm= --ppid "$1" 2>/dev/null | awk '$3 ~ /^Z/'
}

# wait_state <id> <regex> <seconds>
# Polls "status <id>" until its first line matches the regex. Returns 1 on time-out.
# The last status line seen is left in $LAST_STATUS.
wait_state() {
    local id="$1" re="$2" limit="$3" end
    end=$(( $(now_ms) + limit * 1000 ))
    while :; do
        LAST_STATUS="$(c status "$id" 2>/dev/null | head -n 1)"
        [[ "$LAST_STATUS" =~ $re ]] && return 0
        (( $(now_ms) >= end )) && return 1
        sleep 0.2
    done
}

# ---------------------------------------------------------------- pass / fail bookkeeping

ROW_ACTIVE=0; ROW_OK=1; ROW=""
ROWS_PASSED=0; ROWS_FAILED=0; FAILED_ROWS=""
CHECKS_PASSED=0; CHECKS_FAILED=0

row_end() {
    [ "$ROW_ACTIVE" = 1 ] || return 0
    if [ "$ROW_OK" = 1 ]; then
        ROWS_PASSED=$((ROWS_PASSED + 1)); echo "=> ROW $ROW: PASS"
    else
        ROWS_FAILED=$((ROWS_FAILED + 1)); FAILED_ROWS="$FAILED_ROWS $ROW"; echo "=> ROW $ROW: FAIL"
    fi
    ROW_ACTIVE=0
}

# row <number> <title>: starts a new row (and closes the previous one).
row() {
    row_end
    ROW="$1"; ROW_OK=1; ROW_ACTIVE=1
    printf '\n--- Row %s: %s\n' "$1" "$2"
}

pass() { CHECKS_PASSED=$((CHECKS_PASSED + 1)); printf '  PASS  %s\n' "$1"; }

fail() {                                  # fail <what> [details]
    CHECKS_FAILED=$((CHECKS_FAILED + 1)); ROW_OK=0
    printf '  FAIL  %s\n' "$1"
    [ -n "$2" ] && printf '          %s\n' "$2"
}

check() {                                 # check <what> <got> <expected>
    if [ "$2" = "$3" ]; then pass "$1"; else fail "$1" "got: '$2'    expected: '$3'"; fi
}

summary() {
    row_end
    echo
    echo "=========================================="
    echo "rows passed: $ROWS_PASSED   rows failed: $ROWS_FAILED"
    [ -n "$FAILED_ROWS" ] && echo "failed rows:$FAILED_ROWS"
    echo "single checks passed: $CHECKS_PASSED   failed: $CHECKS_FAILED"
    echo "=========================================="
    [ "$ROWS_FAILED" -eq 0 ] && [ "$CHECKS_FAILED" -eq 0 ]
}
