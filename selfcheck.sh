#!/bin/bash
# tests/selfcheck.sh - runs the TWELVE rows of section 5.4 of the assignment, unattended.
#
#   Run it from anywhere:        bash tests/selfcheck.sh
#   Another port or team:        PORT=5100 TEAM=12 bash tests/selfcheck.sh
#   Keep the logs afterwards:    KEEP=1 bash tests/selfcheck.sh
#
# It takes about a minute. Exit code 0 = every row passed, 1 = something failed.
# Each row prints PASS/FAIL for its single checks and then "ROW n: PASS|FAIL".
#
# NOTE: this script never runs "sleep 3", "sleep 30" or "sleep 100" itself, because
# rows 4, 5, 6 and 12 count such processes with pgrep -xf and must only see jobs.

. "$(dirname "${BASH_SOURCE[0]}")/common.sh"

ID_RE="^T${TEAM}-[0-9]+$"

# ======================================================================== Row 1
row 1 "make, then ./server and ./worker start and print their lines"
if build; then
    pass "make succeeded"
else
    fail "make failed" "$(tail -n 5 "$WORKDIR/make.log" | tr '\n' ' ')"
fi
for exe in server worker client; do
    [ -x "$ROOT/$exe" ] && pass "executable ./$exe exists" || fail "executable ./$exe is missing"
done
start_server
if wait_port 5; then
    start_worker 1
    sleep 1
else
    fail "server does not listen on port $PORT"
fi
grep -q "^server: listening on port $PORT" "$WORKDIR/server.log" \
    && pass "server printed: server: listening on port $PORT" \
    || fail "server start line not found" "server.log: $(head -n 3 "$WORKDIR/server.log" | tr '\n' ' ')"
grep -q "^worker: connected to $HOST:$PORT, K=1" "$WORKDIR/worker.log" \
    && pass "worker printed: worker: connected to $HOST:$PORT, K=1" \
    || fail "worker start line not found" "worker.log: $(head -n 3 "$WORKDIR/worker.log" | tr '\n' ' ')"

# From here on nothing works without a running server and worker.
if [ -z "$SERVER_PID" ] || ! is_alive "$SERVER_PID"; then
    echo "server is not running, the remaining rows cannot be run"
    summary; exit 1
fi

# ======================================================================== Row 2
row 2 "submit \"echo hello\" -> DONE 0 and the output 'hello'"
ID2="$(c submit "echo hello" 10)"; RC=$?
[[ "$ID2" =~ $ID_RE ]] && pass "submit printed a job id ($ID2)" || fail "submit printed no valid id" "got: '$ID2'"
check "submit exit code" "$RC" "0"
sleep 2
OUT="$(c status "$ID2" | head -n 1)"
check "status after 2 s" "$OUT" "$ID2 DONE 0"
OUT="$(c fetch "$ID2" | head -n 1)"
check "fetch output" "$OUT" "hello"

# ======================================================================== Row 3
row 3 "exit 3 -> DONE 3;  ls /nonexistent -> DONE 2 + 'No such file'"
IDA="$(c submit "exit 3" 10)"
IDB="$(c submit "ls /nonexistent" 10)"
sleep 2
check "exit 3: status" "$(c status "$IDA" | head -n 1)" "$IDA DONE 3"
check "ls /nonexistent: status" "$(c status "$IDB" | head -n 1)" "$IDB DONE 2"
c fetch "$IDA" >/dev/null; check "fetch of exit 3 exits with 0" "$?" "0"
if c fetch "$IDB" | grep -q "No such file"; then
    pass "fetched output contains 'No such file'"
else
    fail "fetched output does not contain 'No such file'" "got: '$(c fetch "$IDB" | head -n 2 | tr '\n' ' ')'"
fi

# ======================================================================== Row 4
row 4 "timeout: submit \"sleep 100\" 2 -> KILLED TIMEOUT, nothing left running"
ID4="$(c submit "sleep 100" 2)"
sleep 4
check "status after 4 s" "$(c status "$ID4" | head -n 1)" "$ID4 KILLED TIMEOUT"
N="$(pgrep -xfc "sleep 100")"
check "pgrep -xf \"sleep 100\" finds nothing" "$N" "0"

# ======================================================================== Row 5
row 5 "cancel a running job: RUNNING -> CANCELLED, process gone"
ID5="$(c submit "sleep 30" 60)"
sleep 1
check "status after 1 s" "$(c status "$ID5" | head -n 1)" "$ID5 RUNNING"
RAW="$(c cancel "$ID5")"; RC=$?; OUT="${RAW%%$'\n'*}"       # first line; RC is the client's exit code
check "cancel prints" "$OUT" "$ID5 CANCELLED"
check "cancel exit code" "$RC" "0"
check "status after cancel" "$(c status "$ID5" | head -n 1)" "$ID5 CANCELLED"
sleep 1
check "pgrep -xf \"sleep 30\" finds nothing" "$(pgrep -xfc "sleep 30")" "0"
RAW="$(c cancel "$ID5")"; RC=$?; OUT="${RAW%%$'\n'*}"
check "cancel of a finished job prints" "$OUT" "$ID5 ALREADY FINISHED"
check "...and exits with 1" "$RC" "1"

# ======================================================================== Row 6
row 6 "K=1: three \"sleep 3\" jobs run one at a time, all DONE 0 within 12 s"
IDS6=()
T0=$(now_ms)
for i in 1 2 3; do IDS6+=("$(c submit "sleep 3" 30)"); done
MAX=0; ALL=0
while :; do
    N="$(pgrep -xfc "sleep 3")"
    (( N > MAX )) && MAX=$N
    DONE_N=0
    for id in "${IDS6[@]}"; do
        [ "$(c status "$id" | head -n 1)" = "$id DONE 0" ] && DONE_N=$((DONE_N + 1))
    done
    [ "$DONE_N" -eq 3 ] && { ALL=1; break; }
    (( $(now_ms) - T0 > 12000 )) && break
    sleep 0.5
done
ELAPSED=$(( $(now_ms) - T0 ))
[ "$MAX" -le 1 ] && pass "never more than one 'sleep 3' at a time (max seen: $MAX)" \
                 || fail "more than K=1 jobs ran at once" "max 'sleep 3' processes seen: $MAX"
[ "$MAX" -ge 1 ] && pass "the jobs were really observed running" || fail "no 'sleep 3' process was ever seen"
[ "$ALL" -eq 1 ] && pass "all three DONE 0 after ${ELAPSED} ms (limit 12000)" \
                 || fail "not all three DONE 0 within 12 s" "last: $(for id in "${IDS6[@]}"; do c status "$id" | head -n 1; done | tr '\n' ';')"

# ======================================================================== Row 7
row 7 "eight clients in the same second: eight different ids within 2 s, all DONE 0 within 25 s"
T0=$(now_ms)
PIDS7=""
for i in 1 2 3 4 5 6 7 8; do
    ( c submit "sleep 2" 10 >"$WORKDIR/r7.$i" 2>&1 ) &
    PIDS7="$PIDS7 $!"
done
wait $PIDS7
T_IDS=$(( $(now_ms) - T0 ))
IDS7=()
for i in 1 2 3 4 5 6 7 8; do IDS7+=("$(head -n 1 "$WORKDIR/r7.$i")"); done
BADN=0; for id in "${IDS7[@]}"; do [[ "$id" =~ $ID_RE ]] || BADN=$((BADN + 1)); done
UNIQ="$(printf '%s\n' "${IDS7[@]}" | sort -u | wc -l)"
check "all eight clients printed a valid id" "$BADN" "0"
check "the eight ids are different" "$UNIQ" "8"
(( T_IDS <= 2000 )) && pass "ids received within ${T_IDS} ms (limit 2000)" || fail "ids took ${T_IDS} ms" "limit is 2000 ms"
ALL=1
for id in "${IDS7[@]}"; do
    LEFT=$(( 25000 - ($(now_ms) - T0) )); (( LEFT < 200 )) && LEFT=200
    wait_state "$id" "^$id DONE 0$" $(( (LEFT + 999) / 1000 )) || { ALL=0; echo "          not done: '$LAST_STATUS'"; }
done
ELAPSED=$(( $(now_ms) - T0 ))
[ "$ALL" -eq 1 ] && (( ELAPSED <= 25500 )) && pass "all eight DONE 0 after ${ELAPSED} ms (limit 25000)" \
                 || fail "not all eight DONE 0 within 25 s" "elapsed ${ELAPSED} ms"

# ======================================================================== Row 8
row 8 "a silent client must not block the others"
exec 9<>"/dev/tcp/$HOST/$PORT"             # connects and types nothing (same as: nc host port)
sleep 0.5
T0=$(now_ms)
ID8="$(c submit "echo x" 10)"
T_SUB=$(( $(now_ms) - T0 ))
exec 9>&- 9<&-
[[ "$ID8" =~ $ID_RE ]] && pass "submit got its id while another client stayed silent ($ID8)" \
                       || fail "submit got no id while a silent client was connected" "got: '$ID8'"
(( T_SUB <= 2000 )) && pass "...within ${T_SUB} ms (limit 2000)" || fail "...but only after ${T_SUB} ms" "limit is 2000 ms"

# ======================================================================== Row 9
row 9 "status of an id that was never issued"
OUT="$(c status "T${TEAM}-99999" | head -n 1)"
c status "T${TEAM}-99999" >/dev/null 2>&1; RC=$?
check "first line" "$OUT" "T${TEAM}-99999 UNKNOWN"
check "exit code" "$RC" "2"

# ======================================================================== Row 10
row 10 "no zombie children of the worker (and the server)"
sleep 1
Z="$(zombies_of "$WORKER_PID")"
[ -z "$Z" ] && pass "ps --ppid <worker pid>: no process in state Z" || fail "zombie children of the worker" "$Z"
Z="$(zombies_of "$SERVER_PID")"
[ -z "$Z" ] && pass "ps --ppid <server pid>: no process in state Z" || fail "zombie children of the server" "$Z"

# ======================================================================== Row 11
row 11 "no leaked file descriptors after 100 \"echo hi\" jobs"
sleep 1
S0="$(fd_count "$SERVER_PID")"; W0="$(fd_count "$WORKER_PID")"
IDS11=()
for i in $(seq 1 100); do IDS11+=("$(c submit "echo hi" 10)"); done
OKN=0
for id in "${IDS11[@]}"; do wait_state "$id" "^$id DONE 0$" 60 && OKN=$((OKN + 1)); done
sleep 1
S1="$(fd_count "$SERVER_PID")"; W1="$(fd_count "$WORKER_PID")"
check "all 100 jobs DONE 0" "$OKN" "100"
check "server open files before = after   ($S0 -> $S1)" "$S1" "$S0"
check "worker open files before = after   ($W0 -> $W1)" "$W1" "$W0"

# ======================================================================== Row 12
row 12 "SIGTERM: worker kills its job, server exits within 2 s, new server starts at once"
ID12="$(c submit "sleep 30" 60)"
sleep 1
kill -TERM "$WORKER_PID"
sleep 2
check "status 2 s after SIGTERM to the worker" "$(c status "$ID12" | head -n 1)" "$ID12 KILLED SIGNAL 9"
check "pgrep -xf \"sleep 30\" finds nothing" "$(pgrep -xfc "sleep 30")" "0"
is_alive "$WORKER_PID" && fail "the worker is still running 2 s after SIGTERM" || pass "the worker has exited"
{ wait "$WORKER_PID"; } 2>/dev/null; WORKER_PID=""
Z="$(zombies_of "$SERVER_PID")"
[ -z "$Z" ] && pass "no zombies" || fail "zombies after the worker exited" "$Z"

kill -TERM "$SERVER_PID"
T0=$(now_ms)
while is_alive "$SERVER_PID" && (( $(now_ms) - T0 < 2500 )); do sleep 0.05; done
T_EXIT=$(( $(now_ms) - T0 ))
if is_alive "$SERVER_PID"; then
    fail "the server did not exit within 2 s of SIGTERM" "still running after ${T_EXIT} ms"
else
    (( T_EXIT <= 2000 )) && pass "the server exited ${T_EXIT} ms after SIGTERM" \
                         || fail "the server needed ${T_EXIT} ms to exit" "limit is 2000 ms"
fi
grep -qi "shutting down\|SIGTERM" "$WORKDIR/server.log" && pass "the server printed a line on SIGTERM" \
                                                         || fail "the server printed no line on SIGTERM"
kill_quiet "$SERVER_PID"; SERVER_PID=""     # only matters if it did not exit

start_server
if wait_port 2; then
    pass "a new ./server $PORT listens at once"
else
    fail "the new server does not listen within 2 s"
fi
grep -q "Address already in use" "$WORKDIR/server.log" \
    && fail "the new server printed 'Address already in use'" || pass "no 'Address already in use'"
check "the new server answers (status of the old job)" "$(c status "$ID12" | head -n 1)" "$ID12 KILLED SIGNAL 9"

summary
