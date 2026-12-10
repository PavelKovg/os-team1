#!/bin/bash
# Row 13 of Details 2: kill -9 the server in the middle of a job, start it again.
# Run from anywhere after `make`:   bash tests/test_row13.sh
# Uses the server/worker from common.sh (PORT=... TEAM=... to override).
# The server runs in a temporary folder, so your repo's jobs.log/out/ are untouched.
# KEEP=1 keeps that folder (jobs.log, server.log, worker.log) after the run.

. "$(dirname "${BASH_SOURCE[0]}")/common.sh"

row 13 "kill -9 the server in the middle of a job, start it again"

start_system 1 || { fail "system did not start"; summary; exit 1; }

# A finishes before the crash, B is RUNNING at the crash, C is still QUEUED.
A=$(c submit "echo a" 10 | head -n 1)
wait_state "$A" 'DONE' 5 || fail "A never reached DONE before the crash" "last: '$LAST_STATUS'"

B=$(c submit "sleep 4" 20 | head -n 1)
Q=$(c submit "echo c" 10 | head -n 1)
wait_state "$B" 'RUNNING' 5 || fail "B never reached RUNNING before the crash" "last: '$LAST_STATUS'"

echo "--- kill -9 the server, kill -TERM the worker, start both again ---"
kill -9 "$SERVER_PID" 2>/dev/null
kill -TERM "$WORKER_PID" 2>/dev/null
{ wait "$SERVER_PID" "$WORKER_PID"; } 2>/dev/null
SERVER_PID=""; WORKER_PID=""

start_system 1 || { fail "system did not restart"; summary; exit 1; }

# B has to run again from scratch (~4 s) and C after it: allow plenty of time.
for id in "$A" "$B" "$Q"; do
    wait_state "$id" '^[^ ]+ DONE' 20
done

check "A status" "$(c status "$A" | head -n 1)" "$A DONE 0"
check "B status" "$(c status "$B" | head -n 1)" "$B DONE 0"
check "C status" "$(c status "$Q" | head -n 1)" "$Q DONE 0"
check "A output" "$(c fetch "$A" | head -n 1)" "a"
check "C output" "$(c fetch "$Q" | head -n 1)" "c"
check "D id continues" "$(c submit "echo d" 10 | head -n 1)" "T${TEAM}-4"

echo
echo "--- jobs.log ---"
cat "$WORKDIR/jobs.log"
echo "--- out/ ---"
ls "$WORKDIR/out"

summary
