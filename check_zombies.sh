#!/bin/bash
# tests/check_zombies.sh - proves that every child is reaped (zero zombies).
#
#   bash tests/check_zombies.sh
#
# Runs a mixed workload (normal jobs, failing jobs, timeouts, cancels, jobs that
# start grandchildren) and looks at the process table:
#   - while the load runs: how many zombie children the worker has at most (info)
#   - when it is over:     there must be NO zombie child of the worker or the server
#   - nothing the jobs started may survive (no stray "sleep" processes)
#   - after SIGTERM the worker must leave no zombies either
#
# A zombie is a process in state Z: it has died, but nobody called wait() for it.
# Manual check:   ps -o pid,ppid,stat,comm --ppid <worker pid>

. "$(dirname "${BASH_SOURCE[0]}")/common.sh"

build || { echo "make failed:"; tail -n 5 "$WORKDIR/make.log"; exit 1; }
start_system 4 || exit 1

FINAL_RE="^T${TEAM}-[0-9]+ (DONE [0-9]+|KILLED .*|CANCELLED)$"

row 1 "mixed workload, K=4"

# A watcher process samples the number of zombie children of the worker all the time.
(
    max=0
    while :; do
        n="$(zombies_of "$WORKER_PID" | wc -l)"
        (( n > max )) && { max=$n; echo "$max" >"$WORKDIR/zmax"; }
        sleep 0.05
    done
) &
WATCHER=$!
BG_PIDS="$WATCHER"
echo 0 >"$WORKDIR/zmax"

IDS=()
for i in $(seq 1 30); do IDS+=("$(c submit "echo hi" 10)"); done                       # normal
for i in $(seq 1 10); do IDS+=("$(c submit "exit 3" 10)"); done                        # non-zero exit
for i in $(seq 1 5);  do IDS+=("$(c submit "sleep 100" 1)"); done                      # timeout kill
for i in $(seq 1 3);  do IDS+=("$(c submit "sleep 100 & sleep 100 & wait" 1)"); done   # job with grandchildren
for i in $(seq 1 4);  do IDS+=("$(c submit "kill -9 \$\$" 10)"); done                  # job kills itself (signal 9)
CANCEL=(); for i in $(seq 1 4); do CANCEL+=("$(c submit "sleep 100" 60)"); done        # to be cancelled
sleep 1
for id in "${CANCEL[@]}"; do c cancel "$id" >/dev/null; done
IDS+=("${CANCEL[@]}")

NOTFINAL=0
for id in "${IDS[@]}"; do wait_state "$id" "$FINAL_RE" 90 || { NOTFINAL=$((NOTFINAL + 1)); echo "          not final: '$LAST_STATUS'"; }
done
check "all ${#IDS[@]} jobs reached a final state" "$NOTFINAL" "0"

sleep 2                                                  # let the reaper catch up
kill_quiet "$WATCHER"; BG_PIDS=""
echo "  info: at most $(cat "$WORKDIR/zmax") zombie child(ren) of the worker were seen at the same moment"

Z="$(zombies_of "$WORKER_PID")"
[ -z "$Z" ] && pass "no zombie child of the worker when the load is over" || fail "zombie children of the worker" "$Z"
Z="$(zombies_of "$SERVER_PID")"
[ -z "$Z" ] && pass "no zombie child of the server when the load is over" || fail "zombie children of the server" "$Z"

# No process of any job may still be alive: nothing leaked past the kill.
# (the script itself never starts a "sleep 100")
check "no \"sleep 100\" left running (the whole process group was killed)" "$(pgrep -xfc "sleep 100")" "0"

# Last test: SIGTERM to a worker that is running jobs.
for i in 1 2 3 4; do c submit "sleep 100" 60 >/dev/null; done
sleep 1
kill -TERM "$WORKER_PID"
sleep 2.5
if is_alive "$WORKER_PID"; then
    fail "the worker is still running 2.5 s after SIGTERM"
else
    pass "the worker exited after SIGTERM"
    { wait "$WORKER_PID"; } 2>/dev/null; WORKER_PID=""
fi
check "no \"sleep 100\" left after the worker's SIGTERM" "$(pgrep -xfc "sleep 100")" "0"
Z="$(zombies_of "$SERVER_PID")"
[ -z "$Z" ] && pass "no zombies at the end" || fail "zombies at the end" "$Z"

summary
