#!/bin/bash
# tests/check_fds.sh - proves that no file descriptor leaks.
#
#   bash tests/check_fds.sh
#
# Counts the open files of the server and of the worker (ls /proc/<pid>/fd | wc -l)
# before the load and after every kind of load. The number must never grow.
# The assignment only asks for 100 "echo hi" jobs; leaks like to hide in the OTHER
# paths (timeout kill, cancel, non-zero exit, big output), so those are tested too.
#
# If a number grows, the table shows WHICH kind of job leaks: that is the answer to
# "which check would have caught last week's bug?".
#
# On a failure you can list the leaked files:   ls -l /proc/<pid>/fd

. "$(dirname "${BASH_SOURCE[0]}")/common.sh"

build || { echo "make failed:"; tail -n 5 "$WORKDIR/make.log"; exit 1; }
start_system 2 || exit 1

FINAL_RE="^T${TEAM}-[0-9]+ (DONE [0-9]+|KILLED .*|CANCELLED)$"

# wait_all <id>...  waits until every job is in a final state (max 60 s)
wait_all() {
    local id
    for id in "$@"; do wait_state "$id" "$FINAL_RE" 60 || echo "    still not final: '$LAST_STATUS'"; done
}

# measure <label>: prints one table line, fails if a number grew.
measure() {
    sleep 1.5
    local s w
    s="$(fd_count "$SERVER_PID")"; w="$(fd_count "$WORKER_PID")"
    printf '  %-34s server: %3s   worker: %3s\n' "$1" "$s" "$w"
    if [ "$s" -gt "$S0" ]; then fail "server leaks descriptors after: $1" "$S0 -> $s"; else pass "server did not grow after: $1"; fi
    if [ "$w" -gt "$W0" ]; then fail "worker leaks descriptors after: $1" "$W0 -> $w"; else pass "worker did not grow after: $1"; fi
}

row 1 "open files of server and worker, before and after every kind of load"
sleep 1
S0="$(fd_count "$SERVER_PID")"; W0="$(fd_count "$WORKER_PID")"
printf '  %-34s server: %3s   worker: %3s\n' "before (baseline)" "$S0" "$W0"

# 1. the assignment's own test: 100 x echo hi
IDS=(); for i in $(seq 1 100); do IDS+=("$(c submit "echo hi" 10)"); done
wait_all "${IDS[@]}"
measure "100 x echo hi"

# 2. jobs that fail (non-zero exit)
IDS=(); for i in $(seq 1 20); do IDS+=("$(c submit "exit 3" 10)"); done
wait_all "${IDS[@]}"
measure "20 x exit 3"

# 3. timeout kills (the pipe of a killed job must be closed too)
IDS=(); for i in $(seq 1 6); do IDS+=("$(c submit "sleep 5" 1)"); done
wait_all "${IDS[@]}"
measure "6 x timeout kill"

# 4. cancels: running ones and queued ones (K=2: two run, two wait)
IDS=(); for i in $(seq 1 4); do IDS+=("$(c submit "sleep 30" 60)"); done
sleep 1
for id in "${IDS[@]}"; do c cancel "$id" >/dev/null; done
wait_all "${IDS[@]}"
measure "4 x cancel (2 running, 2 queued)"

# 5. big output (more than the 64 KiB limit: the 'truncated' path)
IDS=(); for i in $(seq 1 10); do IDS+=("$(c submit "head -c 100000 /dev/zero" 10)"); done
wait_all "${IDS[@]}"
for id in "${IDS[@]}"; do c fetch "$id" >/dev/null; done
measure "10 x big output + fetch"

# 6. clients that connect and leave without saying anything, or half a request
for i in $(seq 1 20); do
    exec 9<>"/dev/tcp/$HOST/$PORT"; exec 9>&- 9<&-
done
for i in $(seq 1 10); do
    exec 9<>"/dev/tcp/$HOST/$PORT"; printf 'SUBMIT|10|0|echo ha' >&9; exec 9>&- 9<&-
done
measure "30 x client that vanishes"

summary
