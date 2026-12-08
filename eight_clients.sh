#!/bin/bash
# tests/eight_clients.sh - starts eight clients at the same moment (the load test).
#
#   bash tests/eight_clients.sh                      # 8 clients, each: submit "sleep 2" 10, K=1
#   CLIENTS=50 bash tests/eight_clients.sh           # more clients
#   CLIENTS=16 K=4 bash tests/eight_clients.sh       # a worker that runs 4 jobs at once
#   JOB="echo hi" bash tests/eight_clients.sh        # another command
#
# It checks: every client got a valid id, all ids are different, the ids came back
# fast, and every job finished with DONE 0. It prints how long each step took.
# Exit code 0 = everything fine.

. "$(dirname "${BASH_SOURCE[0]}")/common.sh"

CLIENTS="${CLIENTS:-8}"
K="${K:-1}"
JOB="${JOB:-sleep 2}"
TIMEOUT_S="${TIMEOUT_S:-10}"                         # the timeout given to every job
ID_RE="^T${TEAM}-[0-9]+$"

build || { echo "make failed:"; tail -n 5 "$WORKDIR/make.log"; exit 1; }
start_system "$K" || exit 1

row 1 "$CLIENTS clients start at the same moment: submit \"$JOB\" $TIMEOUT_S (worker K=$K)"

# A start flag: every client waits for the flag file, then they all go at once.
rm -f "$WORKDIR/go"
PIDS=""
for i in $(seq 1 "$CLIENTS"); do
    (
        while [ ! -e "$WORKDIR/go" ]; do :; done       # busy wait: no head start for anybody
        c submit "$JOB" "$TIMEOUT_S" >"$WORKDIR/id.$i" 2>"$WORKDIR/err.$i"
        echo $? >"$WORKDIR/rc.$i"
    ) &
    PIDS="$PIDS $!"
done
BG_PIDS="$PIDS"
sleep 0.5                                              # let all subshells reach the wait loop
T0=$(now_ms)
touch "$WORKDIR/go"                                    # GO
wait $PIDS
T_IDS=$(( $(now_ms) - T0 ))
BG_PIDS=""

IDS=(); BADN=0; RCBAD=0
for i in $(seq 1 "$CLIENTS"); do
    id="$(head -n 1 "$WORKDIR/id.$i")"; IDS+=("$id")
    [[ "$id" =~ $ID_RE ]] || { BADN=$((BADN + 1)); echo "          client $i: id='$id' stderr='$(cat "$WORKDIR/err.$i")'"; }
    [ "$(cat "$WORKDIR/rc.$i" 2>/dev/null)" = "0" ] || RCBAD=$((RCBAD + 1))
done
UNIQ="$(printf '%s\n' "${IDS[@]}" | sort -u | wc -l)"

check "every client printed a valid id" "$BADN" "0"
check "every client exited with 0" "$RCBAD" "0"
check "all ids are different ($UNIQ of $CLIENTS)" "$UNIQ" "$CLIENTS"
(( T_IDS <= 2000 )) && pass "all ids came back within ${T_IDS} ms (limit 2000)" \
                    || fail "ids took ${T_IDS} ms" "limit is 2000 ms"

# Every job must end DONE 0. Generous limit: all jobs one after another, plus 15 s.
JOB_SECONDS="${JOB_SECONDS:-2}"                        # how long one job runs (for the limit only)
LIMIT=$(( (CLIENTS + K - 1) / K * JOB_SECONDS + 15 ))
NOTDONE=0
for id in "${IDS[@]}"; do
    LEFT=$(( LIMIT * 1000 - ($(now_ms) - T0) )); (( LEFT < 300 )) && LEFT=300
    wait_state "$id" "^$id DONE 0$" $(( (LEFT + 999) / 1000 )) || { NOTDONE=$((NOTDONE + 1)); echo "          not done: '$LAST_STATUS'"; }
done
T_ALL=$(( $(now_ms) - T0 ))
check "all $CLIENTS jobs DONE 0 (limit ${LIMIT} s)" "$NOTDONE" "0"
echo "  info: ids after ${T_IDS} ms, all jobs finished after ${T_ALL} ms"

Z="$(zombies_of "$WORKER_PID")$(zombies_of "$SERVER_PID")"
[ -z "$Z" ] && pass "no zombies afterwards" || fail "zombies afterwards" "$Z"

summary
