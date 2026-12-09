#!/bin/bash
# Row 13 of Details 2: the server is killed with kill -9 while it has three kinds of jobs,
# and is started again. Run from the repo root after `make`:   bash test_row13.sh
# Uses port 5000 and team 1 (ids T1-1, T1-2, ...). Deletes jobs.log and out/ first.
#
#   A  "echo a"   finishes before the crash      -> must stay DONE 0, fetch still works
#   B  "sleep 4"  is RUNNING at the crash        -> must go back to QUEUED and run again
#   C  "echo c"   is still QUEUED at the crash   -> must simply wait and run
#   D  "echo d"   submitted after the restart    -> must get a NEW id (T1-4)

C="./client 127.0.0.1 5000"
FAIL=0

check() {   # check <name> <got> <expected>
    if [ "$2" = "$3" ]; then
        echo "PASS  $1"
    else
        echo "FAIL  $1   got='$2'   expected='$3'"
        FAIL=1
    fi
}

cleanup() {
    kill -9 $SRV 2>/dev/null
    kill -TERM $WRK 2>/dev/null
    wait 2>/dev/null
}
trap cleanup EXIT

rm -rf jobs.log out

echo "--- 1. start the server and one worker (K=1: one job at a time) ---"
./server 5000 >server.out 2>&1 &
SRV=$!
./worker 127.0.0.1 5000 1 >worker.out 2>&1 &
WRK=$!
sleep 1

echo "--- 2. submit A, wait until it is done; then submit B (starts at once) and C (has to wait) ---"
A=$($C submit "echo a" 10)
sleep 2
B=$($C submit "sleep 4" 20)
Q=$($C submit "echo c" 10)
sleep 1

echo "--- 3. what jobs.log says right before the crash ---"
cat jobs.log
check "A: has a DONE line"            "$(grep -c "STATE $A DONE 0" jobs.log)" "1"
check "B: RUNNING line, no final line" "$(grep -c "STATE $B RUNNING" jobs.log)/$(grep -cE "STATE $B (DONE|KILLED|CANCELLED)" jobs.log)" "1/0"
check "C: only SUBMIT, no STATE line" "$(grep -c "STATE $Q" jobs.log)" "0"

echo "--- 4. CRASH: kill -9 the server, kill -TERM the worker ---"
kill -9 $SRV
kill -TERM $WRK 2>/dev/null
wait $SRV $WRK 2>/dev/null

echo "--- 5. start both again (same directory, same port) and wait 12 s ---"
./server 5000 >>server.out 2>&1 &
SRV=$!
./worker 127.0.0.1 5000 1 >>worker.out 2>&1 &
WRK=$!
sleep 12

echo "--- 6. checks ---"
check "server replayed the journal"  "$(grep -c "recovered 3 job(s) from jobs.log: 1 finished, 2 waiting again" server.out)" "1"
check "A status"  "$($C status "$A" | head -n 1)" "$A DONE 0"
check "B status"  "$($C status "$B" | head -n 1)" "$B DONE 0"
check "C status"  "$($C status "$Q" | head -n 1)" "$Q DONE 0"
check "A output"  "$($C fetch "$A" | head -n 1)"  "a"
check "C output"  "$($C fetch "$Q" | head -n 1)"  "c"
check "D gets a new id" "$($C submit "echo d" 10 | head -n 1)" "T1-4"

echo "--- jobs.log at the end ---"
cat jobs.log
echo "--- out/ ---"
ls out

[ $FAIL -eq 0 ] && echo "ALL PASS" || echo "SOME FAILED"
exit $FAIL
