#!/bin/bash
# Row 13 of Details 2: kill -9 the server in the middle of a job, start it again.
# Run from the repo root after `make`:   bash test_row13.sh
# Uses port 5000 and team 1 (ids T1-1, T1-2, ...). Deletes jobs.log and out/ first.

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

./server 5000 >server.out 2>&1 &
SRV=$!
./worker 127.0.0.1 5000 1 >worker.out 2>&1 &
WRK=$!
sleep 1

A=$($C submit "echo a" 10)
sleep 2
B=$($C submit "sleep 4" 20)
Q=$($C submit "echo c" 10)
sleep 1

echo "--- kill -9 the server, kill -TERM the worker, start both again ---"
kill -9 $SRV
kill -TERM $WRK
wait $SRV $WRK 2>/dev/null

./server 5000 >>server.out 2>&1 &
SRV=$!
./worker 127.0.0.1 5000 1 >>worker.out 2>&1 &
WRK=$!
sleep 12

check "A status"  "$($C status "$A" | head -n 1)" "$A DONE 0"
check "B status"  "$($C status "$B" | head -n 1)" "$B DONE 0"
check "C status"  "$($C status "$Q" | head -n 1)" "$Q DONE 0"
check "A output"  "$($C fetch "$A" | head -n 1)"  "a"
check "C output"  "$($C fetch "$Q" | head -n 1)"  "c"
check "D id continues" "$($C submit "echo d" 10 | head -n 1)" "T1-4"

echo "--- jobs.log ---"
cat jobs.log
echo "--- out/ ---"
ls out

[ $FAIL -eq 0 ] && echo "ALL PASS" || echo "SOME FAILED"
exit $FAIL

[ $FAIL -eq 0 ] && echo "ALL PASS" || echo "SOME FAILED"
exit $FAIL
