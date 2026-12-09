#!/bin/bash
# Shows every kind of line the server writes to jobs.log.
# Run from the repo root after `make`:   bash test_journal.sh
# Uses port 5000 and team 1 (ids T1-1, T1-2, ...). Deletes jobs.log and out/ first.

C="./client 127.0.0.1 5000"
rm -rf jobs.log out

./server 5000 >server.out 2>&1 &
SRV=$!
./worker 127.0.0.1 5000 1 >worker.out 2>&1 &
WRK=$!
trap 'kill -TERM $SRV $WRK 2>/dev/null; wait 2>/dev/null' EXIT
sleep 1

echo "1. a job that ends by itself          -> STATE ... DONE 0"
$C submit "echo a" 10 >/dev/null

echo "2. a job that ends with an error code -> STATE ... DONE 3"
$C submit "exit 3" 10 >/dev/null

echo "3. a job that runs out of time        -> STATE ... KILLED TIMEOUT"
$C submit "sleep 100" 2 >/dev/null
sleep 4

echo "4. a job killed by somebody else      -> STATE ... KILLED SIGNAL 9"
$C submit "sleep 100" 60 >/dev/null
sleep 1
pkill -9 -f 'sleep 100'      # the job is two processes (sh -c ... and sleep): kill both
sleep 1

echo "5. a job cancelled while RUNNING      -> STATE ... CANCELLED"
ID=$($C submit "sleep 30" 60)
sleep 1
$C cancel "$ID" >/dev/null
sleep 1

echo "6. a job cancelled while still QUEUED -> STATE ... CANCELLED (it never got a RUNNING line)"
$C submit "sleep 3" 10 >/dev/null     # occupies the only worker slot
sleep 0.5
Q=$($C submit "echo never runs" 10)
$C cancel "$Q" >/dev/null
sleep 4

echo
echo "--- jobs.log ---"
cat jobs.log
