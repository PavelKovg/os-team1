#!/bin/bash
# Shows every kind of line the server writes to jobs.log.
# Run from anywhere after `make`:   bash tests/test_journal.sh
# Uses the server/worker from common.sh (PORT=... TEAM=... to override).
# The server runs in a temporary folder, so your repo's jobs.log/out/ are untouched.
# KEEP=1 keeps that folder after the run.
#
# This one only SHOWS the journal, it does not pass/fail anything.
 
. "$(dirname "${BASH_SOURCE[0]}")/common.sh"
 
# wait_note <id> <regex> <seconds>: wait for a state, but just note it if it never comes.
wait_note() {
    wait_state "$@" || echo "   (timed out waiting for '$2' on $1, last status: '$LAST_STATUS')"
}
 
start_system 1 || { echo "system did not start"; exit 1; }
 
echo "1. a job that ends by itself          -> STATE ... DONE 0"
ID=$(c submit "echo a" 10 | head -n 1)
wait_note "$ID" 'DONE' 5
 
echo "2. a job that ends with an error code -> STATE ... DONE 3"
ID=$(c submit "exit 3" 10 | head -n 1)
wait_note "$ID" 'DONE' 5
 
echo "3. a job that runs out of time        -> STATE ... KILLED TIMEOUT"
ID=$(c submit "sleep 100" 2 | head -n 1)
wait_note "$ID" 'KILLED' 8
 
echo "4. a job killed by somebody else      -> STATE ... KILLED SIGNAL 9"
ID=$(c submit "sleep 100" 60 | head -n 1)
wait_note "$ID" 'RUNNING' 5
pkill -9 -f 'sleep 100'      # the job is two processes (sh -c ... and sleep): kill both
wait_note "$ID" 'KILLED' 5
 
echo "5. a job cancelled while RUNNING      -> STATE ... CANCELLED"
ID=$(c submit "sleep 30" 60 | head -n 1)
wait_note "$ID" 'RUNNING' 5
c cancel "$ID" >/dev/null
wait_note "$ID" 'CANCELLED' 5
 
echo "6. a job cancelled while still QUEUED -> STATE ... CANCELLED (it never got a RUNNING line)"
BUSY=$(c submit "sleep 3" 10 | head -n 1)     # occupies the only worker slot
wait_note "$BUSY" 'RUNNING' 5
Q=$(c submit "echo never runs" 10 | head -n 1)
c cancel "$Q" >/dev/null
wait_note "$Q" 'CANCELLED' 5
wait_note "$BUSY" 'DONE' 6
 
echo
echo "--- jobs.log ---"
cat "$WORKDIR/jobs.log"
 
