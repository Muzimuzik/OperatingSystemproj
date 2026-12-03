#!/bin/bash
cd "$(dirname "$0")/.." || exit 1

PORT=5000
HOST=127.0.0.1
C="./client $HOST $PORT"
ORDER=/tmp/policy_order.txt
LOG=policy_trace.log

for f in server worker client; do
    [ -x ./$f ] || { echo "No ./$f. Run 'make' first."; exit 1; }
done

first() { head -n1 | tr -d '\r'; }
state() { first | cut -d' ' -f2-; }

cleanup() {
    kill -9 $SP 2>/dev/null
    kill -TERM $WP 2>/dev/null
    wait 2>/dev/null
}
trap cleanup EXIT

rm -rf jobs.log out "$ORDER" "$LOG"
./server $PORT > "$LOG" 2>&1 & SP=$!
sleep 1
./worker $HOST $PORT 1 & WP=$!
sleep 1

BLOCK=$($C submit "sleep 3" 20 0 | first)
sleep 1
LOW=$($C submit "echo low >> $ORDER" 10 1 | first)
HIGH=$($C submit "echo high >> $ORDER" 10 9 | first)
MID=$($C submit "echo mid >> $ORDER" 10 5 | first)

for _ in $(seq 20); do
    [ "$($C status "$MID" | state)" == "DONE 0" ] && [ "$($C status "$LOW" | state)" == "DONE 0" ] && break
    sleep 1
done

echo "ids: block=$BLOCK low=$LOW high=$HIGH mid=$MID"
echo "---- server trace ----"
cat "$LOG"
echo "---- execution order ----"
cat "$ORDER" 2>/dev/null

GOT=$(tr '\n' ' ' < "$ORDER" 2>/dev/null)
if [ "$GOT" == "high mid low " ]; then
    echo "PASS  priority order: high mid low"
    exit 0
fi
echo "FAIL  expected [high mid low ]  got [$GOT]"
exit 1
