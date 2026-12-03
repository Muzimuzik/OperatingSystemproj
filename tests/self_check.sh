#!/bin/bash
cd "$(dirname "$0")/.." || exit 1

PORT=5000
HOST=127.0.0.1
SLOTS=2
C="./client $HOST $PORT"
PASS=0; FAIL=0; SP=""; WP=""

for f in server worker client; do
    [ -x ./$f ] || { echo "No ./$f. Run 'make' first."; exit 1; }
done

first() { head -n1 | tr -d '\r'; }
state() { first | cut -d' ' -f2-; }

check() {
    if [ "$2" == "$3" ]; then echo "PASS  $1"; PASS=$((PASS+1))
    else echo "FAIL  $1   expected [$2]  got [$3]"; FAIL=$((FAIL+1)); fi
}

wait_status() {
    local id=$1 want=$2 n=${3:-20} s
    for _ in $(seq "$n"); do
        s=$($C status "$id" | state)
        [ "$s" == "$want" ] && { echo "$s"; return; }
        sleep 1
    done
    echo "$s"
}

stop_all() {
    [ -n "$SP" ] && kill -9 "$SP" 2>/dev/null
    [ -n "$WP" ] && kill -TERM "$WP" 2>/dev/null
    wait 2>/dev/null
    SP=""; WP=""
}
trap stop_all EXIT

start_server() { ./server $PORT & SP=$!; sleep 1; }
start_worker() { ./worker $HOST $PORT $SLOTS & WP=$!; sleep 1; }

fresh() { stop_all; rm -rf jobs.log out; start_server; start_worker; }

row_1() {
    echo "== Row 1: submit returns an id =="
    fresh
    ID=$($C submit "echo hello" 10 | first)
    check "1 id format" "1" "$([[ "$ID" =~ ^T4-[0-9]+$ ]] && echo 1 || echo 0)"
}

row_2() {
    echo "== Row 2: job finishes DONE 0 =="
    fresh
    ID=$($C submit "echo hello" 10 | first)
    check "2 status" "DONE 0" "$(wait_status "$ID" "DONE 0")"
}

row_3() {
    echo "== Row 3: fetch returns output =="
    fresh
    ID=$($C submit "echo hello" 10 | first)
    wait_status "$ID" "DONE 0" >/dev/null
    check "3 fetch" "hello" "$($C fetch "$ID" | first)"
}

row_4() {
    echo "== Row 4: non-zero exit code =="
    fresh
    ID=$($C submit "exit 3" 10 | first)
    check "4 status" "DONE 3" "$(wait_status "$ID" "DONE 3")"
}

row_5() {
    echo "== Row 5: timeout =="
    fresh
    ID=$($C submit "sleep 30" 2 | first)
    check "5 status" "KILLED TIMEOUT" "$(wait_status "$ID" "KILLED TIMEOUT" 10)"
}

row_6() {
    echo "== Row 6: cancel a running job =="
    fresh
    ID=$($C submit "sleep 30" 60 | first)
    sleep 2
    $C cancel "$ID" >/dev/null
    check "6 status" "CANCELLED" "$(wait_status "$ID" "CANCELLED" 10)"
}

row_7() {
    echo "== Row 7: unknown id gives an error =="
    fresh
    $C status T4-9999 >/dev/null 2>&1
    check "7 exit code non-zero" "1" "$([ $? -ne 0 ] && echo 1 || echo 0)"
}

row_8() {
    echo "== Row 8: stderr is captured =="
    fresh
    ID=$($C submit "echo oops 1>&2" 10 | first)
    wait_status "$ID" "DONE 0" >/dev/null
    check "8 fetch stderr" "oops" "$($C fetch "$ID" | first)"
}

row_9() {
    echo "== Row 9: two jobs run in parallel =="
    fresh
    T0=$(date +%s)
    A=$($C submit "sleep 3" 10 | first)
    B=$($C submit "sleep 3" 10 | first)
    wait_status "$A" "DONE 0" >/dev/null
    wait_status "$B" "DONE 0" >/dev/null
    T1=$(date +%s)
    check "9 parallel under 6s" "1" "$([ $((T1-T0)) -lt 6 ] && echo 1 || echo 0)"
}

row_13() {
    echo "== Row 13: restart after kill -9 =="
    stop_all; rm -rf jobs.log out
    start_server; SLOTS=1 start_worker; SLOTS=2

    A=$($C submit "echo a" 10 | first)
    sleep 2
    B=$($C submit "sleep 4" 20 | first)
    CC=$($C submit "echo c" 10 | first)
    sleep 1

    kill -9 "$SP"; kill -TERM "$WP"
    wait "$SP" "$WP" 2>/dev/null; SP=""; WP=""

    start_server; start_worker
    sleep 12

    check "13 A status" "DONE 0" "$($C status "$A"  | state)"
    check "13 B status" "DONE 0" "$($C status "$B"  | state)"
    check "13 C status" "DONE 0" "$($C status "$CC" | state)"
    check "13 A fetch"  "a"      "$($C fetch  "$A"  | first)"
    check "13 C fetch"  "c"      "$($C fetch  "$CC" | first)"

    D=$($C submit "echo d" 10 | first)
    if [ -n "$D" ] && [ "$D" != "$A" ] && [ "$D" != "$B" ] && [ "$D" != "$CC" ]; then
        echo "PASS  13 D has a new id ($D)"; PASS=$((PASS+1))
    else
        echo "FAIL  13 D id [$D] repeats an old id"; FAIL=$((FAIL+1))
    fi
    stop_all
}

for r in ${ROWS:-1 2 3 4 5 6 7 8 9 13}; do row_$r; done

echo "----"
echo "passed $PASS, failed $FAIL"
[ "$FAIL" -eq 0 ]
