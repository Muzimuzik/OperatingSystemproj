#!/usr/bin/env bash
# Automated tests for server + worker: protocol boundaries, >= 8 concurrent
# clients, worker slot (concurrency) limits, FIFO order, timeouts, cancel,
# and worker-crash requeue.
#
# Usage: bash tests/run_tests.sh      (or: make test)
# Talks to the server with bash's /dev/tcp, so nothing extra is required.
set -u
export LC_ALL=C
cd "$(dirname "$0")/.."

PORT=$(( 20000 + RANDOM % 20000 ))
LOGDIR=$(mktemp -d)
PASS=0; FAIL=0
PIDS=()

cleanup() {
    for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
    wait 2>/dev/null
    rm -rf "$LOGDIR"
}
trap cleanup EXIT

ok()   { PASS=$((PASS+1)); echo "  PASS  $1"; }
bad()  { FAIL=$((FAIL+1)); echo "  FAIL  $1"; [ -n "${2:-}" ] && echo "        $2"; }
check(){ if [ "$2" = "$3" ]; then ok "$1"; else bad "$1" "expected '$3', got '$2'"; fi; }
match(){ if [[ "$2" =~ $3 ]]; then ok "$1"; else bad "$1" "'$2' !~ /$3/"; fi; }

# req "LINE" -> prints the one-line reply
req() {
    local fd line=""
    exec {fd}<>/dev/tcp/127.0.0.1/$PORT || { echo "CONNECT-FAILED"; return; }
    printf '%s\n' "$1" >&$fd
    IFS= read -r -t 5 line <&$fd
    exec {fd}>&-
    printf '%s' "$line"
}

# fetch ID -> prints the job output followed by '|' (so trailing newlines survive $(...))
fetch() {
    local fd hdr len data=""
    exec {fd}<>/dev/tcp/127.0.0.1/$PORT
    printf 'FETCH %s\n' "$1" >&$fd
    IFS= read -r -t 5 hdr <&$fd
    len=${hdr##* }
    if [[ "$hdr" == OK* ]] && [ "$len" -gt 0 ]; then
        IFS= read -r -d '' -N "$len" -t 5 data <&$fd
    fi
    exec {fd}>&-
    printf '%s|' "$data"
}

submit() { local r; r=$(req "SUBMIT $1 $2"); echo "${r#OK }"; }
state()  { local r; r=$(req "STATUS $1"); r=${r#OK $1 }; echo "${r%% *}"; }

# wait_state ID STATE SECONDS -> 0 if reached in time
wait_state() {
    local end=$(( $(date +%s%N) / 1000000 + $3 * 1000 ))
    while (( $(date +%s%N) / 1000000 < end )); do
        [ "$(state "$1")" = "$2" ] && return 0
        sleep 0.05
    done
    return 1
}

start_server() {
    ./server --port "$PORT" >>"$LOGDIR/server.log" 2>&1 &
    SERVER_PID=$!; PIDS+=("$SERVER_PID")
    for _ in $(seq 50); do (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null && return; sleep 0.1; done
    echo "server did not start"; cat "$LOGDIR/server.log"; exit 1
}

# start_worker SLOTS -> sets WORKER_PID
start_worker() {
    ./worker --host 127.0.0.1 --port "$PORT" --slots "$1" >>"$LOGDIR/worker.log" 2>&1 &
    WORKER_PID=$!; PIDS+=("$WORKER_PID")
    sleep 0.3
}

restart_all() {
    for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
    wait 2>/dev/null; PIDS=()
    PORT=$(( 20000 + RANDOM % 20000 ))
    start_server
}

[ -x ./server ] && [ -x ./worker ] && [ -x ./client ] || { echo "run 'make' first"; exit 1; }

# -------------------------------------------------------------------------
echo "== 1. Basic job lifecycle"
start_server
id=$(submit 5 "echo hello; echo oops >&2")
match "submit returns a task id" "$id" '^T04-[0-9]+$'
check "no worker yet -> stays QUEUED" "$(state "$id")" QUEUED
start_worker 2
W1=$WORKER_PID
wait_state "$id" DONE 5 && ok "job reaches DONE" || bad "job reaches DONE" "state=$(state "$id")"
check "status shows exit code" "$(req "STATUS $id")" "OK $id DONE 0"
check "fetch returns stdout+stderr" "$(fetch "$id")" $'hello\noops\n|'
id=$(submit 5 "exit 3")
wait_state "$id" DONE 5
check "non-zero exit code reported" "$(req "STATUS $id")" "OK $id DONE 3"
n=${id#T04-}
check "bare numeric id accepted" "$(req "STATUS $n")" "OK $id DONE 3"

# -------------------------------------------------------------------------
echo "== 2. Protocol boundary conditions"
match "timeout 0 rejected"          "$(req 'SUBMIT 0 echo x')"      '^ERR'
match "negative timeout rejected"   "$(req 'SUBMIT -5 echo x')"     '^ERR'
match "timeout too large rejected"  "$(req 'SUBMIT 999999 echo x')" '^ERR'
match "non-numeric timeout rejected" "$(req 'SUBMIT abc echo x')"   '^ERR'
match "missing command rejected"    "$(req 'SUBMIT 5')"             '^ERR'
match "unknown verb rejected"       "$(req 'FROBNICATE 1')"         '^ERR'
match "unknown task id rejected"    "$(req 'STATUS T04-99999')"     '^ERR'
match "garbage task id rejected"    "$(req 'STATUS T04-x')"         '^ERR'
match "STATUS without id rejected"  "$(req 'STATUS')"               '^ERR'
match "command > MAX_CMD rejected"  "$(req "SUBMIT 5 echo $(head -c 5000 /dev/zero | tr '\0' a)")" '^ERR'
match "line > MAX_LINE rejected"    "$(req "$(head -c 10000 /dev/zero | tr '\0' a)")" '^ERR'
check "CRLF line endings accepted"  "$(req $'STATUS '"$id"$'\r')" "OK $id DONE 3"
id=$(submit 10 "sleep 1")
match "fetch before finish refused" "$(req "FETCH $id")" '^ERR .*not finished'
wait_state "$id" DONE 5
id=$(submit 5 "true")
wait_state "$id" DONE 5
check "empty output fetches as 0 bytes" "$(req "FETCH $id")" "OK $id 0"
id=$(submit 5 "head -c 200000 /dev/zero")
wait_state "$id" DONE 5
check "output capped at MAX_OUTPUT (65536)" "$(req "FETCH $id")" "OK $id 65536"

# -------------------------------------------------------------------------
echo "== 3. Concurrency: >= 8 simultaneous clients"
# 10 clients connect and stay idle; 5 of them send half a line.
fds=()
for i in $(seq 10); do
    exec {fd}<>/dev/tcp/127.0.0.1/$PORT; fds+=("$fd")
    (( i % 2 )) && printf 'STAT' >&$fd
done
t0=$(date +%s%N)
r=$(req "STATUS $id")
ms=$(( ($(date +%s%N) - t0) / 1000000 ))
check "11th client served while 10 are idle/half-sent" "$r" "OK $id DONE 0"
if (( ms < 500 )); then ok "reply was not blocked (${ms} ms)"; else bad "reply was not blocked" "${ms} ms"; fi
good=0
for i in "${!fds[@]}"; do
    fd=${fds[$i]}
    if (( (i + 1) % 2 )); then printf 'US %s\n' "$id" >&$fd; else printf 'STATUS %s\n' "$id" >&$fd; fi
done
for fd in "${fds[@]}"; do
    IFS= read -r -t 3 line <&$fd && [ "$line" = "OK $id DONE 0" ] && good=$((good+1))
    exec {fd}>&-
done
check "all 10 held connections answered correctly" "$good" 10

# 12 clients submit in parallel -> 12 distinct ids
sub_pids=()
for i in $(seq 12); do ( submit 5 "echo p$i" > "$LOGDIR/par.$i" ) & sub_pids+=($!); done
wait "${sub_pids[@]}"
ids=$(cat "$LOGDIR"/par.* | sort -u | grep -c '^T04-')
check "12 parallel submits get 12 distinct ids" "$ids" 12
alldone=1
for f in "$LOGDIR"/par.*; do wait_state "$(cat "$f")" DONE 5 || alldone=0; done
check "all parallel jobs DONE" "$alldone" 1

# -------------------------------------------------------------------------
echo "== 4. Worker slot limit and FIFO dispatch"
restart_all
start_worker 2
ids=()
for i in 1 2 3 4; do ids+=("$(submit 10 "sleep 1.5")"); done
sleep 0.4
check "job 1 RUNNING" "$(state "${ids[0]}")" RUNNING
check "job 2 RUNNING" "$(state "${ids[1]}")" RUNNING
check "job 3 QUEUED (only 2 slots)" "$(state "${ids[2]}")" QUEUED
check "job 4 QUEUED (only 2 slots)" "$(state "${ids[3]}")" QUEUED
running=$(pgrep -f -c '^sleep 1.5$')
check "exactly 2 job processes on the worker" "$running" 2
wait_state "${ids[0]}" DONE 4
sleep 0.3
check "freed slot -> job 3 dispatched" "$(state "${ids[2]}")" RUNNING
check "freed slot -> job 4 dispatched" "$(state "${ids[3]}")" RUNNING
wait_state "${ids[3]}" DONE 4 && ok "second wave finishes" || bad "second wave finishes"

# two workers: 2 + 1 slots -> 3 at once
start_worker 1
ids=()
for i in 1 2 3 4 5; do ids+=("$(submit 10 "sleep 1.5")"); done
sleep 0.4
nrun=0; for t in "${ids[@]}"; do [ "$(state "$t")" = RUNNING ] && nrun=$((nrun+1)); done
check "2 workers (2+1 slots) run exactly 3 jobs" "$nrun" 3
check "FIFO: oldest queued job goes first" "$(state "${ids[3]}")$(state "${ids[4]}")" QUEUEDQUEUED
for t in "${ids[@]}"; do wait_state "$t" DONE 6; done
check "all 5 jobs finish" "$(state "${ids[4]}")" DONE

# -------------------------------------------------------------------------
echo "== 5. Timeouts"
t0=$(date +%s)
id=$(submit 1 "echo started; sleep 31.37")
wait_state "$id" KILLED 4 && ok "job over timeout is KILLED" || bad "job over timeout is KILLED" "state=$(state "$id")"
el=$(( $(date +%s) - t0 ))
if (( el <= 3 )); then ok "killed close to its 1 s timeout (${el} s)"; else bad "killed close to its timeout" "${el} s"; fi
check "output produced before the kill is kept" "$(fetch "$id")" $'started\n|'
sleep 0.2
check "no leftover sleep process" "$(pgrep -f -c 'sleep 31.37')" 0

id=$(submit 1 "sleep 32.37 & sleep 33.37 & wait")
wait_state "$id" KILLED 4 && ok "multi-process job KILLED" || bad "multi-process job KILLED"
sleep 0.2
check "whole process group killed (no orphans)" "$(pgrep -f -c 'sleep 3[23].37')" 0

id=$(submit 2 "sleep 0.5; echo fast")
wait_state "$id" DONE 4 && ok "job under its timeout is DONE" || bad "job under its timeout is DONE"
id=$(submit 5 "echo next")
wait_state "$id" DONE 3 && ok "slots freed by timeouts are reused" || bad "slots freed by timeouts are reused"

# -------------------------------------------------------------------------
echo "== 6. Cancel"
restart_all
start_worker 1
a=$(submit 10 "sleep 34.37")
b=$(submit 10 "touch $LOGDIR/should-not-exist")
sleep 0.3
check "cancel queued job" "$(req "CANCEL $b")" "OK $b CANCELLED"
check "cancelled job stays CANCELLED" "$(state "$b")" CANCELLED
check "cancel running job" "$(req "CANCEL $a")" "OK $a CANCELLED"
sleep 0.4
check "running job's process killed" "$(pgrep -f -c 'sleep 34.37')" 0
check "cancelled-while-running stays CANCELLED" "$(state "$a")" CANCELLED
match "cancel finished job refused" "$(req "CANCEL $a")" '^ERR'
c=$(submit 5 "echo after")
wait_state "$c" DONE 3 && ok "slot freed after cancel" || bad "slot freed after cancel"
[ ! -e "$LOGDIR/should-not-exist" ] && ok "cancelled queued job never ran" || bad "cancelled queued job never ran"

# -------------------------------------------------------------------------
echo "== 7. Worker crash -> job requeued"
a=$(submit 10 "sleep 2; echo survived")
sleep 0.3
check "job running on worker" "$(state "$a")" RUNNING
kill -9 "$WORKER_PID"; wait "$WORKER_PID" 2>/dev/null; sleep 0.3
pkill -f '^sleep 2$' 2>/dev/null
check "job back to QUEUED after worker died" "$(state "$a")" QUEUED
start_worker 1
wait_state "$a" DONE 5 && ok "requeued job runs on new worker" || bad "requeued job runs on new worker"
check "requeued job output" "$(fetch "$a")" $'survived\n|'

# -------------------------------------------------------------------------
echo "== 8. Graceful shutdown"
kill -TERM "$SERVER_PID"
for _ in $(seq 20); do kill -0 "$SERVER_PID" 2>/dev/null || break; sleep 0.1; done
if kill -0 "$SERVER_PID" 2>/dev/null; then bad "server exits on SIGTERM"; else ok "server exits on SIGTERM"; fi
for _ in $(seq 20); do kill -0 "$WORKER_PID" 2>/dev/null || break; sleep 0.1; done
if kill -0 "$WORKER_PID" 2>/dev/null; then bad "worker exits when server goes away"; else ok "worker exits when server goes away"; fi

echo
echo "Results: $PASS passed, $FAIL failed"
if (( FAIL )); then
    echo "--- server log (tail) ---"; tail -n 30 "$LOGDIR/server.log"
    echo "--- worker log (tail) ---"; tail -n 30 "$LOGDIR/worker.log"
    exit 1
fi
exit 0
