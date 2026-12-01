#!/usr/bin/env bash
set -euo pipefail
ROOT=${ROOT:-"$(cd "$(dirname "$0")/.." && pwd)"}
RUN=${RUN:-/tmp/mesh-core-task-live-$$}
BIN=${BIN:-"$ROOT/target/debug/mesh-core-service"}
PING=${PING:-"$ROOT/target/debug/mesh-ping"}
A_PORT=$((40000 + ($$ % 1000)))
B_PORT=$((A_PORT + 1))
mkdir -p -m 700 "$RUN/a" "$RUN/b"
trap 'kill ${A_PID:-} ${B_PID:-} ${PROBE_PID:-} 2>/dev/null || true' EXIT
printf '%s\n' '{"executors":{"echo:test":["tr","a-z","A-Z"]}}' >"$RUN/a/executors.json"
printf '%s\n' '{"executors":{"echo:test":["tr","a-z","A-Z"]}}' >"$RUN/b/executors.json"
printf '%s\n' "{\"key_path\":\"$RUN/a/node.key\",\"bind_addr\":\"127.0.0.1:${A_PORT}\",\"use_n0_public_relays\":false,\"peers\":[]}" >"$RUN/a/probe.json"
"$PING" --config "$RUN/a/probe.json" serve >"$RUN/a/probe.log" 2>&1 & PROBE_PID=$!
for _ in $(seq 1 100); do grep -q '^node_id=' "$RUN/a/probe.log" && break; sleep .1; done
A_ID=$(sed -n 's/^node_id=//p' "$RUN/a/probe.log" | head -1); A_ADDR=$(sed -n 's/^listen=//p' "$RUN/a/probe.log" | head -1)
kill "$PROBE_PID"; wait "$PROBE_PID" 2>/dev/null || true; unset PROBE_PID
test -n "$A_ID" -a -n "$A_ADDR"
printf '%s\n' "{\"key_path\":\"$RUN/b/node.key\",\"bind_addr\":\"127.0.0.1:${B_PORT}\",\"use_n0_public_relays\":false,\"peers\":[{\"node_id\":\"$A_ID\",\"addresses\":[\"$A_ADDR\"],\"relay_url\":null}]}" >"$RUN/b/mesh.json"
"$BIN" --socket "$RUN/b/service.sock" --config "$RUN/b/executors.json" --mesh-config "$RUN/b/mesh.json" >"$RUN/b/stdout" 2>"$RUN/b/log" & B_PID=$!
for _ in $(seq 1 100); do grep -q '^node_id=' "$RUN/b/log" && test -S "$RUN/b/service.sock" && break; sleep .1; done
B_ID=$(sed -n 's/^node_id=//p' "$RUN/b/log" | head -1); B_ADDR=$(sed -n 's/^listen=//p' "$RUN/b/log" | head -1)
test -n "$B_ID" -a -n "$B_ADDR"
printf '%s\n' "{\"key_path\":\"$RUN/a/node.key\",\"bind_addr\":\"127.0.0.1:${A_PORT}\",\"use_n0_public_relays\":false,\"peers\":[{\"node_id\":\"$B_ID\",\"addresses\":[\"$B_ADDR\"],\"relay_url\":null}]}" >"$RUN/a/mesh.json"
"$BIN" --socket "$RUN/a/service.sock" --config "$RUN/a/executors.json" --mesh-config "$RUN/a/mesh.json" >"$RUN/a/stdout" 2>"$RUN/a/log" & A_PID=$!
for _ in $(seq 1 100); do test -S "$RUN/a/service.sock" && break; sleep .1; done
request() { curl --silent --show-error --unix-socket "$RUN/a/service.sock" -H 'content-type: application/json' -d "$1" http://mesh-core/v1/task/run; echo; }
MESH=$(request '{"task":{"task_id":"mesh-1","class":"echo:test","deadline_s":3,"max_attempts":2},"input_base64":"aGVsbG8=","mode":"mesh"}'); echo "mesh_alive expected_served_by=$B_ID response=$MESH"; grep -q "\"served_by\":\"$B_ID\"" <<<"$MESH"
kill -KILL "$B_PID"; wait "$B_PID" 2>/dev/null || true; unset B_PID
timed_auto() {
    local task_id=$1
    curl --silent --show-error --unix-socket "$RUN/a/service.sock" \
        -H 'content-type: application/json' --write-out '\n%{time_total}' \
        -d "{\"task\":{\"task_id\":\"$task_id\",\"class\":\"echo:test\",\"deadline_s\":30,\"max_attempts\":2},\"input_base64\":\"aGVsbG8=\",\"mode\":\"auto\"}" \
        http://mesh-core/v1/task/run
}
check_auto() {
    local label=$1 limit=$2 output seconds result
    output=$(timed_auto "$label")
    seconds=${output##*$'\n'}
    result=${output%$'\n'*}
    echo "$label elapsed_s=$seconds response=$result"
    grep -q '"served_by":"local"' <<<"$result"
    grep -q '"result_base64":"SEVMTE8="' <<<"$result"
    awk -v elapsed="$seconds" -v limit="$limit" 'BEGIN { exit !(elapsed < limit) }'
}
check_auto auto_after_kill 3
check_auto auto_during_cooldown 0.5
kill "$A_PID"; wait "$A_PID" 2>/dev/null || true; unset A_PID
mkdir -p -m 700 "$RUN/embedded"; printf '%s\n' '{"executors":{"echo:test":["tr","a-z","A-Z"]}}' >"$RUN/embedded/executors.json"
"$BIN" --socket "$RUN/embedded/service.sock" --config "$RUN/embedded/executors.json" >"$RUN/embedded/log" 2>&1 & A_PID=$!
for _ in $(seq 1 100); do test -S "$RUN/embedded/service.sock" && break; sleep .1; done
EMBED=$(curl --silent --show-error --unix-socket "$RUN/embedded/service.sock" -H 'content-type: application/json' -d '{"task":{"task_id":"embedded-1","class":"echo:test","deadline_s":3,"max_attempts":1},"input_base64":"aGVsbG8=","mode":"embedded"}' http://mesh-core/v1/task/run); echo "embedded_iroh_off=$EMBED"; grep -q '"served_by":"local"' <<<"$EMBED"
echo "node_a_id=$A_ID node_a_addr=$A_ADDR node_b_id=$B_ID node_b_addr=$B_ADDR run_dir=$RUN"
