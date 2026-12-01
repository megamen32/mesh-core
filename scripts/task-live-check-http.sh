#!/usr/bin/env bash
set -euo pipefail

ROOT=${ROOT:-"$(cd "$(dirname "$0")/.." && pwd)"}
RUN=${RUN:-/tmp/mesh-core-task-http-live-$$}
BIN=${BIN:-"$ROOT/target/debug/mesh-core-service"}
PING=${PING:-"$ROOT/target/debug/mesh-ping"}
CLASS=${TASK_CLASS:-embed:qwen3-embedding-0.6b}
URL=${HTTP_EXECUTOR_URL:-http://192.168.2.5:11434/v1/embeddings}
MODEL=${HTTP_EXECUTOR_MODEL:-qwen3-embedding-0.6b}
KIND=${HTTP_EXECUTOR_KIND:-embed}
BODY_BYTES=${TASK_BODY_BYTES:-0}
A_PORT=$((40000 + ($$ % 1000)))
B_PORT=$((A_PORT + 1))

mkdir -p -m 700 "$RUN/a" "$RUN/b"
trap 'kill ${A_PID:-} ${B_PID:-} ${PROBE_PID:-} 2>/dev/null || true' EXIT
python3 - "$RUN/a/executors.json" "$RUN/b/executors.json" "$ROOT/target/debug/mesh-http-executor" "$CLASS" "$KIND" "$URL" "$MODEL" <<'PY'
import json, sys
a, b, binary, task_class, kind, url, model = sys.argv[1:]
json.dump({"executors": {}}, open(a, "w"))
json.dump({"executors": {task_class: [binary, "--kind", kind, "--url", url, "--model", model, "--timeout-s", "180"]}}, open(b, "w"))
PY
printf '%s\n' "{\"key_path\":\"$RUN/a/node.key\",\"bind_addr\":\"127.0.0.1:${A_PORT}\",\"use_n0_public_relays\":false,\"peers\":[]}" >"$RUN/a/probe.json"
"$PING" --config "$RUN/a/probe.json" serve >"$RUN/a/probe.log" 2>&1 & PROBE_PID=$!
for _ in $(seq 1 100); do grep -q '^node_id=' "$RUN/a/probe.log" && break; sleep .1; done
A_ID=$(sed -n 's/^node_id=//p' "$RUN/a/probe.log" | head -1)
A_ADDR=$(sed -n 's/^listen=//p' "$RUN/a/probe.log" | head -1)
kill "$PROBE_PID"; wait "$PROBE_PID" 2>/dev/null || true; unset PROBE_PID
printf '%s\n' "{\"key_path\":\"$RUN/b/node.key\",\"bind_addr\":\"127.0.0.1:${B_PORT}\",\"use_n0_public_relays\":false,\"peers\":[{\"node_id\":\"$A_ID\",\"addresses\":[\"$A_ADDR\"],\"relay_url\":null}]}" >"$RUN/b/mesh.json"
"$BIN" --socket "$RUN/b/service.sock" --config "$RUN/b/executors.json" --mesh-config "$RUN/b/mesh.json" >"$RUN/b/stdout" 2>"$RUN/b/log" & B_PID=$!
for _ in $(seq 1 100); do grep -q '^node_id=' "$RUN/b/log" && test -S "$RUN/b/service.sock" && break; sleep .1; done
B_ID=$(sed -n 's/^node_id=//p' "$RUN/b/log" | head -1)
B_ADDR=$(sed -n 's/^listen=//p' "$RUN/b/log" | head -1)
printf '%s\n' "{\"key_path\":\"$RUN/a/node.key\",\"bind_addr\":\"127.0.0.1:${A_PORT}\",\"use_n0_public_relays\":false,\"peers\":[{\"node_id\":\"$B_ID\",\"addresses\":[\"$B_ADDR\"],\"relay_url\":null}]}" >"$RUN/a/mesh.json"
"$BIN" --socket "$RUN/a/service.sock" --config "$RUN/a/executors.json" --mesh-config "$RUN/a/mesh.json" >"$RUN/a/stdout" 2>"$RUN/a/log" & A_PID=$!
for _ in $(seq 1 100); do test -S "$RUN/a/service.sock" && break; sleep .1; done

INPUT=$(python3 - "$BODY_BYTES" <<'PY'
import base64, json, sys
n = int(sys.argv[1])
text = "mesh live embedding " * max(1, n // 20)
print(base64.b64encode(json.dumps({"input": [text]}).encode()).decode())
PY
)
REQUEST=$(python3 -c 'import json,sys; print(json.dumps({"task":{"task_id":"http-live-1","class":sys.argv[1],"deadline_s":180,"max_attempts":2},"input_base64":sys.stdin.read().strip(),"mode":"mesh"}))' "$CLASS" <<<"$INPUT")
RESULT=$(printf '%s' "$REQUEST" | curl --silent --show-error --unix-socket "$RUN/a/service.sock" -H 'content-type: application/json' --data-binary @- http://mesh-core/v1/task/run)
echo "node_a_socket=$RUN/a/service.sock"
echo "node_a_id=$A_ID node_b_id=$B_ID"
echo "mesh_response=$RESULT"
printf '%s' "$RESULT" | python3 -c 'import base64,json,sys; v=json.load(sys.stdin); print("served_by",v.get("served_by"),"status",v.get("status")); b=json.loads(base64.b64decode(v["result_base64"])); print("embedding_count",len(b["data"]),"vector_length",len(b["data"][0]["embedding"])) if "result_base64" in v else None'
