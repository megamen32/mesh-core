#!/usr/bin/env bash
set -euo pipefail
ROOT=${ROOT:-"$(cd "$(dirname "$0")/.." && pwd)"}
RUN=${RUN:-/tmp/mesh-core-task-live}
BIN=${BIN:-"$ROOT/target/debug/mesh-core-service"}
mkdir -p -m 700 "$RUN/a" "$RUN/b"
printf '%s\n' '{"executors":{"echo:test":["tr","a-z","A-Z"]}}' >"$RUN/a/executors.json"
printf '%s\n' '{"executors":{"echo:test":["tr","a-z","A-Z"]}}' >"$RUN/b/executors.json"
printf '%s\n' "{\"key_path\":\"$RUN/a/node.key\",\"bind_addr\":\"127.0.0.1:0\",\"use_n0_public_relays\":false,\"peers\":[]}" >"$RUN/a/mesh.json"
printf '%s\n' "{\"key_path\":\"$RUN/b/node.key\",\"bind_addr\":\"127.0.0.1:0\",\"use_n0_public_relays\":false,\"peers\":[]}" >"$RUN/b/mesh.json"
echo "Build with: cargo build --features service --bin mesh-core-service"
echo "Register both endpoint identities in the private peer configs, then start:"
echo "$BIN --socket $RUN/a/service.sock --config $RUN/a/executors.json --mesh-config $RUN/a/mesh.json"
echo "$BIN --socket $RUN/b/service.sock --config $RUN/b/executors.json --mesh-config $RUN/b/mesh.json"
echo "Use POST /v1/task/run on node A with mode mesh and class echo:test."
