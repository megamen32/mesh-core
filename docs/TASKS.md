# Shared task execution

`mesh-core` exposes one small task contract for applications that need work
performed locally or by a private fleet node. Applications keep a thin client
and may provide a small local executor. Heavy implementations, such as OCR,
remain outside the application protocol.

## Contract

`TaskSpec` is immutable serialized data:

```json
{
  "task_id": "opaque-idempotency-key",
  "class": "ocr:image",
  "deadline_s": 30,
  "max_attempts": 3
}
```

The request carries the input as base64 bytes. A successful response carries
result bytes, encoded as base64, and `served_by` identifies the node that ran
the task. The only task input limit is 32 MiB. Deadlines are finite and
`max_attempts` bounds retries.

Capability classes are advertised with load gossip in the existing
`PlacementNode.classes_supported` field. A node advertises a class when its
local executor registry can serve it.

## Modes and retry semantics

Each call selects `embedded`, `mesh`, or `auto`. Embedded runs the configured
local executor without iroh. Mesh submits to an advertised capable node.
Auto prefers mesh and falls back to the local executor when mesh is disabled,
unreachable, has no capable node, or exhausts its finite attempts.

The pure planner chooses `RunLocal`, `Dispatch { node }`, or `Fail { reason }`
from the mode, task, capability snapshot, and attempt log. The executor layer
owns sockets, process execution, iroh streams, and clocks. A timeout or dropped
stream is `Unknown`, so it is retried on another node or locally. A task may
execute twice. `task_id` is the idempotency key and consumers must make
duplicate execution harmless. A completed result for an already completed
`task_id` is ignored by reconciliation.

The private service endpoint is `POST /v1/task/run`:

```json
{
  "task": {"task_id":"t-1","class":"ocr:image","deadline_s":30,"max_attempts":3},
  "input_base64": "...",
  "mode": "auto"
}
```

The response is either `{"status":"completed","result_base64":"...","served_by":"node"}`
or a bounded error outcome. The endpoint is on the existing private Unix
socket and has the existing request size and peer checks.

## Consumers

Userio submits attachment OCR as class `ocr:image`. Its local fallback can be
a configured `userio-ocr` command that reads stdin and writes stdout. GrepMesh
uses the same class and task contract while retaining its current OCR data
model. Both consumers can use the Go or Node binding `runTask`, or call the
private endpoint directly from Python:

```sh
curl --unix-socket /run/mesh-core/service.sock -H 'content-type: application/json' \
  -d '{"task":{"task_id":"t-1","class":"echo:test","deadline_s":10,"max_attempts":2},"input_base64":"aGVsbG8=","mode":"embedded"}' \
  http://mesh-core/v1/task/run
```

The worker stream uses ALPN `mesh-core/1` and a dedicated stream kind. A
worker accepts a task only for a class in its executor registry, runs the
configured command, and returns result bytes. Existing roster authentication,
iroh keys, load gossip, and transport deadlines remain the trust and
availability boundary.

## Live check

`scripts/task-live-check.sh` prepares isolated node A and B directories. The
embedded check was measured on 2026-12-01 at `/tmp/mesh-task-live-<pid>/service.sock`
and returned `result_base64=SEVMTE8=` with `served_by=node-a`. The two-node
mesh check still requires the generated endpoint identities to be registered
in the private peer configs before it can be measured.
