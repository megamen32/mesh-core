# Shared task execution

## Sticky workload lifecycle (in development)

The `sticky` library exposes a deterministic scheduler and per-node, per-class,
per-revision preparation state; it is not yet wired to mesh task delivery or a
container runtime. A caller supplies monotonic timestamps and authorized,
compatible nodes. Ready instances with spare capacity are preferred over
prepared nodes; starts for the same node/class/revision are coalesced. Busy
instances are not stopped, and a lost in-flight task is reported unknown rather
than replayed. Idle TTL is configured per class and begins after last completion.

Verified artifacts and dependencies are `loaded`, and a ready runtime is
`active`. Stopping an idle runtime returns it to `loaded`; it does not delete
model files. An independent per-class cache TTL can identify unused, owned,
non-shared cache for eviction; state changes to `not_loaded` only after a
confirmed eviction or invalidation. Partial downloads and missing dependencies
are reported separately. Shared read-only model stores are never candidates.
The optional `workload_stream` transport forwards only declared class and
method/path combinations to an operator-configured Unix socket, for configured
mesh peers. It streams bounded responses without automatic retry. A separate
runtime must execute scheduler effects, own the socket and container lifecycle,
and hold capacity until the response ends. For the operator-managed SQLite
writer and restart protocol see [offline handover](WORKLOAD_SPEC_V1.md#durable-instance-data-and-planned-handover).
Automatic production routing and physical cache deletion remain separate.

Workloads use a versioned JSON definition with a pinned image, API bindings,
readiness path and lifecycle TTLs. The local operator separately allowlists
images. Optional durable-state declarations are distinct from disposable cache;
cache keys include tenant, class, revision, method, route, operation ID,
canonical JSON input and options. Cache is disabled unless both the workload
and the specific operation opt in. For example:

```json
{"method":"POST","path":"/embed","operation_id":"embed-v1","deterministic_cache":true}
```

The operator must authorize a request before lookup. Streaming,
state-dependent and incomplete responses bypass result caching. Cache files are
operator-owned and independent of container removal. The optional durable-state
declaration alone does not provide durable state storage or fencing.
`workload_snapshot::{seal, verify}` provides a bounded, identity-bound portable
envelope with corruption detection. The caller must capture a consistent snapshot
and enforce an external single-writer fence; checksums do not authenticate a
snapshot or constitute a lease. No stateful workload can safely be launched or
migrated by this library until those runtime operations are implemented.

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
the task. Configure `max_request_bytes` on scheduler and executor for decoded
input (default 100 MiB); the HTTP gateway separately bounds encoded requests.
`task_max_deadline_s` defaults to 300. Deadlines are finite and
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
owns sockets, process execution, iroh streams, and clocks. A failure before
transmission may be retried; once transmission starts, a timeout or dropped
stream is `Unknown` and is not automatically replayed. `task_id` remains an
idempotency key; callers must reconcile unknown outcomes. A completed result for an already completed
`task_id` is ignored by reconciliation.

The service uses a single deadline across remote attempts and local execution.
Each dispatch has a separate time budget through the first response, capped at
one quarter of the remaining deadline. New workers acknowledge receipt before
running the executor. Older workers send their first response with the result.

Set `task_first_response_ms` (default 1500) and `task_cooldown_ms` (default
30000) in the service's executor config alongside `executors`. A connection
failure or first-response timeout makes the planner skip that peer until the
cooldown expires or a successful attempt clears it. These observations live
in the service process and apply across task requests.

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

Build and run the two-node check with the service feature enabled.

```sh
cargo build --locked --features service --bin mesh-core-service --bin mesh-ping
scripts/task-live-check.sh
```

The check verifies that mesh mode on A returns B's result, then kills B and
sends two 30-second auto requests to the same process on A. The script prints
the elapsed time and verifies the local result on both requests, with limits
of 3 seconds for the first and 0.5 seconds for the second. It also checks
embedded mode with iroh disabled.
