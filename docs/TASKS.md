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
the task. The default task input limit is 512 MiB and is configured with
`task_max_input_bytes`. Deadlines are finite and `max_attempts` bounds retries.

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

The service uses a single deadline across remote attempts and local execution.
Each dispatch has a separate time budget through the first response, capped at
one quarter of the remaining deadline. New workers acknowledge receipt before
running the executor. Older workers send their first response with the result.

Set `task_first_response_ms` (default 1500), `task_cooldown_ms` (default
30000), and `task_max_input_bytes` (default 512 MiB) in the service's executor
config alongside `executors`. A connection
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

## HTTP model executors

The repository ships `mesh-http-executor`, which keeps model code out of
applications and can be registered as a normal command executor. Its stdin
and stdout are the task input and result bytes. `stt:whisper-1` accepts JSON
with `language`, `vad_filter`, `filename`, and `audio_base64`, then posts a
multipart request with `model=whisper-1` and `response_format=verbose_json` to
an OpenAI-compatible transcription endpoint. The response body is returned
unchanged.

`embed:<model-id>` accepts `{"input":["text1","text2"]}` and posts the same
array with the class model id to an OpenAI-compatible embeddings endpoint. The
response body is returned unchanged. Example registry entries are:

```json
{
  "task_max_input_bytes": 536870912,
  "executors": {
    "stt:whisper-1": {"command": ["mesh-http-executor", "--kind", "stt", "--url", "http://127.0.0.1:8000/audio/transcriptions", "--model", "whisper-1", "--timeout-s", "120"], "deadline_s": 600},
    "embed:qwen3-embedding-0.6b": {"command": ["mesh-http-executor", "--kind", "embed", "--url", "http://127.0.0.1:11434/v1/embeddings", "--model", "qwen3-embedding-0.6b", "--timeout-s", "180"], "deadline_s": 600}
  },
  "task_first_response_ms": 1500
}
```

Workers acknowledge receipt on the task stream before running the command,
so the 1.5 second first-response budget only covers acceptance. The task
deadline covers the subsequent executor run and can be set to 120 seconds for
STT or 180 seconds for embedding batches.

The service derives its finite JSON request-body cap from
`task_max_input_bytes`, allowing base64 and JSON overhead. The worker stream
uses the same configured input limit and its derived wire-size cap. Executor
deadlines default to 600 seconds for `stt:` and `embed:` classes and 300
seconds for other classes. An executor object may override `deadline_s`.
The current worker implementation buffers one bounded wire frame and decodes
the task input before invoking the command. The bound is finite and shared by
the HTTP and iroh paths.

The parameterized two-node HTTP executor check prints node A's private socket
path and the returned vector dimensions. Build the binaries first, then run
the embeddings check with node A empty and node B using Ollama:

```sh
cargo build --locked --features service --bin mesh-core-service --bin mesh-ping --bin mesh-http-executor
TASK_CLASS=embed:hf.co/lm-kit/qwen3-embedding-0.6b-gguf:Q5_K_M \
HTTP_EXECUTOR_URL=http://192.168.2.5:11434/v1/embeddings \
HTTP_EXECUTOR_MODEL=hf.co/lm-kit/qwen3-embedding-0.6b-gguf:Q5_K_M \
scripts/task-live-check-http.sh
```

Use `TASK_BODY_BYTES=1048576` with the same command to exercise an envelope
containing approximately one MiB of task input. Output includes
`node_a_socket=...` for a client curl. The STT endpoint may require its
deployment-specific bearer key. GrepMesh has verified the keyed real STT
endpoint separately.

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
