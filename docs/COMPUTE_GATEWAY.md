# Mesh-core compute gateway

Build `cargo build --locked --features service --bin mesh-core-service`.
Run `mesh-core-service --gateway /absolute/gateway.json` with `MESH_GATEWAY_TOKEN`
in the service environment. The first stdout line is the listening address.
Use a private loopback endpoint per trusted principal. All calls require
`Authorization: Bearer <token>`; the token is not forwarded. A private job
socket must be dedicated to that principal because the scheduler sees its Unix UID.

```json
{
  "listen": "127.0.0.1:0",
  "max_request_bytes": 104857600,
  "timeout_s": 300,
  "trusted_images": ["sha256:<approved digest>"],
  "routes": [{"manifest": "/absolute/provider.json", "endpoint": "127.0.0.1:PORT"}],
  "job_socket": "/absolute/private/compute.sock"
}
```

Replace placeholders with operator-approved values. Each route is a grant for
the whole manifest. Choose a trusted loopback HTTP provider for single-machine
compute or a local mesh adapter for peer execution. The gateway itself needs no
roster or `meshd`. Omit `job_socket` when only provider HTTP routes are needed.
See [standalone portability](WORKLOAD_SPEC_V1.md#standalone-portability-and-http-compatibility). The
gateway validates manifest pins, not the identity of the process behind a port.
There is no direct fallback or replay. A missing reply or 502 after dispatch
requires reconciliation. `max_request_bytes` bounds the complete HTTP body
(including JSON/base64 or multipart overhead); `timeout_s` covers the inbound
request and upstream connection. Both must be positive, defaulting to 100 MiB
and 300 seconds. A timeout before headers returns 504; interrupted streams
must be reconciled, never replayed automatically. Responses remain bounded to
32 MiB. SIGTERM drains admitted connections.

For forwarded HTTP adapter requests, the gateway sets
`X-Mesh-Deadline-Unix-Ms` to the absolute deadline as decimal Unix epoch
milliseconds. The deadline is set by the gateway, not taken from the caller.
Adapters can use it to stop queued work; adapters that ignore it continue to
receive the existing gateway timeout. A disconnected caller or expired
deadline closes the corresponding upstream connection. This does not prove
that work already started by an adapter has stopped; adapters must propagate
cancellation to their own workers.

`GET /v1/models` lists unique configured model IDs without starting providers.
Only declared methods and paths are forwarded. Overlapping bindings fail with
409; use separate routing scopes until model/modality routing is implemented.
The provider, not the gateway, validates model inputs. The optional `job_socket`
connects to `mesh-core-service --socket PATH --config FILE` for `/v1/jobs`,
job status, cursor SSE and priors. Async job submission is a separate task
contract, not an automatic conversion of OpenAI requests.

For an isolated mesh embedding task, an operator may explicitly set
`"embedding_task":{"class":"<trusted-class>","deadline_s":60}` together
with `job_socket`. The gateway forwards the unchanged request JSON as a single
mesh task and returns its JSON result. It does not select the class from client
input, retry a dispatched call, or silently use a static adapter. Configuring
both this option and a matching static route makes the request fail with 409.
This bridge does not itself check physical capacity or authorize model starts;
do not use it for a cold production model until the scheduler admission and
reservation boundary is established.

### Local-only chat task route

A gateway can opt in to a synchronous, non-streaming OpenAI chat adapter
backed by the existing mesh scheduler. For example, with a private job socket:

```json
{"chat_task":{"class":"gemma4:text","model":"gemma4:latest","deadline_s":180,"local_nodes":["<enrolled-local-peer-1>","<enrolled-local-peer-2>"]}}
```

This is a fragment of the gateway configuration, not a standalone config.
Replace IDs with all enrolled operator-attested local worker identities; do
not pin a single host. The scheduler selects from fresh capable nodes and the
worker must admit and reserve capacity. The gateway advertises the exact
model ID, accepts only the configured model and non-streaming requests, and
submits one mesh task without an embedded or cloud fallback. An empty or
invalid node list is rejected during startup. Unknown models and streaming
requests fail before dispatch. Direct durable job submission for this class
is refused by this gateway until equivalent durable policy is implemented;
other existing job classes retain their behavior. A simultaneous static chat
route creates a conflict and returns 409. No available worker returns 503;
an ambiguous execution result returns an error and must not be blindly retried.

This route does not authenticate worker enrollment, prove physical capacity,
or make chat streaming available. For production enable only workers with
verified model revision, explicit local capacity and idle release. The pinned
provider manifest is `src/providers/manifests/gemma-text.json`. Run two-node
synthetic admission and real local inference separately before switching a
consumer. A green local route test is not a K3s deployment or real model proof.

### Explicit preference negotiation (version 1)

Only a gateway with `embedding_task` enabled exposes authenticated
`GET /v1/compute/preferences`. It returns exactly
`{"version":1,"supported":["latency_budget_ms"],"latency_budget_ms":{"min":1,"max":N}}`,
where `N` is the operator's embedding task deadline in milliseconds. Missing or invalid bearer authorization returns 401; a gateway
without that task route returns 403 `preferences_not_enabled`; a conflicting
static embedding binding returns 409 `ambiguous_route`.

For `POST /v1/embeddings`, clients may send one `X-Mesh-Preferences` header
containing a JSON object of at most 1024 bytes. No header or `{}` preserves
ordinary behavior. `{"latency_budget_ms":N}` accepts only an integer from 1
through the advertised maximum; invalid or out-of-range values return 422
`invalid_latency_budget` before dispatch. The monotonic budget starts when the
gateway receives the HTTP headers, includes reading the body, connecting to the
scheduler and receiving the result. The task deadline is rounded up to whole
seconds and may be further limited by the scheduler's own operator deadline.
The gateway returns 504 `deadline_exceeded_outcome_unknown` if the budget
expires; this does not prove that execution stopped, and the client must not
blindly retry or switch providers. Malformed JSON, non-object JSON, oversized or
duplicate headers return 400 `invalid_preferences`. Other preference keys return
422 `unsupported_preferences` before dispatch unless explicitly configured as
described below. On a gateway without the task
route, the header returns 403 `preferences_not_enabled`; it is never forwarded
to a static provider or executor. Unauthenticated requests return 401 before
preference parsing. The header on any other gateway route also returns 403;
it is never silently ignored. This contract is only for this opt-in mesh gateway; it does
not assert anything about direct or third-party providers. Client transport
timeouts are not server latency budgets, and HTTP success elsewhere is not
evidence that any preference was enforced.

Operators may opt in to `embedding_task.preference_policy`, with boolean
`allow_cold_start`, boolean `allow_cloud` (both default false), and
`local_nodes`, an explicit list of authenticated mesh public keys that the
operator attests are non-cloud. This is a restriction on already trusted peers,
not a new connection, credential, cloud grant or inference authorization.
Discovery lists `cold_start` and its permitted boolean values; `cloud` appears
only when at least one value is permitted. All advertised values may be combined
with each other and with `latency_budget_ms`.

The optional boolean request values mean: `cold_start:false` requires an
already-ready warm slot, atomically claimed at the worker; `true` permits but
does not force a cold start. Fresh advertisements must explicitly support the
warm-only protocol; older peers are never silently downgraded. `cloud:false`
limits selection to the exact operator-attested `local_nodes`; `true` permits
but does not force use of cloud resources within existing authorization. A
missing/unclassified node is not local. Missing or empty local list forbids an
explicit `cloud:false` before dispatch and, when cloud is hard-denied by policy,
causes ordinary requests to fail closed with 503 rather than guessing.

An operator hard deny applies even when the client omits a preference: setting
`allow_cold_start:false` makes the route warm-only, and `allow_cloud:false`
restricts it to `local_nodes`. Existing gateways without `preference_policy`
retain their prior behavior. An explicit `true` forbidden by policy, or explicit
`cloud:false` without a local allowlist, returns 403 `preference_forbidden` before
dispatch; wrong value types return 422 `invalid_preferences`. A stale warm
advertisement may lead to a refusal but can never authorize starting a new slot.
### Durable embedding jobs

An operator must enable `embedding_task.durable_preferences: true` **only when
the job socket runs the matching preference-aware mesh-core version**. Older
job servers ignore unknown fields and cannot enforce these restrictions. With
the flag absent, discovery and nonempty durable preferences are refused; this
flag is an explicit compatibility assertion, not automatic negotiation.
Authenticated `GET /v1/compute/preferences/jobs` separately advertises version 1,
the supported preferences, their limits and `{"route":"/v1/jobs","class":...}`.
This discovery is limited to the operator-configured embedding class; it does
not imply preference support for other classes. Without an embedding task route
it returns 403 `preferences_not_enabled`.

`POST /v1/jobs` accepts the same single `X-Mesh-Preferences` JSON object for
that class, with the same boolean, latency and operator-policy validation as the
ordinary route. Unrelated classes without a header are unaffected; unsupported
nonempty preferences for other classes return 422 before dispatch. Job retrieval,
events and priors remain available without preference headers. Server-owned
internal restrictions cannot be supplied by HTTP clients. Policy restrictions
that require mesh routing reject other modes with 422 `incompatible_mode`.

The latency budget runs from durable job creation through queue and execution,
not merely the HTTP response. The server stores the effective restrictions and
absolute deadline before accepting the job; its own deadline may be stricter than
the gateway's advertised ceiling. Expiry while still queued is a failed job
without dispatch. Expiry once dispatched is an unknown outcome, not permission
to retry. A restart recovers unresolved queued/running work as unknown without
re-execution. Same owner and task ID with different input or effective constraints
returns 409 `idempotency_conflict`; an identical resubmission returns the existing
job rather than running again. Hybrid wait controls response timing separately.
Independent callers of the private scheduler socket are outside this gateway
policy and must be separately controlled by the operator.

For isolated CPU jobs only, a mesh JSON configuration can opt in with
`physical_admission_min_free_mb`. The operator supplies a RAM budget and each
job's RAM ceiling, a locally present pinned image, `--cpus <number>` and
`--memory-swap <ram_mb>m`. Provisionability requires a successful local image
inspection, free host RAM above the operator floor plus the conservative sum of
pool reservations, and no need to evict another slot. The selected worker checks
again and reserves its slot under the pool lock before starting; unconfirmed or
still-resident containers retain their reservations. Warmness is advertised
separately from provisionability. No image is pulled. This is process-local
accounting plus a point-in-time host memory observation: it does not coordinate
other daemons or guarantee that unrelated workloads cannot consume RAM later.
Use one isolated controller and an independently justified safety floor; it is
not proof of Qwen's runtime footprint, readiness, or production-safe capacity.

An isolated Linux pool may additionally configure `pressure_guard` with
operator-chosen `min_available_mb`, `max_swap_used_mb`,
`max_memory_psi_avg10` (the `full` average) and `interval_ms` (100–10000).
Optional `max_io_psi_avg10` limits the I/O `full` average; optional
`max_swapout_pages_per_interval` bounds the increase in host `pswpout` during
each guard interval. When the latter is set, the pool is not advertised or
admitted until a complete clean initial interval is observed. A missing metric
or counter decrease fails closed. These thresholds are operator decisions, not
model defaults.
The guard fails closed on missing metrics, insufficient free RAM, excess swap or
pressure. A trip latches until the controller restarts, stops owned containers
including in-flight work, and retains slot reservations until removal is
confirmed. In-flight outcomes are unknown and must not be replayed blindly.
The guard is an isolated workload stop, not a host-wide reservation: it cannot
prevent unrelated processes consuming memory between samples. Use a single
controller, approved mounts, explicit independent safety margins and a tested
cleanup path; never turn it on for an existing shared pool without authorization.

| Provider | Model IDs | POST routes | Provider readiness |
|---|---|---|---|
| Embeddings | `embedding-default`, `embedding-default-query` | `/v1/embeddings` | `/readyz` |
| OCR | `ocr` | `/v1/ocr`, `/v1/chat/completions` | `/readyz` |
| Faster Whisper | `whisper-1` | `/v1/audio/transcriptions` | `/readyz` |
| GigaAM QA | `gigaam-v3` | `/v1/audio/transcriptions` | `/health` |

Catalog presence is not readiness. The GigaAM QA adapter uses two existing
iroh endpoints and the workload stream protocol. This does not depend on a
future standalone meshd API. Neither the legacy named JSON RPC nor a roster
entry constitutes workload authorization. No public or fleet endpoint is implied.

Mesh task placement requires a fresh authenticated advertisement for the exact
executor class. A roster entry alone is not eligibility; until gossip arrives,
mesh-only requests fail closed. The scheduler orders eligible remote executors
by stickiness, warmth and queue length, and excludes nodes in cooldown. This
does not measure model memory or authorize a model launch. The HTTP embedding
gateway above is a static binding and does not invoke this scheduler.

For an existing, separately managed service, `adapters` accepts operator-only
entries with `endpoint` (loopback address) and `bindings` (method/path pairs).
These are HTTP forwarding grants only: no image launch, model advertisement or
host commands. `tests/gateway_downloader.py` demonstrates an isolated ingress
supplying the internal credential and mapping the adapter's configured artifact
authority to the client-facing authority. It uses the original `VideoClient`
and checks returned bytes against the worker's artifact and standalone output.
Pass the accepted job ID as the final argument to resume without submitting.

## OCR task compatibility

For GrepMesh and UserIO, start `mesh-core-service --socket /absolute/private/core.sock --config /absolute/ocr.json`
in a private directory with mode 0700. Example operator configuration:

```json
{
  "executors": {"ocr:image": ["/absolute/mesh-core-service", "--ocr-worker", "127.0.0.1:8080"]},
  "job_policies": {"ocr:image": {"side_effect_free": true, "streaming": false, "cacheable": false, "max_attempts": 2}}
}
```

Use the actual pinned local OCR provider address. Check `/readyz` for class
`ocr` and `ready: true`. `POST /v1/task/run` accepts the existing task with
class `ocr:image`, mode `auto` and standard base64 raw bytes in `input_base64`.
Task IDs are opaque: either consumer's stable ID format works. On success HTTP
200 contains `status: completed`, `result_base64` (UTF-8 text in page order,
joined with newlines) and `served_by`. No durable lookup exists for this route.
The purity declaration is for the job policy; it does not enable retries on
the legacy socket, and raw media is not eligible for JSON speculation.

The worker recognizes PNG and JPEG signatures (up to 24 MiB minus 1 KiB) and
PDF (16 MiB, at most 32 pages). The provider also limits PNG to 16 megapixels.
These are stricter than the 32 MiB task transport. It posts an inline data URI
to `/v1/ocr` once, with a 28-second timeout. No remote media URLs are fetched.
The worker command is operator configuration, never a manifest field.
