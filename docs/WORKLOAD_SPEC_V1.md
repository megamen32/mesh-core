# Mesh workload runtime specification — version 1

**Status:** owner-approved architecture, not a claim that every feature below is
implemented. This document distinguishes the target contract from current proof.
It applies to trusted, operator-managed nodes; public rollout requires a separate
deployment decision. Existing applications retain their authorization and data.

## Product and process boundary (owner decision)

The target `meshd` is networking and cryptographic peer identity only: peer
discovery, authenticated connections, and direct or relay transport. Identity
proves which peer is connected; it does not grant application access. GPTAdmin
uses `meshd` directly for Hub ID connectivity alongside its existing domain
access, with application grants checked separately. Neither route replaces or
implies the other's authorization.

GrepMesh, BezHarness and UserIO use **mesh-core distributed compute**, which in
turn uses `meshd` for peer connectivity. Placement, gateway, scheduler,
executor, workloads, jobs and their state are mesh-core responsibilities, never
`meshd` roles; in particular there is no `meshd all` compute mode. This is the
target boundary, not a claim that the current consumers already use it.

```mermaid
flowchart LR
  G[GPTAdmin] -->|Hub ID connectivity| N[meshd: network and peer identity]
  G -->|domain access| D[Domain route]
  A[GrepMesh] --> C[mesh-core distributed compute]
  B[BezHarness] --> C
  U[UserIO] --> C
  C -->|single machine| L[Local provider]
  C -->|optional peer transport| N
  N --> P[Authenticated peers: direct or relay]
```

**Current wiring differs:** `src/bin/meshd.rs` includes `service.rs`, and the
current shared service and `iroh_transport` also contain compute, jobs, load and
workload handling. Existing optional GPTAdmin mesh-core socket integration is
not proof that direct Hub ID access via a networking-only `meshd` is implemented.
No consumer migration is implied by this decision. See the [boundary assessment](ARCHITECTURE.md#target-boundary-and-extraction-assessment).

## Standalone portability and HTTP compatibility

### Consumer contract: Local / HTTP / mesh-core

The application requests an operation (for example OCR, embedding or
transcription) with its input, options, deadline and stable operation identity.
It consumes a typed result or stream, or a failure distinguished as unavailable
before dispatch, rejected, or outcome unknown. This is a semantic contract, not
a new mandatory wire envelope. Preserve each application's existing input and
result shapes, model semantics, access checks and streaming behavior.

| Operator-selected backend | Contract |
|---|---|
| Local | Invoke an installed implementation directly on one machine. No daemon or network required. |
| HTTP | Use the configured compatible HTTP API with its existing client and credentials. No mesh-core runtime, socket, membership or client rewrite required. |
| mesh-core | Delegate placement and execution to the compute service; it may run locally or use optional peer transport. |

Selection is explicit; this table is not a fallback sequence. Only proven
pre-dispatch unavailability permits switching backends automatically. After a
possible send, retain UNKNOWN and reconcile using the selected backend's
receipts or lookup where available. Do not retry across backends. Only mesh-core
may speculate within its explicit purity and attempt policy. Legacy task IDs
are correlation, not durable receipts. See [OCR compatibility](COMPUTE_GATEWAY.md#ocr-task-compatibility).

An independent operator must be able to configure and run mesh-core compute on
one machine with local providers, without `meshd`, network membership, a signed
roster, peers, relays, owner-operated domains, credentials or private services.
Provider manifests, trusted images, endpoints, model IDs and access policy are
local operator choices. A local-only configuration must not attempt discovery
or contact an owner service. Local authorization and image approval still apply.

Prefer compatible HTTP APIs for clients. Native mesh transport is optional and
can extend placement to peers behind the same API. Choosing local execution is
explicit configuration, never an implicit retry after an uncertain remote call.
Keep the existing HTTP contracts at `whisper.bezrabotnyi.com`,
`download.bezrabotnyi.com` and `gemma.bezrabotnyi.com` compatible for existing
clients, including authentication, response formats, streams and artifact URLs.
These are deployment examples, not required endpoints or defaults.

## Workloads and catalog

A workload is a digest-pinned container plus a versioned JSON manifest declaring
its API contract, readiness, route/capability bindings and lifecycle policy.
Definitions are immutable; per-machine observations are separate. A local
operator, never a request, approves images, resource budgets, environment and
managed storage. Manifests do not supply host commands or arbitrary host mounts.
OpenAI and Mistral are profiles; a declared generic HTTP workload is also valid.
The catalog is extensible, not an enum of providers. `/v1/models` reports only
models the authenticated caller may use, including configured but not-yet-active
models; catalog presence does not claim that a model is currently loaded.

A workload can expose multiple logical capabilities. Where model identity,
image, options and resource constraints are compatible, text and vision may
share one physical Gemma runtime and its capacity; logical validation and route
authorization remain distinct. Different models use separate containers and
reuse image layers. Sharing must never trigger a second copy of the same model
or cause one capability's idle policy to stop another capability's busy work.

Per node and workload/model revision, observable state is `not_loaded`, `loaded`
(verified artifacts and dependencies) or `active` (running and ready). Partial
downloads, missing dependencies and readiness reasons are separate observations;
busy/capacity is not a fourth state. Idle TTL stops only confirmed idle runtime
and changes `active` to `loaded`. A separately configured cache TTL may remove
only unused, owned, non-shared cache and then changes `loaded` to `not_loaded`;
durable instance data is never disposable cache.

## Process topology and lifecycle

One mesh-core Rust compute binary supports gateway, scheduler, executor and
combined compute modes; these are not `meshd` modes. A
stable authenticated ingress points to blue/green gateway instances. Drain an
old gateway: do not accept new work and allow existing SSE/download streams to
finish. Gateways may restart without resubmitting accepted work; clients reconnect
by durable job ID. Scheduler and executor are independently restartable, but a
scheduler restart is not equivalent to a safe replay: recover durable attempt
state, reconcile the upstream and preserve `unknown` until the actual outcome is
known. Detached execution and results must outlive a gateway restart.

An operator-declared method, route and operation ID controls admission and
response mode. Async returns `202 Accepted` with `Location` and a durable job
identifier. Hybrid mode waits for an explicitly configured duration, then
returns the same accepted-job contract if work is unfinished; there is no fixed
implicit wait. Existing consumer contracts must remain compatible: in particular,
when adapting AutoVideoDownloader, preserve its `JobResponse` body and existing
200/polling behavior unless an explicitly negotiated async mode is used.

## Progress and attempts

Progress events are versioned, owner-scoped and carry monotonically increasing
cursors. Reconnect with the last acknowledged cursor; a gap or expired cursor
must be explicit, not silently skipped. Include terminal done/error/cancelled,
heartbeat and attempt/epoch identity; ignore stale events from superseded
attempts. A stable gateway may reconnect observers without restarting the job.
Poll an upstream for status only while at least one authorized client requests
progress; coalesce observers. Stage-duration priors come from observed history
on the actual machine and are updated after real observations, not invented
fixed estimates. Priors are estimates, not evidence that a step completed.

WhisperServer's `/web/jobs/{job_id}/events` is an owner-scoped durable progress
stream with cursor/resume; `/v1/audio/transcriptions` transcript delta/done SSE
is output, not a substitute for durable job progress. Any adapter must preserve
the source's access controls and map its event schema explicitly.

## Retry and cache policy

Retry/speculation and caching are independent per-operation settings, both
disabled by default. Only an explicitly declared side-effect-free operation may
race or retry after an ambiguous outcome, within an operator-set attempt bound.
Mutations and operations of unknown effect are never blindly replayed. Accept
exactly the first valid result; do not interleave or duplicate client-visible
streams. A streamed race needs a winner gate before any bytes are exposed;
until such a gate exists, do not speculate streaming operations.

Only explicitly deterministic operations may opt into result caching. Check
authorization before lookup; bypass streaming, incomplete, state-dependent or
otherwise non-cacheable responses. Keys include tenant, workload/model revision
and image, method, route, operation ID and canonical inputs/options. Aliases
such as `whisper-1` alone are insufficient model identity. Cached results are
separate from durable instance state and survive container removal until their
own safe eviction policy applies.

## Durable instance data and planned handover

State declaration is optional; absent means stateless. Required durable data is
separate from disposable cache, survives container removal and both TTLs, and
must not be silently initialized when missing, corrupt or incompatible. Restore
and validate the required snapshot version before readiness.

For now, only a **planned cooperative offline handover** between trusted managed
nodes is approved; no autonomous failover or timeout-based promotion. The source
starts as sole authority for the instance. Drain work, stop and verify the sole
writer, make a consistent snapshot, then durably record restart-proof source
revocation before issuing a unique authenticated transfer bound to instance,
target, epoch and snapshot digest. The destination validates the transfer and
snapshot, durably consumes it idempotently and only then activates. Prevent
concurrent export, replay, stale restart and rollback; preserve the source on
failed transfer. If exclusivity cannot be enforced, remain blocked. This model
assumes trusted management and storage that is not cloned or rolled back; it is
not a partition-tolerant distributed consensus or automatic failover protocol.

`workload_handover::Store` implements this offline path for SQLite v1 (16 MiB
maximum) on Unix with the transport feature. It requires `sqlite3`, local Docker,
one private operator-owned root per node, and a single authority provisioned
explicitly with `initialize`. Never initialize a replacement for a missing store.
Only the working directory is mounted at `/data`; the journal and signed
transfer receipts stay outside the container. Writers must leave a single
`state.db` on clean shutdown, with no pending WAL or journal.

Close admission and drain before passing the scheduler's `Stop` to the store.
Reopen with the same identity after interruption: `writer()` returns the stable
claim. Resume `stop` with that claim; a clean, sealed checkpoint is persisted
before container removal. An absent container before this checkpoint, an
unknown launch, or an unclean exit cannot authorize export. Re-export to the
same target to recover a lost packet. Configure the expected source key and
epoch independently at the target. An identical consumed packet is a no-op.

The operator supplies keys and transfers the packet offline. This is a library
path, not automatic gateway migration. `tests/workload_handover.rs` exercised
a live HTTP SQLite writer on server-100, a busy scheduler tick, restart with a
writer, interruption after removal, transfer to a separate tmpfs filesystem,
recipient reopen, duplicate delivery, and return to the original filesystem.
Both new containers read the committed update. This proves process restart and
independent storage on one host, not power-loss persistence on tmpfs or WAN
handover. Build `tests/sqlite_fixture` locally and pass its approved Docker
image ID as `MESH_SQLITE_FIXTURE_IMAGE` to enable the real writer test.

On 2026-12-15 `tests/offline_transfer.rs` exercised the same Store on two
physical hosts: Linux x86_64 server-100 → macOS arm64 MacBook Pro → server-100.
Each step reopened the store in a new process. Native SQLite read the same
random row before export, after epoch 2 and after epoch 3. The revoked sender
could not read, duplicate delivery was a no-op, and the Mac rejected the old
packet after return. This run used an already closed writer, not live migration.

Build with `cargo test --locked --test offline_transfer --no-run` on each host.
Run the test binary with `--ignored --exact host_step --nocapture`, a private
absolute `MESH_QA_ROOT` per host and `MESH_QA_STEP` set as follows:

1. Run `key` on both. Exchange `node.pub` as `peer.pub` over a trusted channel.
2. Source: `seed`, `read`, `export`, `fenced`. Copy `out.packet` as `in.packet`
   to the Mac, verifying SHA-256 at both ends.
3. Mac: `receive`, `duplicate`, `read`, `export`, `fenced`. Send its `out.packet`
   back as `in.packet` with the same digest check.
4. Source: `return`, `read`. Mac: `stale`, `fenced`. Compare all three rows.
   Remove both private fixture roots, including their keys.

## Acceptance and current evidence

Acceptance requires isolated real application paths, not just status or mocks:

1. AutoVideoDownloader standalone and through mesh: unchanged client submits,
   polls and retrieves byte-identical media; preserve job and artifact contracts.
2. WhisperServer GigaAM standalone and through mesh: real multipart transcription
   and model identity, correct bounded audio handling, plus separately verified
   resumable owner-scoped job progress where supported.
3. Async/hybrid admission, gateway drain/restart, durable job/result recovery,
   reconnect and progress cursor replay; no duplicate mutation or mixed streams.
4. Authorized lazy activation, coalesced cold starts, capacity-aware reuse,
   idle unload and cache separation, including a sixth manifest-only workload.
5. Cache opt-in/isolation/bypass and bounded speculative first-valid winner.
6. Instance data survives container removal/recreation; planned cross-node
   snapshot handover survives crashes and replay attempts, rejects missing,
    corrupt, wrong-target or stale transfers, and never starts two writers.
7. With peer networking disabled, no roster and no access to owner services,
   an independent operator can configure a local provider, list its model and
   complete a real request using an unchanged compatible HTTP client. Separately
   verify the same client contract with mesh placement enabled; a mesh-only
   success does not prove single-machine portability.

As of this spec, isolated evidence includes direct SDK checks for the five
example providers, two-node streaming and an OCR SDK mesh fixture, a generic
HTTP fixture, and an isolated managed-volume persistence fixture. The downloader
owner reports an unmodified client mesh retrieval in its own isolated harness.
The provider owner reports isolated standalone and two-node mesh GigaAM
OpenAI SDK JSON, verbose-segment and SSE success for the original two-sentence
Russian fixture with VAD on and off, using WhisperServer revision
`78820d101fae67b5b47856e953b9ba43ccc071ba` and bounded quiet-gap splitting.
The bare model had dropped the first sentence; the bounded split is a necessary
part of this evidence. Readiness is `/health`, not `/v1/models`. This does not
prove general transcription quality. UserIO confirmed the full clip through MAX,
Telegram and recorded-call clients. For voice, 8 kHz batch and SSE recognized
the second turn alone ("Сегодня хорошая погода."), with matching deltas and done.
**Known quality gap:** downsampling the full clip to 8 kHz then uploading at
48 kHz lost the first sentence; the first turn alone returned empty text.
Treat this as a failed recognition case, not a successful full-clip voice test.
Fresh JSON and SSE runs each computed both chunks without resumption or model
substitution. Direct 8 kHz input reproduced the loss. Across five synthetic
clips, decoded call PCM matched FFmpeg sample for sample; two of four segments
recognized in wideband disappeared in narrowband even with padding.
Neither harness proves the full standalone service, gateway restart
recovery, shared Gemma runtime, or fenced stateful handover.
The current scheduler and upstream job pool coexist; the production lifecycle
and streaming edge still need unification. See [TASKS](TASKS.md),
[JOBS](JOBS.md) and [MESHD](MESHD.md) for implemented interfaces and limits.
