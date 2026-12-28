# Shared implementation and boundaries

## Target boundary and extraction assessment

The owner-approved boundary is specified in [workload spec v1](WORKLOAD_SPEC_V1.md#product-and-process-boundary-owner-decision).
`meshd` is networking and cryptographic peer identity only. GPTAdmin connects
through it directly by Hub ID alongside domain access; application grants stay
with the application. GrepMesh, BezHarness and UserIO use mesh-core distributed
compute, which uses `meshd`. Compute roles and an all-in-one compute mode belong
to mesh-core, never to `meshd`.

**Today, not the target:** both binaries are in this repository and Cargo package.
`src/bin/meshd.rs` includes `src/bin/service.rs`; the `service` feature includes
`transport-iroh`. That shared service exposes placement, task and job APIs as
well as networking. `src/iroh_transport.rs` configures and starts executors,
load gossip, named services and workload streams alongside the endpoint, and
dispatches those protocols. The existing GPTAdmin optional socket integration
described in [WHY](WHY.md) is not evidence of direct Hub ID connectivity using
the proposed network-only interface. The other target consumer paths likewise
require separate verification and integration.

**Standalone repository assessment:** a separate `meshd` repository is a
plausible future boundary, but moving only the binary would retain the current
dependency on mesh-core compute and would not achieve independence. First define
a small versioned local API for peer identity, discovery and authenticated
connections, including lifecycle and compatibility; separate network identity,
roster, key storage, relay and transport code from compute-specific dispatch,
gossip, placement, containers and workloads. Mesh-core must depend on that
network interface, not the reverse; GPTAdmin may use it directly, with its own
grants. Audit named-service protocol ownership and existing clients before
cutover, and prove equivalent real consumer paths without changing authorization,
identity keys or user data. The precise protocol and packaging remain design
work. No repository move or downstream migration is authorized by this update.

The sections below describe the **existing implementation**, including combined
behavior that must not be mistaken for the target separation.

The original modules come from GrepMesh; EXTRACTION.json records the source
commit and MIT provenance. Public module names remain compatible through reexports.

Rust applications link the library. Other applications use one same-user Rust
process over a private Unix socket, not a process or stdio MCP for each client.
`mesh-core-service --socket /absolute/private/directory/core.sock` requires an
existing canonical directory with mode0700. It creates mode0600 socket, checks
peer UID and refuses an existing path. SIGTERM/SIGINT stops new connections.
It then spends at most 0.5 seconds closing its Iroh connections, so peers reach
the restarted daemon at once instead of waiting for the old connection to expire,
and last removes the socket, only its own inode.
A peer that crashed cannot do that: its connections end after 10 seconds of silence.
The owner UID and an existing privileged local root product process may use the
private socket; other UIDs are rejected. Root already has filesystem authority
over this directory. This adds no public endpoint, token, profile or tool grant.
The service has eight active connections, three-second total request deadline,
8KiB headers,128KiB input,1MiB output and one Tokio worker. Deployment must enforce
finite RAM/CPU/tasks/storage externally; a healthy socket is not fleet acceptance.

Calls to peers (`/v1/send`) have 32 slots of their own, 16 for one peer, so a silent
peer never holds up local questions or calls to other peers. One more gets 503
`sends_busy`. A call
ends when its caller closes the socket, except for pairing, whose ticket is spent.

`POST /v1/normalize` calls the extracted host-selection function with local_host_id,
known_hosts, hosts, request_id, origin_host and hop_count. `POST /v1/topology` validates
an existing snapshot and computes freshness at the supplied now_ms. No registry,
credential or session database is created. The authenticated application supplies
only authorized nodes; user request bodies must never supply that authority.
These endpoints are stateless: no profile, token, header, mutable session or request
ID is retained or shared. Go and Node clients serialize each request independently.
They fail closed on an unavailable core and never retry a mutation.

The optional `transport` feature preserves the original GrepMesh direct HTTP and
approved loopback CONNECT transport. Its caller supplies the already-scoped Client,
borrowed bearer and limits. It does not create a global credential-bearing Client.
Fallback remains limited to a direct connect failure before dispatch; timeout or
HTTP failure must not trigger a second business action. Legacy proxy framing and
MCP JSON-only decoding remain explicit compatibility limitations of this extraction.
They are not proof of general HTTP/SSE client compatibility or profile pooling.

## Stateless task placement

Rust callers use `placement::{TaskSpec, PlacementNode, place, retry_plan}`.
Go callers use `Client.Place` and Node callers use `MeshCoreClient.place`.
All three rank a snapshot supplied by the product. For example, send this
body to `POST /v1/place` on the same private socket as `/v1/normalize`.

```json
{
  "task": {
    "task_id": "asr-1", "class": "whisper:large-v3",
    "resources": {"gpu_vram_mb": 6144, "accelerators_allowed": ["cuda", "metal"]},
    "limits": {"deadline_s": 60, "max_attempts": 2}
  },
  "nodes": [{
    "node_id": "mac", "name": "worker", "ram_free_mb": 16384,
    "accelerators": [{"accelerator": "metal", "util": 15}],
    "queue_len": 0, "classes_supported": [], "path": "direct", "stale": false
  }],
  "hop_info": {"local_host_id": "mac", "hop_count": 0},
  "failed_nodes": []
}
```

The task carries a stable idempotency key, an exact class string, optional
`input_ref`, `input_bytes` and `origin_domain_id`. Optional resource fields
are `cpu_cores`, `ram_mb`, `gpu_vram_mb`, `accelerators_allowed` (cuda, metal,
rocm, cpu), and `disk_mb`. The caller enforces the execution deadline.
Core and disk requirements travel with the task until matching metrics are
published. `TaskDescriptor::into_task_spec` derives the existing OCR class
and retains the complete original descriptor under `ocr`.

Supply one entry per authorized node. CPU idle and device utilization are
percentages from 0 to 100. Devices may include a model and free VRAM in MB.
An empty class or device inventory means unknown. Known class or device
incompatibility excludes a node. Fresh, insufficient RAM or VRAM also
excludes it. Metal uses available unified RAM for device memory when no
device reading exists and charges RAM and GPU requests to the same pool.
Missing observations pass. Stale memory readings never veto placement.

The result contains `ranked` (node_id, numeric score, reasons) and `next`
(task_id, node_id or null for no candidate or exhausted attempts). Idle
capacity, a shorter queue, and direct paths improve the score. The direct
bonus increases at 4 MiB of input. Optional `jobs_per_second` maps exact
classes to measured native rates. Placement discounts a rate by observed
utilization as in the OCR ranker. Missing utilization is near midrange,
stale reports receive a small penalty, and node ID breaks score ties.
At hop one, only the local node can appear. Larger hop counts are rejected.

For a retry, supply the same task and one node ID per unsuccessful attempt
(including UNKNOWN and repeated IDs) in `failed_nodes`. The least-attempted
candidate wins, with ranking order breaking ties. The initial attempt counts
toward `max_attempts`. The caller owns outcome reconciliation, idempotent
execution and the attempt log. The service only computes the plan.

## Public-key ping over iroh

Enable `transport-iroh` to embed an iroh 1.5.0 endpoint through
`iroh_transport::MeshTransport::start(config)`. Its NodeId is the Ed25519
public key. The first start creates `~/.mesh/node.key` with Unix mode 0600.
Supply peers by NodeId. An IP address or relay URL helps locate a peer;
iroh authenticates the connection against the requested public key.

The CLI reads `~/.mesh/config.json`. All fields are optional. For example:

```json
{
  "relays": [
    "https://vusa.bezrabotnyi.com:7443",
    "https://vpn2.bezrabotnyi.com:7443",
    "https://fi.bezrabotnyi.com:7443"
  ],
  "use_n0_public_relays": true,
  "peers": [{"node_id": "<peer public key>", "addresses": ["192.168.1.12:4444"]}]
}
```

The endpoint starts with the configured private relay map. Dials first try
direct hints and the private relays using the peer's key alone. After a
failed attempt, the dial retries and may consult n0 DNS and public relay
addresses. If no private home relay is connected at the ten-second check,
the endpoint also enables the public home relays and n0 lookup services.
A recovered private connection or a fresh successful private relay probe
restores the private map. With an empty relay list the default is iroh's n0
preset. Set `use_n0_public_relays` to false to disable the public fallback;
with an empty relay list this gives direct-only operation. To verify a specific
relay, configure only its URL, disable n0 and set `relay_only` to true on both
endpoints. This removes the IP transports, including any configured bind address.
See the [edge relay runbook](RELAY.md).

Build with `cargo build --features transport-iroh`. Run `mesh-ping serve`
to print the NodeId and listening sockets. On another node run
`mesh-ping ping <node_id> [--addr host:port] [--count N]`. Use
`mesh-ping --config FILE …` with separate `key_path` values for two nodes
on one host. Set `bind_addr` to pin the UDP listening socket.

Each bidirectional stream on ALPN `mesh-core/1` starts with a one-byte kind.
Ping (0) carries an eight-byte big-endian Unix timestamp in microseconds.
The receiver echoes those eight bytes. New clients append a one-byte status
request (1) before finishing the stream. New servers then append a version-1
JSON snapshot (uptime, reachable count, CPU idle fraction and available RAM).
Legacy requests receive only the timestamp; a timestamp-only reply or unknown
snapshot version still completes a ping. RTT uses the caller's monotonic clock
and excludes the handshake. The CLI reports iroh's selected path at reply
time. Kinds 1, 2 and 3 are reserved for gossip, RPC and bulk.
On Android, initialize the JNI DNS context before starting the endpoint and
call `network_change()` after a network switch.

## Acceptance status

- Local extracted topology/cache/normalizer:14 tests passed in a finite source run.
- Shared transport and singleton:18 Rust tests passed; a real Node client verified the compiled service, IDs, unknown-host rejection and stop/restart on the same socket. A real Go client also passed against the compiled singleton, including nil-peer local routing and owned cleanup. Deployment into GPTAdmin/Herder is not yet accepted.
- GrepMesh reexports: source wired, release build and real consumer pending.
- GPTAdmin and Agent Herder live adoption: pending authorized integration.
- Full mutual mesh/failover and original Codex/ZCode relay acceptance: pending.

Test doubles establish local logic only. Release requires the actual installed
source and harmless real GrepMesh, GPTAdmin and Agent Herder calls, including
unavailable peer, profile/locality fences and bounded teardown. Existing accepted
or unknown actions must not be replayed to obtain this evidence.

For owner-signed relay lists and peer hints, see [signed domain rosters](ROSTER.md).

## Approved workload target


The versioned [workload runtime specification](WORKLOAD_SPEC_V1.md) defines the
owner-approved target and clearly separates implemented evidence from proposed
gateway, durable-job and stateful-handover behavior.

