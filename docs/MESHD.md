# One mesh daemon per host

The accepted target lifecycle is recorded in [the meshd lifecycle ADR](ADR-meshd-lifecycle.md);
the shared GPU scheduler is covered by [the GPU pool ADR](ADR-gpu-pool.md).

> **Current implementation, not target architecture.** The owner-approved
> target limits `meshd` to networking and cryptographic peer identity; compute
> APIs and roles belong to mesh-core. Direct GPTAdmin Hub ID connectivity and
> the separation described in [the spec](WORKLOAD_SPEC_V1.md#product-and-process-boundary-owner-decision)
> are not yet established by the combined behavior documented below.

`meshd` owns one iroh endpoint, the verified roster and cache, succession
rounds, load collection and gossip. GPTAdmin, Agent Herder and GrepMesh can
share its HTTP/1.1 Unix socket. The products retain authorization, routing
fallbacks, application handlers and durable results. Installing the daemon
is optional. Adoption by those products is a separate rollout.

## Local API

| Method and path | Result |
| --- | --- |
| GET /v1/status | Local node ID, effective verified roster, role owners and epochs, primary and child owners, liveness, peer IDs, connected home relay and preferred relay |
| GET /v1/peers | `peers` lists roster endpoint IDs other than this host. Consult the status liveness table for observed candidate availability. |
| GET /v1/loads | `loads` contains the local sample and received gossip. Each row has `load`, `age_ms` and `stale`. An unobserved node has no row. |
| GET /v1/owner?role=NAME | URL-encoded role and its `owner` record. An unknown role returns null. |
| POST /v1/send | Sends JSON to a single named service on a roster peer. Returns the service's JSON reply. |
| POST /v1/withdraw | `{"for_ms":N}`, at most 600000. For that time this node asks not to hold a role. A later call replaces the period and zero ends it. See [ROSTER.md](ROSTER.md#observe-the-local-role-owner). |
| POST /v1/ready | `{"for_ms":N[,"restart_after_ms":M]}`, both whole milliseconds, N at most 600000, M greater than N and at most 3600000. The service behind this node works, and calls again before N ends. Its silence then counts as a withdrawal until the next call. A node whose service never called is not watched. After M of silence the daemon ends the calling process with SIGABRT, ten seconds later with SIGKILL, and exits, so that the service manager starts both again. It does so at most once an hour: the age of `core.restarted`, next to the socket, is that of the last restart. On Windows, where no signal lets a program report its stacks, the process is ended at once, and the file is kept beside the node key. It does this only to the process that started it; `restarts` in the reply tells whether it will. Each call sets both periods anew, so a call without M ends the restart watch. |
| GET /v1/stream?peer=ID&service=NAME[&budget_ms=1..15000] | Opens a byte stream to a `stream_services` entry of a roster peer. See [Service streams](#service-streams). |
| GET /v1/path?peer=ID | `path` is the route iroh selected for service streams: `kind` (`direct` or `relay`), `remote` and `rtt_ms`. Null without a live connection. |
| POST /v1/normalize, /v1/place, /v1/topology, /v1/task/run | Existing private core contracts, including the caller-supplied placement snapshot. |
| GET /v1/models | Operator-approved, policy-allowed catalog models; does not launch a container. |
| POST /v1/jobs | When configured, persist and start a bounded detached task; async replies `202` with `Location`, hybrid waits for the caller-specified bound. |
| GET /v1/jobs/{id} | Owner-scoped job status and completed result. |
| GET /v1/jobs/{id}/events | Owner-scoped SSE progress; resume using `cursor` or `Last-Event-ID`. |
| GET /v1/priors?node=...&class=...&revision=...&stage=execution | Measured completed-job duration estimate for a policy-allowed class, or null when no observations exist. |

The default system socket is `/run/mesh-core-USER/core.sock`. The directory
has mode 0700, the socket 0600. The listener checks the kernel peer UID for
the socket owner or root. The private socket is never a network listener.

On macOS the same socket and the same watchdog work as on Linux. On Windows
`socket_path` is a named pipe, `\\.\pipe\NAME`. Its DACL admits the account
that created it, SYSTEM and administrators, as the mode 0700 directory admits
the owner and root, and remote clients are refused. A pipe name is global to
the host: start the daemon before its clients. Windows answers
`404` to `/v1/models`, `/v1/priors`, `/v1/jobs`, `/v1/stream`, `/v1/path` and `https_entry`
is null in the status, because the job store, service streams and HTTPS entry
are built for Unix sockets only.

The optional job store is configured by `job_state_dir`, an existing absolute
private directory, and `job_policies`, a map from permitted task class to
explicit side-effect, streaming, cache and attempt policy. Optional
`catalog_manifests` are absolute JSON paths and `catalog_trusted_images` is the
operator's image allowlist. Only classes present in `job_policies` contribute
model IDs. Jobs use the authenticated Unix peer UID for ownership; the same
owner and task id with different request data is rejected as a conflict.

The mesh-core service persists acceptance before detached execution. A separate gateway
can reconnect by `Location` after restarting; completed results and event cursors
survive daemon restart. Queued or running jobs found after a daemon restart are
marked `unknown` and are **not** automatically re-executed. The [standalone compute gateway](COMPUTE_GATEWAY.md)
runs in `mesh-core-service`. External provider progress polling and cross-host
durable-state handover remain pending; see [workload spec v1](WORKLOAD_SPEC_V1.md).
The currently recorded prior is the winning attempt's observed total execution
duration, keyed by actual reported node, class and unambiguous manifest revision;
it is not a prediction of individual upstream phases. A job with no reliable
node or revision does not contribute a sample.

Node consumers use `new MeshCoreClient(path)` and `status()`, `peers()`,
`loads()`, `owner(role)` and `send(request)`. Go exposes `New(path)` with
`Status(ctx)`, `Peers(ctx)`, `Loads(ctx)`, `Owner(ctx, role)` and
`Send(ctx, SendRequest{...})` in bindings/go. Optional observations return
null/nil for a missing daemon; products can immediately use their existing
route. A failed send returns an error. Reconcile or retry with the same key
through the target service. Legacy client methods retain their error behavior,
including GPTAdmin's explicitly enabled core mode.

The leader continues computing local ownership through a partition. Load
samples go stale after three gossip intervals. The signed cache permits
startup when the incoming roster is unavailable. Restart to load an updated
roster or TOML. Status reports iroh's connected home relay in `relay` (null
while disconnected), and the ranked relay selection in `preferred_relay`.
A direct peer connection can coexist with a connected home relay.

## Named requests

Example caller payload:

```json
{"peer":"<peer endpoint ID>","service":"grep","task_id":"query-723","body":{"query":"mesh"}}
```

Configure `[services]` in the receiver TOML with a name mapped to an
absolute local application socket, for example `grep = "/run/grep/query.sock"`.
RPC uses kind 2 on ALPN mesh-core/1, one JSON request and response per
bidirectional stream, with FIN delimiting the message. The receiver checks
the authenticated caller against the roster. It writes one JSON document
with `peer`, `task_id` and `body` to the mapped socket, shuts down its write
half and reads one JSON result through EOF. Streams have a 128 KiB limit
per message and a three-second deadline.

For services that authorize every call and own a durable journal, set
`live_services = ["workspace"]` at the top level of the receiver TOML, before
`[services]`. Use the actual service name. The standard Bez Hands socket ending
in `direct-mcp/service.sock` always uses this mode. Each delivery reaches the
executor, including retries with a fresh ciphertext for the same operation.

For other services the receiver coalesces concurrent calls and retains the most recent 32
keys in memory. A key is scoped to caller and service. Reusing the key with
a different body fails. Omitting the key derives it from the JSON body;
supply distinct keys for intentionally separate identical operations.
For side effects the application must persist the key and result with the
effect. This allows lost acknowledgements, daemon restarts and cache eviction
to be reconciled at the component that owns the operation.

## Service streams

Named requests are bounded to three seconds and 128 KiB. A service stream has
no size or time limit and suits HTTP or another protocol between two hosts.

```toml
[stream_services]
hub = "/run/user/1000/product/hub.sock"
```

The caller sends `GET /v1/stream?peer=ID&service=hub` to its local socket. `101
Switching Protocols` means the remote daemon has already connected `hub.sock`;
raw bytes follow in both directions, with half-close. Any other answer (`502`,
`503`, `400`) means that no byte of the caller reached the peer, so the caller
may use another route. After `101` a broken stream says nothing about delivery:
the daemon never resends, and the caller must not either unless its request is
safe to repeat. The default budget for opening is three seconds.

The receiving service first reads one JSON line, `{"peer":"ID","service":"hub"}`,
written by its own daemon. It identifies the roster peer and grants nothing.
Only the account that owns the private socket can write that line.

All streams to one peer share an iroh connection. When the direct path is lost,
iroh moves the running streams to the relay; bytes in flight are delivered once.
An older daemon refuses the unknown stream kind, which the caller sees as `502`.
Top-level `max_streams` (1–512, default 512) bounds each direction separately.
HTTPS and local upgrades share outgoing slots. A further
outgoing one receives `503`. A receiver at its limit refuses the stream, which
the caller sees as `502`.

## Optional HTTPS entry

Omit this table to disable the listener and its checks. The application writes
the following meshd configuration before startup (replace the peer IDs):

```toml
[https_entry]
listen = "0.0.0.0:443"
service = "web"
sites = ["app.example.org"]
nodes = ["PRIMARY_ENDPOINT_ID", "SECOND_ENDPOINT_ID"]
addresses = ["192.0.2.1:443", "192.0.2.2:443"]
```

Use remote members of the signed roster. The current owner goes first, then
other candidates by priority, then `standby` members. Standby and unknown roles
exclude a node from elections. On each target configure `[stream_services]`
with `web` pointing at the application's Unix socket. Enable this only for a
service implementing the following preface. Kind 8 adds `site`, `client`
(TCP source address and port) and `probe` to the existing one-line JSON.
Trust forwarded addresses only from authorized entry peers. For `probe:true`
(`client:null`), reply `OK\n` and close if ready. For ordinary streams, start
TLS immediately after the newline. Only the application holds the private key.
Kind 7 stays unchanged; older peers cannot pass the new readiness check.

Every three seconds meshd checks each site/peer through the application.
It unbinds when none pass and rebinds on recovery. It closes connections with
missing or unlisted SNI or an incomplete ClientHello after 16 KiB or five
seconds. Once forwarding begins no bytes are retried. Up to 64 pending hellos
and 8 KiB per copy direction keep explicit relay buffers under 18 MiB at the
maximum limit, excluding QUIC, TLS parser, kernel and runtime overhead.

`GET /v1/status` exposes `https_entry` (null when disabled), `listening`,
`bind_error`, `checks` as `[site, peer, ready]` rows, `healthy` pairs and
`buffer_limit_bytes`. Every 20 seconds `external` reports `site`, `address`,
`ok` and `elapsed_ms` for each site/address pair. Each check connects directly
to that socket with SNI and WebPKI certificate verification. Each matrix is
limited to 64 pairs. Only the application decides whether to move an address.

## Install on Linux

Use the signed domain roster, its independently provisioned public key and
the host's existing enrolled iroh identity. The private domain signing key
stays with the domain owner. The service user needs read access to the
signed roster and read/write access to the cache and node key directory.

From the Linux meshd release archive, extract the binary, installer and
both templates together. From a checkout use the script under `deploy/`.
If no binary is supplied or present beside the installer, it builds the
locked release with Cargo. For an existing host, provision its enrolled
node.key in the state directory before first start, or generate the config
and set `key_path` to that identity. A fresh key needs its public ID in the
signed roster to act as that host.

```sh
# System mode. Select the same Unix account as the product socket owner.
sudo MESH_USER=roomhacker ./install-meshd.sh /absolute/signed.json "$DOMAIN_PUBLIC_HEX" ./meshd

# User mode. The service belongs to the calling account.
./install-meshd.sh --user /absolute/signed.json "$DOMAIN_PUBLIC_HEX" ./meshd
```

System mode uses /etc/mesh-core/meshd.toml and /var/lib/mesh-core-meshd.
User mode uses ~/.config/mesh-core/meshd.toml, ~/.local/state/mesh-core and
$XDG_RUNTIME_DIR/mesh-core/core.sock (honoring XDG overrides). Choose one
mode on a host. Where mesh-core.service already owns the system socket,
schedule the handover, stop and disable that unit, then run the installer.
Rollback by stopping and disabling mesh-core-meshd.service and enabling
mesh-core.service again. The installer preserves an existing TOML and
installs the binary, unit and limits only when their contents change.

Generate a config independently:

```sh
meshd init-config /absolute/signed.json "$DOMAIN_PUBLIC_HEX" /absolute/private/core.sock /absolute/state > meshd.toml
meshd --config meshd.toml
```

Manual launches need a canonical, mode 0700 socket directory. Systemd
creates the standard runtime directory for packaged installs. The TOML
sets the roster, domain public key, node key, cache and socket paths.
By default the signed roster supplies the relay list (own, volunteer,
public, higher weights first within each class). To override it locally,
set a top-level `relay_policy` array of roster-style entries. The
`use_n0_public_relays` option appends public fallback. The generated
`[limits]` section sets 25% CPU, MemoryHigh 32 MiB, MemoryMax 64 MiB and
16 tasks. Re-run the installer after editing limits. The unit also sets
MemorySwapMax=0 and LimitNOFILE=1536, one descriptor for each of the 1024 possible
streams and a reserve. Raise `memory_max_mib` for many large streams. Restart the service after editing other
runtime settings.

## macOS and Windows

Build the daemon for the host and start it from the service that should be
restarted when it hangs; that service is its parent and asks for the watch
with `POST /v1/ready`.

```sh
cargo build --release --features service --bin meshd --bin mesh-roster
meshd init-config /absolute/signed.json "$DOMAIN_PUBLIC_HEX" /absolute/private/core.sock /absolute/state > meshd.toml
meshd --config meshd.toml
```

On Windows pass a pipe such as `\\.\pipe\mesh-core-NAME` as the socket and
keep `key_path` in the config: the note of the last restart is kept beside
that key. `tests/watchdog.mjs` checks on all three systems that the daemon
ends a hanging service that started it, leaves afterwards and does not watch
a stranger. The Go binding exposes LocalEndpoint(absoluteStateDirectory): on
Unix this is the existing core.sock, on Windows a bounded local pipe name
derived from the configured directory spelling. Supply that same directory on
every restart. Windows Go clients reject remote pipe names and verify the
kernel-reported server process's user SID before writing any HTTP request; the
daemon continues to enforce its own DACL and actual caller PID. No TCP fallback
is used. Native acceptance also exercises an actual Go parent, recovers using
the same config, and verifies the persistent one-hour fence.
The restart journal records the observed silence duration and last successful
readiness time; it does not invent a stack or reason for a Windows process that
must be terminated. Unix retains its existing SIGABRT/SIGKILL behavior.

## T14 acceptance

Three temporary systemd services used a disposable signed domain and
private sockets. A Go client running on each host read status and loads.
The table shows each host's **oldest fresh sample in milliseconds**.
Each observation included all three nodes, two peers and server-100 as owner.

| Connected relay reported by all three | server-100 | vusa | fi |
| --- | ---: | ---: | ---: |
| vusa before outage | 1049 | 1490 | 1120 |
| fi while vusa relay was stopped | 1705 | 1709 | 1740 |
| vusa after restoration | 1634 | 1366 | 1660 |

All three relay units (vusa, vpn2 and fi) were active after cleanup.
The run exercised a home-relay outage with direct peer paths enabled.
