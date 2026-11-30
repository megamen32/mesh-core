# Shared implementation and boundaries

The original modules come from GrepMesh; EXTRACTION.json records the source
commit and MIT provenance. Public module names remain compatible through reexports.

Rust applications link the library. Other applications use one same-user Rust
process over a private Unix socket, not a process or stdio MCP for each client.
`mesh-core-service --socket /absolute/private/directory/core.sock` requires an
existing canonical directory with mode0700. It creates mode0600 socket, checks
peer UID, refuses an existing path and removes only its own inode on SIGTERM/SIGINT.
The owner UID and an existing privileged local root product process may use the
private socket; other UIDs are rejected. Root already has filesystem authority
over this directory. This adds no public endpoint, token, profile or tool grant.
The service has eight active connections, three-second total request deadline,
8KiB headers,128KiB input,1MiB output and one Tokio worker. Deployment must enforce
finite RAM/CPU/tasks/storage externally; a healthy socket is not fleet acceptance.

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
