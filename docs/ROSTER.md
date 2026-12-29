# Signed domain roster

The owner signs membership and routes on the Mac. Each node pins the owner's
Ed25519 **public** key in its local configuration. The domain signing key is
separate from the iroh identity in each node's `node.key`.

## Payload and signature

```json
{
  "domain_id": "fleet",
  "version": 1,
  "issued_at_hlc": {"physical_ms": 1795996800000, "logical": 0},
  "nodes": [{
    "node_id": "<iroh public key in hex>",
    "name": "workstation",
    "priority": 10,
    "roles": ["candidate"],
    "relay_url": "https://vusa.bezrabotnyi.com:7443",
    "addrs_hint": ["192.0.2.10:4444"],
    "limits": {"workers": 2}
  }],
  "relays": [{
    "url": "https://vusa.bezrabotnyi.com:7443",
    "node_id": "<relay node public key in hex>"
  }]
}
```

Replace the example public keys with the fleet's NodeIds. A relay record
associates its URL with the operator-assigned node identity. TLS authenticates
the relay hostname. Priorities are unsigned 32-bit integers, lowest first.
Roles are `candidate`, `relay`, and `leaf`. Per-node relay URLs, address hints
and limits are optional. Limits carry application JSON. An optional top-level
`parent` object carries `domain_id` and `signature`. T4 preserves this metadata;
verification uses the domain key configured on the receiving node.

The signed file is an envelope with two fields: `roster` (the payload object)
and `signature` (64 Ed25519 signature bytes encoded as lowercase hex).
Sign the following canonical bytes of **roster alone**:

1. Parse the UTF-8 JSON into a JSON value. Use unique object member names.
2. Recursively sort object keys by their UTF-8 bytes. Preserve array order.
   Preserve all fields, including unknown fields, explicit nulls and the
   distinction between omitted and present optional fields.
3. Encode as compact UTF-8 JSON using Rust `serde_json::to_vec(Value)` with
   round-trip float parsing. Emit no whitespace or trailing newline.
   Strings use JSON escaping and preserve Unicode without normalization.
   Integers in the signed/unsigned 64-bit ranges retain exact integer
   precision. Fractional and exponent-form numbers use serde_json's binary64
   rendering. For example, `{"z":2, "a":[1,0]}` yields `{"a":[1,0],"z":2}`.

The CLI implements this encoding on both sides. Reformatting the envelope
or reordering object keys preserves the signature. Changing a payload value
invalidates it.

## Sign on the owner's Mac

Build the CLI from the checkout and generate the domain key in a private
directory. Keygen writes a raw 32-byte seed with mode 0600, the public hex
in the adjacent `.pub` file, and prints only that public hex. Repeating the
command at the same path reuses the existing key.

```sh
cargo build --locked --no-default-features --bin mesh-roster
mkdir -p -m 700 ~/.mesh-owner
target/debug/mesh-roster keygen --key ~/.mesh-owner/domain.key
target/debug/mesh-roster sign roster-draft.json --key ~/.mesh-owner/domain.key > signed.json
target/debug/mesh-roster verify signed.json --pubkey "$(cat ~/.mesh-owner/domain.key.pub)"
```

Provision the public hex once through the operator's trusted config channel.
Manually copy just the signed file to each node, for example:

```sh
ssh NODE 'mkdir -p ~/.mesh'
scp signed.json NODE:.mesh/incoming.next
ssh NODE 'mv ~/.mesh/incoming.next ~/.mesh/incoming.json'
```

## Node configuration and offline startup

In `~/.mesh/config.json` use absolute paths for the receiving account:

```json
{
  "domain_pubkey": "<owner's public hex>",
  "roster_file": "/home/operator/.mesh/incoming.json",
  "use_n0_public_relays": true
}
```

At endpoint startup the effective relays and peer hints come from the
verified roster. Existing manual `relays` and `peers` configurations still
work when roster mode is omitted. Peer hints help locate a NodeId; the list
does not restrict which NodeIds may connect.

A valid signature is required for acceptance. Compare revisions as the
numeric tuple `(version, physical_ms, logical)` using u64, u64 and u32
respectively. Accept only a strictly greater tuple, or the first verified
roster on a new node. Duplicate and stale inputs keep the current revision.

The inbox is the copy destination. Keep it separate from the node-managed
cache at `~/.mesh/roster.json`. The optional `roster_cache` path overrides
that default for isolated instances. Writers lock a stable sibling
`.lock` file, compare against the latest signed cache, sync a 0600 temp
file and rename it atomically. On Unix the parent directory is synced too.
Readers reverify the cached signature. When the inbox is unavailable or
tampered, startup uses the last verified cache. A node with only
`domain_pubkey` configured can start directly from this cache. With no
verifiable copy, startup reports the error. Distribution in T4 is manual.

## Observe the local role owner

Build with `cargo build --features transport-iroh --bin mesh-node` and run
`mesh-node --config FILE` with the node's verified-roster configuration.
The optional node config field `leader` has these defaults:

```json
{"leader":{"interval_ms":2000,"missed_pings":3,"return_delay_ms":10000}}
```

Each node ranks candidates by ascending priority, then ascending NodeId.
An unprobed candidate is provisionally alive. The local candidate always
stays alive. Remote candidates receive parallel timestamp pings every
interval, with one interval to complete the round. Three consecutive misses
mark a candidate dead; one success restores it. A recovered higher-ranked
candidate can replace a living incumbent after the return delay. Losing
the incumbent allows immediate succession to the best available candidate.
A partition can therefore have independent owners.

A node can answer pings while the service behind it cannot work, for example
because its disk stopped. That service calls `POST /v1/withdraw` on the local
`meshd`. The ping reply then says `withdrawn`, and every node passes the roles
to the best live candidate that did not withdraw, within one or two intervals.
Afterwards the return delay applies as after a recovery. If every live
candidate withdrew, the priority decides as if none had. A member with an older
version cannot tell that it understands the mark; while such a candidate is live
the roles stay too, because two names would leave the domain without an owner.

A service that hangs as a whole cannot withdraw. One that calls
`POST /v1/ready` regularly is watched: when the time it named passes without
another call, the node counts as withdrawn until the service calls again.

The CLI prints the initial view and each change. Epoch is process-local:
it starts at zero with no owner and increments on transitions, including
the initial assignment. `since_ms` is the transition time on the local
driver's monotonic clock, measured from its start. `recovered_at_ms`
records when the selected candidate was last observed returning from dead.
The Rust driver's callback receives the full liveness table each round,
including consecutive misses. The separate stateless Unix service continues
to serve topology and normalization.

### Quality-based ownership

Add `"owner_policy": {}` to the roster payload to enable quality scoring.
Existing signed rosters without this field continue to use ordered succession.
Canonical serialization is unchanged: the optional object is signed as supplied;
defaults are applied after verification. Adding the field to an existing
signed file requires a new signature and a newer revision.

The complete defaults for the policy are:

```json
{
  "roles": ["coordinator"],
  "weights": {
    "connectivity": 0.50, "latency": 0.15, "free_resources": 0.10,
    "uptime": 0.05, "priority_bias": 0.20
  },
  "window": 8, "margin": 0.20, "stability_ms": 10000,
  "quality_fraction": 0.50, "latency_scale_ms": 200,
  "ram_scale_mb": 4096, "uptime_scale_s": 3600
}
```

The score is the weighted mean of five terms in [0,1]. Connectivity multiplies
the candidate's fraction of confirmed reachable candidates (including itself)
by the observer's success ratio over its last `window` probes. A remote stays
confirmed until it reaches the missed-ping threshold. Latency uses
`1 / (1 + median_successful_RTT_ms / latency_scale_ms)`. Resources average
CPU idle fraction and available RAM divided by the RAM scale, capped at 1.
Uptime is seconds since endpoint start divided by the uptime scale, capped
at 1. Priority varies linearly from 1 for the lowest numeric priority to 0
for the highest; tied ranges give every candidate 1. Missing measurements
contribute 0.5. Self uses a success ratio of 1 and neutral RTT. Linux samples
CPU ticks and available memory once per round; other platforms send null load
fields. A candidate can answer a ping even while it cannot reach other nodes.

The initial owner follows ordered succession. For one role the challenger must
continuously exceed the incumbent's score times `1 + margin` for
`stability_ms`. For multiple roles, each role picks the highest rendezvous hash
among live candidates scoring at least `quality_fraction` times the best
score. Hash input is the role's UTF-8 byte length (eight-byte big endian),
role bytes, then canonical hex NodeId bytes, hashed with SHA-256. The HRW
winner must remain stable for the same interval. A dead incumbent is
replaced immediately in either mode. Each observer maintains its own epochs.

`mesh-node` writes an atomic 0600 JSON snapshot each round beside the node
key (default `~/.mesh/owner-status.json`; override with node config
`status_file`). Read `roles` for owners, epochs and transition times, and
`alive_table` for per-candidate scores and misses. The file represents the
last published observation; its modification time indicates freshness.
Owner changes also print the score and role tables.

For an isolated test, set `MESH_TEST_DROP_PING_TO_FILE` on the test process
to a private file path. Writing one candidate's NodeId to that file drops
outgoing leader probes only to that candidate; removing it resumes probes.

See [deployment modes](MODES.md) for ready-to-sign drafts after substituting
endpoint IDs, ordered multi-role succession and child-domain representatives.

For relay classes, optional weights, operator limits and node usage counters,
see [Volunteer relays](VOLUNTEER_RELAYS.md).

### Provision an ordered domain

Pass an array of node objects (name, public node_id and optional addrs_hint)
in succession order. Publish again with the same directory to reuse the
domain signing key and increment the roster version. The output invitation
contains the domain public key and signed roster. Deliver it through the
existing enrollment channel. A joining node verifies it and retains the pin.

    mesh-roster publish owner-dir fleet nodes.json > invitation.json
    mesh-roster join peer-dir < invitation.json

The Linux meshd archive includes mesh-node and mesh-roster.
