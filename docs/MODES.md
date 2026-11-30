# Deployment modes

Every instance runs the same `mesh-node`. A domain has its own signing key,
roster, candidate priorities and roles. Membership and endpoint hints come from
the signed roster. Each member computes ownership locally, so an isolated
partition can continue working and two partitions can temporarily own the same
role. No contact with a parent is required to start or elect an owner.

| Draft | Normal operation | On loss |
| --- | --- | --- |
| [Peer](../examples/rosters/peer.json) | All three members have equal priority. Every live candidate is eligible for both roles. Rendezvous hashing selects an owner per role after the stability interval. | When any member disappears, survivors take its roles after the miss threshold. Other roles keep their owners if their winner survives. |
| [Central](../examples/rosters/central.json) | The hub owns both roles. The other two members act as clients while the hub is available. Their candidate priorities give the succession order. | Three missed rounds remove the hub. The next live candidate takes all roles. A returning hub must stay available for the return delay before it displaces a live backup. |
| [Nested](../examples/rosters/nested.json) | The fleet roster lists the home domain's potential representatives. The fleet sees one logical child named `home`, represented by its observed primary owner. The home members run a separately signed roster. | If the parent link fails, child elections and load gossip continue inside home. If the entire home LAN goes offline, the parent reports `home: null` after its probes time out and continues electing from its own members. |

## Generate and sign

```sh
mesh-roster template peer > peer.json
mesh-roster template central > central.json
mesh-roster template nested > nested.json
jq '.parent' nested.json > fleet.json
jq '.child' nested.json > home.json
```

Replace the angle-bracketed NodeIds with each endpoint's public hex. Supply
relay URLs or reachable address hints as in [ROSTER.md](ROSTER.md). Sign each
payload with its domain key and distribute the envelope and pinned public key
to that domain's members. Give co-located instances separate node keys, inboxes,
cache and status paths. To use strict private relays, set
`use_n0_public_relays: false` in each local config.

## Reading a domain's view

- `roles` maps each role to its owner. With an `owner_policy`, the policy supplies
  the role names and scoring rules. Without it, optional `ordered_roles` names the
  roles that move together in priority order. Omitting both keeps the original
  ordered `coordinator` role. Lower priority numbers win, with NodeId breaking ties.
- With the default two-second interval and three misses, allow **up to eight
  seconds** from loss for detection (one interval until the first failed probe
  starts and three intervals to complete failed rounds, assuming timely
  scheduling). The default return delay is ten seconds from the first observed
  success. The node publishes the transition on the first completed round at
  or beyond that delay.
- A parent node entry with `child_domain_id` supplies a possible representative's
  ordinary endpoint ID and hints. List every possible child owner. The parent
  probes those endpoints alongside its members. Each endpoint that owns its
  domain's primary role includes the SHA-256 of its domain ID in the optional
  ping status field `owned_domain`. The parent matches this against the domain
  ID in its signed roster. The primary role is `coordinator` when present,
  otherwise the first role in lexical order.
- Read `child_owners.home` in the parent's status file for the currently
  reachable representative. The parent chooses the lowest responding NodeId if
  a partition produces multiple claimants. An unanswered probe, an old endpoint
  without ownership status, or a claim for another domain supplies no owner.
  The first snapshot precedes the first probe round. Child endpoints do not join
  the parent's elections or load gossip. The optional legacy `parent` metadata
  on the child is independent of discovery.

Run `cargo test --locked --features transport-iroh --test modes` for the
simulated-time peer and hub checks and the four-process iroh loopback check.

### Three-host acceptance, 2026-11-30

Four temporary instances used the vusa, vpn2 and fi relay URLs with IP transports
and public fallback disabled. The parent ran on server-100 and vusa. Its
`home` representative was fi, with a second child instance on server-100.

| Observation from server-100 | Result |
| --- | --- |
| Before stopping vusa | Parent resolved home to fi. The child received fi's load sample at HLC physical time 1796031850179. |
| With the vusa parent process stopped | The parent marked vusa dead. Both child instances still selected fi. The server-100 child received a subsequent relay-delivered sample from fi at 1796031860190. |
| After restarting vusa | The server-100 parent reached vusa again. The restarted parent independently resolved home to fi. |

This live fault removed one parent member. The loopback test also stops both
parent processes, checks child gossip, then restarts the parent and checks
that it follows a subsequent child-owner change.
