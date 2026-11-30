# Volunteer relays

A domain owner can list another operator's iroh relay in the signed roster.
Both operators can offer each other's nodes a relay by listing one another.
Each domain chooses its own list. Relay service carries no entitlement to a
particular amount of service in return.

## Add a volunteer

Start the ordinary iroh-relay service using the [relay runbook](RELAY.md).
Add its public HTTPS URL to the roster payload, increment the revision,
then [sign and distribute the roster](ROSTER.md). For example:

```json
"relays": [
  {"url":"https://vusa.bezrabotnyi.com:7443", "class":"own"},
  {"url":"https://fi.bezrabotnyi.com:7443", "class":"volunteer", "weight":2,
   "limits":{"max_connections":100, "max_bytes_per_day":10737418240}},
  {"url":"https://euc1-1.relay.n0.iroh.link./", "class":"public"}
]
```

Class order is own, volunteer, public. Within one class, higher weights
come first (default 1), with roster order breaking ties. Older entries
without a class count as own. The optional node_id continues to identify
the operator-assigned relay node. Omitting relays gives an empty list.
The node option `use_n0_public_relays` appends the built-in n0 URLs as last
resort. Explicitly listed public URLs work independently of that option.

Ranked endpoints start with the first home relay. Every ten seconds they
check iroh's connection state and probe higher-ranked URLs at their HTTP
ping endpoint. A disconnected home relay can yield to an available
alternative. A reachable preferred relay returns to the home relay map.
QUIC can keep a previously working peer path while its route is cached.
Direct paths remain enabled unless the node has `relay_only` set.

## Read local usage

Read `relay_usage` in mesh-node's atomic owner status JSON (override the path
with `status_file`). Each key is the normalized URL used as relay_id. Values
contain `bytes_in`, `bytes_out` and fractional `seconds`. `preferred_relay`
shows the signed roster's current home preference. To see where a reply
actually travelled, read `mesh-ping`'s `path=relay` output.

The endpoint calls `RelayUsageSink::record` with per-path QUIC byte deltas
for both incoming and outgoing connections. It samples open paths at
one-second intervals and collects final path statistics when available.
Seconds sum observed relay-path lifetimes across connections. Simultaneous
connections can accumulate more than one second per wall-clock second.
Direct traffic is excluded. Totals live in memory and restart at zero.
A node observes its own traffic. Relay-wide enforcement needs measurements
at the relay itself, including clients outside the domain.

## Operator limits and trust

The optional per-relay limits declare the operator's concurrent connection
ceiling and daily byte budget. The packaged iroh-relay 1.5.0 supports
connection admission **rate** and per-client receive **rate**, each with a
burst allowance. It has no native concurrent-connection ceiling or daily
byte quota. The systemd launcher therefore passes through its regular
iroh-relay config. The two roster limits are advisory and an operator
who needs enforcement must implement it externally.

Volunteer operators see encrypted QUIC traffic and metadata such as IPs,
endpoint identifiers, byte counts and timing. Endpoints authenticate each
other and encrypt application payloads end to end. Adding a relay grants
no domain signing authority or application access. Points, payment, signed
receipts, reciprocal balance tracking and abuse handling beyond limits are
outside this foundation.
