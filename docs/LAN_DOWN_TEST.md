# Home LAN loss and relay failover

This test measures connectivity by NodeId. Leader and role selection belong to T5.

A runs in an IPv4-only network namespace on the operator host. B and C run
on vusa and fi. All three use disposable keys and advertise no IP transports.
The clients receive the other nodes' public keys over the test control channel.
They receive no peer address hints. The three configured relay URLs, in order,
are vusa, vpn2 and fi. The runner resolves their public names before isolating
A and supplies a namespace-local hosts file so A can start without LAN DNS.

## Run from server-100

Use Linux with IPv4 forwarding already enabled, iproute2, iptables, curl,
Python 3, passwordless sudo for namespace setup, and administrative SSH to
vusa and fi. The VPS must run the T2 relay service and support the client
binary. Pass each VPS's operator SSH destination (the tailnet works).
Run one test at a time since it intentionally takes two shared relay services offline.

```sh
CARGO_BUILD_JOBS=2 cargo build --locked --features transport-iroh --bin mesh-ping
python3 scripts/t3-lan-down.py --binary target/debug/mesh-ping \
  --vusa-ssh "$VUSA_SSH" --fi-ssh "$FI_SSH"
```

Reuse the binary when it already supports `mesh-ping session`. That mode
prints its NodeId, accepts ping requests as newline-delimited NodeIds on
stdin while serving other nodes, and shuts down on EOF.

The namespace drops RFC1918 and tailnet destinations and has no IPv6
route. The host drops input from the test veth and provides IPv4 forwarding
and masquerading for that veth. The runner removes these scoped rules, veth,
namespace, temporary binaries, config files and keys on exit. Each remote
relay stop first arms a 12-minute systemd restart timer on that VPS.
Normal and interrupted cleanup start the relay, check it is active, then
cancel the timer. Following a controller crash, check both VPS with
`systemctl is-active mesh-iroh-relay.service`.

Scenarios 1–3 keep the same three endpoints alive. Scenario 4 reopens them
with the same keys and public fallback enabled after restoring the services.
Each scenario tests six directed pairs and prints the selected path and echo
RTT for every successful direction. Failed directions get one further
attempt after a settling delay. An incomplete matrix exits nonzero.

## Live run on 2026-11-30

The namespace verified HTTPS on vusa and fi (including the corrected fi DNS
answer). Its HTTPS probe to vpn2 timed out after eight seconds. In the table,
each cell is the selected relay hostname prefix under `bezrabotnyi.com:7443`
followed by the printed RTT in milliseconds. A timeout means the connection
deadline expired again on retry.

| Scenario | A → B | B → A | A → C | C → A | B → C | C → B | Result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1. Three relays, n0 off | vusa 309.616 | fi 269.555 | fi 128.275 | fi 38.248 | vpn2 316.411 | vusa 194.572 | PASS 6/6 |
| 2. vusa stopped | fi 206.283 | fi 239.765 | fi 24.344 | fi 25.137 | fi 180.058 | fi 218.129 | PASS 6/6 |
| 3. vusa and fi stopped | timeout | timeout | timeout | timeout | vpn2 201.151 | vpn2 218.524 | FAIL 2/6 |
| 4. All restored, n0 enabled | vusa 315.384 | fi 215.113 | fi 36.826 | fi 34.089 | vpn2 299.318 | fi 214.652 | PASS 6/6 |

The two VPS remained mutually reachable even with only vpn2 available. Four
directions involving A failed in that scenario. This run therefore exited
with status 1. Public fallback was enabled in scenario 4; all six selected
paths still used owner relays. At teardown all three relay services were active,
the restart timers were gone, and the test namespace, rules and temporary
nodes had been removed.
