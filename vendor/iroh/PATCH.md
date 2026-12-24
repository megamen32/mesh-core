# iroh 1.5.0 with one fix

Source: crates.io iroh 1.5.0, without examples and integration tests.
Only src/socket/remote_map/remote_state.rs differs.

**Problem.** While a connection to a peer is open, iroh sends the first packets
of every new connection only to that connection's selected path. If the old
connection has stayed on the relay, new connections never try the peer's LAN
address. On server-100 → Mac Mini this made about half of the named-service
calls miss their 3 s deadline, although the LAN lost no packets.

**Fix.** A selected direct path is still used alone. When the selected path is a
relay, the first packets go to all known addresses, as for a first connection.

Upstream: the same line is discussed in n0-computer/iroh#4639 and #4280;
iroh 1.7.0 still has it.
Regression test: tests/stale_relay_path.rs.

To drop this directory: remove [patch.crates-io] from Cargo.toml, update iroh
and check that the regression test passes.
