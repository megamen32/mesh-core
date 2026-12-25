# iroh 1.5.0 with two fixes

Source: crates.io iroh 1.5.0, without examples and integration tests.
Only src/socket/remote_map/remote_state.rs and src/socket/transports/ip.rs differ.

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

## Receiving ends after a failed rebind

**Problem.** On a network change iroh closes and rebinds its UDP socket. If the
port is busy at that moment, the rebind fails, `poll_recv` returns an error
without registering a waker, and the endpoint never reads again: the next
network change opens a socket that nobody polls, or the driver stops. The process
looks healthy. The port is busy when a child process is being spawned, because it
holds a copy of the socket until exec. On server-88 pods change the network every
few minutes and nvidia-smi starts every few seconds; the Ollama peer went deaf
within minutes (bind = EADDRINUSE seen on 2026-12-25).

**Fix.** A failed rebind wakes the receiving side, which reopens the socket after
20 ms, then with growing delays up to 1 s.

Regression test: `receives_again_after_a_failed_rebind` in ip.rs. It needs the
crate's dev-dependencies, so run it in a copy of this directory without
`patchbay`: `cargo test --lib --no-default-features --features tls-ring,unstable-net-report receives_again`.

To drop this directory: remove [patch.crates-io] from Cargo.toml, update iroh
and check that the regression test passes.
