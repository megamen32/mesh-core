# Mesh Core roadmap

## Future: optional OS-level VPN

The owner also wants an opt-in system VPN for ordinary applications, similar
to a Tailscale-style network. This is separate from the current application
overlay and is **not implemented or deployed by this roadmap**. A device must
remain usable without the VPN or a separate mesh service. The internet-overlay
decision is being documented in [PR #27](https://github.com/megamen32/mesh-core/pull/27);
its direct, trusted relay and approved public fallback goals are not a guarantee
of route ordering.

Current `meshd` named-service RPC is bounded JSON, not an IP packet tunnel.
The pinned iroh dependency is optional and its authenticated peer transport
may be a building block, not a complete VPN. GPTAdmin already has explicit,
authorized HTTP CONNECT/SOCKS5 TCP forwarding over WSS (`networkproxy` and
`networkproxy-exit`), using signed one-use target-bound tickets. Its bounded
Network Tunnel is TCP-only, not an OS-level L3 VPN, TUN device or UDP transport.
Evaluate reuse of its policy, identity and lifecycle
contracts without widening its permissions or assuming it can carry IP packets.
Compare existing platform-native TUN/VPN APIs and mature libraries before adding
dependencies; no implementation choice or compatibility claim is made here.

Before any production rollout, an isolated prototype must establish:

1. **Platforms and identity:** Windows, macOS, Linux and Android have explicit
   supported client/server matrices and native permission/install requirements.
   Authenticate enrolled peers; authorize routes and destinations independently
   from peer identity and from GPTAdmin product permissions.
2. **Coexistence and rollback:** opt-in split routes, no default-route changes
   in tests; coexist with existing VPNs and DNS policy. Restore the exact prior
   routes, DNS, interface and firewall state on stop, failure and uninstall.
3. **Data path:** prove MTU negotiation and path-MTU/fragmentation behavior,
   IPv4 and IPv6, DNS resolution and split DNS; verify that neither DNS nor IP
   traffic leaks outside approved paths when transport or peer fails.
4. **Real isolated evidence:** use synthetic peers and disposable namespaces or
   platform test devices; verify allowed and denied routes, relay-only and direct
   connectivity, reconnect, revocation, crash recovery and cleanup. Record which
   path was actually used. Do not change live routing or a production default.

The prototype owner should define a small boundary for authenticated packet
transport, route-policy decisions and platform device adapters. Packet queues,
replay, backpressure and ambiguous delivery need explicit bounds. Review the
result and third-party licenses before committing to an implementation.

### Independent products and optional reuse

The standalone CLI must continue managing its own routes, and the standalone
mesh VPN must work without installing that CLI or any other VPN product. Each
product owns its own authorization, routing and security policy. If a reviewed
implementation proves portable and suitable, an optional shared Rust library
may provide interface lifecycle and recovery primitives only; this is a reuse
candidate, not a dependency, implementation or compatibility claim. Verify
ownership, licensing and platform support before adopting any shared code.

The independent Rust CLI `bez` observes macOS tunnel and process snapshots;
observation alone is not authority over kernel routes. Its recovery selects
and confirms Xray outbounds, with cooldown, rollback readback and native-job
ownership checks. No generic cross-product CIDR ownership or lifecycle API is
verified. Consider a shared **pure** library only after separate evidence; do
not import one product's policy or require either installation for the other.

A route operation needs an explicit owner and generation. Reject overlapping
prefixes and fail closed on conflict rather than overwrite another product's
route. Check current ownership and state before rollback; never undo another
generation's changes.
Stop, failure recovery and healing must remove or restore only state owned by
that instance and preserve unrelated routes and DNS. Test conflicts and recovery
with two isolated instances, including a third unrelated route that survives.

## T8 task placement

The [TaskSpec and placement API](ARCHITECTURE.md#stateless-task-placement)
rank caller-supplied snapshots for OCR, speech, embedding and other exact
classes. A future adapter can supply PlacementNode from gossiped NodeLoad.

## Future: capability-aware GPU workload leases

Let a user request a container/LLM workload and choose a host from fresh,
compatible GPU capacity. Keep the workload available only while its lease is
active, then unload it after confirmed idle use.

Prerequisites:

- Complete a real cross-host task-delivery canary between Agent Herder on
  server-100 and Codex on server-88.
- Extend the T8 task contract with image and lease lifecycle details.
- Measure GPU model, free VRAM, utilization, compatibility, freshness, and
  per-host reservations in the owning product.
- Preserve product authorization, stable idempotency, bounded leases, and
  fail-closed behavior for stale resource reports.

Acceptance:

1. One real request selects a host that satisfies its GPU and memory needs.
2. The exact requested image starts on that host and returns a usable endpoint.
3. The workload stays available while leased and is unloaded after confirmed
   idle use.
4. Partial failure is reported honestly; accepted or UNKNOWN deployment work
   is never replayed.

This is future work. It does not change the current routing or deploy any
container.
