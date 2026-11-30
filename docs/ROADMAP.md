# Mesh Core roadmap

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
