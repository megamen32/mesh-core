# Mesh Core

[Русский](README.ru.md) · [简体中文](README.zh.md) · [Architecture](docs/ARCHITECTURE.md) · [Workload spec v1](docs/WORKLOAD_SPEC_V1.md)

**Target architecture** (not yet the deployed wiring):

```mermaid
flowchart LR
  G[GPTAdmin] -->|Hub ID| N[meshd: networking and identity]
  G -->|domain access| D[Domain route]
  A[GrepMesh] --> C[mesh-core distributed compute]
  B[BezHarness] --> C
  U[UserIO] --> C
  C -->|single machine| L[Local provider]
  C -->|optional peer transport| N
  N --> P[Direct or relay peer]
```

Application grants remain separate from peer identity. The current daemon still
embeds compute functionality; the separation above is a target, not a completed
migration. See the [boundary assessment](docs/ARCHITECTURE.md#target-boundary-and-extraction-assessment).

Shared Rust topology, routing and peer transport extracted from GrepMesh.

- Keeps one implementation of host selection and the one-hop loop fence.
- Reuses topology validation, freshness and atomic cache persistence.
- Provides the existing GrepMesh HTTP peer transport as an optional feature.
- Offers a private singleton API and small Go and Node clients for non-Rust applications.

To share one iroh endpoint across applications on a host, install the optional
[meshd service](docs/MESHD.md).

Add the library to a Rust application:

```sh
cargo add mesh-core --git https://github.com/megamen32/mesh-core.git
```

Inside `fn main()`, construct a topology and check that only your own node is known:

```rust
use mesh_core::topology::Topology;

let topology = Topology::new("local-node", vec![]);
assert_eq!(topology.known_host_ids().collect::<Vec<_>>(), vec!["local-node"]);
```

This example does not discover peers or start a service. See [tasks and OCR](docs/TASKS.md) and [membership](docs/ROSTER.md). The network operates at the application layer, not as a system VPN.

This is an extraction in progress. Fleet-wide adoption and failover are not
accepted yet. Applications retain authentication, tool names and business state.
See [architecture and adoption status](docs/ARCHITECTURE.md) and the
[roadmap](docs/ROADMAP.md). For the origin, current integrations and a staged
migration proposal, see [Why Mesh Core](docs/WHY.md) and the
[internet overlay decision](docs/ADR-internet-overlay.md).
