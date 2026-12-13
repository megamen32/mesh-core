# Mesh Core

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

For example, construct a local topology and inspect its known host IDs:

```rust
use mesh_core::topology::Topology;

let topology = Topology::new("local-node", vec![]);
assert_eq!(topology.known_host_ids().collect::<Vec<_>>(), vec!["local-node"]);
```

This example does not discover peers or start a service.

This is an extraction in progress. Fleet-wide adoption and failover are not
accepted yet. Applications retain authentication, tool names and business state.
See [architecture and adoption status](docs/ARCHITECTURE.md) and the
[roadmap](docs/ROADMAP.md).
