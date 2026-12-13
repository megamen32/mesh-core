# Mesh Core

[English](README.md) · [Русский](README.ru.md) · [架构](docs/ARCHITECTURE.md)

用于拓扑、节点选择和机器间应用通信的共享 Rust 库。

```mermaid
flowchart LR
  A[应用] --> M[Mesh Core]
  M --> D[直连节点]
  M --> R[中继路径]
  M --> T[任务执行器]
  T --> L[本地回退]
```

将库添加到 Rust 项目：

```sh
cargo add mesh-core --git https://github.com/megamen32/mesh-core.git
```

在 `fn main()` 中创建拓扑。断言应通过：只有本地节点，无需联网。

```rust
use mesh_core::topology::Topology;

let topology = Topology::new("local-node", vec![]);
assert_eq!(topology.known_host_ids().collect::<Vec<_>>(), vec!["local-node"]);
```

多个应用可通过独立的 [meshd](docs/MESHD.md) 共享连接；应用自行管理授权。[任务和 OCR](docs/TASKS.md) · [成员](docs/ROSTER.md) · [路线图](docs/ROADMAP.md)。这是应用网络，不是系统 VPN。
