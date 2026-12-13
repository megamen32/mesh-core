# Mesh Core

[English](README.md) · [简体中文](README.zh.md) · [Архитектура](docs/ARCHITECTURE.md)

Общая библиотека на Rust для топологии, выбора узлов и прикладной связи между машинами.

```mermaid
flowchart LR
  A[Приложение] --> M[Mesh Core]
  M --> D[Прямой узел]
  M --> R[Связь через реле]
  M --> T[Исполнитель задачи]
  T --> L[Локальный резерв]
```

Подключите библиотеку к Rust-проекту:

```sh
cargo add mesh-core --git https://github.com/megamen32/mesh-core.git
```

Создайте топологию внутри `fn main()`. Проверка пройдёт без сети: известен только локальный узел.

```rust
use mesh_core::topology::Topology;

let topology = Topology::new("local-node", vec![]);
assert_eq!(topology.known_host_ids().collect::<Vec<_>>(), vec!["local-node"]);
```

Для общего соединения нескольких приложений доступен отдельный [meshd](docs/MESHD.md); приложения сохраняют собственную авторизацию. [Задачи и OCR](docs/TASKS.md) · [Участники](docs/ROSTER.md) · [Планы](docs/ROADMAP.md). Это прикладная сеть, не системный VPN.
