# Containerized job classes

A host can serve task classes from container images instead of local argv
executors. Classes travel through the existing `/v1/task/run` path: the caller
picks a node from load gossip, the node runs the class from its own queue.

## Host configuration (meshd TOML)

```toml
[job_budget]            # share of this host given to job containers
vram_mb = 11000
ram_mb = 24000

[jobs."stt:whisper"]
image = "ghcr.io/example/whisper:gpu"
vram_mb = 6000
idle_unload_s = 900     # unload after 15 idle minutes
invoke = { kind = "http", port = 9000, path = "/asr", health_path = "/health" }

[jobs."ocr:image"]
image = "ghcr.io/example/ocr:cpu"
ram_mb = 2048
invoke = { kind = "stdin" }   # docker run --rm -i --network none, stdin -> stdout
```

Optional per class: `ram_mb`, `concurrency` (tasks per warm container, default
1), `max_queue` (default 16), `startup_s` (default 300), `docker_args`, `env`.
Command arguments go inside `invoke`, e.g.
`invoke = { kind = "stdin", args = ["tr", "a-z", "A-Z"] }`. Set `task_max_deadline_s` (default 30) for long speech or LLM tasks.

## Behaviour

- `http` classes start once and stay warm; each task is one POST to the
  container's loopback port. The reply must come when the work is done: the
  pool treats any 2xx as the finished result and reuses or unloads the slot
  right after it, so images must not answer 202 and keep working. `stdin`
  classes are cold per task and have no network.
- When a new class does not fit `job_budget`, idle containers are unloaded,
  least recently used first. Busy containers are never stopped: the task waits
  in this host's queue. This lets models that do not fit together (gemma and
  embeddings, diarization and STT) take turns on one GPU.
- Admitted work retains its reservation if the caller leaves. An incomplete
  response has an unknown outcome: its reservation is quarantined rather than
  stopping or reusing a potentially busy container. A complete HTTP 4xx keeps
  the container warm; a complete non-4xx failure may retire it after work ends.
- An unloaded container keeps its VRAM/RAM reserved until `docker rm`
  succeeds; failed removals are retried by the reaper.
- Workers accept tasks only from roster peers. A caller that leaves before
  admission loses its queue position; admitted work continues until resolved.
- Idle containers past `idle_unload_s` are unloaded. On restart, previously
  labelled containers are reported but not removed without ownership and busy
  state reconciliation.
- Load gossip carries `classes_supported`, `queue_len` (waiting + running) and
  `warm_classes`. Callers try the node that last served the class first
  (sticky), then warm nodes, then shorter queues. A failed node falls to the
  existing cooldown and retry rules.

All decisions are pure functions in `src/jobs.rs`; `src/container.rs` only runs
docker and HTTP. Unknown outcomes are not automatically replayed (see TASKS.md);
`task_id` remains the caller's idempotency key.

The binary uses `docker` from PATH, or `MESH_DOCKER`. The service account must
be allowed to run docker.

## Operational notes

- Stopping meshd leaves warm containers running. A subsequent start does not
  delete them automatically; reconcile ownership, active work and retained data
  before any manual cleanup.
- HTTP job ports are published on 127.0.0.1 only. Any local process can reach
  them, bypassing the queue; images that must not be called directly need
  their own access control. A warm slot remembers its host port, not the
  container's identity; a container stopped outside meshd is noticed only
  when a request to it fails.
- The pool's reaper and load updater live as long as the process. meshd
  exits with its transport; an embedding program that closes the transport
  but keeps its runtime should not start a second pool in the same process.
- A task frame can be up to ~128 MiB on the wire (JSON byte array), accepted
  only from roster peers.
