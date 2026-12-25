# K3s MeshCompute controller (staging package)

The controller is an ordinary unprivileged pod, not a compute worker. K3s may
place it on any sufficiently provisioned node. It runs the existing MeshCore
scheduler and authenticated loopback gateway as one generation; the private
internal proxy exposes only the model API routes. The separate mesh peer
Service is ClusterIP UDP. No host paths, Docker socket, cluster API credential,
LoadBalancer, or public ingress are installed. Workers remain the operator-owned
MeshCore runtime, which must advertise only compatible and physically admissible
classes. This package does not create worker permissions or load models.

## Operator inputs

1. An existing dedicated, enrolled compute controller identity and direct
   worker roster. Do not copy a running host's identity or add unrestricted
   permissions. Use a compute-only trust boundary with all eligible local workers.
2. A Secret in the selected namespace containing `identity.key` (32 byte raw
   identity), `mesh.json`, `executors.json`, and `gateway.json`. `mesh.json`
   supplies the direct peer IDs and addresses, `use_n0_public_relays: false`,
   no jobs or local executors. The launcher owns the runtime key path and UDP
   bind address. `executors.json` supplies scheduler limits, no local executors
   and no durable job state; this staging controller exposes synchronous APIs only.
   `gateway.json` supplies the exact local chat and embedding tasks; an optional local GigaAM task accepts prepared WAV chunks. Example
   **non-runnable** skeleton (replace every ID with an enrolled local identity):

```json
{
  "listen":"127.0.0.1:19000","timeout_s":300,"trusted_images":[],"routes":[],
  "chat_task":{"class":"gemma4:text","model":"gemma4:latest","deadline_s":180,"local_nodes":["<local-1>","<local-2>"]},
  "embedding_task":{"class":"embeddings","deadline_s":180,"preference_policy":{"allow_cloud":false,"allow_cold_start":true,"local_nodes":["<local-1>","<local-2>"]}},
  "stt_task":{"class":"stt:gigaam-v3","model":"gigaam-v3","deadline_s":100,"local_nodes":["<local-1>","<local-2>"]}
}
```

3. A separate Secret for the gateway's bearer token, key `token`. The renderer
   never receives or outputs the actual credentials. Do not reuse a consumer's
   API key as a controller identity. Existing ingress and consumer-specific
   authorization remain outside this package.
4. A Linux OCI image of this revision and an unprivileged Nginx image, both
   pinned by registry digest and available to every eligible K3s controller
   node. `Dockerfile` takes operator-pinned `BUILD_IMAGE` and `RUNTIME_IMAGE`
   (runtime contains Python 3 and CA certificates). Do not build on overloaded
   nodes or retain old build targets; inspect image provenance before deploy.

Render with `python3 deploy/k3s/render.py --namespace <namespace> --image
<controller@sha256:digest> --proxy-image <proxy@sha256:digest>
--config-secret <controller-config> --token-secret <gateway-token>`.
Validate the rendered List with a **server dry-run** against the intended
namespace first. Do not apply placeholder images or credentials. The
controller Deployment uses one replica and Recreate to fence identity reuse;
blue/green HA and durable job handoff require a separate ownership contract.

## Acceptance and rollout gates

- Unit tests: `python3 -m unittest discover -s deploy/k3s -p 'test_*.py'`.
- Controller smoke against an isolated locally compiled executable: `python3
  deploy/k3s/smoke_controller.py target/debug/mesh-core-service`. It checks
  authenticated readiness, 401 without a token, 503 without eligible workers,
  and private-generation cleanup. It binds only loopback for this fixture.
- Mesh gateway regression on two isolated loopback peers: `cargo test --locked
  --features service --test lazy_job_service chat_gateway_`. The second test
  changes the advertised class from A to B and then to neither, proving a
  synthetic response from A, then B, then 503. It does not prove model capacity.
- Use a separate staging configuration and synthetic prompts. Verify two
  enrolled eligible worker nodes, placement on each when the other is
  unavailable, then no eligible nodes -> 503, no cloud or automatic replay.
- Real Gemma chat and embedding requests require verified model digest and
  physical reservation/pressure checks at each worker, actual inference result,
  reported executor and idle release. The embedding model and dimension of
  each existing index must stay compatible. Switching model requires a separate
  index and explicit quality validation, not an in-place dimension change.
- On accept, point only the authorized consumer routes at the controller;
  preserve original routes and existing SSO/bearer checks. No change to public
  ingress, existing Ollama services, or shared embedding consumers until
  end-to-end admission and compatibility are confirmed.

This package has no live fleet deployment or GPU inference proof yet.

## Optional GigaAM synchronous task

If `stt_task` is present, authenticated `POST /v1/audio/transcriptions`
accepts only the prepared WAV chunk (at most 1 MiB), exact `gigaam-v3` model,
non-streaming JSON response; the controller forwards a bounded JSON task
with `model` and `audio_base64` to one eligible enrolled local executor.
No fallback or automatic replay. Legacy group/static routes cannot coexist
with this scheduler route in the same gateway. Worker admission and the
idle container lifecycle belong to MeshCompute's existing job runtime;
configuration alone does not demonstrate that a cold worker starts or stops.
Before switching consumers, verify the pinned worker image, a real inference
on each eligible worker, idle release to zero, and behavior with no available
capacity. Keep explicit legacy speech models/diarization separate.
