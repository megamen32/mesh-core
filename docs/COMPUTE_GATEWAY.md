# Mesh-core compute gateway

Build `cargo build --locked --features service --bin mesh-core-service`.
Run `mesh-core-service --gateway /absolute/gateway.json` with `MESH_GATEWAY_TOKEN`
in the service environment. The first stdout line is the listening address.
Use a private loopback endpoint per trusted principal. All calls require
`Authorization: Bearer <token>`; the token is not forwarded. A private job
socket must be dedicated to that principal because the scheduler sees its Unix UID.

```json
{
  "listen": "127.0.0.1:0",
  "trusted_images": ["sha256:<approved digest>"],
  "routes": [{"manifest": "/absolute/provider.json", "endpoint": "127.0.0.1:PORT"}],
  "job_socket": "/absolute/private/compute.sock"
}
```

Replace placeholders with operator-approved values. Each route is a grant for
the whole manifest. Choose a trusted loopback HTTP provider for single-machine
compute or a local mesh adapter for peer execution. The gateway itself needs no
roster or `meshd`. Omit `job_socket` when only provider HTTP routes are needed.
See [standalone portability](WORKLOAD_SPEC_V1.md#standalone-portability-and-http-compatibility). The
gateway validates manifest pins, not the identity of the process behind a port.
There is no direct fallback or replay. A missing reply or 502 after dispatch
requires reconciliation. Requests are limited to 2 MiB, responses to 32 MiB,
connections to 120 seconds. SIGTERM drains admitted connections.

`GET /v1/models` lists unique configured model IDs without starting providers.
Only declared methods and paths are forwarded. Overlapping bindings fail with
409; use separate routing scopes until model/modality routing is implemented.
The provider, not the gateway, validates model inputs. The optional `job_socket`
connects to `mesh-core-service --socket PATH --config FILE` for `/v1/jobs`,
job status, cursor SSE and priors. Async job submission is a separate task
contract, not an automatic conversion of OpenAI requests.

| Provider | Model IDs | POST routes | Provider readiness |
|---|---|---|---|
| Embeddings | `embedding-default`, `embedding-default-query` | `/v1/embeddings` | `/readyz` |
| OCR | `ocr` | `/v1/ocr`, `/v1/chat/completions` | `/readyz` |
| Faster Whisper | `whisper-1` | `/v1/audio/transcriptions` | `/readyz` |
| GigaAM QA | `gigaam-v3` | `/v1/audio/transcriptions` | `/health` |

Catalog presence is not readiness. The GigaAM QA adapter uses two existing
iroh endpoints and the workload stream protocol. This does not depend on a
future standalone meshd API. Neither the legacy named JSON RPC nor a roster
entry constitutes workload authorization. No public or fleet endpoint is implied.
