# Internal Qwen embedding provider fixture

This fixture is not a public endpoint or a resource advertisement. Enroll it
only after mesh-core has selected a host and reserved capacity. The existing
provider image build includes this code; build and trust the resulting new image
digest before registering it. Do not reuse the older KaLM image digest.

Set `WORKLOAD=qwen3-embedding-4b:q4km-1024` and `MODEL_REVISION=df5bd2e3c74cd8d069d21dc038f1b359fcdc9458fce1c99bd43c9eb1518ff907`.
Mount the operator-verified Ollama model directory read-only at `/models`.
Disable GPU access and enforce memory, swap, CPU and process caps at the
reserved container boundary. File size is not a runtime memory estimate.

POST JSON to `/v1/embeddings`: `{"model":"qwen3-embedding:4b","input":["text"],"input_type":"document","dimensions":1024}`.
`input_type` must be `document` or `query`; queries get the fixed instruction
in the provider exactly once. Inputs must not already be query-formatted.
Response is OpenAI-style indexed vectors; 2,560 native values are checked,
then the first 1,024 are L2-normalized. `/readyz` is exposed only after a
real model load and successful native-width finite, nonzero inference.

No physical model launch, resource measurement, image build or end-to-end
scheduler admission is authorized by this fixture alone.
