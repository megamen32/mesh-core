# Stateless HTTP provider examples

These are **example images**, not the mesh workload registry. `manifests/*.json`
use the shared `workload::Manifest` schema. The scheduler need not know these
model names. Every example is stateless: there is no durable application state
or result cache. Model files are shared, operator-owned, read-only inputs.

The operator must trust the exact local image ID, supply `WORKLOAD` and
`MODEL_REVISION` from the verified definition, and separately provision the
mounts and limits. Nothing in a request or manifest chooses a host path or a
command. Run only on an isolated network behind the authorized runner: the
example server does not authenticate SDK keys. Use the default `/provider`
entrypoint, container port 8080, capacity one, read-only root, all capabilities
dropped and a 128 MiB `/tmp` tmpfs. The model container uses CPU only.

| Class | Model | Dependency | SDK operation |
|---|---|---|---|
| `ocr` | `ocr` | Poppler and Tesseract English/Russian in image | OpenAI chat or Mistral OCR |
| `stt:faster-whisper` | `whisper-1` | Systran small revision mounted at `/models/small` | multipart transcription, JSON |
| `embeddings` | `embedding-default`, `embedding-default-query` | KaLM Gemma3 12B Q6_K via Ollama | embeddings |
| `gemma4:text` | `gemma4:latest` | Ollama Gemma 4 8B Q4_K_M | chat, including SSE |
| `gemma4:vision` | `gemma4:latest` | same files, separate runtime | chat with inline image, including SSE |

Ollama requires a model store at `/models`, `/usr/local/bin/ollama` and
`/usr/local/lib/ollama` from the same installation. `prove.py` shows the exact
operator environment. `prepare` runs the dependency and artifact checks without
deploying the server. It writes `{class, revision, verified, reason}` to stdout
and exits nonzero on failure. Only verified assets qualify as `loaded` on a
specific machine. The runtime verifies again, starts its backend, then exposes
`GET /readyz` with class, revision, ready, busy and capacity and `GET /v1/models`.
Only a matching ready instance qualifies as `active`. Idle expiry stops the
runtime and returns to `loaded` while assets remain verified. Restart does not
download models. A separate cache TTL applies only to unused owned artifacts;
never evict shared inputs or durable state. Eviction or invalid assets mean
`not_loaded`. Example TTLs are illustrative. Lifecycle decisions live in
`src/sticky.rs`, not in these images.

## Protocol boundaries

* `main.rs` maps `(Config, path, content type, bytes)` to `Result<Effect>` in
  `plan`; `vectors` normalizes provider output. `run` performs HTTP and process
  I/O, holding the streaming permit through EOF or drop. `prepare.rs` verifies
  manifests and hashes. `ocr.rs` has pure input parsing, text merging and
  response shaping, plus subprocess execution. The only Python in the image
  added here is `speech.py`, a loopback binding to the existing `/media/asr.py`
  and faster-whisper SDK. The other Python files are build and SDK fixtures.
* GitHub `megamen32/WhisperServer` at `f6e8151185c64adf6b24214dcf9b093b777f8869`
  has `/v1/models`, `whisper-1`, `/v1/audio/transcriptions` and streaming in
  `main.py`. `uv.lock` and the smaller server-44 ASR base both use faster-whisper
  1.2.1. The latter has no GET endpoint; this image adds model discovery and
  uses its CPU int8 transcription implementation. It does not expose upstream
  diarization or STT streaming.
* `embeddings.bezrabotnyi.com` routes to server-100 `/opt/embeddings/api.py`.
  Like that API, input is one string or 1–128 strings. Default document input
  gets no prefix. The query alias or optional `input_type=query` adds the
  KaLM query instruction once. Output is the L2-normalized vector prefix
  (3840 by default; 1024 and 2048 also supported). Those are model conventions,
  not required OpenAI request fields. Both float and SDK base64 output work.
* OCR accepts one inline PNG/JPEG `image_url` or an OpenAI `file` with
  `filename` and `file_data` (`data:application/pdf;base64,...`). Mistral
  `POST /v1/ocr` accepts `document.type=document_url` or `image_url` with the
  matching inline field. No remote URL retrieval. Unsupported Mistral options
  are rejected. The same renderer returns zero-based `pages[].markdown` or
  one-based OpenAI page markers. A PDF is limited to 16 MiB and 32 pages;
  each page is rendered separately at up to 2200 pixels on its long side with
  a 20-second deadline. Native text is retained and scanned lines already in
  that page's normalized native layer are suppressed. This is a CPU Tesseract
  example, not the existing GrepMesh CUDA OAR-OCR engine. OCR processes are
  per page; the HTTP container stays warm, not the Tesseract subprocess.

## Reproduce locally

With a current Rust toolchain, Docker, `uv`, DejaVu Sans and `espeak`, run
`python3 src/providers/build.py ocr` and `python3 src/providers/build.py media`.
The media build requires the exact preinstalled base. Inspect the resulting
IDs before updating local policy and the example pins; new builds can differ.
Set `QA_OLLAMA_MODELS` or `QA_WHISPER_SMALL` to an operator-approved local
directory. `prove.py` starts only the pinned local image on a random loopback
port and removes its own container. It never writes to the model mounts.

```sh
uv run --no-project --with 'mistralai<2' --with openai --with pillow --with reportlab python src/providers/prove.py ocr mistral
python3 src/providers/prove.py stt:faster-whisper
python3 src/providers/prove.py embeddings
python3 src/providers/prove.py gemma4:text
python3 src/providers/prove.py gemma4:vision
```

The direct SDK fixture can also target a mesh test bridge via `sdk.py BASE_URL
MODEL [vision|text|mistral]`, where `BASE_URL` ends in `/v1`. The direct
fixture alone does not demonstrate mesh lifecycle integration. Budget disk
for native crash dumps as well as model data: a host using piped Apport can
store large core files outside container storage despite a read-only root.
