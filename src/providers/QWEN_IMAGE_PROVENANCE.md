# Isolated Qwen CPU image provenance

The local server-100 test image `mesh-provider:qwen-fixture-5c109dc-cpu`
has image ID `sha256:77c33cf6db6115b359f307fae02f6c298825907733dfc2980d501b2d1da8b33b`.
This is a local image ID, not a registry digest or fleet-wide availability claim.

Inputs, checked on 2026-12-15:

- Provider source: mesh-core commit `5c109dc` (`src/providers`), built offline with Rust 1.96.1 and the checked-in Cargo.lock, two jobs, dev profile. Binary SHA-256: `3b830a62dc5a8018fdf1010781b7df6d5e5e5e41f7cfa90e309c77f727abfa01`.
- Base image: `telegramauto-media:staging-20261003-03`, ID `sha256:dba3b6bd3b0d7ec9bda37b199466bbd5d366d792f52f15fbff8dc65ccdb5b4cc`.
- Locally installed `/usr/local/bin/ollama`, SHA-256 `cd0f8bac72d0441ae75bdb182f1f75a7b8dfa63f2e1d16bc31fa570523b1d7c9`, and the regular files and symlinks directly under `/usr/local/lib/ollama` (CPU libraries; CUDA/Vulkan subdirectories excluded).
- `Dockerfile.qwen-cpu` is the exact Dockerfile. The build context also contains `speech.py` from the provider commit. It contains no model weights or credentials.

Build reproduction on a machine with those exact inputs and locally cached Cargo dependencies:

```sh
git archive 5c109dc src/providers | tar -x -C "$PRIVATE_BUILD_DIR"
cd "$PRIVATE_BUILD_DIR/src/providers"
cargo +1.96.1 build --locked --offline -j2 --target-dir "$CARGO_TARGET_DIR"
sha256sum "$CARGO_TARGET_DIR/debug/provider" /usr/local/bin/ollama
# Compare both hashes to the values above and the base image ID before proceeding.
```

With `CARGO_TARGET_DIR` exported, run `python3 build-qwen-cpu.py` from this
revision's `src/providers` directory. The script creates a tar build context
containing that executable as `provider`, `speech.py`, the exact Dockerfile as
`Dockerfile`, the Ollama binary as `ollama`, and only the top-level files and
symlinks of `/usr/local/lib/ollama` under `ollama-lib/`. It builds with the
local builder and no network. Compare the resulting
image ID; differing host library bytes, Docker versions or metadata can change it.
The original build did not record a library-by-library digest, so the image ID
itself is the authoritative proof of exact byte identity, not the rebuild recipe.

On server 100 a bounded, offline, read-only `prepare` invocation against
`/srv/embeddings/models` verified the pinned manifest and all referenced model
layers. It did not load the model or establish inference readiness or capacity.
Server 44 has the same manifest digest under `/srv/storage/models/ollama`; the
image is not present there. No eligible resource or trusted model path has been
established on server 88. A path's existence is not permission to mount it:
the host operator must explicitly authorize any read-only mount and image trust.
