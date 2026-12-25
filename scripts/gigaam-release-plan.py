"""Format a reviewed GigaAM artifact receipt into an opt-in deployment plan.

No host reads beyond explicit stdin; no Docker, installation, writes, remote
calls or authorization. A successful format is NOT artifact attestation.
The operator must independently establish all claims in the receipt.
"""
import hashlib
import json
from pathlib import PurePosixPath
import re
import sys

REVISION = "7655ad717f8122257385bb4b2f373db3697e8680"
FIELDS = {
    "whisper_commit", "cudabroker_commit", "image", "image_whisper_commit",
    "image_cudabroker_commit", "launcher_cudabroker_commit", "launcher_sha256",
    "config_sha256", "launcher", "state_root", "model_cache", "broker_port",
    "gpu_uuid", "broker_headroom_mb", "offline_cold_load_verified",
    "single_gpu_broker_verified",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def exact_hex(value, length):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{" + str(length) + "}", value) is not None


def path(value):
    require(isinstance(value, str) and value.startswith("/") and value != "/"
            and not any(c in value for c in ",\0\n\r")
            and str(PurePosixPath(value)) == value
            and ".." not in PurePosixPath(value).parts, "path must be normalized and absolute")
    return PurePosixPath(value)


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def make_plan(r):
    require(isinstance(r, dict) and set(r) == FIELDS, "exact reviewed receipt keys required")
    require(r["offline_cold_load_verified"] is True and r["single_gpu_broker_verified"] is True,
            "independent operator review is required")
    for k in ("whisper_commit", "cudabroker_commit", "image_whisper_commit",
              "image_cudabroker_commit", "launcher_cudabroker_commit"):
        require(exact_hex(r[k], 40), "exact reviewed source commit required")
    require(r["whisper_commit"] == r["image_whisper_commit"]
            and r["cudabroker_commit"] == r["image_cudabroker_commit"] == r["launcher_cudabroker_commit"],
            "image and launcher must use the same reviewed broker commit")
    require(isinstance(r["image"], str) and r["image"].startswith("sha256:")
            and exact_hex(r["image"][7:], 64), "pinned local Docker image ID required")
    require(exact_hex(r["launcher_sha256"], 64) and exact_hex(r["config_sha256"], 64),
            "reviewed artifact digests required")
    launcher, state, cache = (path(r[k]) for k in ("launcher", "state_root", "model_cache"))
    require(launcher.name == "gigaam-scope" and cache.name in ("huggingface", "gigaam-cache")
            and not state.is_relative_to(cache) and not cache.is_relative_to(state),
            "unexpected launcher/cache layout")
    require(len(str(state / ("0" * 36) / "gigaam.sock").encode()) <= 100,
            "generation socket path too long")
    require(type(r["broker_port"]) is int and 0 < r["broker_port"] <= 65535,
            "verified loopback broker port required")
    require(isinstance(r["gpu_uuid"], str) and re.fullmatch(r"GPU-[A-Za-z0-9_-]{1,124}", r["gpu_uuid"]),
            "verified single GPU UUID required")
    require(type(r["broker_headroom_mb"]) is int and 512 <= r["broker_headroom_mb"] <= 2**32,
            "verified broker headroom required")
    manifest = canonical_json({"model_id": "ai-sage/GigaAM-v3", "revision": REVISION,
                               "config_sha256": r["config_sha256"], "verified_offline": True})
    profile = canonical_json({
        "schema": 1, "class": "stt:gigaam-v3", "model": "gigaam-v3",
        "broker_model": "mesh-job-gigaam-v3", "image": r["image"],
        "scope": {"launcher": str(launcher), "launcher_sha256": r["launcher_sha256"],
                  "state_root": str(state), "broker_port": r["broker_port"],
                  "model_cache": str(cache), "cpu_limit": 3},
        "gpu": {"expected_gpu_uuid": r["gpu_uuid"], "min_ram_free_mb": 2048,
                "gpu_headroom_mb": r["broker_headroom_mb"], "max_gpu_util_pct": 80,
                "max_memory_psi_avg10": 2, "max_io_psi_avg10": 2, "max_swap_used_mb": 8192},
        "binding": {"broker_port": r["broker_port"], "gpu_uuid": r["gpu_uuid"],
                    "broker_headroom_mb": r["broker_headroom_mb"], "cache_root": str(cache),
                    "reviewed_model_revision": REVISION, "cache_manifest_sha256": digest(manifest)},
    })
    return {
        "profile_json": profile, "profile_sha256": digest(profile), "cache_manifest_json": manifest,
        "job": {"image": r["image"], "invoke": {"kind": "http", "port": 9000,
                   "path": "/mesh/gigaam", "content_type": "application/json",
                   "health_path": "/health", "args": ["mesh-provider", "--port", "9000"]},
                "vram_mb": 2000, "ram_mb": 4096, "concurrency": 1, "max_queue": 16,
                "idle_unload_s": 120, "startup_s": 300, "docker_args": [], "env": {}},
    }


def main():
    try:
        # Cap stdin; inputs are a reviewed deployment receipt, never secrets.
        raw = sys.stdin.read(65537)
        require(len(raw) <= 65536, "receipt exceeds size limit")
        result = make_plan(json.loads(raw))
    except (ValueError, TypeError):
        print("invalid or incomplete reviewed GigaAM release receipt", file=sys.stderr)
        return 1
    print(canonical_json(result), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
