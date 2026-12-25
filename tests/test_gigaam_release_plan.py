"""Pure release receipt contract; all inputs are synthetic, never live."""
import importlib.util
import json
import hashlib
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location("plan", Path(__file__).parents[1] / "scripts/gigaam-release-plan.py")
plan = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(plan)


def receipt():
    return {
        "whisper_commit": "1" * 40, "cudabroker_commit": "2" * 40,
        "image": "sha256:" + "3" * 64, "image_whisper_commit": "1" * 40,
        "image_cudabroker_commit": "2" * 40, "launcher_cudabroker_commit": "2" * 40,
        "launcher_sha256": "4" * 64, "config_sha256": "5" * 64,
        "launcher": "/opt/staged/gigaam-scope", "state_root": "/run/mesh-gigaam",
        "model_cache": "/opt/staged/gigaam-cache", "broker_port": 12345,
        "gpu_uuid": "GPU-test", "broker_headroom_mb": 512,
        "offline_cold_load_verified": True, "single_gpu_broker_verified": True,
    }


class ReleasePlan(unittest.TestCase):
    def test_exact_artifacts_and_digests(self):
        result = plan.make_plan(receipt())
        profile = json.loads(result["profile_json"])
        manifest = json.loads(result["cache_manifest_json"])
        self.assertEqual(profile["image"], result["job"]["image"])
        self.assertEqual(profile["binding"]["cache_manifest_sha256"],
                         hashlib.sha256(result["cache_manifest_json"].encode()).hexdigest())
        self.assertEqual(result["profile_sha256"], hashlib.sha256(result["profile_json"].encode()).hexdigest())
        self.assertEqual(manifest["model_id"], "ai-sage/GigaAM-v3")
        self.assertEqual(result["job"]["env"], {})
        self.assertEqual(result["job"]["docker_args"], [])
        self.assertEqual(result["job"]["invoke"]["path"], "/mesh/gigaam")

    def test_reject_unreviewed_or_mismatching_artifact(self):
        for key, value in [
            ("offline_cold_load_verified", False), ("single_gpu_broker_verified", False),
            ("image_cudabroker_commit", "a" * 40), ("launcher_cudabroker_commit", "a" * 40),
            ("image", "latest"), ("config_sha256", ""), ("broker_headroom_mb", 511),
            ("model_cache", "/run/mesh-gigaam/gigaam-cache"), ("launcher", "/usr/bin/python"),
            ("broker_port", True), ("gpu_uuid", "unverified"),
            ("image_whisper_commit", "b" * 40), ("state_root", "/run/" + "a" * 80),
        ]:
            with self.subTest(key=key):
                value_map = receipt()
                value_map[key] = value
                with self.assertRaises(ValueError):
                    plan.make_plan(value_map)

    def test_no_accept_arbitrary_runtime_fields(self):
        value_map = receipt()
        value_map["docker_args"] = ["--privileged"]
        with self.assertRaises(ValueError):
            plan.make_plan(value_map)


if __name__ == "__main__":
    unittest.main()
