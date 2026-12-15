use super::{Config, Result, KALM, QWEN_CLASS, V};
use sha2::{Digest, Sha256};
use std::{fs, io::Read, process::Command};

fn verify(path: &str, hash: &str, size: Option<u64>) -> Result<()> {
    let mut f = fs::File::open(path).map_err(|_| "missing_artifact")?;
    if size.is_some_and(|s| f.metadata().map(|m| m.len()).ok() != Some(s)) {
        return Err("partial_artifact");
    }
    let mut h = Sha256::new();
    let mut buf = [0; 65536];
    loop {
        let n = f.read(&mut buf).map_err(|_| "invalid_artifact")?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    if data_encoding::HEXLOWER.encode(&h.finalize()) != hash {
        return Err("invalid_artifact");
    };
    Ok(())
}
fn tool(bin: &str, args: &[&str]) -> Result<String> {
    let out = Command::new(bin)
        .args(args)
        .output()
        .map_err(|_| "missing_dependency")?;
    if !out.status.success() {
        return Err("invalid_dependency");
    };
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}
pub fn check(cfg: Config, expected: Option<&str>) -> Result<()> {
    if expected.is_some_and(|s| s != cfg.revision) {
        return Err("revision_mismatch");
    }
    let (path, hash) = match cfg.class {
        "ocr" => {
            for bin in ["pdfinfo", "pdftotext", "pdftoppm"] {
                tool(bin, &["-v"])?;
            }
            let langs = tool("tesseract", &["--list-langs"])?;
            return if ["eng", "rus"]
                .iter()
                .all(|l| langs.lines().any(|s| s == *l))
            {
                Ok(())
            } else {
                Err("missing_language")
            };
        }
        "stt:faster-whisper" => {
            tool(
                "python3",
                &[
                    "-c",
                    "import asr, faster_whisper; assert faster_whisper.__version__=='1.2.1'",
                ],
            )?;
            (
                "/models/small/manifest.json".to_owned(),
                "d988792637605975d5004329f77eb3b446fd756cdbf49b8a73023b8036839270",
            )
        }
        _ => {
            tool("/usr/local/bin/ollama", &["--version"])?;
            if !fs::metadata("/usr/local/lib/ollama/llama-server").is_ok_and(|m| m.is_file()) {
                return Err("missing_dependency");
            }
            let name = if cfg.class == QWEN_CLASS {
                "registry.ollama.ai/library/qwen3-embedding/4b".into()
            } else if cfg.class == "embeddings" {
                KALM.replace(':', "/")
            } else {
                "registry.ollama.ai/library/gemma4/latest".into()
            };
            (format!("/models/manifests/{name}"), cfg.revision)
        }
    };
    verify(&path, hash, None)?;
    let manifest: V = serde_json::from_slice(&fs::read(path).map_err(|_| "missing_manifest")?)
        .map_err(|_| "invalid_manifest")?;
    if cfg.class == "stt:faster-whisper" {
        if manifest["revision"] != cfg.revision {
            return Err("revision_mismatch");
        }
        return manifest["files"]
            .as_object()
            .ok_or("invalid_manifest")?
            .iter()
            .try_for_each(|(file, hash)| {
                verify(
                    &format!("/models/small/{file}"),
                    hash.as_str().ok_or("invalid_manifest")?,
                    None,
                )
            });
    }
    let result = manifest["layers"]
        .as_array()
        .ok_or("invalid_manifest")?
        .iter()
        .chain([&manifest["config"]])
        .try_for_each(|layer| {
            let hash = layer["digest"]
                .as_str()
                .and_then(|d| d.strip_prefix("sha256:"))
                .ok_or("invalid_manifest")?;
            verify(
                &format!("/models/blobs/sha256-{hash}"),
                hash,
                layer["size"].as_u64(),
            )
        });
    result
}
