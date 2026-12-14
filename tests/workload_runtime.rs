#![cfg(all(unix, feature = "transport-iroh"))]

use mesh_core::workload_runtime::{start, Policy};
use mesh_core::sticky::Action;

#[tokio::test]
async fn trusted_operator_image_starts_and_stops_without_privilege() -> anyhow::Result<()> {
    if std::env::var_os("MESH_RUNTIME_DOCKER_TEST").is_none() { return Ok(()); }
    let image = "sha256:4b00e779b3dba079b90bfad322685878d5aea1754c1b4a3980810e91e3408c11";
    let json = std::fs::read("src/providers/manifests/ocr.json")?;
    let policy = Policy { trusted_images:[image.to_owned()].into(), environment:[("WORKLOAD".into(), "ocr".into())].into(), memory_mb:1024, cpus:2, pids:512, tmpfs_mb:128 };
    let container = start(&json, &policy).await?;
    let response = reqwest::get(format!("{}/readyz", container.endpoint())).await?;
    assert!(response.status().is_success());
    assert!(container.stop(&Action::Stop { instance:"wrong".into() }).await.is_err());
    assert!(reqwest::get(format!("{}/readyz", container.endpoint())).await?.status().is_success());
    container.stop(&Action::Stop { instance:container.id().into() }).await?;
    Ok(())
}
