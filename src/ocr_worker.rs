//! Operator-configured raw stdin / UTF-8 stdout adapter for ocr:image.
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use std::{io::{Read, Write}, net::SocketAddr, time::Duration};

fn request(input: &[u8]) -> Result<Value> {
    let (kind, mime) = if input.starts_with(b"\x89PNG\r\n\x1a\n") {
        ("image_url", "image/png")
    } else if input.starts_with(b"\xff\xd8\xff") {
        ("image_url", "image/jpeg")
    } else if input.starts_with(b"%PDF-") {
        ensure!(input.len() <= 16 << 20, "PDF too large");
        ("document_url", "application/pdf")
    } else {
        anyhow::bail!("expected PNG, JPEG or PDF");
    };
    let data = data_encoding::BASE64.encode(input);
    Ok(json!({"model":"ocr","document":{"type":kind,(kind):format!("data:{mime};base64,{data}")}}))
}

fn text(reply: Value) -> Result<String> {
    ensure!(reply["model"] == "ocr", "unexpected OCR model");
    let pages = reply["pages"].as_array().context("missing OCR pages")?;
    ensure!((1..=32).contains(&pages.len()), "invalid page count");
    let mut lines = Vec::new();
    for (index, page) in pages.iter().enumerate() {
        ensure!(page["index"] == index, "out of order OCR page");
        lines.push(page["markdown"].as_str().context("missing OCR text")?);
    }
    Ok(lines.join("\n"))
}

pub fn run(endpoint: SocketAddr) -> Result<()> {
    ensure!(endpoint.ip().is_loopback() && endpoint.port() != 0, "local OCR endpoint required");
    // The provider caps the entire JSON body at 32 MiB, including base64.
    const LIMIT: u64 = (24 << 20) - 1024;
    let mut input = Vec::new();
    std::io::stdin().take(LIMIT + 1).read_to_end(&mut input)?;
    ensure!(input.len() as u64 <= LIMIT, "OCR input too large");
    let payload = request(&input)?;
    let output = tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async {
        let client = reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never()).timeout(Duration::from_secs(28)).build()?;
        let mut reply = client.post(format!("http://{endpoint}/v1/ocr")).json(&payload).send().await?;
        ensure!(reply.status() == 200, "OCR provider returned {}", reply.status());
        let mut bytes = Vec::new();
        while let Some(chunk) = reply.chunk().await? {
            ensure!(bytes.len() + chunk.len() <= 8 << 20, "OCR response too large");
            bytes.extend_from_slice(&chunk);
        }
        text(serde_json::from_slice(&bytes)?)
    })?;
    std::io::stdout().write_all(output.as_bytes())?;
    Ok(())
}
