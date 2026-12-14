use super::*;
use std::path::Path;
pub enum Media {
    Pdf(Vec<u8>),
    Image(Vec<u8>),
}
fn decode(v: &V, prefix: &str) -> Result<Vec<u8>> {
    let s = v
        .as_str()
        .and_then(|s| s.strip_prefix(prefix))
        .filter(|s| !s.is_empty())
        .ok_or("invalid_media")?;
    BASE64.decode(s.as_bytes()).map_err(|_| "invalid_media")
}
pub fn image(v: &V) -> Result<Media> {
    let b =
        decode(v, "data:image/png;base64,").or_else(|_| decode(v, "data:image/jpeg;base64,"))?;
    if b.starts_with(b"\x89PNG\r\n\x1a\n") && b.len() >= 24 {
        let w = u32::from_be_bytes(b[16..20].try_into().unwrap());
        let h = u32::from_be_bytes(b[20..24].try_into().unwrap());
        if u64::from(w) * u64::from(h) > 16_000_000 {
            return Err("invalid_media");
        }
    } else if !b.starts_with(b"\xff\xd8\xff") {
        return Err("invalid_media");
    }
    Ok(Media::Image(b))
}
fn pdf(v: &V) -> Result<Media> {
    let b = decode(v, "data:application/pdf;base64,")?;
    if b.len() > 16 << 20 {
        return Err("pdf_too_large");
    };
    Ok(Media::Pdf(b))
}
pub fn mistral(q: &V) -> Result<Media> {
    let d = &q["document"];
    if q.as_object()
        .ok_or("invalid_request")?
        .keys()
        .any(|k| !matches!(k.as_str(), "model" | "document"))
        || d.as_object().ok_or("invalid_media")?.keys().any(|k| {
            !matches!(
                k.as_str(),
                "type" | "document_name" | "document_url" | "image_url"
            )
        })
    {
        return Err("unsupported_option");
    }
    match d["type"].as_str() {
        Some("image_url") => image(&d["image_url"]),
        Some("document_url") => pdf(&d["document_url"]),
        _ => Err("invalid_media"),
    }
}
pub fn openai(q: &V) -> Result<Media> {
    let mut parts = q["messages"]
        .as_array()
        .and_then(|a| a.last())
        .and_then(|m| m["content"].as_array())
        .ok_or("invalid_media")?
        .iter()
        .filter(|p| p["type"] != "text");
    let p = parts.next().ok_or("invalid_media")?;
    if parts.next().is_some() {
        return Err("invalid_media");
    }
    match p["type"].as_str() {
        Some("image_url") => image(&p["image_url"]["url"]),
        Some("file")
            if p["file"]["filename"]
                .as_str()
                .is_some_and(|s| !s.is_empty()) =>
        {
            pdf(&p["file"]["file_data"])
        }
        _ => Err("invalid_media"),
    }
}
fn normalized(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}
fn merge(native: &str, scan: &str) -> String {
    let layer = normalized(native);
    std::iter::once(native.trim())
        .chain(scan.lines().filter(|s| !layer.contains(&normalized(s))))
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}
async fn tool(dir: &Path, bin: &str, args: &[&str]) -> Result<String> {
    let out = Command::new(bin)
        .current_dir(dir)
        .args(args)
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|_| "ocr_failed")?;
    if !out.status.success() {
        return Err(
            if String::from_utf8_lossy(&out.stderr).contains("Incorrect password") {
                "encrypted_pdf"
            } else if bin == "tesseract" {
                "ocr_failed"
            } else {
                "corrupt_pdf"
            },
        );
    }
    if out.stdout.len() > 1 << 20 {
        return Err("pdf_too_large");
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}
async fn recognize(dir: &Path, file: &str) -> Result<String> {
    tool(
        dir,
        "tesseract",
        &[file, "stdout", "-l", "eng+rus", "--psm", "6"],
    )
    .await
}
async fn page(dir: &Path, i: usize) -> Result<String> {
    let n = i.to_string();
    let native = tool(
        dir,
        "pdftotext",
        &["-f", &n, "-l", &n, "-layout", "input", "-"],
    )
    .await?;
    tool(
        dir,
        "pdftoppm",
        &[
            "-singlefile",
            "-f",
            &n,
            "-l",
            &n,
            "-scale-to",
            "2200",
            "-png",
            "input",
            "page",
        ],
    )
    .await?;
    let scan = recognize(dir, "page.png").await?;
    Ok(merge(&native, &scan))
}
pub async fn extract(media: Media) -> Result<(bool, Vec<String>)> {
    let tmp = tempfile::tempdir().map_err(|_| "ocr_failed")?;
    let dir = tmp.path();
    let (pdf, bytes) = match media {
        Media::Pdf(b) => (true, b),
        Media::Image(b) => (false, b),
    };
    std::fs::write(dir.join("input"), bytes).map_err(|_| "ocr_failed")?;
    let limit = Duration::from_secs(20);
    if !pdf {
        return Ok((
            false,
            vec![timeout(limit, recognize(dir, "input"))
                .await
                .map_err(|_| "ocr_failed")??],
        ));
    }
    let info = timeout(limit, tool(dir, "pdfinfo", &["input"]))
        .await
        .map_err(|_| "corrupt_pdf")??;
    let field = |key: &str| {
        info.lines()
            .find_map(|s| s.strip_prefix(key))
            .map(str::trim)
    };
    if field("Encrypted:").is_some_and(|s| s.starts_with("yes")) {
        return Err("encrypted_pdf");
    }
    let count = field("Pages:")
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|n| *n > 0)
        .ok_or("corrupt_pdf")?;
    if count > 32 {
        return Err("pdf_too_large");
    }
    let mut pages = Vec::new();
    let mut size = 0;
    for i in 1..=count {
        let s = timeout(limit, page(dir, i))
            .await
            .map_err(|_| "render_failed")??;
        size += s.len();
        if size > 4 << 20 {
            return Err("pdf_too_large");
        };
        pages.push(s)
    }
    Ok((true, pages))
}
pub fn response(
    (pdf, pages): (bool, Vec<String>),
    path: &str,
    stream: bool,
    now: u128,
) -> Response {
    if path == "/v1/ocr" {
        return Json(json!({"model":"ocr","usage_info":{"pages_processed":pages.len()},"pages":pages.iter().enumerate().map(|(i,s)|json!({"index":i,"markdown":s,"images":[],"dimensions":null})).collect::<Vec<_>>()})).into_response();
    }
    let text = pages
        .iter()
        .enumerate()
        .map(|(i, s)| {
            if pdf {
                format!("--- Page {} ---\n{s}\n", i + 1)
            } else {
                s.clone()
            }
        })
        .collect::<String>();
    let msg = json!({"role":"assistant","content":text});
    let id = format!("chatcmpl-{now}");
    if stream {
        let chunk = |delta: V, finish: V| json!({"id":id,"object":"chat.completion.chunk","created":now/1000,"model":"ocr","choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
        return (
            [("content-type", "text/event-stream")],
            format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                chunk(msg, V::Null),
                chunk(json!({}), json!("stop"))
            ),
        )
            .into_response();
    }
    Json(json!({"id":id,"object":"chat.completion","created":now/1000,"model":"ocr","choices":[{"index":0,"message":msg,"finish_reason":"stop"}]})).into_response()
}
