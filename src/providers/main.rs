#[cfg(test)]
mod contract;
mod ocr;
mod prepare;
use axum::{
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use data_encoding::BASE64;
use serde_json::{json, Value as V};
use std::{
    env,
    process::Stdio,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    process::Command,
    sync::Semaphore,
    time::{sleep, timeout},
};

const KALM: &str = "hf.co/mradermacher/KaLM-Embedding-Gemma3-12B-2511-GGUF:Q6_K";
const QWEN: &str = "qwen3-embedding:4b";
const QWEN_CLASS: &str = "qwen3-embedding-4b:q4km-1024";
const PREFIX: &str = "Instruct: Given a query, retrieve documents that answer the query \nQuery: ";
const QWEN_PREFIX: &str = "Instruct: Given a query, retrieve documents that answer the query\nQuery: ";
const LOCAL: &str = "http://127.0.0.1:11434";
type Result<T> = std::result::Result<T, &'static str>;
#[derive(Clone, Copy)]
struct Config {
    class: &'static str,
    models: &'static [&'static str],
    revision: &'static str,
}
fn config(class: &str) -> Result<Config> {
    let gemma = "c6eb396dbd5992bbe3f5cdb947e8bbc0ee413d7c17e2beaae69f5d569cf982eb";
    let (class, models, revision): (_, &[_], _) = match class {
        "ocr" => ("ocr", &["ocr"], "tesseract-5-eng-rus-v1"),
        "stt:faster-whisper" => (
            "stt:faster-whisper",
            &["whisper-1"],
            "536b0662742c02347bc0e980a01041f333bce120",
        ),
        "embeddings" => (
            "embeddings",
            &["embedding-default", "embedding-default-query"],
            "c72aad7d95647f8d14ac986174dcacebf3e1ef0f8e4b59edb6bfc53c2e380a94",
        ),
        QWEN_CLASS => (QWEN_CLASS, &[QWEN], "df5bd2e3c74cd8d069d21dc038f1b359fcdc9458fce1c99bd43c9eb1518ff907"),
        "gemma4:text" => ("gemma4:text", &["gemma4:latest"], gemma),
        "gemma4:vision" => ("gemma4:vision", &["gemma4:latest"], gemma),
        _ => return Err("unknown_workload"),
    };
    Ok(Config {
        class,
        models,
        revision,
    })
}
#[derive(Clone)]
struct App {
    cfg: Config,
    client: reqwest::Client,
    slot: Arc<Semaphore>,
}
enum Effect {
    Speech(String, Bytes),
    Embed(V, usize, bool),
    Chat(V),
    Ocr(ocr::Media, bool),
}
fn plan(cfg: Config, path: &str, content_type: &str, body: Bytes) -> Result<Effect> {
    if cfg.class == "stt:faster-whisper" {
        return if path == "/v1/audio/transcriptions"
            && content_type.starts_with("multipart/form-data;")
        {
            Ok(Effect::Speech(content_type.into(), body))
        } else {
            Err("invalid_audio")
        };
    }
    let q: V = serde_json::from_slice(&body).map_err(|_| "invalid_request")?;
    if !cfg.models.contains(&q["model"].as_str().unwrap_or("")) {
        return Err("model_not_found");
    }
    let stream = q["stream"].as_bool().unwrap_or(false);
    match (cfg.class, path) {
        ("ocr", "/v1/ocr") => Ok(Effect::Ocr(ocr::mistral(&q)?, false)),
        ("ocr", "/v1/chat/completions") => Ok(Effect::Ocr(ocr::openai(&q)?, stream)),
        ("embeddings" | QWEN_CLASS, "/v1/embeddings") => {
            let query = match q["input_type"].as_str() {
                None if cfg.class == "embeddings" => q["model"] == "embedding-default-query",
                Some("query") => true,
                Some("document") => false,
                _ => return Err("invalid_input"),
            };
            let input = match &q["input"] {
                V::String(_) => std::slice::from_ref(&q["input"]),
                V::Array(a) if (1..=128).contains(&a.len()) => a.as_slice(),
                _ => return Err("invalid_input"),
            };
            let texts = input
                .iter()
                .map(|v| {
                    let s = v
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or("invalid_input")?;
                    Ok(if query && cfg.class == QWEN_CLASS {
                        format!("{QWEN_PREFIX}{s}")
                    } else if query && !s.starts_with(PREFIX) {
                        format!("{PREFIX}{s}")
                    } else {
                        s.to_owned()
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let n = match q.get("dimensions") {
                None if cfg.class == "embeddings" => 3840,
                Some(v) => v
                    .as_u64()
                    .filter(|n| if cfg.class == QWEN_CLASS { *n == 1024 } else { matches!(n, 1024 | 2048 | 3840) })
                    .ok_or("invalid_dimensions")?,
                _ => return Err("invalid_dimensions"),
            };
            let base64 = match q.get("encoding_format").map(V::as_str) {
                None | Some(Some("float")) => false,
                Some(Some("base64")) => true,
                _ => return Err("invalid_encoding"),
            };
            Ok(Effect::Embed(
                json!({"model":if cfg.class == QWEN_CLASS { QWEN } else { KALM },"input":texts,"dimensions":if cfg.class == QWEN_CLASS { 2560 } else { 3840 },"keep_alive":-1}),
                n as usize,
                base64,
            ))
        }
        ("gemma4:text" | "gemma4:vision", "/v1/chat/completions") => {
            let messages = q["messages"]
                .as_array()
                .filter(|a| !a.is_empty())
                .ok_or("invalid_request")?;
            let mut images = 0;
            for m in messages {
                match &m["content"] {
                    V::String(_) => (),
                    V::Array(a) => {
                        for p in a {
                            match p["type"].as_str() {
                                Some("text") if p["text"].is_string() => (),
                                Some("image_url") if cfg.class == "gemma4:vision" => {
                                    ocr::image(&p["image_url"]["url"])?;
                                    images += 1
                                }
                                _ => return Err("invalid_media"),
                            }
                        }
                    }
                    _ => return Err("invalid_request"),
                }
            }
            if cfg.class == "gemma4:vision" && images == 0 {
                return Err("invalid_media");
            }
            Ok(Effect::Chat(
                json!({"model":cfg.models[0],"messages":messages,"stream":stream,"max_tokens":q["max_tokens"].as_u64().unwrap_or(2048).min(2048),"temperature":0,"reasoning_effort":"none"}),
            ))
        }
        _ => Err("unsupported_route"),
    }
}
fn vectors(out: &V, n: usize, count: usize, base64: bool, model: &V, width: usize) -> Result<V> {
    let rows = out["embeddings"]
        .as_array()
        .filter(|a| a.len() == count)
        .ok_or("backend_failed")?;
    let data = rows
        .iter()
        .enumerate()
        .map(|(i, row)| {
            let v = row
                .as_array()
                .filter(|a| a.len() == width)
                .ok_or("backend_failed")?
                .iter()
                .take(n)
                .map(|x| x.as_f64().ok_or("backend_failed"))
                .collect::<Result<Vec<_>>>()?;
            let norm = v.iter().map(|x| x * x).sum::<f64>().sqrt();
            if !norm.is_finite() || norm == 0. {
                return Err("backend_failed");
            }
            let v = v.into_iter().map(|x| x / norm);
            let embedding = if base64 {
                json!(BASE64.encode(&v.flat_map(|x| (x as f32).to_le_bytes()).collect::<Vec<_>>()))
            } else {
                json!(v.collect::<Vec<_>>())
            };
            Ok(json!({"index":i,"object":"embedding","embedding":embedding}))
        })
        .collect::<Result<Vec<_>>>()?;
    let tokens = out["prompt_eval_count"].as_u64().unwrap_or(0);
    Ok(
        json!({"model":model,"object":"list","data":data,"usage":{"prompt_tokens":tokens,"total_tokens":tokens}}),
    )
}
fn error(code: &str) -> Response {
    let (status, kind) = match code {
        "model_not_found" => (404, "invalid_request_error"),
        "busy" => (429, "rate_limit_error"),
        "pdf_too_large" | "request_too_large" => (413, "invalid_request_error"),
        "backend_failed" | "ocr_failed" | "render_failed" => (502, "server_error"),
        _ => (400, "invalid_request_error"),
    };
    (
        StatusCode::from_u16(status).unwrap(),
        Json(json!({"error":{"code":code,"type":kind,"message":code,"param":null}})),
    )
        .into_response()
}
async fn run(app: App, path: &str, headers: HeaderMap, body: Bytes) -> Result<Response> {
    let permit = app.slot.try_acquire_owned().map_err(|_| "busy")?;
    let effect = plan(
        app.cfg,
        path,
        headers
            .get("content-type")
            .and_then(|h| h.to_str().ok())
            .unwrap_or(""),
        body.clone(),
    )?;
    let req = match effect {
        Effect::Ocr(media, stream) => {
            let pages = ocr::extract(media).await?;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis();
            return Ok(ocr::response(pages, path, stream, now));
        }
        Effect::Embed(req, n, base64) => {
            let out = app
                .client
                .post(format!("{LOCAL}/api/embed"))
                .json(&req)
                .send()
                .await
                .and_then(|r| r.error_for_status())
                .map_err(|_| "backend_failed")?
                .json::<V>()
                .await
                .map_err(|_| "backend_failed")?;
            let q: V = serde_json::from_slice(&body).map_err(|_| "invalid_input")?;
            return Ok(Json(vectors(
                &out,
                n,
                req["input"].as_array().unwrap().len(),
                base64,
                &q["model"],
                if app.cfg.class == QWEN_CLASS { 2560 } else { 3840 },
            )?)
            .into_response());
        }
        Effect::Speech(content, b) => app
            .client
            .post(format!("{LOCAL}/transcribe"))
            .header("content-type", content)
            .body(b),
        Effect::Chat(q) => app
            .client
            .post(format!("{LOCAL}/v1/chat/completions"))
            .json(&q),
    };
    let resp = req.send().await.map_err(|_| "backend_failed")?;
    if !resp.status().is_success() {
        return Err(match resp.status().as_u16() {
            400 => "invalid_request",
            404 => "model_not_found",
            _ => "backend_failed",
        });
    }
    let ct = resp
        .headers()
        .get("content-type")
        .cloned()
        .unwrap_or_else(|| "application/json".parse().unwrap());
    let stream = futures_util::stream::unfold((resp, permit), |(mut resp, permit)| async move {
        match resp.chunk().await {
            Ok(None) => None,
            chunk => Some((chunk.map(Option::unwrap), (resp, permit))),
        }
    });
    Ok(([("content-type", ct)], Body::from_stream(stream)).into_response())
}
async fn handle(
    State(app): State<App>,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body: std::result::Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Response {
    let Ok(body) = body else {
        return error("request_too_large");
    };
    run(app, uri.path(), headers, body)
        .await
        .unwrap_or_else(error)
}
async fn backend(app: &App) -> Result<tokio::process::Child> {
    let mut cmd = if app.cfg.class == "stt:faster-whisper" {
        let mut cmd = Command::new("python3");
        cmd.args(["-u", "/media/speech.py"]);
        cmd
    } else {
        let mut cmd = Command::new("/usr/local/bin/ollama");
        cmd.arg("serve");
        cmd
    };
    let mut child = cmd
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .spawn()
        .map_err(|_| "backend_launch_failed")?;
    while app.client.get(LOCAL).send().await.is_err() {
        if child.try_wait().map_err(|_| "backend_failed")?.is_some() {
            return Err("backend_exited");
        };
        sleep(Duration::from_millis(200)).await
    }
    if app.cfg.class != "stt:faster-whisper" {
        let (path, body) = if app.cfg.class == "embeddings" || app.cfg.class == QWEN_CLASS {
            (
                "embed",
                json!({"model":if app.cfg.class == QWEN_CLASS { QWEN } else { KALM },"input":"ready","keep_alive":-1}),
            )
        } else {
            (
                "generate",
                json!({"model":app.cfg.models[0],"stream":false,"keep_alive":-1}),
            )
        };
        let r = app
            .client
            .post(format!("{LOCAL}/api/{path}"))
            .json(&body)
            .send()
            .await
            .map_err(|_| "load_failed")?;
        let out = r.json::<V>().await.map_err(|_| "load_failed")?;
        if out.get("error").is_some() {
            eprintln!("load error: {}", out["error"]);
            return Err("load_failed");
        }
        if path == "embed" {
            let width = if app.cfg.class == QWEN_CLASS { 2560 } else { 3840 };
            vectors(&out, width, 1, false, &V::Null, width)?;
        } else if out["done"] != true {
            return Err("load_failed");
        }
    }
    Ok(child)
}
#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let cfg = config(&env::var("WORKLOAD").unwrap_or_default())?;
    let verified = prepare::check(cfg, env::var("MODEL_REVISION").ok().as_deref());
    if env::args().nth(1).as_deref() == Some("prepare") {
        println!(
            "{}",
            json!({"class":cfg.class,"revision":cfg.revision,"verified":verified.is_ok(),"reason":verified.err().unwrap_or("")})
        );
        return verified;
    }
    verified?;
    let app = App {
        cfg,
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(300))
            .build()
            .unwrap(),
        slot: Arc::new(Semaphore::new(1)),
    };
    if cfg.class != "ocr" {
        let mut child = timeout(Duration::from_secs(240), backend(&app))
            .await
            .map_err(|_| "load_timeout")??;
        tokio::spawn(async move {
            let _ = child.wait().await;
            std::process::exit(1)
        });
    }
    let router=Router::new().route("/readyz",get(|State(a):State<App>|async move{Json(json!({"class":a.cfg.class,"revision":a.cfg.revision,"ready":true,"capacity":1,"busy":1-a.slot.available_permits()}))}))
 .route("/v1/models",get(move ||async move{Json(json!({"object":"list","data":cfg.models.iter().map(|id|json!({"id":id,"object":"model","created":0,"owned_by":"mesh"})).collect::<Vec<_>>()}))}))
 .route("/v1/chat/completions",post(handle)).route("/v1/ocr",post(handle)).route("/v1/embeddings",post(handle)).route("/v1/audio/transcriptions",post(handle)).layer(DefaultBodyLimit::max(32<<20)).with_state(app);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:8080")
        .await
        .map_err(|_| "bind_failed")?;
    axum::serve(listener, router)
        .await
        .map_err(|_| "serve_failed")
}
