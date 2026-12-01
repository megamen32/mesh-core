use anyhow::{anyhow, Context, Result};
use mesh_core::http_executor::{embed_body, embed_request, stt_request};
use reqwest::multipart;
use std::{env, time::Duration};
use tokio::io::AsyncReadExt;

struct Args { kind: String, url: String, model: Option<String>, bearer_env: Option<String>, timeout_s: u64 }

fn args() -> Result<Args> {
    let mut kind = None; let mut url = None; let mut model = None; let mut bearer_env = None; let mut timeout_s = 180;
    let mut it = env::args().skip(1);
    while let Some(flag) = it.next() {
        let value = it.next().ok_or_else(|| anyhow!("missing value for {flag}"))?;
        match flag.as_str() { "--kind" => kind = Some(value), "--url" => url = Some(value), "--model" => model = Some(value), "--bearer-env" => bearer_env = Some(value), "--timeout-s" => timeout_s = value.parse()?, _ => return Err(anyhow!("unknown argument {flag}")) }
    }
    Ok(Args { kind: kind.ok_or_else(|| anyhow!("--kind required"))?, url: url.ok_or_else(|| anyhow!("--url required"))?, model, bearer_env, timeout_s })
}

async fn run(args: Args, input: Vec<u8>) -> Result<Vec<u8>> {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(args.timeout_s)).build()?;
    let mut request = if args.kind == "stt" {
        let model = args.model.as_deref().unwrap_or("whisper-1");
        let form = stt_request(&input, model)?;
        let mut form_data = multipart::Form::new().text("model", form.model).text("response_format", "verbose_json").text("vad_filter", form.vad_filter.to_string());
        if let Some(language) = form.language { form_data = form_data.text("language", language); }
        form_data = form_data.part("file", multipart::Part::bytes(form.audio).file_name(form.filename));
        client.post(args.url).multipart(form_data)
    } else if args.kind == "embed" {
        let model = args.model.ok_or_else(|| anyhow!("--model required for embed"))?;
        let body = embed_body(&embed_request(&input, &model)?);
        client.post(args.url).header("content-type", "application/json").body(body)
    } else { return Err(anyhow!("--kind must be stt or embed")); };
    if let Some(name) = args.bearer_env { if let Ok(token) = env::var(name) { request = request.bearer_auth(token); } }
    let response = request.send().await.context("HTTP request")?;
    let status = response.status();
    let body = response.bytes().await.context("HTTP response")?.to_vec();
    if !status.is_success() { return Err(anyhow!("HTTP status {status}")); }
    Ok(body)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let mut input = Vec::new();
    let input_result = tokio::io::stdin().read_to_end(&mut input).await;
    let result = async { input_result?; run(args()?, input).await }.await;
    match result { Ok(body) => { use std::io::Write; let _ = std::io::stdout().write_all(&body); }, Err(error) => { eprintln!("{error:#}"); std::process::exit(1); } }
}
