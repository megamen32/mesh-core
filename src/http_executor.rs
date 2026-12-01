use anyhow::{anyhow, Result};
use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SttRequest {
    pub model: String,
    pub language: Option<String>,
    pub vad_filter: bool,
    pub filename: String,
    pub audio: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbedRequest {
    pub model: String,
    pub input: Vec<String>,
}

pub fn stt_request(input: &[u8], model: &str) -> Result<SttRequest> {
    let value: Value = serde_json::from_slice(input)?;
    let audio = value
        .get("audio_base64")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("audio_base64 required"))?;
    Ok(SttRequest {
        model: model.to_owned(),
        language: value
            .get("language")
            .and_then(Value::as_str)
            .map(str::to_owned),
        vad_filter: value
            .get("vad_filter")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        filename: value
            .get("filename")
            .and_then(Value::as_str)
            .unwrap_or("audio.bin")
            .to_owned(),
        audio: data_encoding::BASE64
            .decode(audio.as_bytes())
            .map_err(|_| anyhow!("invalid audio_base64"))?,
    })
}

pub fn embed_request(input: &[u8], model: &str) -> Result<EmbedRequest> {
    let value: Value = serde_json::from_slice(input)?;
    let input = value
        .get("input")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("input array required"))?;
    Ok(EmbedRequest {
        model: model.to_owned(),
        input: input
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| anyhow!("input must contain strings"))
            })
            .collect::<Result<Vec<_>>>()?,
    })
}

pub fn embed_body(request: &EmbedRequest) -> Vec<u8> {
    serde_json::to_vec(&json!({"model": request.model, "input": request.input}))
        .expect("embedding request is serializable")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn builds_stt_form_description() {
        let r = stt_request(br#"{"language":"ru","vad_filter":true,"filename":"rec.wav","audio_base64":"aGVsbG8="}"#, "whisper-1").unwrap();
        assert_eq!(r.language.as_deref(), Some("ru"));
        assert!(r.vad_filter);
        assert_eq!(r.filename, "rec.wav");
        assert_eq!(r.audio, b"hello");
    }
    #[test]
    fn builds_embedding_json() {
        let r = embed_request(br#"{"input":["one","two"]}"#, "small").unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&embed_body(&r)).unwrap(),
            serde_json::json!({"model": "small", "input": ["one", "two"]})
        );
    }
}
