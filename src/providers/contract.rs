use super::*;

fn request(class: &str, path: &str, value: V) -> Result<Effect> {
    plan(
        config(class)?,
        path,
        "application/json",
        value.to_string().into(),
    )
}

#[test]
fn query_prefix_is_optional_and_idempotent() {
    let prefixed = format!("{PREFIX}sample");
    for (model, expected) in [
        ("embedding-default", "sample"),
        ("embedding-default-query", &prefixed),
    ] {
        let Effect::Embed(payload, 3840, false) = request(
            "embeddings",
            "/v1/embeddings",
            json!({"model":model,"input":["sample",prefixed]}),
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(payload["input"], json!([expected, prefixed]));
    }
    assert!(matches!(
        request(
            "embeddings",
            "/v1/embeddings",
            json!({"model":"embedding-default","input":"test","dimensions":17})
        ),
        Err("invalid_dimensions")
    ));
}

#[test]
fn mistral_rejects_unsupported_options_and_remote_documents() {
    let mut q = json!({"model":"ocr","document":{"type":"document_url","document_url":"https://example.invalid/a.pdf"}});
    assert!(matches!(
        request("ocr", "/v1/ocr", q.clone()),
        Err("invalid_media")
    ));
    q["pages"] = json!([2]);
    assert!(matches!(
        request("ocr", "/v1/ocr", q),
        Err("unsupported_option")
    ));
}

#[test]
fn gemma_does_not_forward_external_images() {
    for class in ["gemma4:text", "gemma4:vision"] {
        let q = json!({"model":"gemma4:latest","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"http://example.invalid/"}}]}]});
        assert!(matches!(
            request(class, "/v1/chat/completions", q),
            Err("invalid_media")
        ));
    }
}
