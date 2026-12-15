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
#[test]
fn qwen_contract_requires_explicit_role_and_normalizes_native_vectors() {
    let cfg = config("qwen3-embedding-4b:q4km-1024").unwrap();
    let request = |role: &str| plan(cfg, "/v1/embeddings", "application/json", Bytes::from(json!({"model":"qwen3-embedding:4b","input":["alpha","beta"],"input_type":role,"dimensions":1024}).to_string()));
    let Effect::Embed(query, 1024, false) = request("query").unwrap() else { panic!() };
    assert_eq!(query["input"][0], "Instruct: Given a query, retrieve documents that answer the query\nQuery: alpha");
    assert_eq!(query["dimensions"], 2560);
    let Effect::Embed(doc, _, _) = request("document").unwrap() else { panic!() };
    assert_eq!(doc["input"][0], "alpha");
    assert!(request("").is_err());
    let output = json!({"embeddings":[vec![1.0;2560],vec![2.0;2560]]});
    let v = vectors(&output, 1024, 2, false, &json!("qwen3-embedding:4b"), 2560).unwrap();
    assert_eq!(v["data"][0]["embedding"].as_array().unwrap().len(), 1024);
    assert!((v["data"][0]["embedding"][0].as_f64().unwrap() - 0.03125).abs() < 1e-9);
    assert!(vectors(&json!({"embeddings":[vec![0.0;2560]]}),1024,1,false,&V::Null,2560).is_err());
}
