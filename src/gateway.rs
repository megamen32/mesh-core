//! Single-principal compute ingress. Network adapters are fixed by the operator.
#[path = "stt_placement.rs"]
mod stt_placement;
#[path = "stt_task.rs"]
mod stt_task;
use crate::workload::{binding_matches, parse_manifest, Policy};
use crate::workload_stream::Binding;
use anyhow::{ensure, Result};
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full, Limited};
use hyper::{body::{Bytes, Incoming}, header, Request, Response};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use std::{collections::BTreeSet, convert::Infallible, net::SocketAddr, path::{Path,PathBuf}, sync::Arc, time::{Duration,SystemTime,UNIX_EPOCH}, pin::Pin, task::{Context,Poll}};
use tokio::{net::{TcpListener,TcpStream,UnixStream}, task::JoinSet, time::timeout};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen: SocketAddr,
    #[serde(default)]
    stt_nodes: Vec<stt_placement::Node>,
    #[serde(default = "default_request_bytes")]
    max_request_bytes: usize,
    #[serde(default = "default_timeout_s")]
    timeout_s: u64,
    trusted_images: BTreeSet<String>,
    routes: Vec<Route>,
    #[serde(default)]
    adapters: Vec<Adapter>,
    job_socket: Option<PathBuf>,
    #[serde(default)]
    embedding_task: Option<EmbeddingTask>,
    #[serde(default)]
    chat_task: Option<ChatTask>,
    #[serde(default)]
    stt_task: Option<ChatTask>,
}
fn default_request_bytes() -> usize { 100 << 20 }
fn default_timeout_s() -> u64 { 300 }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmbeddingTask { class: String, deadline_s: u64, #[serde(default)] preference_policy:Option<PreferencePolicy>, #[serde(default)] durable_preferences:bool }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreferencePolicy { #[serde(default)] allow_cold_start:bool, #[serde(default)] allow_cloud:bool, #[serde(default)] local_nodes:Vec<String> }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatTask {
    class: String,
    model: String,
    deadline_s: u64,
    local_nodes: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Route { manifest: PathBuf, endpoint: SocketAddr }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Adapter { bindings: Vec<Binding>, endpoint: SocketAddr }
struct Gateway {
    max_request_bytes: usize,
    budget: Duration,
    auth: String,
    routes: Vec<Adapter>,
    catalog: Bytes,
    jobs: Option<PathBuf>,
    embedding_task: Option<EmbeddingTask>,
    chat_task: Option<ChatTask>,
    stt_task: Option<ChatTask>,
    stt_nodes: Vec<stt_placement::Node>,
    stt_state: Arc<tokio::sync::Mutex<stt_placement::State>>,
}
type Body = UnsyncBoxBody<Bytes,Box<dyn std::error::Error + Send + Sync>>;
fn reply(status:u16, body:Bytes)->Response<Body> {
    Response::builder().status(status).header(header::CONTENT_TYPE,"application/json")
        .body(Full::new(body).map_err(|e|match e {}).boxed_unsync()).unwrap()
}

pub fn run(path:&Path)->Result<()> {
    let cfg:Config=serde_json::from_slice(&std::fs::read(path)?)?;
    ensure!(stt_placement::validate_nodes(&cfg.stt_nodes), "invalid STT nodes");
    ensure!(cfg.max_request_bytes > 0 && cfg.timeout_s > 0 && cfg.timeout_s.checked_mul(1000).is_some(), "invalid gateway limits");
    let budget = Duration::from_secs(cfg.timeout_s);
    ensure!(cfg.listen.ip().is_loopback() && cfg.job_socket.as_ref().is_none_or(|p|p.is_absolute()),"invalid gateway address");
    if let Some(task)=&cfg.embedding_task {
        ensure!(cfg.job_socket.is_some() && !task.class.is_empty() && task.class.len()<=256 && (1..=cfg.timeout_s).contains(&task.deadline_s),"invalid embedding task route");
        if let Some(policy)=&task.preference_policy {
            ensure!(policy.local_nodes.len()<=128 && policy.local_nodes.iter().all(|id|id.parse::<iroh::EndpointId>().is_ok()),"invalid local node policy");
        }
    }
    if let Some(task) = &cfg.chat_task {
        ensure!(cfg.job_socket.is_some() && !task.class.is_empty() && task.class.len() <= 256
            && !task.model.is_empty() && task.model.len() <= 256
            && (1..=cfg.timeout_s).contains(&task.deadline_s), "invalid chat task route");
        ensure!(!task.local_nodes.is_empty() && task.local_nodes.len() <= 128
            && task.local_nodes.iter().all(|id| id.parse::<iroh::EndpointId>().is_ok())
            && task.local_nodes.iter().collect::<BTreeSet<_>>().len() == task.local_nodes.len(), "invalid chat local node policy");
        ensure!(cfg.embedding_task.as_ref().is_none_or(|embedding| embedding.class != task.class), "chat and embedding class conflict");
    }
    if let Some(task) = &cfg.stt_task {
        ensure!(cfg.job_socket.is_some() && task.class == "stt:gigaam-v3" && task.model == "gigaam-v3"
            && (1..=cfg.timeout_s).contains(&task.deadline_s) && cfg.stt_nodes.is_empty(), "invalid STT task route");
        ensure!(!task.local_nodes.is_empty() && task.local_nodes.len() <= 128
            && task.local_nodes.iter().all(|id|id.parse::<iroh::EndpointId>().is_ok())
            && task.local_nodes.iter().collect::<BTreeSet<_>>().len()==task.local_nodes.len(), "invalid STT local node policy");
        ensure!(cfg.chat_task.as_ref().is_none_or(|other|other.class!=task.class)
            && cfg.embedding_task.as_ref().is_none_or(|other|other.class!=task.class), "STT task class conflict");
    }
    let token=std::env::var("MESH_GATEWAY_TOKEN")?;
    ensure!(!token.is_empty() && token.bytes().all(|b|b.is_ascii_graphic()),"invalid gateway token");
    let policy=Policy { trusted_images:cfg.trusted_images };
    let mut routes=cfg.adapters;
    for adapter in &routes {
        ensure!(adapter.endpoint.ip().is_loopback() && adapter.endpoint.port()!=0,"invalid adapter endpoint");
        ensure!((1..=64).contains(&adapter.bindings.len()) && adapter.bindings.iter().all(|b|
            matches!(b.method.as_str(),"GET"|"POST"|"PUT"|"DELETE"|"PATCH") && crate::workload::valid_template(&b.path)),"invalid adapter binding");
    }
    let mut models=BTreeSet::new();
    for route in cfg.routes {
        ensure!(route.manifest.is_absolute() && route.endpoint.ip().is_loopback() && route.endpoint.port()!=0,"invalid gateway route");
        let m=parse_manifest(&std::fs::read(route.manifest)?,&policy)?;
        models.extend(m.api.models.iter().cloned());
        let bindings=m.api.bindings.into_iter().map(|b|Binding{method:b.method,path:b.path}).collect();
        routes.push(Adapter{bindings,endpoint:route.endpoint});
    }
    if let Some(task) = &cfg.chat_task { models.insert(task.model.clone()); }
    if let Some(task) = &cfg.stt_task {
        ensure!(!routes.iter().any(|a|a.bindings.iter().any(|b|b.method=="POST" && binding_matches(&b.path,"/v1/audio/transcriptions"))), "ambiguous STT task route");
        models.insert(task.model.clone());
    }
    let data:Vec<_>=models.into_iter().map(|id|serde_json::json!({"id":id,"object":"model","created":0,"owned_by":"mesh-core"})).collect();
    let catalog=serde_json::to_vec(&serde_json::json!({"object":"list","data":data}))?.into();
    let gateway=Arc::new(Gateway { max_request_bytes:cfg.max_request_bytes,budget,auth:format!("Bearer {token}"),routes,catalog,jobs:cfg.job_socket,embedding_task:cfg.embedding_task,chat_task:cfg.chat_task,stt_task:cfg.stt_task,stt_nodes:cfg.stt_nodes,stt_state:Arc::new(tokio::sync::Mutex::new(stt_placement::State::default())) });
    tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(async move {
        let listener=TcpListener::bind(cfg.listen).await?;
        println!("{}",listener.local_addr()?);
        let mut stop=tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut active=JoinSet::new();
        loop {
            tokio::select! {
                _=stop.recv()=>break,
                _=active.join_next(), if !active.is_empty()=>(),
                accepted=listener.accept(), if active.len()<32=>{
                    let (socket,_)=accepted?;
                    let gateway=gateway.clone();
                    active.spawn(async move {
                        let deadline=tokio::time::Instant::now()+budget;
                        let deadline_ms=(SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default()+budget).as_millis();
                        let service=hyper::service::service_fn(move |r| {
                            let g=gateway.clone();
                            async move { Ok::<_,Infallible>(match tokio::time::timeout_at(deadline,handle(g,r,deadline,deadline_ms)).await {
                                Ok(Ok(response))=>response,
                                Ok(Err(_)) if tokio::time::Instant::now()>=deadline=>reply(504,Bytes::from_static(b"{\"error\":\"gateway_timeout\"}")),
                                Ok(Err(_))=>reply(502,Bytes::from_static(b"{\"error\":\"upstream_unknown\"}")),
                                Err(_)=>reply(504,Bytes::from_static(b"{\"error\":\"gateway_timeout\"}")),
                            }) }
                        });
                        let conn=hyper::server::conn::http1::Builder::new().keep_alive(false).max_buf_size(16384).serve_connection(TokioIo::new(socket),service);
                        // Allow the timeout response to flush after the request deadline.
                        let _=tokio::time::timeout_at(deadline+Duration::from_secs(1),conn).await;
                    });
                }
            }
        }
        drop(listener);
        while active.join_next().await.is_some() {}
        Ok(())
    })
}

async fn handle(g:Arc<Gateway>,req:Request<Incoming>,deadline:tokio::time::Instant,deadline_ms:u128)->Result<Response<Body>> {
    let accepted=tokio::time::Instant::now();
    let (parts,body)=req.into_parts();
    if parts.headers.get_all(header::AUTHORIZATION).iter().count()!=1 || parts.headers[header::AUTHORIZATION].as_bytes()!=g.auth.as_bytes() {
        return Ok(reply(401,Bytes::from_static(b"{}")));
    }
    let path=parts.uri.path_and_query().map_or("/",|p|p.as_str());
    if parts.headers.get(header::CONTENT_LENGTH).and_then(|v|v.to_str().ok()?.parse::<u64>().ok()).is_some_and(|n|n>g.max_request_bytes as u64) {
        return Ok(reply(413,Bytes::from_static(b"{\"error\":\"request_too_large\"}")));
    }
    let method=parts.method.as_str();
    if parts.headers.contains_key("x-mesh-preferences") && !(method=="POST" && (path=="/v1/embeddings" || path=="/v1/jobs")) {
        return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preferences_not_enabled\"}")));
    }
    if method=="GET" && path=="/v1/models" { return Ok(reply(200,g.catalog.clone())); }
    if method=="GET" && (path=="/v1/compute/preferences" || path=="/v1/compute/preferences/jobs") {
        return Ok(if path.ends_with("/jobs") && g.embedding_task.as_ref().is_none_or(|task|!task.durable_preferences) {reply(403,Bytes::from_static(b"{\"error\":\"preferences_not_enabled\"}"))}
            else if path=="/v1/compute/preferences" && g.embedding_task.is_some() && g.routes.iter().any(|a|a.bindings.iter().any(|b|b.method=="POST" && binding_matches(&b.path,"/v1/embeddings"))) { reply(409,Bytes::from_static(b"{\"error\":\"ambiguous_route\"}")) }
            else if let Some(task)=&g.embedding_task {
                let mut value=serde_json::json!({"version":1,"supported":["latency_budget_ms"],"latency_budget_ms":{"min":1,"max":task.deadline_s*1000}});
                if path.ends_with("/jobs") {value["route"]="/v1/jobs".into();value["class"]=task.class.clone().into();}
                if let Some(policy)=&task.preference_policy {
                    value["supported"].as_array_mut().unwrap().push("cold_start".into());
                    let mut cold=vec![false]; if policy.allow_cold_start {cold.push(true)}
                    value["cold_start"]=serde_json::json!({"values":cold});
                    let mut cloud=Vec::new(); if !policy.local_nodes.is_empty() {cloud.push(false)} if policy.allow_cloud {cloud.push(true)}
                    if !cloud.is_empty() {value["supported"].as_array_mut().unwrap().push("cloud".into());value["cloud"]=serde_json::json!({"values":cloud});}
                }
                reply(200,serde_json::to_vec(&value)?.into())
            }
            else { reply(403,Bytes::from_static(b"{\"error\":\"preferences_not_enabled\"}")) });
    }
    if method == "POST" && path == "/v1/audio/transcriptions" {
        if let Some(task) = &g.stt_task {
            if parts.headers.get_all(header::CONTENT_TYPE).iter().count()!=1
                || parts.headers.contains_key("x-mesh-stt-group") || parts.headers.contains_key("x-mesh-stt-stage") {
                return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_stt_request\"}")));
            }
            let Some(ct)=parts.headers.get(header::CONTENT_TYPE).and_then(|v|v.to_str().ok()) else {
                return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_stt_request\"}")));
            };
            let Ok(collected)=Limited::new(body,g.max_request_bytes.min(stt_task::MAX_FORM)).collect().await else {
                return Ok(reply(413,Bytes::from_static(b"{\"error\":\"request_too_large\"}")));
            };
            let data=match stt_task::parse(ct,&collected.to_bytes()) {
                Ok(data)=>data,
                Err(stt_task::Invalid::Bad)=>return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_stt_request\"}"))),
                Err(stt_task::Invalid::Unsupported)=>return Ok(reply(422,Bytes::from_static(b"{\"error\":\"unsupported_stt_request\"}"))),
                Err(stt_task::Invalid::TooLarge)=>return Ok(reply(413,Bytes::from_static(b"{\"error\":\"request_too_large\"}"))),
            };
            return dispatch_json_task(&g,&data,&task.class,task.deadline_s,false,Some(&task.local_nodes)).await;
        }
    }
    if method == "POST" && path == "/v1/chat/completions" {
        if let Some(task) = &g.chat_task {
            if g.routes.iter().any(|a| a.bindings.iter().any(|b| b.method == method && binding_matches(&b.path, path))) {
                return Ok(reply(409, Bytes::from_static(b"{\"error\":\"ambiguous_route\"}")));
            }
            let Ok(collected) = Limited::new(body, g.max_request_bytes).collect().await else {
                return Ok(reply(413, Bytes::from_static(b"{\"error\":\"request_too_large\"}")));
            };
            let data = collected.to_bytes();
            let Ok(value) = serde_json::from_slice::<serde_json::Value>(&data) else {
                return Ok(reply(400, Bytes::from_static(b"{\"error\":\"invalid_chat_request\"}")));
            };
            if !value.is_object() {
                return Ok(reply(400, Bytes::from_static(b"{\"error\":\"invalid_chat_request\"}")));
            }
            if value.get("model").and_then(|v| v.as_str()) != Some(task.model.as_str())
                || value.get("stream").is_some_and(|v| v.as_bool() != Some(false)) {
                return Ok(reply(422, Bytes::from_static(b"{\"error\":\"unsupported_chat_model_or_stream\"}")));
            }
            return dispatch_json_task(&g, &data, &task.class, task.deadline_s, false, Some(&task.local_nodes)).await;
        }
    }
    if method=="POST" && (path=="/v1/embeddings" || path=="/v1/jobs") {
        let is_job=path=="/v1/jobs";
        if is_job && g.jobs.is_some() {
            let Ok(data)=Limited::new(body,g.max_request_bytes).collect().await else {return Ok(reply(413,Bytes::from_static(b"{}")));};
            let mut data:serde_json::Value=match serde_json::from_slice(&data.to_bytes()) {Ok(v)=>v,Err(_)=>return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_job\"}")))};
            let Some(object)=data.as_object_mut() else {return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_job\"}")));};
            if g.chat_task.as_ref().is_some_and(|task| object.get("task").and_then(|v|v.get("class")).and_then(|v|v.as_str()) == Some(task.class.as_str())) {
                return Ok(reply(403, Bytes::from_static(b"{\"error\":\"chat_task_requires_chat_route\"}")));
            }
            if g.stt_task.as_ref().is_some_and(|task| object.get("task").and_then(|v|v.get("class")).and_then(|v|v.as_str())==Some(task.class.as_str())) {
                return Ok(reply(403,Bytes::from_static(b"{\"error\":\"stt_task_requires_transcriptions_route\"}")));
            }
            if ["warm_only","allowed_nodes","latency_budget_ms"].iter().any(|k|object.contains_key(*k)) {return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_job\"}")));}
            let target=g.embedding_task.as_ref().filter(|task|object.get("task").and_then(|v|v.get("class")).and_then(|v|v.as_str())==Some(task.class.as_str()));
            if target.is_some_and(|t|t.preference_policy.is_some() && !t.durable_preferences) {return Ok(reply(503,Bytes::from_static(b"{\"error\":\"durable_policy_unavailable\"}")));}
            let headers=parts.headers.get_all("x-mesh-preferences");
            if headers.iter().count()>1 {return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}")));}
            let mut pref=serde_json::Map::new();
            if let Some(raw)=headers.iter().next() {
                let parsed=if raw.as_bytes().len()<=1024 {serde_json::from_slice::<serde_json::Value>(raw.as_bytes()).ok()}else{None};
                let Some(serde_json::Value::Object(v))=parsed else{return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}")));};pref=v;
                if target.is_none() && !pref.is_empty() {return Ok(reply(422,Bytes::from_static(b"{\"error\":\"unsupported_preferences\"}")));}
                if !pref.is_empty() && target.is_some_and(|task|!task.durable_preferences) {return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preferences_not_enabled\"}")));}
            }
            if let Some(task)=target {
                if let Some(spec)=object.get_mut("task").and_then(serde_json::Value::as_object_mut) {
                    if let Some(deadline)=spec.get("deadline_s").and_then(serde_json::Value::as_u64) {spec.insert("deadline_s".into(),deadline.min(task.deadline_s).into());}
                }
                let policy=task.preference_policy.as_ref();let mut warm=policy.is_some_and(|p|!p.allow_cold_start);let mut nodes=policy.filter(|p|!p.allow_cloud).map(|p|&p.local_nodes);
                let latency=pref.remove("latency_budget_ms");let cold=pref.remove("cold_start");let cloud=pref.remove("cloud");
                if !pref.is_empty(){return Ok(reply(422,Bytes::from_static(b"{\"error\":\"unsupported_preferences\"}")));}
                if cold.is_some() || cloud.is_some() {
                    let Some(p)=policy else{return Ok(reply(422,Bytes::from_static(b"{\"error\":\"unsupported_preferences\"}")));};
                    if let Some(value)=cold {let Some(allow)=value.as_bool() else{return Ok(reply(422,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}")));};if allow && !p.allow_cold_start{return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preference_forbidden\"}")));}warm=!allow;}
                    if let Some(value)=cloud {let Some(allow)=value.as_bool() else{return Ok(reply(422,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}")));};if (allow && !p.allow_cloud)||(!allow && p.local_nodes.is_empty()){return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preference_forbidden\"}")));}if !allow{nodes=Some(&p.local_nodes);}}
                }
                if nodes.is_some_and(Vec::is_empty){return Ok(reply(503,Bytes::from_static(b"{\"error\":\"no_available_executor\"}")));}
                if (warm || nodes.is_some()) && object.get("mode").and_then(|v|v.as_str())!=Some("mesh") {return Ok(reply(422,Bytes::from_static(b"{\"error\":\"incompatible_mode\"}")));}
                if let Some(value)=latency {let Some(ms)=value.as_u64().filter(|v|*v>=1 && *v<=task.deadline_s*1000) else{return Ok(reply(422,Bytes::from_static(b"{\"error\":\"invalid_latency_budget\"}")));};object.insert("latency_budget_ms".into(),ms.into());}
                if warm {object.insert("warm_only".into(),true.into());}if let Some(ids)=nodes {object.insert("allowed_nodes".into(),serde_json::json!(ids));}
            }
            let bytes=serde_json::to_vec(&data)?;
            let out=Request::builder().method("POST").uri("/v1/jobs").header(header::HOST,"localhost").header(header::CONTENT_TYPE,"application/json").header(header::CONTENT_LENGTH,bytes.len()).header(header::CONNECTION,"close").body(Full::new(Bytes::from(bytes)))?;
            let response=send(UnixStream::connect(g.jobs.as_ref().unwrap()).await?,out,g.budget).await?;
            let mut result=Response::builder().status(response.status());for name in [header::CONTENT_TYPE,header::CONTENT_LENGTH,header::LOCATION] {if let Some(v)=response.headers().get(&name){result=result.header(name,v);}}
            return Ok(result.body(Limited::new(response.into_body(),32*1024*1024).boxed_unsync())?);
        }
        if is_job && parts.headers.contains_key("x-mesh-preferences") {return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preferences_not_enabled\"}")));}
        let mut latency_ms=None;
        let policy=g.embedding_task.as_ref().and_then(|task|task.preference_policy.as_ref());
        let mut warm_only=policy.is_some_and(|p|!p.allow_cold_start);
        let mut allowed_nodes:Option<&Vec<String>>=policy.filter(|p|!p.allow_cloud).map(|p|&p.local_nodes);
        let headers=parts.headers.get_all("x-mesh-preferences");
        if headers.iter().count()>1 { return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}"))); }
        if let Some(raw)=headers.iter().next() {
            if g.embedding_task.is_none() { return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preferences_not_enabled\"}"))); }
            let parsed=if raw.as_bytes().len()<=1024 { serde_json::from_slice::<serde_json::Value>(raw.as_bytes()).ok() } else { None };
            let Some(serde_json::Value::Object(mut object))=parsed else { return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}"))); };
            let requested=object.remove("latency_budget_ms");
            let cold=object.remove("cold_start"); let cloud=object.remove("cloud");
            if !object.is_empty() { return Ok(reply(422,Bytes::from_static(b"{\"error\":\"unsupported_preferences\"}"))); }
            if cold.is_some() || cloud.is_some() {
                let Some(policy)=g.embedding_task.as_ref().unwrap().preference_policy.as_ref() else {return Ok(reply(422,Bytes::from_static(b"{\"error\":\"unsupported_preferences\"}")));};
                if let Some(cold)=cold {
                    let Some(allow)=cold.as_bool() else {return Ok(reply(422,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}")));};
                    if allow && !policy.allow_cold_start {return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preference_forbidden\"}")));}
                    warm_only=!allow;
                }
                if let Some(cloud)=cloud {
                    let Some(allow)=cloud.as_bool() else {return Ok(reply(422,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}")));};
                    if (allow && !policy.allow_cloud) || (!allow && policy.local_nodes.is_empty()) {return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preference_forbidden\"}")));}
                    if !allow {allowed_nodes=Some(&policy.local_nodes);}
                }
            }
            if let Some(requested)=requested {
                let max=g.embedding_task.as_ref().unwrap().deadline_s*1000;
                let Some(ms)=requested.as_u64().filter(|ms|*ms>=1 && *ms<=max) else {return Ok(reply(422,Bytes::from_static(b"{\"error\":\"invalid_latency_budget\"}")));};
                latency_ms=Some(ms);
            }
        }
        if let Some(task)=&g.embedding_task {
            if g.routes.iter().any(|a|a.bindings.iter().any(|b|b.method==method && binding_matches(&b.path,path))) {
                return Ok(reply(409,Bytes::from_static(b"{\"error\":\"ambiguous_route\"}")));
            }
            if allowed_nodes.is_some_and(Vec::is_empty) {return Ok(reply(503,Bytes::from_static(b"{\"error\":\"no_available_executor\"}")));}
            let operation=async {
            let Ok(data)=Limited::new(body,g.max_request_bytes).collect().await else {return Ok(reply(413,Bytes::from_static(b"{}")));};
            let deadline_s=latency_ms.map_or(task.deadline_s,|ms|ms.div_ceil(1000));
            dispatch_json_task(&g, &data.to_bytes(), &task.class, deadline_s, warm_only, allowed_nodes).await
            };
            return if let Some(ms)=latency_ms {
                match tokio::time::timeout_at(accepted+Duration::from_millis(ms),operation).await {
                    Ok(result)=>result,
                    Err(_)=>Ok(reply(504,Bytes::from_static(b"{\"error\":\"deadline_exceeded_outcome_unknown\"}"))),
                }
            } else { operation.await };
        }
    }
    let stt=if method=="POST" && path=="/v1/audio/transcriptions" && !g.stt_nodes.is_empty() && parts.headers.get_all("x-mesh-stt-group").iter().count()==1 && parts.headers.get_all("x-mesh-stt-stage").iter().count()==1 {
        parts.headers.get("x-mesh-stt-group").and_then(|v|v.to_str().ok()).and_then(|group| parts.headers.get("x-mesh-stt-stage").and_then(|v|v.to_str().ok()).and_then(|stage|stt_placement::request_stage(group,stage).map(|stage|(group,stage))))
    } else {None};
    let job=matches!((method,path),("POST","/v1/jobs")) || method=="GET" &&
        ["/v1/jobs/{id}","/v1/jobs/{id}/events","/v1/priors"].iter().any(|p|binding_matches(p,path));
    let mut routes=g.routes.iter().filter(|a|a.bindings.iter().any(|b|b.method==method && binding_matches(&b.path,path)));
    let mut hold=None;
    let endpoint=if let Some((group,stage))=stt {
        let (endpoint,lease)=stt_placement::acquire(&g.stt_nodes,g.stt_state.clone(),group,stage,deadline).await?;
        hold=Some(lease);
        Some(endpoint)
    } else if job && g.jobs.is_some() { None } else {
        let Some(adapter)=routes.next() else { return Ok(reply(403,Bytes::from_static(b"{}"))); };
        if routes.next().is_some() { return Ok(reply(409,Bytes::from_static(b"{\"error\":\"ambiguous_route\"}"))); }
        Some(adapter.endpoint)
    };
    let Ok(data)=Limited::new(body,g.max_request_bytes).collect().await else {return Ok(reply(413,Bytes::from_static(b"{}")));};
    let data=data.to_bytes();
    let mut out=Request::builder().method(parts.method).uri(path).header(header::HOST,endpoint.map_or_else(||"localhost".into(),|a|a.to_string())).header(header::CONTENT_LENGTH,data.len()).header(header::CONNECTION,"close").header("x-mesh-deadline-unix-ms",deadline_ms.to_string());
    for name in [header::CONTENT_TYPE,header::HeaderName::from_static("last-event-id")] {
        if let Some(value)=parts.headers.get(&name) { out=out.header(name,value); }
    }
    let out=out.body(Full::new(data))?;
    let mut response=match endpoint {
        Some(addr)=>send_cancellable(TcpStream::connect(addr).await?,out,deadline).await?,
        None=>send_cancellable(UnixStream::connect(g.jobs.as_ref().unwrap()).await?,out,deadline).await?,
    };
    response.body_mut()._hold=hold;
    let mut result=Response::builder().status(response.status());
    for name in [header::CONTENT_TYPE,header::CONTENT_LENGTH,header::CONTENT_DISPOSITION,header::LOCATION,header::CACHE_CONTROL] {
        if let Some(value)=response.headers().get(&name) { result=result.header(name,value); }
    }
    Ok(result.body(Limited::new(response.into_body(),32*1024*1024).boxed_unsync())?)
}
// Only operator-selected classes and node constraints reach the private scheduler.
async fn dispatch_json_task(g: &Gateway, data: &[u8], class: &str, deadline_s: u64, warm_only: bool, allowed_nodes: Option<&Vec<String>>) -> Result<Response<Body>> {
    let mut id = [0;16]; getrandom::fill(&mut id)?;
    let mut envelope = serde_json::json!({"task":{"task_id":data_encoding::HEXLOWER.encode(&id),"class":class,"deadline_s":deadline_s,"max_attempts":1},"input_base64":data_encoding::BASE64.encode(data),"mode":"mesh"});
    if warm_only { envelope["warm_only"] = true.into(); }
    if let Some(ids) = allowed_nodes { envelope["allowed_nodes"] = serde_json::json!(ids); }
    let request = serde_json::to_vec(&envelope)?;
    let out = Request::builder().method("POST").uri("/v1/task/run").header(header::HOST,"localhost").header(header::CONTENT_TYPE,"application/json").header(header::CONTENT_LENGTH,request.len()).header(header::CONNECTION,"close").body(Full::new(Bytes::from(request)))?;
    let response = send(UnixStream::connect(g.jobs.as_ref().unwrap()).await?,out,g.budget).await?;
    if !response.status().is_success() { return Ok(reply(502,Bytes::from_static(b"{\"error\":\"scheduler_unknown\"}"))); }
    let result = Limited::new(response.into_body(),44*1024*1024).collect().await.map_err(|e|anyhow::anyhow!("scheduler response: {e}"))?.to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&result)?;
    if value["status"] != "completed" {
        if value["error"] == "no capable node" { return Ok(reply(503,Bytes::from_static(b"{\"error\":\"no_available_executor\"}"))); }
        return Ok(reply(502,Bytes::from_static(b"{\"error\":\"scheduler_failed_or_unknown\"}")));
    }
    let bytes = data_encoding::BASE64.decode(value["result_base64"].as_str().ok_or_else(||anyhow::anyhow!("missing result"))?.as_bytes())?;
    ensure!(bytes.len()<=32*1024*1024 && serde_json::from_slice::<serde_json::Value>(&bytes).is_ok(),"invalid executor result");
    Ok(reply(200,bytes.into()))
}
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop { fn drop(&mut self) { self.0.abort(); } }
struct UpstreamBody { inner: Incoming, _task: AbortOnDrop, _hold: Option<stt_placement::Hold> }
impl hyper::body::Body for UpstreamBody {
    type Data = Bytes;
    type Error = hyper::Error;
    fn poll_frame(mut self:Pin<&mut Self>, cx:&mut Context<'_>)->Poll<Option<Result<hyper::body::Frame<Bytes>,hyper::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }
    fn is_end_stream(&self)->bool { self.inner.is_end_stream() }
    fn size_hint(&self)->hyper::body::SizeHint { self.inner.size_hint() }
}
async fn send_cancellable<S:tokio::io::AsyncRead+tokio::io::AsyncWrite+Unpin+Send+'static>(socket:S,req:Request<Full<Bytes>>,deadline:tokio::time::Instant)->Result<Response<UpstreamBody>> {
    let (mut sender,conn)=hyper::client::conn::http1::handshake(TokioIo::new(socket)).await?;
    let task=AbortOnDrop(tokio::spawn(async move { let _=tokio::time::timeout_at(deadline,conn).await; }));
    let response=sender.send_request(req).await?;
    let (parts,inner)=response.into_parts();
    Ok(Response::from_parts(parts,UpstreamBody { inner, _task:task, _hold:None }))
}

pub(crate) async fn send<S:tokio::io::AsyncRead+tokio::io::AsyncWrite+Unpin+Send+'static>(socket:S,req:Request<Full<Bytes>>,budget:Duration)->Result<Response<Incoming>> {
    let (mut sender,conn)=hyper::client::conn::http1::handshake(TokioIo::new(socket)).await?;
    tokio::spawn(async move { let _=timeout(budget,conn).await; });
    Ok(sender.send_request(req).await?)
}
