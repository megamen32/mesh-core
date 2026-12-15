//! Single-principal compute ingress. Network adapters are fixed by the operator.
use crate::workload::{binding_matches, parse_manifest, Policy};
use crate::workload_stream::Binding;
use anyhow::{ensure, Result};
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full, Limited};
use hyper::{body::{Bytes, Incoming}, header, Request, Response};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use std::{collections::BTreeSet, convert::Infallible, net::SocketAddr, path::{Path,PathBuf}, sync::Arc, time::Duration};
use tokio::{net::{TcpListener,TcpStream,UnixStream}, task::JoinSet, time::timeout};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen: SocketAddr,
    trusted_images: BTreeSet<String>,
    routes: Vec<Route>,
    #[serde(default)]
    adapters: Vec<Adapter>,
    job_socket: Option<PathBuf>,
    #[serde(default)]
    embedding_task: Option<EmbeddingTask>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmbeddingTask { class: String, deadline_s: u64 }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Route { manifest: PathBuf, endpoint: SocketAddr }
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Adapter { bindings: Vec<Binding>, endpoint: SocketAddr }
struct Gateway {
    auth: String,
    routes: Vec<Adapter>,
    catalog: Bytes,
    jobs: Option<PathBuf>,
    embedding_task: Option<EmbeddingTask>,
}
type Body = UnsyncBoxBody<Bytes,Box<dyn std::error::Error + Send + Sync>>;
fn reply(status:u16, body:Bytes)->Response<Body> {
    Response::builder().status(status).header(header::CONTENT_TYPE,"application/json")
        .body(Full::new(body).map_err(|e|match e {}).boxed_unsync()).unwrap()
}

pub fn run(path:&Path)->Result<()> {
    let cfg:Config=serde_json::from_slice(&std::fs::read(path)?)?;
    ensure!(cfg.listen.ip().is_loopback() && cfg.job_socket.as_ref().is_none_or(|p|p.is_absolute()),"invalid gateway address");
    if let Some(task)=&cfg.embedding_task {
        ensure!(cfg.job_socket.is_some() && !task.class.is_empty() && task.class.len()<=256 && (1..=115).contains(&task.deadline_s),"invalid embedding task route");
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
    let data:Vec<_>=models.into_iter().map(|id|serde_json::json!({"id":id,"object":"model","created":0,"owned_by":"mesh-core"})).collect();
    let catalog=serde_json::to_vec(&serde_json::json!({"object":"list","data":data}))?.into();
    let gateway=Arc::new(Gateway { auth:format!("Bearer {token}"),routes,catalog,jobs:cfg.job_socket,embedding_task:cfg.embedding_task });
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
                        let service=hyper::service::service_fn(move |r| {
                            let g=gateway.clone();
                            async move { Ok::<_,Infallible>(handle(g,r).await.unwrap_or_else(|_|reply(502,Bytes::from_static(b"{\"error\":\"upstream_unknown\"}")))) }
                        });
                        let conn=hyper::server::conn::http1::Builder::new().keep_alive(false).max_buf_size(16384).serve_connection(TokioIo::new(socket),service);
                        let _=timeout(Duration::from_secs(120),conn).await;
                    });
                }
            }
        }
        drop(listener);
        while active.join_next().await.is_some() {}
        Ok(())
    })
}

async fn handle(g:Arc<Gateway>,req:Request<Incoming>)->Result<Response<Body>> {
    let accepted=tokio::time::Instant::now();
    let (parts,body)=req.into_parts();
    if parts.headers.get_all(header::AUTHORIZATION).iter().count()!=1 || parts.headers[header::AUTHORIZATION].as_bytes()!=g.auth.as_bytes() {
        return Ok(reply(401,Bytes::from_static(b"{}")));
    }
    let path=parts.uri.path_and_query().map_or("/",|p|p.as_str());
    let method=parts.method.as_str();
    if parts.headers.contains_key("x-mesh-preferences") && !(method=="POST" && path=="/v1/embeddings") {
        return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preferences_not_enabled\"}")));
    }
    if method=="GET" && path=="/v1/models" { return Ok(reply(200,g.catalog.clone())); }
    if method=="GET" && path=="/v1/compute/preferences" {
        return Ok(if g.embedding_task.is_some() && g.routes.iter().any(|a|a.bindings.iter().any(|b|b.method=="POST" && binding_matches(&b.path,"/v1/embeddings"))) { reply(409,Bytes::from_static(b"{\"error\":\"ambiguous_route\"}")) }
            else if let Some(task)=&g.embedding_task { reply(200,serde_json::to_vec(&serde_json::json!({"version":1,"supported":["latency_budget_ms"],"latency_budget_ms":{"min":1,"max":task.deadline_s*1000}}))?.into()) }
            else { reply(403,Bytes::from_static(b"{\"error\":\"preferences_not_enabled\"}")) });
    }
    if method=="POST" && path=="/v1/embeddings" {
        let mut latency_ms=None;
        let headers=parts.headers.get_all("x-mesh-preferences");
        if headers.iter().count()>1 { return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}"))); }
        if let Some(raw)=headers.iter().next() {
            if g.embedding_task.is_none() { return Ok(reply(403,Bytes::from_static(b"{\"error\":\"preferences_not_enabled\"}"))); }
            let parsed=if raw.as_bytes().len()<=1024 { serde_json::from_slice::<serde_json::Value>(raw.as_bytes()).ok() } else { None };
            let Some(serde_json::Value::Object(mut object))=parsed else { return Ok(reply(400,Bytes::from_static(b"{\"error\":\"invalid_preferences\"}"))); };
            let requested=object.remove("latency_budget_ms");
            if !object.is_empty() { return Ok(reply(422,Bytes::from_static(b"{\"error\":\"unsupported_preferences\"}"))); }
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
            let operation=async {
            let Ok(data)=Limited::new(body,2*1024*1024).collect().await else {return Ok(reply(413,Bytes::from_static(b"{}")));};
            let mut id=[0;16]; getrandom::fill(&mut id)?;
            let deadline_s=latency_ms.map_or(task.deadline_s,|ms|ms.div_ceil(1000));
            let request=serde_json::to_vec(&serde_json::json!({"task":{"task_id":data_encoding::HEXLOWER.encode(&id),"class":task.class,"deadline_s":deadline_s,"max_attempts":1},"input_base64":data_encoding::BASE64.encode(&data.to_bytes()),"mode":"mesh"}))?;
            let out=Request::builder().method("POST").uri("/v1/task/run").header(header::HOST,"localhost").header(header::CONTENT_TYPE,"application/json").header(header::CONTENT_LENGTH,request.len()).header(header::CONNECTION,"close").body(Full::new(Bytes::from(request)))?;
            let response=send(UnixStream::connect(g.jobs.as_ref().unwrap()).await?,out).await?;
            if !response.status().is_success() { return Ok(reply(502,Bytes::from_static(b"{\"error\":\"scheduler_unknown\"}"))); }
            let result=Limited::new(response.into_body(),44*1024*1024).collect().await.map_err(|e|anyhow::anyhow!("scheduler response: {e}"))?.to_bytes();
            let value:serde_json::Value=serde_json::from_slice(&result)?;
            if value["status"]!="completed" {
                if value["error"]=="no capable node" { return Ok(reply(503,Bytes::from_static(b"{\"error\":\"no_available_executor\"}"))); }
                return Ok(reply(502,Bytes::from_static(b"{\"error\":\"scheduler_failed_or_unknown\"}")));
            }
            let bytes=data_encoding::BASE64.decode(value["result_base64"].as_str().ok_or_else(||anyhow::anyhow!("missing result"))?.as_bytes())?;
            ensure!(bytes.len()<=32*1024*1024 && serde_json::from_slice::<serde_json::Value>(&bytes).is_ok(),"invalid executor result");
            Ok(reply(200,bytes.into()))
            };
            return if let Some(ms)=latency_ms {
                match tokio::time::timeout_at(accepted+Duration::from_millis(ms),operation).await {
                    Ok(result)=>result,
                    Err(_)=>Ok(reply(504,Bytes::from_static(b"{\"error\":\"deadline_exceeded_outcome_unknown\"}"))),
                }
            } else { operation.await };
        }
    }
    let job=matches!((method,path),("POST","/v1/jobs")) || method=="GET" &&
        ["/v1/jobs/{id}","/v1/jobs/{id}/events","/v1/priors"].iter().any(|p|binding_matches(p,path));
    let mut routes=g.routes.iter().filter(|a|a.bindings.iter().any(|b|b.method==method && binding_matches(&b.path,path)));
    let endpoint=if job && g.jobs.is_some() { None } else {
        let Some(adapter)=routes.next() else { return Ok(reply(403,Bytes::from_static(b"{}"))); };
        if routes.next().is_some() { return Ok(reply(409,Bytes::from_static(b"{\"error\":\"ambiguous_route\"}"))); }
        Some(adapter.endpoint)
    };
    let Ok(data)=Limited::new(body,2*1024*1024).collect().await else {return Ok(reply(413,Bytes::from_static(b"{}")));};
    let data=data.to_bytes();
    let mut out=Request::builder().method(parts.method).uri(path).header(header::HOST,endpoint.map_or_else(||"localhost".into(),|a|a.to_string())).header(header::CONTENT_LENGTH,data.len()).header(header::CONNECTION,"close");
    for name in [header::CONTENT_TYPE,header::HeaderName::from_static("last-event-id")] {
        if let Some(value)=parts.headers.get(&name) { out=out.header(name,value); }
    }
    let out=out.body(Full::new(data))?;
    let response=match endpoint {
        Some(addr)=>send(TcpStream::connect(addr).await?,out).await?,
        None=>send(UnixStream::connect(g.jobs.as_ref().unwrap()).await?,out).await?,
    };
    let mut result=Response::builder().status(response.status());
    for name in [header::CONTENT_TYPE,header::CONTENT_LENGTH,header::CONTENT_DISPOSITION,header::LOCATION,header::CACHE_CONTROL] {
        if let Some(value)=response.headers().get(&name) { result=result.header(name,value); }
    }
    Ok(result.body(Limited::new(response.into_body(),32*1024*1024).boxed_unsync())?)
}

async fn send<S:tokio::io::AsyncRead+tokio::io::AsyncWrite+Unpin+Send+'static>(socket:S,req:Request<Full<Bytes>>)->Result<Response<Incoming>> {
    let (mut sender,conn)=hyper::client::conn::http1::handshake(TokioIo::new(socket)).await?;
    tokio::spawn(async move { let _=timeout(Duration::from_secs(120),conn).await; });
    Ok(sender.send_request(req).await?)
}
