//! Authenticated loopback gateway. This mode deliberately exposes no
//! legacy workflow, job, asset or alternate inference routes.
use super::*;
use axum::http::{HeaderMap,HeaderValue};
use tokio::sync::oneshot;
const DOMAIN_HEADER:&str="x-qwen-auth-domain";
const REQUEST_ID:&str="x-qwen-request-id";

pub(super) async fn build(cfg:Config)->Result<Arc<Core>,Err>{
    if !cfg.authenticated_cache_domain||cfg.lan.is_some()||cfg.allowed_client.is_some()||cfg.audit_dir.is_some()||cfg.network_access!=crate::network_access::Access::Local{
        return Err(progress::invalid("authenticated gateway requires loopback-only mode without legacy audit"))
    }
    if cfg.port<1024||cfg.backend_port<1024||cfg.port==cfg.backend_port||
        cfg.gpu_queue.is_some_and(|q|!q.valid()){
        return Err(progress::invalid("invalid authenticated gateway configuration"))
    }
    let cache=cfg.cache_config.as_ref().ok_or_else(||progress::invalid("private control configuration required"))?;
    let raw:Value=serde_json::from_slice(&std::fs::read(cache)?)?;
    let secret=raw["secret"].as_str().filter(|s|s.len()>=32).ok_or_else(||progress::invalid("private control credential required"))?.to_owned();
    let lease=cfg.harness_lease_file.as_ref().ok_or_else(||progress::invalid("harness reservation required"))?;
    let identity=harness_reservation::identity(lease)?;
    let gpu_queue=cfg.gpu_queue.map(admission_queue::Queue::new);
    let core=Arc::new(Core{backend:format!("http://127.0.0.1:{}",cfg.backend_port),cfg,
        client:reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5)).pool_max_idle_per_host(0).build()?,
        assets:HashSet::new(),cache:None,gate:Arc::new(Mutex::new(())),ui_progress:std::sync::Mutex::new(UiProgress::new()),
        thermal:thermal::Governor::default(),cancel_secret:Some(secret),checkpoints:None,
        active_runs:checkpoint::ActiveRuns::default(),skill_gate:Arc::new(Mutex::new(())),audit:None,
        harness_lease_identity:Some(identity),gpu_queue});
    if !core.idle().await{return Err(progress::invalid("authenticated native backend not ready or identity mismatch"))}
    Ok(core)
}
fn bearer(headers:&HeaderMap)->Option<HeaderValue>{
    let all=headers.get_all(header::AUTHORIZATION);let mut it=all.iter();
    let value=it.next()?;let token=value.to_str().ok()?.strip_prefix("Bearer ")?;
    (it.next().is_none()&&token.len()==64&&token.bytes().all(|b|b.is_ascii_digit()||(b'a'..=b'f').contains(&b))).then(||value.clone())
}
fn request_id(headers:&HeaderMap)->Option<HeaderValue>{
    let all=headers.get_all(REQUEST_ID);let mut it=all.iter();let v=it.next()?;
    let id=v.to_str().ok()?;
    (it.next().is_none()&&id.len()==32&&id.bytes().all(|b|b.is_ascii_digit()||(b'a'..=b'f').contains(&b))).then(||v.clone())
}
fn upstream(core:&Core,method:Method,path:&str,auth:&HeaderValue)->reqwest::RequestBuilder{
    core.client.request(method,format!("{}{path}",core.backend))
        .header(header::AUTHORIZATION,auth.clone())
        .header(harness_reservation::GATEWAY_HEADER,core.cancel_secret.as_deref().expect("domain control configured"))
        .header(DOMAIN_HEADER,"v1")
}
async fn backend_matches(core:&Core)->bool{
    core.get("/v1/status").await.is_ok_and(|v|v["authenticated_cache_domain"]==true
        &&v["gateway_only_generation"]==true&&v["harness_reservation_identity"].as_str()==core.harness_lease_identity.as_deref())
}
async fn bounded_reply(mut r:reqwest::Response)->Http{
    let status=r.status();
    let mut data=Vec::new();
    loop{match r.chunk().await{
        Ok(Some(b)) if data.len().saturating_add(b.len())<=1024*1024=>data.extend_from_slice(&b),
        Ok(None)=>break,
        _=>return fail(StatusCode::BAD_GATEWAY,"Invalid native domain response")
    }}
    if serde_json::from_slice::<Value>(&data).is_err(){return fail(StatusCode::BAD_GATEWAY,"Invalid native domain response")}
    reply(status,Body::from(data),"application/json")
}
async fn allowed(core:&Core,auth:&HeaderValue)->Result<(),StatusCode>{
    if !backend_matches(core).await{return Err(StatusCode::SERVICE_UNAVAILABLE)}
    let r=upstream(core,Method::GET,"/v1/models",auth).timeout(Duration::from_secs(3)).send().await
        .map_err(|_|StatusCode::BAD_GATEWAY)?;
    if r.status()==StatusCode::OK{Ok(())}else if r.status()==StatusCode::UNAUTHORIZED||r.status()==StatusCode::FORBIDDEN{Err(StatusCode::UNAUTHORIZED)}
    else{Err(StatusCode::BAD_GATEWAY)}
}
fn domain_body(v:&Value)->bool{
    v.as_object().is_some_and(|o|!o.keys().any(|k|k.starts_with("_qwen")||k.starts_with("strata_")||k=="qwen_inputs"))
}

pub(super) async fn handle(app:App,req:Request<Body>)->Http{
    let core=app.core.clone();
    let method=req.method().clone();let path=req.uri().path().to_owned();
    if !app.local.is_loopback()||req.headers().contains_key(header::ORIGIN)||req.uri().query().is_some(){
        return fail(StatusCode::FORBIDDEN,"Private authenticated Gateway required")
    }
    let internal=matches!(path.as_str(),"/qwen/thermal"|"/qwen/thermal/events"|"/qwen/thermal/control"|"/qwen/memory/pause"|"/qwen/memory/resume");
    if internal{
        if !harness_reservation::internal_control(req.headers(),core.cancel_secret.as_deref()){
            return fail(StatusCode::FORBIDDEN,"Internal control denied")
        }
        return handle_authorized(app,req).await;
    }
    if matches!(path.as_str(),"/health"|"/status"|"/v1/status"|"/unload"|"/qwen-internal/cancel"){
        if !harness_reservation::internal_control(req.headers(),core.cancel_secret.as_deref()){
            return fail(StatusCode::FORBIDDEN,"Internal control denied")
        }
        if !matches!((&method,path.as_str()),(&Method::GET,"/health"|"/status"|"/v1/status")|(&Method::POST,"/unload"|"/qwen-internal/cancel")){
            return fail(StatusCode::NOT_FOUND,"Not found")
        }
        if !backend_matches(&core).await{return fail(StatusCode::SERVICE_UNAVAILABLE,"Native domain unavailable")}
        let r=core.client.request(method,format!("{}{}",core.backend,path))
            .header("X-Qwen-Thermal-Token",core.cancel_secret.as_deref().unwrap()).timeout(Duration::from_secs(10)).send().await;
        return match r{Ok(r)=>bounded_reply(r).await,Err(_)=>fail(StatusCode::BAD_GATEWAY,"Native control unavailable")};
    }
    let Some(auth)=bearer(req.headers()) else{return fail(StatusCode::UNAUTHORIZED,"User credential required")};
    if req.headers().contains_key(harness_reservation::GATEWAY_HEADER)||req.headers().contains_key("x-qwen-thermal-token")||
       req.headers().contains_key(harness_reservation::OWNER_HEADER)||req.headers().contains_key(DOMAIN_HEADER){
        return fail(StatusCode::FORBIDDEN,"Caller cannot supply internal authorization")
    }
    let generation=method==Method::POST&&path==CHAT;
    let count=method==Method::POST&&path=="/qwen-domain/count_tokens";
    let cancel=method==Method::POST&&path=="/qwen-domain/cancel";
    let read=method==Method::GET&&matches!(path.as_str(),"/v1/models"|"/qwen-domain/status");
    if !(generation||count||cancel||read){return fail(StatusCode::NOT_FOUND,"Not found")}
    if let Err(status)=allowed(&core,&auth).await{return fail(status,"Native domain authentication unavailable or denied")}
    let id=if cancel{match request_id(req.headers()){Some(v)=>Some(v),None=>return fail(StatusCode::BAD_REQUEST,"Request ID required")}}else{None};
    let mut builder=upstream(&core,method,&path,&auth);
    if let Some(id)=id{builder=builder.header(REQUEST_ID,id);}
    if generation||count{
        if !req.headers().get(header::CONTENT_TYPE).and_then(|v|v.to_str().ok()).is_some_and(|s|s.split(';').next().is_some_and(|v|v.trim().eq_ignore_ascii_case("application/json"))){
            return fail(StatusCode::UNSUPPORTED_MEDIA_TYPE,"JSON required")
        }
        let body=match tokio::time::timeout(Duration::from_secs(30),to_bytes(req.into_body(),MAX_BODY)).await{
            Ok(Ok(b))=>match serde_json::from_slice::<Value>(&b){Ok(v) if domain_body(&v)=>v,_=>return fail(StatusCode::BAD_REQUEST,"Invalid domain body")},
            _=>return fail(StatusCode::BAD_REQUEST,"Invalid domain body")
        };
        builder=builder.json(&body);
        if generation{
            let empty=HeaderMap::new();
            let guard=match core.acquire_gpu(&empty,true,true).await{
                Ok(g)=>g,Err((status,msg))=>return fail(status,msg)
            };
            if let Err((status,msg))=core.admit_locked(&empty,true).await{return fail(status,msg)}
            return generate(core,builder,guard).await;
        }
    }
    let r=builder.timeout(Duration::from_secs(10)).send().await;
    match r{Ok(r)=>bounded_reply(r).await,Err(_)=>fail(StatusCode::BAD_GATEWAY,"Native domain unavailable")}
}

type Chunk=Result<Bytes,std::io::Error>;
struct Head {status:StatusCode,ct:String,id:Option<HeaderValue>}

async fn generate(core:Arc<Core>,builder:reqwest::RequestBuilder,guard:OwnedMutexGuard<()>)->Http{
    let (head,ready)=oneshot::channel::<Head>();
    let (tx,rx)=mpsc::channel::<Chunk>(32);
    // The worker owns the GPU guard even if the caller drops the response
    // before headers arrive or mid-stream. Native drain is verified before
    // releasing the gateway gate; a subsequent admission also checks it.
    tokio::spawn(async move{
        let _guard=guard;
        let mut head=Some(head);
        let mut sent_sse=false;
        let result=async{
            let r=tokio::select!{
                biased;
                _=tx.closed()=>return Err(()),
                _=core.interruption()=>return Err(()),
                r=builder.send()=>r.map_err(|_|())?
            };
            let status=r.status();
            let ct=r.headers().get(header::CONTENT_TYPE).and_then(|v|v.to_str().ok()).unwrap_or("").to_owned();
            let sse=ct.starts_with("text/event-stream");
            if !sse&&!ct.starts_with("application/json"){return Err(())}
            let id=request_id(r.headers());
            if status.is_success()&&id.is_none(){return Err(())}
            let mut response_head=Some(Head{status,ct,id});
            if sse{
                if head.take().unwrap().send(response_head.take().unwrap()).is_err(){return Err(())}
                sent_sse=true;
            }
            let mut chunks=r.bytes_stream();
            let mut frames=progress::RawFrames::default();
            let mut terminal=false;
            let mut total=0usize;
            let mut buffer=Vec::new();
            loop{
                let next=tokio::select!{
                    biased;
                    _=tx.closed()=>return Err(()),
                    _=core.interruption()=>return Err(()),
                    n=chunks.next()=>n
                };
                let Some(b)=next else{break};let b=b.map_err(|_|())?;
                total=total.checked_add(b.len()).ok_or(())?;
                if total>16*1024*1024{return Err(())}
                if !sse{buffer.extend_from_slice(&b);continue}
                let pieces=frames.push(&b).map_err(|_|())?;
                for part in pieces{
                    if terminal{return Err(())}
                    if sse{terminal=progress::terminal(&part,native_wire::Dialect::Chat);}
                    tokio::select!{
                        biased;
                        _=core.interruption()=>return Err(()),
                        v=tx.send(Ok(part))=>v.map_err(|_|())?
                    }
                }
                if terminal{break}
            }
            if sse&&(!terminal||!frames.empty()){return Err(())}
            if !sse{
                if serde_json::from_slice::<Value>(&buffer).is_err(){return Err(())}
                if head.take().unwrap().send(response_head.take().unwrap()).is_err(){return Err(())}
                tx.send(Ok(Bytes::from(buffer))).await.map_err(|_|())?;
            }
            Ok(())
        }.await;
        if result.is_err(){
            core.cancel_backend().await;
            if sent_sse{
                let _=tx.try_send(Ok(progress::stream_failure(native_wire::Dialect::Chat,"Authenticated native response interrupted")));
            }
        }
        drop(head);
        core.wait_idle().await;
    });
    match ready.await{
        Ok(h)=>{
            let mut out=reply(h.status,Body::from_stream(ReceiverStream::new(rx)),&h.ct);
            if let Some(id)=h.id{out.headers_mut().insert(REQUEST_ID,id);}
            out
        }
        Err(_)=>fail(StatusCode::BAD_GATEWAY,"Native domain inference unavailable")
    }
}
