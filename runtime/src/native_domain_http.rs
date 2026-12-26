//! Opt-in, private authenticated native HTTP adapter. This route set
//! replaces (never supplements) the legacy native listener when selected.
//! The surrounding Gateway must authenticate protected external transport,
//! own thermal/memory admission, and strip internal credentials from users.
use super::*;
use crate::{cache::{self,domain::{Credentials,DomainRuntime,Principal}},harness_reservation as reservation};
use axum::http::{HeaderMap,header};
use std::{path::PathBuf,sync::atomic::{AtomicBool,AtomicU64,Ordering}};
use uuid::Uuid;

const REQUEST_ID:&str="x-qwen-request-id";
const MAX_OUTPUT:u32=4096;
const MAX_BODY:usize=8*1024*1024;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    enabled:bool,
    credentials:Vec<(String,String)>,
    max_total_bytes:u64,
    max_total_entries:usize,
    max_snapshot_tokens:usize,
}
struct Active {owner:Principal,id:String,cancel:Arc<AtomicBool>}
struct DomainApp {
    credentials:Credentials,
    runtime:Mutex<DomainRuntime>,
    tok:Arc<Tok>,
    secret:String,
    lease:PathBuf,
    lease_identity:String,
    port:u16,
    context:usize,
    idle_unload:Duration,
    gate:Arc<Gate<()>>,
    active:Mutex<Option<Active>>,
    loaded:AtomicBool,
    closing:AtomicBool,
    requests:AtomicU64,
    last:Mutex<Instant>,
}
impl DomainApp {
    fn build(cfg:Value,base:cache::Config,tok:Arc<Tok>,port:u16)->Result<Arc<Self>,Err>{
        let settings:Settings=serde_json::from_value(cfg["authenticated_cache_domain"].clone())
            .map_err(|_|invalid("invalid authenticated cache settings"))?;
        if !settings.enabled||cfg["gateway_only_generation"]!=true{
            return Err(invalid("authenticated cache requires explicit private Gateway mode"))
        }
        let lease=reservation::configured(&cfg["harness_lease_file"])?
            .ok_or_else(||invalid("authenticated cache requires harness reservation"))?;
        let lease_identity=reservation::identity(&lease)?;
        let credentials=Credentials::new(&settings.credentials)?;
        let secret=base.secret.clone();
        let context=crate::hardware_profile::context(&cfg)?;
        let idle_unload=crate::hardware_profile::idle(&cfg)?;
        let runtime=DomainRuntime::new(credentials.clone(),base,settings.max_snapshot_tokens,cfg,
            settings.max_total_bytes,settings.max_total_entries)?;
        Ok(Arc::new(Self{credentials,runtime:Mutex::new(runtime),tok,secret,lease,lease_identity,
            port,context,idle_unload,gate:Arc::new(Gate::new(())),active:Mutex::new(None),loaded:AtomicBool::new(false),closing:AtomicBool::new(false),
            requests:AtomicU64::new(0),last:Mutex::new(Instant::now())}))
    }
    fn free(&self)->bool{
        // A harness reservation always wins, even with a private Gateway
        // credential. The isolated domain is not the harness owner.
        !self.closing.load(Ordering::SeqCst)&&reservation::gateway(Some(&self.lease),&HeaderMap::new(),false)
    }
    fn trusted_target(&self,h:&HeaderMap)->bool{
        let all=h.get_all(header::HOST);
        let mut values=all.iter();
        let Some(host)=values.next().and_then(|v|v.to_str().ok()) else{return false};
        if values.next().is_some(){return false}
        (host==format!("127.0.0.1:{}",self.port)||host==format!("localhost:{}",self.port))
            && !h.contains_key(header::ORIGIN)
            && !h.get("sec-fetch-site").is_some_and(|v|v=="cross-site")
    }
    fn authorize(&self,h:&HeaderMap)->Result<Principal,StatusCode>{
        if !reservation::private_gateway(h,&self.secret){return Err(StatusCode::FORBIDDEN)}
        self.credentials.authenticate(h).map_err(|_|StatusCode::UNAUTHORIZED)
    }
    fn cancel_active(&self,owner:Option<Principal>,id:Option<&str>)->bool{
        let Ok(active)=self.active.lock() else{return false};
        if let Some(a)=active.as_ref().filter(|a|
            owner.is_none_or(|p|p==a.owner)&&id.is_none_or(|id|id==a.id)){
            a.cancel.store(true,Ordering::SeqCst);true
        }else{false}
    }
    fn retire(&self)->Result<(),Err>{
        let mut runtime=self.runtime.lock().map_err(|_|invalid("domain runtime unavailable"))?;
        let result=runtime.retire();
        self.loaded.store(runtime.loaded(),Ordering::SeqCst);
        result?;
        if runtime.loaded(){return Err(invalid("native retirement unconfirmed"))}
        Ok(())
    }
}
struct Admission {
    app:Arc<DomainApp>,
    id:String,
    _gate:tokio::sync::OwnedMutexGuard<()>,
}
impl Drop for Admission{
    fn drop(&mut self){
        if let Ok(mut a)=self.app.active.lock(){
            if a.as_ref().is_some_and(|a|a.id==self.id){*a=None}
        }
        if let Ok(mut t)=self.app.last.lock(){*t=Instant::now()}
    }
}

fn clean_body(v:&Value)->bool{
    v.as_object().is_some_and(|o|!o.keys().any(|k|
        k.starts_with("_qwen")||k.starts_with("strata_")||k=="qwen_inputs"))
}
fn single_request_id(h:&HeaderMap)->Option<&str>{
    let all=h.get_all(REQUEST_ID);let mut values=all.iter();
    let id=values.next()?.to_str().ok()?;
    (values.next().is_none()&&id.len()==32&&id.bytes().all(|c|c.is_ascii_digit()||(b'a'..=b'f').contains(&c))).then_some(id)
}
fn request_error(status:StatusCode)->Http{fail(status,"Authenticated native request denied")}

fn execute(app:Arc<DomainApp>,admission:Admission,headers:HeaderMap,body:Value,j:Job,
           cancelled:Arc<AtomicBool>,tx:mpsc::Sender<Output>){
    // Guard remains held even after an HTTP disconnect, until the native
    // operation and any required retirement have finished.
    let cancel=||cancelled.load(Ordering::SeqCst)||tx.is_closed()||!app.free();
    let result=(||->Result<Value,Err>{
        let mut runtime=app.runtime.lock().map_err(|_|invalid("domain runtime unavailable"))?;
        let result=std::panic::catch_unwind(std::panic::AssertUnwindSafe(||->Result<Value,Err>{
            if cancel(){return Err(invalid("request cancelled"))}
            tx.blocking_send(Output::Ready(j.ids.len())).map_err(|_|invalid("request cancelled"))?;
            let obs=runtime.cache_prompt(&headers,&body,&admission.id,&j.ids,&cancel,|ev|{
                if matches!(ev,Event::Token(_)){return Err(invalid("unexpected cache prefill token"))}
                Ok(())
            })?;
            let turn=j.ids.iter().rposition(|id|Some(*id)==app.tok.id("<|im_start|>"));
            let mut dec=Decode{reason:j.thinking,pending:vec![],reason_n:0,buffer:None,tool_offsets:vec![],tools:false};
            let d=runtime.gen(&headers,&j.ids,j.max,&j.keys,turn,&cancel,|ev|{
                if let Event::Token(id)=ev{dec.push(&app.tok,id,&tx)?}
                Ok(())
            })?;
            dec.flush(&tx,true)?;
            if cancel()||!matches!(d.finish.as_str(),"stop"|"length")||d.sampling_trace.is_some(){
                return Err(invalid("native domain terminal rejected"))
            }
            let reused=d.reused.min(d.prompt);
            Ok(json!({"finish":d.finish,"tool_calls":[],"prefill_only":false,
                "usage":{"prompt_tokens":d.prompt,"completion_tokens":d.generated,"total_tokens":d.prompt+d.generated,
                         "prompt_tokens_details":{"cached_tokens":reused},"completion_tokens_details":{"reasoning_tokens":dec.reason_n}},
                "timings":{"cache_n":reused,"prompt_n":d.prompt-reused,"prompt_ms":d.prompt_ms,
                           "prompt_per_second":(d.prompt-reused) as f64*1000./d.prompt_ms.max(0.001),
                           "predicted_n":d.generated,"predicted_ms":d.decode_ms,"predicted_per_second":d.generated as f64*1000./d.decode_ms.max(0.001),
                           "ssd_cache":obs}}))
        })).unwrap_or_else(|_|Err(invalid("native domain operation failed")));
        // Only retire the authenticated owner's state. Never destroy
        // another warm owner's engine because of a rejected request.
        let result=if result.is_err(){runtime.retire_owner(&headers).and(result)}else{result};
        app.loaded.store(runtime.loaded(),Ordering::SeqCst);
        result
    })();
    drop(admission);
    match result{
        Ok(v)=>{let _=tx.blocking_send(Output::Done(v));}
        Err(_)=>{let _=tx.blocking_send(Output::Error("Authenticated native inference failed or cancelled"));}
    }
}

async fn handle(State(app):State<Arc<DomainApp>>,req:Request<Body>)->Http{
    if !app.trusted_target(req.headers())||req.uri().query().is_some(){return request_error(StatusCode::FORBIDDEN)}
    let method=req.method().clone();let path=req.uri().path().to_owned();
    // Existing thermal/maintenance actions remain a service-only boundary.
    // A user Bearer or even a private forwarding token alone is insufficient.
    if matches!(path.as_str(),"/health"|"/status"|"/v1/status"|"/unload"|"/qwen-internal/cancel"){
        if !reservation::internal_control(req.headers(),Some(&app.secret)){return request_error(StatusCode::FORBIDDEN)}
        return match (method,path.as_str()){
            (Method::GET,"/health")=>json_response(StatusCode::OK,json!({"status":"ok","service":"strata","native_backend":true,
                "native_text_only":true,"authenticated_cache_domain":true,"gateway_only_generation":true,
                "loaded":app.loaded.load(Ordering::SeqCst),"model":BASE,"max_context":app.context,"api_key":true})),
            (Method::GET,"/status"|"/v1/status")=>json_response(StatusCode::OK,json!({
                "activity":{"in_flight":u8::from(app.gate.try_lock().is_err()),"requests":app.requests.load(Ordering::SeqCst)},
                "loaded":app.loaded.load(Ordering::SeqCst),"harness_reservation_identity":app.lease_identity,
                "gateway_only_generation":true,"authenticated_cache_domain":true})),
            (Method::POST,"/qwen-internal/cancel")=>json_response(StatusCode::OK,json!({"cancel_requested":app.cancel_active(None,None)})),
            (Method::POST,"/unload")=>{
                let Ok(gate)=app.gate.clone().try_lock_owned() else{return fail(StatusCode::TOO_MANY_REQUESTS,"Native backend busy")};
                let a=app.clone();
                match tokio::task::spawn_blocking(move||{let _gate=gate;a.retire()}).await{
                    Ok(Ok(()))=>json_response(StatusCode::OK,json!({"status":"unloaded"})),
                    _=>fail(StatusCode::BAD_GATEWAY,"Native retirement unconfirmed")
                }
            },
            _=>fail(StatusCode::NOT_FOUND,"Not found")
        }
    }
    let owner=match app.authorize(req.headers()){Ok(p)=>p,Err(e)=>return request_error(e)};
    match (method.clone(),path.as_str()){
        (Method::GET,"/qwen-domain/status")=>{
            let Ok(active)=app.active.lock() else{return fail(StatusCode::SERVICE_UNAVAILABLE,"Domain unavailable")};
            let own=active.as_ref().filter(|a|a.owner==owner);
            return json_response(StatusCode::OK,match own{Some(a)=>json!({"active":true,"request_id":a.id}),None=>json!({"active":false})})
        },
        (Method::POST,"/qwen-domain/cancel")=>{
            let Some(id)=single_request_id(req.headers()) else{return fail(StatusCode::BAD_REQUEST,"Request ID required")};
            return if app.cancel_active(Some(owner),Some(id)){json_response(StatusCode::OK,json!({"cancel_requested":true}))}
                else{fail(StatusCode::NOT_FOUND,"Request not found")}
        },
        (Method::GET,"/v1/models")=>return json_response(StatusCode::OK,json!({"object":"list","data":[{"id":BASE,"object":"model","context_length":app.context}]})),
        (Method::POST,"/v1/chat/completions"|"/qwen-domain/count_tokens")=>{},
        _=>return fail(StatusCode::NOT_FOUND,"Not found")
    }
    let count=path=="/qwen-domain/count_tokens";
    let Ok(gate)=app.gate.clone().try_lock_owned() else{return fail(StatusCode::TOO_MANY_REQUESTS,"Native backend busy")};
    if !count&&!app.free(){return fail(StatusCode::TOO_MANY_REQUESTS,"GPU reserved by the local harness")}
    // Keep only the credential consumed by DomainRuntime. Never forward
    // trusted service tokens or arbitrary inbound headers to the engine.
    let mut headers=HeaderMap::new();
    if let Some(value)=req.headers().get(header::AUTHORIZATION){headers.insert(header::AUTHORIZATION,value.clone());}
    let body=match tokio::time::timeout(Duration::from_secs(30),to_bytes(req.into_body(),MAX_BODY)).await{
        Ok(Ok(b))=>match serde_json::from_slice::<Value>(&b){Ok(v) if clean_body(&v)=>v,_=>return fail(StatusCode::BAD_REQUEST,"Invalid domain body")},
        _=>return fail(StatusCode::BAD_REQUEST,"Invalid domain body")
    };
    if !count{
        let a=body.get("max_tokens");let b=body.get("max_completion_tokens");
        if a.zip(b).is_some_and(|(a,b)|a!=b)||
            a.or(b).and_then(Value::as_u64).is_none_or(|n|n==0||n>MAX_OUTPUT as u64){
            return fail(StatusCode::BAD_REQUEST,"Explicit bounded output required (maximum 4096 tokens)")
        }
    }
    let tok=app.tok.clone();let input=body.clone();
    let context=app.context;
    let j=match tokio::task::spawn_blocking(move||prepare(&tok,Dialect::Chat,input,false,false,false,context)).await{
        Ok(Ok(j)) if !j.prefill&&!j.continuation&&!j.inline&&!j.advanced&&!j.language_ko&&j.images.empty()&&matches!(j.mode,Mode::Text)=>j,
        _=>return fail(StatusCode::BAD_REQUEST,"Authenticated domain supports ordinary text chat only")
    };
    if count{return json_response(StatusCode::OK,json!({"input_tokens":j.ids.len()}))}
    if !(1..=MAX_OUTPUT).contains(&j.max){return fail(StatusCode::BAD_REQUEST,"Explicit bounded output required (maximum 4096 tokens)")}
    if !app.free(){return fail(StatusCode::TOO_MANY_REQUESTS,"GPU reserved by the local harness")}
    let id=Uuid::new_v4().simple().to_string();
    let cancelled=Arc::new(AtomicBool::new(false));
    {
        let Ok(mut active)=app.active.lock() else{return fail(StatusCode::SERVICE_UNAVAILABLE,"Domain unavailable")};
        if active.is_some(){return fail(StatusCode::SERVICE_UNAVAILABLE,"Domain admission unavailable")}
        *active=Some(Active{owner,id:id.clone(),cancel:cancelled.clone()});
    }
    app.requests.fetch_add(1,Ordering::SeqCst);
    let admission=Admission{app:app.clone(),id:id.clone(),_gate:gate};
    let w=Wire::new(Dialect::Chat,j.model.clone(),j.ids.len());
    let stream=j.stream;let usage=j.usage;let ping=j.ping;
    // Decode can emit a boundary and a delta per token. With bounded
    // output, this channel is large enough to finish even if a connected
    // streaming client stalls, without blocking cancellation retirement.
    let (tx,rx)=mpsc::channel(j.max as usize*2+8);
    tokio::task::spawn_blocking(move||execute(app,admission,headers,body,j,cancelled,tx));
    let mut out=render(w,stream,usage,ping,Dialect::Chat,rx).await;
    out.headers_mut().insert(REQUEST_ID,id.parse().unwrap());
    out
}

pub(super) async fn serve(cfg:Value,cache_path:&Path)->Result<(),Err>{
    let port=cfg["port"].as_u64().filter(|p|*p>=1024&&*p<=65535).ok_or_else(||invalid("invalid port"))? as u16;
    // Same native listener as legacy mode. This is a replacement, not a
    // second concurrent GPU service. No LAN binding or fallback router.
    let listener=tokio::net::TcpListener::bind(("127.0.0.1",port)).await?;
    let base=Snapshots::open(cache_path)?.cfg;
    let tok=Arc::new(Tok::load(Path::new(cfg["tokenizer"].as_str().ok_or_else(||invalid("missing tokenizer"))?))?);
    let app=DomainApp::build(cfg,base,tok,port)?;
    let idle=app.clone();
    let task=tokio::spawn(async move{
        loop{
            tokio::time::sleep(Duration::from_secs(2)).await;
            if let Ok(gate)=idle.gate.clone().try_lock_owned(){
                if idle.loaded.load(Ordering::SeqCst)&&(!idle.free()||idle.last.lock().map_or(true,|t|t.elapsed()>=idle.idle_unload)){
                    let a=idle.clone();
                    let _=tokio::task::spawn_blocking(move||{let _gate=gate;a.retire()}).await;
                }
            }
        }
    });
    println!("Authenticated native backend on loopback; private Gateway required");
    let result=axum::serve(listener,Router::new().fallback(handle).with_state(app.clone()))
        .with_graceful_shutdown({let app=app.clone();async move{
            let _=tokio::signal::ctrl_c().await;app.closing.store(true,Ordering::SeqCst);app.cancel_active(None,None);
        }}).await;
    task.abort();
    let gate=app.gate.clone().lock_owned().await;
    let retired=tokio::task::spawn_blocking(move||{let _gate=gate;app.retire()}).await?;
    result?;retired
}

#[cfg(test)]
mod tests{
    use super::*;
    use reqwest::{Client,RequestBuilder};
    const PRIVATE:&str="x-qwen-gateway-token";
    const CONTROL:&str="x-qwen-thermal-token";
    const PATH:&str="/v1/chat/completions";
    struct Root(PathBuf);
    impl Root{
        fn new()->Self{
            let p=std::env::temp_dir().join(format!("qwen-domain-http-{}",Uuid::new_v4()));
            fs::create_dir(&p).unwrap();Self(p)
        }
    }
    impl Drop for Root{fn drop(&mut self){let _=fs::remove_dir_all(&self.0);}}
    fn digest(v:&str)->String{
        use sha2::{Sha256,Digest};
        format!("{:x}",Sha256::digest(v.as_bytes()))
    }
    fn auth(r:RequestBuilder,owner:char)->RequestBuilder{
        r.header(PRIVATE,"s".repeat(64)).bearer_auth(owner.to_string().repeat(64))
    }
    fn body()->Value{
        json!({"model":BASE,"messages":[{"role":"user","content":"Synthetic HTTP cache boundary."}],
            "reasoning_effort":"off","max_tokens":8,"temperature":0})
    }
    fn config(root:&Root,port:u16)->Value{
        json!({"exe":std::env::var("QWEN_TEST_NATIVE_DOMAIN_STUB").expect("build fixture"),
            "cwd":root.0,"log":root.0.join("native.log"),"args":["--synthetic-delay-ms=400"],
            "port":port,"gateway_only_generation":true,"harness_lease_file":root.0.join("harness-live.lock"),
            "authenticated_cache_domain":{"enabled":true,"credentials":[
                ["00000000-0000-4000-8000-000000000001",digest(&"1".repeat(64))],
                ["00000000-0000-4000-8000-000000000002",digest(&"2".repeat(64))]],
                "max_total_bytes":8*1048576,"max_total_entries":8,"max_snapshot_tokens":8192}})
    }
    fn base(root:&Root)->cache::Config{
        cache::Config{directory:root.0.clone(),secret:"s".repeat(64),fingerprint:"f".repeat(64),
            min_tokens:4096,max_entry_bytes:1048576,disk_reserve_bytes:1,max_bytes:3*1048576,max_entries:3,ttl_seconds:60}
    }
    async fn complete(c:&Client,url:&str,b:&Value,owner:char)->Value{
        let r=auth(c.post(format!("{url}{PATH}")),owner).json(b).send().await.unwrap();
        let status=r.status();let v:Value=r.json().await.unwrap();
        assert_eq!(status,StatusCode::OK,"synthetic completion failed: {v}");
        assert!(v["choices"][0]["message"]["content"].is_string());v
    }
    async fn idle(c:&Client,url:&str){
        for _ in 0..80{
            let v:Value=c.get(format!("{url}/v1/status")).header(CONTROL,"s".repeat(64))
                .send().await.unwrap().json().await.unwrap();
            if v["activity"]["in_flight"]==0{return}
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("synthetic native operation did not drain");
    }

    #[test]
    fn internal_metadata_and_cancel_id_are_strict(){
        assert!(clean_body(&body()));
        for key in ["_qwen_cache","_qwen_principal","strata_pin","strata_prefix","qwen_inputs"]{
            let mut b=body();b[key]=Value::Null;assert!(!clean_body(&b),"{key}");
        }
        let mut h=HeaderMap::new();
        assert!(single_request_id(&h).is_none());
        h.insert(REQUEST_ID,"a".repeat(32).parse().unwrap());
        assert_eq!(single_request_id(&h),Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"));
        h.append(REQUEST_ID,"b".repeat(32).parse().unwrap());
        assert!(single_request_id(&h).is_none());
    }

    #[tokio::test(flavor="multi_thread",worker_threads=4)]
    #[ignore="requires actual tokenizer pack and explicitly built synthetic engine"]
    async fn authenticated_http_routes_isolate_cache_cancel_and_control(){
        let root=Root::new();
        let listener=tokio::net::TcpListener::bind(("127.0.0.1",0)).await.unwrap();
        let port=listener.local_addr().unwrap().port();
        let url=format!("http://127.0.0.1:{port}");
        let tok=Arc::new(Tok::load(Path::new(&std::env::var("QWEN_TEST_TOKENIZER_PACK").expect("tokenizer fixture"))).unwrap());
        let mut cfg=config(&root,port);
        cfg["args"].as_array_mut().unwrap().extend([json!("--max-context"),json!("16384")]);
        let mut invalid_cfg=cfg.clone();invalid_cfg["gateway_only_generation"]=json!(false);
        assert!(DomainApp::build(invalid_cfg,base(&root),tok.clone(),port).is_err());
        let mut invalid_cfg=cfg.clone();invalid_cfg["authenticated_cache_domain"]=Value::Null;
        assert!(DomainApp::build(invalid_cfg,base(&root),tok.clone(),port).is_err());
        let app=DomainApp::build(cfg,base(&root),tok,port).unwrap();
        let (stop,wait)=tokio::sync::oneshot::channel::<()>();
        let router=Router::new().fallback(handle).with_state(app.clone());
        let server=tokio::spawn(async move{axum::serve(listener,router).with_graceful_shutdown(async{let _=wait.await;}).await.unwrap()});
        let c=Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15)).build().unwrap();
        let post=||c.post(format!("{url}{PATH}")).json(&body());
        let health:Value=c.get(format!("{url}/health")).header(CONTROL,"s".repeat(64)).send().await.unwrap().json().await.unwrap();
        assert_eq!(health["max_context"],16384);
        let models:Value=auth(c.get(format!("{url}/v1/models")),'1').send().await.unwrap().json().await.unwrap();
        assert_eq!(models["data"][0]["context_length"],16384);
        let mut overflow=body();overflow["messages"][0]["content"]=json!(" alpha beta gamma delta".repeat(5000));
        assert_eq!(auth(c.post(format!("{url}/qwen-domain/count_tokens")),'1').json(&overflow).send().await.unwrap().status(),400);

        assert_eq!(post().send().await.unwrap().status(),403);
        assert_eq!(post().bearer_auth("1".repeat(64)).send().await.unwrap().status(),403);
        assert_eq!(post().header(PRIVATE,"s".repeat(64)).send().await.unwrap().status(),401);
        assert_eq!(post().header(PRIVATE,"s".repeat(64)).header("X-Qwen-User-Id","00000000-0000-4000-8000-000000000001").send().await.unwrap().status(),401);
        assert_eq!(auth(post(),'3').send().await.unwrap().status(),401);
        assert_eq!(auth(post(),'1').header(header::AUTHORIZATION,format!("Bearer {}","2".repeat(64))).send().await.unwrap().status(),401);
        assert_eq!(auth(post(),'1').header(PRIVATE,"s".repeat(64)).send().await.unwrap().status(),403);
        assert_eq!(auth(post(),'1').header(header::ORIGIN,"https://untrusted.invalid").send().await.unwrap().status(),403);
        for p in ["/unload","/qwen-internal/cancel"]{
            assert_eq!(auth(c.post(format!("{url}{p}")),'1').send().await.unwrap().status(),403);
        }
        for p in ["/status","/health","/v1/status"]{
            assert_eq!(auth(c.get(format!("{url}{p}")),'1').send().await.unwrap().status(),403);
        }
        for p in ["/v1/messages","/v1/responses","/completion","/qwen-internal/save","/qwen-internal/restore"]{
            assert_eq!(auth(c.post(format!("{url}{p}")),'1').json(&body()).send().await.unwrap().status(),404);
        }
        let mut forged=body();forged["_qwen_cache"]=json!({"restore":["a".repeat(64)]});
        assert_eq!(auth(c.post(format!("{url}{PATH}")),'1').json(&forged).send().await.unwrap().status(),400);
        let mut missing_cap=body();missing_cap.as_object_mut().unwrap().remove("max_tokens");
        assert_eq!(auth(c.post(format!("{url}{PATH}")),'1').json(&missing_cap).send().await.unwrap().status(),400);
        let count:Value=auth(c.post(format!("{url}/qwen-domain/count_tokens")),'1').json(&body()).send().await.unwrap().json().await.unwrap();
        let prompt=count["input_tokens"].as_u64().unwrap();assert!(prompt>0);
        assert!(!root.0.join("native.log").exists(),"invalid/count-only calls must not start a process");

        let a=complete(&c,&url,&body(),'1').await;
        assert_eq!(a["usage"]["prompt_tokens_details"]["cached_tokens"],0);
        let a=complete(&c,&url,&body(),'1').await;
        assert_eq!(a["usage"]["prompt_tokens_details"]["cached_tokens"],prompt-1);
        let mut label=body();label["user"]=json!("00000000-0000-4000-8000-000000000001");
        let b=complete(&c,&url,&label,'2').await;
        assert_eq!(b["usage"]["prompt_tokens_details"]["cached_tokens"],0);
        let b=complete(&c,&url,&label,'2').await;
        assert_eq!(b["usage"]["prompt_tokens_details"]["cached_tokens"],prompt-1);

        // Real HTTP streaming lifecycle. The synthetic engine delays output
        // after RESUME, so another authenticated request sees the active gate.
        let mut streaming=body();streaming["stream"]=json!(true);
        let stream=auth(c.post(format!("{url}{PATH}")),'1').json(&streaming).send().await.unwrap();
        assert_eq!(stream.status(),200);
        let id=stream.headers().get(REQUEST_ID).unwrap().to_str().unwrap().to_owned();
        let own:Value=auth(c.get(format!("{url}/qwen-domain/status")),'1').send().await.unwrap().json().await.unwrap();
        assert_eq!(own,json!({"active":true,"request_id":id}));
        let other:Value=auth(c.get(format!("{url}/qwen-domain/status")),'2').send().await.unwrap().json().await.unwrap();
        assert_eq!(other,json!({"active":false}));
        assert_eq!(auth(post(),'2').send().await.unwrap().status(),429);
        let cancel=||c.post(format!("{url}/qwen-domain/cancel")).header(REQUEST_ID,&id);
        assert_eq!(auth(cancel(),'2').send().await.unwrap().status(),404);
        assert_eq!(auth(cancel(),'1').send().await.unwrap().status(),200);
        let frames=stream.text().await.unwrap();
        assert!(frames.contains("Authenticated native inference failed or cancelled"));
        assert!(frames.contains("data: [DONE]"));
        idle(&c,&url).await;
        let a=complete(&c,&url,&body(),'1').await;
        assert_eq!(a["usage"]["prompt_tokens_details"]["cached_tokens"],0);
        assert_eq!(auth(cancel(),'1').send().await.unwrap().status(),404);
        let response=auth(c.post(format!("{url}{PATH}")),'1').json(&streaming).send().await.unwrap();
        assert_eq!(response.status(),200);
        let frames=response.text().await.unwrap();
        assert!(frames.contains("data: [DONE]")&&frames.contains("\"finish_reason\":\"stop\""));
        assert!(!frames.contains("Authenticated native inference failed"));
        let response=auth(c.post(format!("{url}{PATH}")),'2').json(&streaming).send().await.unwrap();
        let stopped:Value=c.post(format!("{url}/qwen-internal/cancel")).header(CONTROL,"s".repeat(64)).send().await.unwrap().json().await.unwrap();
        assert_eq!(stopped["cancel_requested"],true);
        assert!(response.text().await.unwrap().contains("Authenticated native inference failed or cancelled"));
        idle(&c,&url).await;

        // Scoped disk round trip: real renderer and native SAVE/RESTORE
        // adapter, with deterministic synthetic child instead of a model.
        let mut long=body();long["messages"][0]["content"]=json!(" alpha beta gamma delta".repeat(1500));
        let count:Value=auth(c.post(format!("{url}/qwen-domain/count_tokens")),'1').json(&long).send().await.unwrap().json().await.unwrap();
        assert!(count["input_tokens"].as_u64().unwrap()>4096);
        let a=complete(&c,&url,&long,'1').await;
        assert_eq!(a["timings"]["ssd_cache"]["action"],"saved");
        let b=complete(&c,&url,&long,'2').await;
        assert_eq!(b["timings"]["ssd_cache"]["action"],"saved");
        let a=complete(&c,&url,&long,'1').await;
        assert_eq!(a["timings"]["ssd_cache"]["action"],"restored");

        // A held harness reservation cannot be bypassed by service auth.
        fs::write(root.0.join("harness-live.lock"),"synthetic-harness-owner-0123456789abcdef").unwrap();
        assert_eq!(auth(post(),'1').send().await.unwrap().status(),429);
        assert_eq!(c.post(format!("{url}/unload")).header(CONTROL,"s".repeat(64)).send().await.unwrap().status(),200);
        let v:Value=c.get(format!("{url}/v1/status")).header(CONTROL,"s".repeat(64)).send().await.unwrap().json().await.unwrap();
        assert_eq!(v["loaded"],false);assert_eq!(v["activity"]["in_flight"],0);
        fs::remove_file(root.0.join("harness-live.lock")).unwrap();
        stop.send(()).unwrap();server.await.unwrap();
        drop(app);
        assert!(!root.0.join(".tenant-v1.writer").exists());
        println!("synthetic HTTP domain: double authentication, no alternate routes, scoped RAM/SSD, owner-only status/cancel, busy gate, reservation and operator control");
    }

    #[tokio::test(flavor="multi_thread",worker_threads=4)]
    #[ignore="requires actual tokenizer pack and explicitly built synthetic engine"]
    async fn gateway_and_native_auth_share_fifo_and_owner_boundary(){
        let root=Root::new();
        let native_listener=tokio::net::TcpListener::bind(("127.0.0.1",0)).await.unwrap();
        let native_port=native_listener.local_addr().unwrap().port();
        let gateway_listener=tokio::net::TcpListener::bind(("127.0.0.1",0)).await.unwrap();
        let gateway_port=gateway_listener.local_addr().unwrap().port();
        let url=format!("http://127.0.0.1:{gateway_port}");
        let tok=Arc::new(Tok::load(Path::new(&std::env::var("QWEN_TEST_TOKENIZER_PACK").expect("tokenizer fixture"))).unwrap());
        let app=DomainApp::build(config(&root,native_port),base(&root),tok,native_port).unwrap();
        let (native_stop,native_wait)=tokio::sync::oneshot::channel::<()>();
        let router=Router::new().fallback(handle).with_state(app.clone());
        let native_server=tokio::spawn(async move{axum::serve(native_listener,router)
            .with_graceful_shutdown(async{let _=native_wait.await;}).await.unwrap()});
        let control=root.0.join("synthetic-control.json");
        fs::write(&control,serde_json::to_vec(&json!({"secret":"s".repeat(64)})).unwrap()).unwrap();
        let cfg:crate::Config=serde_json::from_value(json!({
            "port":gateway_port,"backend_port":native_port,"ui_dir":root.0,
            "cache_config":control,"harness_lease_file":root.0.join("harness-live.lock"),
            "authenticated_cache_domain":true,"gpu_queue":{"capacity":2,"wait_ms":5000}
        })).unwrap();
        let mut invalid=cfg.clone();invalid.lan=Some(std::net::Ipv4Addr::new(192,168,1,2));
        assert!(crate::domain_gateway::build(invalid).await.is_err());
        let core=crate::domain_gateway::build(cfg).await.unwrap();
        core.thermal.test_ready();
        let sensor=core.clone();let sensor_task=tokio::spawn(async move{loop{
            sensor.thermal.test_ready();tokio::time::sleep(Duration::from_millis(100)).await;
        }});
        let gateway=Router::new().fallback(crate::handler).with_state(crate::App{core:core.clone(),local:std::net::Ipv4Addr::LOCALHOST,guest:None});
        let (gw_stop,gw_wait)=tokio::sync::oneshot::channel::<()>();
        let gateway_server=tokio::spawn(async move{
            axum::serve(gateway_listener,gateway.into_make_service_with_connect_info::<std::net::SocketAddr>())
                .with_graceful_shutdown(async{let _=gw_wait.await;}).await.unwrap()
        });
        let c=Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none()).timeout(Duration::from_secs(15)).build().unwrap();
        let user=|r:RequestBuilder,owner:char|r.bearer_auth(owner.to_string().repeat(64));
        let post=||c.post(format!("{url}{PATH}")).json(&body());
        assert_eq!(post().send().await.unwrap().status(),401);
        assert_eq!(user(post(),'3').send().await.unwrap().status(),401);
        assert_eq!(user(post(),'1').header(PRIVATE,"s".repeat(64)).send().await.unwrap().status(),403);
        assert_eq!(user(post(),'1').header("x-qwen-auth-domain","v1").send().await.unwrap().status(),403);
        assert_eq!(user(post(),'1').header(header::ORIGIN,format!("{url}")).send().await.unwrap().status(),403);
        assert_eq!(user(c.get(format!("{url}/qwen/checkpoints")),'1').send().await.unwrap().status(),404);
        assert_eq!(user(c.get(format!("{url}/v1/status")),'1').send().await.unwrap().status(),403);
        assert!(!root.0.join("native.log").exists());
        let mut long=body();long["messages"][0]["content"]=json!(" alpha beta gamma delta".repeat(1500));
        let a:Value=user(c.post(format!("{url}{PATH}")),'1').json(&long).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(a["timings"]["ssd_cache"]["action"],"saved");
        let b:Value=user(c.post(format!("{url}{PATH}")),'2').json(&long).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(b["timings"]["ssd_cache"]["action"],"saved");
        let a:Value=user(c.post(format!("{url}{PATH}")),'1').json(&long).send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
        assert_eq!(a["timings"]["ssd_cache"]["action"],"restored");
        let mut stream=body();stream["stream"]=json!(true);
        let s=user(c.post(format!("{url}{PATH}")),'1').json(&stream).send().await.unwrap();
        assert_eq!(s.status(),200);
        let id=s.headers()[REQUEST_ID].to_str().unwrap().to_owned();
        let other:Value=user(c.get(format!("{url}/qwen-domain/status")),'2').send().await.unwrap().json().await.unwrap();
        assert_eq!(other,json!({"active":false}));
        assert_eq!(user(c.post(format!("{url}/qwen-domain/cancel")).header(REQUEST_ID,&id),'2').send().await.unwrap().status(),404);
        let cc=c.clone();let uu=url.clone();let queued=tokio::spawn(async move{
            cc.post(format!("{uu}{PATH}")).bearer_auth("2".repeat(64)).json(&body()).send().await.unwrap()
        });
        let deadline=Instant::now()+Duration::from_secs(3);
        while core.gpu_queue.as_ref().unwrap().depth()!=1{
            assert!(Instant::now()<deadline,"request did not enter FIFO");tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(user(c.post(format!("{url}/qwen-domain/cancel")).header(REQUEST_ID,&id),'1').send().await.unwrap().status(),200);
        assert!(s.text().await.unwrap().contains("data: [DONE]"));
        let response=queued.await.unwrap();assert_eq!(response.status(),200);
        let v:Value=response.json().await.unwrap();assert_eq!(v["usage"]["prompt_tokens_details"]["cached_tokens"],0);
        assert_eq!(c.post(format!("{url}/qwen/memory/pause")).header(CONTROL,"s".repeat(64)).json(&json!({})).send().await.unwrap().status(),200);
        assert_eq!(user(post(),'1').send().await.unwrap().status(),503);
        assert_eq!(c.post(format!("{url}/qwen/memory/resume")).header(CONTROL,"s".repeat(64)).json(&json!({})).send().await.unwrap().status(),200);
        fs::write(root.0.join("harness-live.lock"),"synthetic-harness-owner-0123456789abcdef").unwrap();
        assert_eq!(user(post(),'1').send().await.unwrap().status(),429);
        fs::remove_file(root.0.join("harness-live.lock")).unwrap();
        assert_eq!(c.post(format!("{url}/unload")).header(CONTROL,"s".repeat(64)).send().await.unwrap().status(),200);
        gw_stop.send(()).unwrap();gateway_server.await.unwrap();sensor_task.abort();
        native_stop.send(()).unwrap();native_server.await.unwrap();drop(app);
        assert!(!root.0.join(".tenant-v1.writer").exists());
        println!("synthetic gateway+native: bearer authentication, private credential injection, scoped SSD, FIFO, owner cancellation, memory hold and reservation");
    }
}
