//! Metadata-only Native gateway request lifecycle. No prompt, response body,
//! credential, URL query, or caller-supplied arbitrary string is persisted.
use axum::{body::Body,http::{HeaderMap,Request,Response}};
use futures_util::StreamExt;
use serde_json::{json,Value};
use std::{fs::{File,OpenOptions},io::Write,path::{Path,PathBuf},sync::{Arc,Mutex},time::{Instant,SystemTime,UNIX_EPOCH}};
use uuid::Uuid;

const SEGMENT_MAX:u64=16*1024*1024;
struct Segment {file:File,day:u64,bytes:u64,sequence:u64}
fn utc_day()->u64{SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()/86400}
fn segment(dir:&Path,process_id:Uuid,sequence:u64)->std::io::Result<Segment>{
    let file=OpenOptions::new().write(true).create_new(true)
        .open(dir.join(format!("native-{}-{:016x}.jsonl",process_id,sequence)))?;
    Ok(Segment{file,day:utc_day(),bytes:0,sequence})
}
pub struct Audit { file:Mutex<Segment>, process_id:Uuid, directory:PathBuf }
#[derive(Clone)]
pub struct ControlAction(pub &'static str);
impl Audit {
    pub fn open(dir:&Path)->std::io::Result<Arc<Self>> {
        let dir=std::fs::canonicalize(dir)?;
        let process_id=Uuid::new_v4();
        let file=segment(&dir,process_id,0)?;
        Ok(Arc::new(Self{file:Mutex::new(file),process_id,directory:dir}))
    }
    pub fn begin(self:&Arc<Self>,req:&Request<Body>)->Option<Span>{
        let path=match req.uri().path(){
            "/v1/chat/completions"=>"/v1/chat/completions",
            "/v1/responses"=>"/v1/responses",
            "/v1/messages"=>"/v1/messages",
            "/v1/messages/count_tokens"=>"/v1/messages/count_tokens",
            "/v1/responses/input_tokens"=>"/v1/responses/input_tokens",
            "/qwen/skills/execute"=>"/qwen/skills/execute",
            "/qwen/checkpoint/resume"=>"/qwen/checkpoint/resume",
            "/qwen/checkpoint/stop"=>"/qwen/checkpoint/stop",
            "/qwen/checkpoint/discard"=>"/qwen/checkpoint/discard",
            "/qwen/thermal/control"=>"/qwen/thermal/control",
            "/qwen/memory/pause"=>"/qwen/memory/pause",
            "/qwen/memory/resume"=>"/qwen/memory/resume",
            "/qwen/memory/checkpoint/stop"=>"/qwen/memory/checkpoint/stop",
            _=>return None
        };
        if req.method()!=axum::http::Method::POST{return None}
        let mut ids=json!({});
        for (key,header) in [
            ("user_id","x-qwen-user-id"),("client_instance_id","x-qwen-client-instance-id"),
            ("instance_id","x-qwen-instance-id"),("process_instance_id","x-qwen-process-instance-id"),
            ("session_id","x-qwen-session-id"),("trace_id","x-qwen-trace-id"),
            ("model_request_id","x-qwen-model-request-id"),("job_id","x-qwen-job-id"),
            ("execution_id","x-qwen-execution-id")
        ]{
            ids[key]=json!(header_uuid(req.headers(),header).map(|x|x.to_string()));
        }
        let span=Span{audit:self.clone(),native_id:Uuid::new_v4(),ids,path,started:Instant::now(),status:None,bytes:0,finished:false};
        span.emit("native.accepted");
        Some(span)
    }
}
fn header_uuid(headers:&HeaderMap,name:&str)->Option<Uuid>{
    let mut values=headers.get_all(name).iter();
    let value=Uuid::parse_str(values.next()?.to_str().ok()?).ok()?;
    if values.next().is_some()||value.is_nil(){return None}
    Some(value)
}
pub struct Span{
    audit:Arc<Audit>,native_id:Uuid,ids:Value,path:&'static str,started:Instant,
    status:Option<u16>,bytes:u64,finished:bool
}
impl Span {
    fn emit(&self,event:&str){
        let mut row=self.ids.clone();
        row["schema_version"]=json!(2);
        row["event_name"]=json!(event);
        row["occurred_at_unix_ms"]=json!(SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64);
        row["native_request_id"]=json!(self.native_id.to_string());
        row["native_process_instance_id"]=json!(self.audit.process_id.to_string());
        row["operation"]=json!(self.path);
        row["http_status"]=json!(self.status);
        row["bytes"]=json!(self.bytes);
        row["elapsed_ms"]=json!(self.started.elapsed().as_millis() as u64);
        let result=(||->std::io::Result<()>{
            let mut line=serde_json::to_vec(&row).map_err(std::io::Error::other)?;
            line.push(b'\n');
            let mut current=self.audit.file.lock().map_err(|_|std::io::Error::other("audit lock poisoned"))?;
            if current.day!=utc_day()||current.bytes.saturating_add(line.len() as u64)>SEGMENT_MAX{
                let next=segment(&self.audit.directory,self.audit.process_id,current.sequence.checked_add(1).ok_or_else(||std::io::Error::other("audit segment overflow"))?)?;
                *current=next;
            }
            current.file.write_all(&line)?;current.file.flush()?;current.file.sync_data()?;
            current.bytes+=line.len() as u64;
            Ok(())
        })();
        if result.is_err(){eprintln!("native.audit_unavailable request={}",self.native_id);}
    }
    pub fn response(mut self,mut response:Response<Body>)->Response<Body>{
        if let Some(action)=response.extensions().get::<ControlAction>(){self.ids["control_action"]=json!(action.0);}
        self.status=Some(response.status().as_u16());
        response.headers_mut().insert("x-qwen-native-request-id",self.native_id.to_string().parse().unwrap());
        response.headers_mut().insert("x-qwen-native-process-instance-id",self.audit.process_id.to_string().parse().unwrap());
        self.emit("native.response_started");
        let (parts,body)=response.into_parts();
        let stream=async_stream::stream!{
            let mut span=self;
            let mut source=body.into_data_stream();
            while let Some(item)=source.next().await{
                match &item { Ok(bytes)=>span.bytes+=bytes.len() as u64,Err(_)=>{yield item;return} }
                yield item;
            }
            span.emit("native.response_body_finished");span.finished=true;
        };
        Response::from_parts(parts,Body::from_stream(stream))
    }
}
impl Drop for Span{
    fn drop(&mut self){if !self.finished{self.emit("native.interrupted");}}
}

#[cfg(test)]
mod tests{
    use super::*;
    use std::fs;
    #[tokio::test]
    async fn metadata_only_and_body_lifecycle(){
        let dir=std::env::temp_dir().join(format!("qwen-audit-{}",Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let audit=Audit::open(&dir).unwrap();
        let trace=Uuid::new_v4().to_string();
        let req=Request::builder().method("POST").uri("/v1/chat/completions?secret=NO_LOG")
            .header("x-qwen-trace-id",&trace).header("x-qwen-user-id","NO_LOG")
            .header("authorization","Bearer NO_LOG").body(Body::from("NO_LOG")).unwrap();
        let span=audit.begin(&req).unwrap();
        let response=span.response(Response::new(Body::from("NO_LOG")));
        assert!(response.headers().contains_key("x-qwen-native-request-id"));
        let bytes=axum::body::to_bytes(response.into_body(),100).await.unwrap();
        assert_eq!(&bytes[..],b"NO_LOG");
        drop(audit.begin(&req).unwrap());
        drop(audit);
        let text=std::fs::read_to_string(std::fs::read_dir(&dir).unwrap().next().unwrap().unwrap().path()).unwrap();
        assert!(!text.contains("NO_LOG"));assert!(text.contains(&trace));
        assert!(text.contains("native.response_body_finished"));assert!(text.contains("native.interrupted"));
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn rotates_without_changing_process_identity(){
        let dir=std::env::temp_dir().join(format!("qwen-audit-rotate-{}",Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let audit=Audit::open(&dir).unwrap();
        let req=Request::builder().method("POST").uri("/qwen/skills/execute").body(Body::empty()).unwrap();
        let first=audit.begin(&req).unwrap();
        audit.file.lock().unwrap().bytes=SEGMENT_MAX;
        drop(first);drop(audit);
        let files:Vec<_>=fs::read_dir(&dir).unwrap().map(|x|x.unwrap().path()).collect();
        assert_eq!(files.len(),2);
        let rows:Vec<Value>=files.iter().flat_map(|p|fs::read_to_string(p).unwrap().lines().map(|l|serde_json::from_str(l).unwrap()).collect::<Vec<Value>>()).collect();
        assert_eq!(rows.len(),2);
        assert_eq!(rows[0]["native_process_instance_id"],rows[1]["native_process_instance_id"]);
        assert_eq!(rows[0]["native_request_id"],rows[1]["native_request_id"]);
        fs::remove_dir_all(dir).unwrap();
    }
}
