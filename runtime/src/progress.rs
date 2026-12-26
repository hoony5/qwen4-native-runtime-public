//! Lossless SSE framing and explicit, measured progress (never model reasoning).
use serde_json::{json,Value};
use std::time::{Instant,SystemTime,UNIX_EPOCH};
use bytes::{Bytes,BytesMut};
use tokio::sync::mpsc;
use uuid::Uuid;

pub type Tx=mpsc::Sender<Result<Bytes,std::io::Error>>;
pub type Err=Box<dyn std::error::Error+Send+Sync>;
pub fn invalid(message: &str)->Err {std::io::Error::new(std::io::ErrorKind::InvalidData,message).into()}
pub async fn send(tx:&Tx,b:impl Into<Bytes>)->Result<(),Err>{
    tx.send(Ok(b.into())).await.map_err(|_|invalid("client disconnected"))
}
pub async fn event(tx:&Tx,v:&Value)->Result<(),Err>{send(tx,format!("data: {}\n\n",serde_json::to_string(v)?)).await}

#[derive(Default)]
pub struct Frames { buf:Vec<u8>, data:Vec<String> }
impl Frames {
    pub fn push(&mut self,b:&[u8])->Result<Vec<String>,Err>{
        self.buf.extend_from_slice(b);
        if self.buf.len()>8*1024*1024 {return Err(invalid("upstream SSE frame too large"));}
        let mut out=Vec::new();
        let mut start=0;
        for i in 0..self.buf.len(){
            if self.buf[i]!=b'\n' {continue;}
            let line=std::str::from_utf8(&self.buf[start..i])?.trim_end_matches('\r');
            start=i+1;
            if line.is_empty(){
                if !self.data.is_empty(){out.push(self.data.join("\n"));self.data.clear();}
            }else if let Some(v)=line.strip_prefix("data:"){
                self.data.push(v.strip_prefix(' ').unwrap_or(v).to_owned());
            }
        }
        self.buf.drain(..start);
        if self.data.iter().map(String::len).sum::<usize>()>8*1024*1024{return Err(invalid("upstream SSE data too large"));}
        Ok(out)
    }
    pub fn finish(&self)->Result<(),Err>{
        if !self.buf.is_empty() || !self.data.is_empty(){return Err(invalid("truncated SSE event"));}
        Ok(())
    }
}

// The direct API proxy must never cut a UTF-8/SSE event in half when an
// upstream transport or safety interruption occurs. Preserve event names,
// comments and payload bytes verbatim while buffering only one frame.
#[derive(Default)]
pub struct RawFrames{pending:BytesMut,scan:usize}
impl RawFrames{
    pub fn push(&mut self,b:&[u8])->Result<Vec<Bytes>,Err>{
        self.pending.extend_from_slice(b);
        let mut out=vec![];let mut i=self.scan;
        while i+1<self.pending.len(){
            if self.pending[i]==b'\n'{
                let end=if self.pending[i+1]==b'\n'{Some(i+2)}else if self.pending[i+1]==b'\r'&&self.pending.get(i+2)==Some(&b'\n'){Some(i+3)}else{None};
                if let Some(end)=end{
                    if end>8*1024*1024{return Err(invalid("upstream SSE frame exceeds budget"))}
                    out.push(self.pending.split_to(end).freeze());i=0;continue;
                }
            }
            i+=1;
        }
        self.scan=self.pending.len().saturating_sub(2);
        if self.pending.len()>8*1024*1024{return Err(invalid("upstream SSE frame exceeds budget"))}
        Ok(out)
    }
    pub fn empty(&self)->bool{self.pending.is_empty()}
}
pub fn terminal(frame:&[u8],d:crate::native_wire::Dialect)->bool{
    use crate::native_wire::Dialect::*;
    frame.split(|b|*b==b'\n').any(|line|{
        let l=line.strip_suffix(b"\r").unwrap_or(line);
        match d{Chat=>l==b"data: [DONE]",Messages=>matches!(l,b"event: message_stop"|b"event: error"),Responses=>matches!(l,b"event: response.completed"|b"event: response.incomplete"|b"event: response.failed"|b"event: error")}
    })
}
pub fn stream_failure(d:crate::native_wire::Dialect,message:&str)->Bytes{
    use crate::native_wire::Dialect::*;
    let value=match d{Responses=>json!({"type":"error","code":"server_error","message":message,"param":null}),_=>json!({"type":"error","error":{"type":"server_error","message":message}})};
    Bytes::from(if d==Chat{format!("data: {value}\n\ndata: [DONE]\n\n")}else{format!("event: error\ndata: {value}\n\n")})
}

pub struct Workflow {
    pub id:String, pub model:String, pub created:u64, pub seq:u64, start:Instant, pub content_started:bool,
}
impl Workflow {
    pub fn new(model:String)->Self{
        Self{id:format!("chatcmpl-qwen-{}",Uuid::new_v4().simple()),model,created:SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),seq:0,start:Instant::now(),content_started:false}
    }
    pub fn chunk(&self,delta:Value,finish:Value)->Value{
        json!({"id":self.id,"object":"chat.completion.chunk","created":self.created,"model":self.model,"choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
    }
    pub async fn status(&mut self,tx:&Tx,stage:&str,state:&str,message:&str,details:Value)->Result<(),Err>{
        self.seq+=1;
        let label=format!("\n[진행 상태 · {}] {}\n",stage,message);
        let mut v=self.chunk(if self.content_started{json!({})}else{json!({"reasoning_content":label})},Value::Null);
        v["qwen_progress"]=json!({"version":1,"sequence":self.seq,"stage":stage,"state":state,
            "elapsed_ms":self.start.elapsed().as_millis() as u64,"message":message,"metrics":details});
        event(tx,&v).await
    }
    pub fn normalize(&mut self,v:&mut Value){
        v["id"]=json!(self.id);v["created"]=json!(self.created);v["model"]=json!(self.model);
        if v["choices"].as_array().is_some_and(|a|a.iter().any(|c|c["delta"]["content"].as_str().is_some_and(|s|!s.is_empty()))){self.content_started=true;}
    }
}
pub fn measured_status(raw:&Value, stage_elapsed:DurationMs, loaded:Option<bool>)->(String,Value){
    let busy=raw["busy"]==true;
    let phase=if raw["phase"]=="encoding images"&&busy{"vision"}else if loaded==Some(false){"loading"}else if !busy {
        if raw["queued"].as_u64().unwrap_or(0)>0{"queued"}else{"waiting"}
    }else{
        match raw["phase"].as_str().unwrap_or("") {
            "reading the prompt"|"reading prompt for SSD cache"=>"prefill",
            "restoring SSD cache"|"restoring a session"=>"ssd_restore",
            "saving SSD cache"|"saving the session"=>"ssd_save",
            "SSD snapshot I/O"=>"ssd_io",
            "thinking"=>"thinking",
            "answering"=>"answering",
            "tool call complete"=>"tool_call",
            _=>"running",
        }
    };
    let msg=match phase{
        "vision"=>"이미지 임베딩 변환 중",
        "loading"=>"모델 가중치와 Expert 캐시 로딩 중",
        "queued"=>"추론 슬롯 대기 중",
        "prefill"=>"입력 컨텍스트 처리 중",
        "ssd_restore"=>"SSD prefix 복원 중",
        "ssd_save"=>"SSD prefix 스냅샷 저장 중",
        "ssd_io"=>"SSD 스냅샷 I/O 중",
        "thinking"=>"추론 토큰 생성 중",
        "answering"=>"최종 답변 생성 중",
        "tool_call"=>"도구 호출 생성 완료",
        "waiting"=>"엔진 응답 대기 중 (세부 상태 미확인)",
        _=>"엔진 처리 중",
    };
    let mut metrics=json!({"phase":phase,"stage_elapsed_ms":stage_elapsed.0,"slow":stage_elapsed.0>=8000});
    if busy{
        for k in ["prompt_tokens","generated","max_tokens","tokens_per_s","tokens_per_s_mean","queued","qwen_prefill_processed","qwen_prefill_total","qwen_prefill_reused","io_bytes","io_total_bytes"]{
            if raw[k].is_number(){metrics[k]=raw[k].clone();}
        }
    }
    let mut text=format!("{msg} · {:.1}초",stage_elapsed.0 as f64/1000.0);
    if let Some(n)=metrics["prompt_tokens"].as_u64(){text+=&format!(" · 입력 {n} tokens");}
    if let (Some(n),Some(total))=(metrics["qwen_prefill_processed"].as_u64(),metrics["qwen_prefill_total"].as_u64()){text+=&format!(" · 처리 {n}/{total} tokens");}
    if let Some(n)=metrics["generated"].as_u64(){text+=&format!(" · 생성 {n} tokens");}
    if let Some(n)=metrics["tokens_per_s"].as_f64(){text+=&format!(" · {n:.1} tok/s");}
    (text,metrics)
}
pub struct DurationMs(pub u64);
#[cfg(test)]
mod tests{
 use super::*;
 #[test] fn frames_fragmented_utf8(){
  let input=": beat\r\ndata: {\"text\":\"한글\"}\r\n\r\ndata: [DONE]\n\n";
  for step in 1..input.len(){
   let mut f=Frames::default();let mut out=vec![];
   for b in input.as_bytes().chunks(step){out.extend(f.push(b).unwrap());}
   f.finish().unwrap();assert_eq!(out,vec!["{\"text\":\"한글\"}","[DONE]"]);
  }
 }
 #[test] fn status_redacts_unknown_fields(){
  let raw=json!({"busy":true,"phase":"thinking","tail":"PRIVATE","tool":"SECRET","generated":42,"tokens_per_s":12.0});
  let (s,v)=measured_status(&raw,DurationMs(10000),Some(true));
  assert!(s.contains("42"));assert!(!v.to_string().contains("PRIVATE"));assert!(!v.to_string().contains("SECRET"));
 }
 #[test]fn direct_proxy_preserves_events_and_partial_frames(){
  use crate::native_wire::Dialect::*;
  let input=": keepalive\n\nevent: content_block_delta\r\ndata: {\"text\":\"한글\"}\r\n\r\nevent: message_stop\ndata: {}\n\n";
  for n in 1..input.len(){
   let mut frames=RawFrames::default();let mut out=vec![];
   for chunk in input.as_bytes().chunks(n){out.extend(frames.push(chunk).unwrap());}
   assert!(frames.empty());assert_eq!(out.len(),3);assert_eq!(out.concat(),input.as_bytes());assert!(terminal(&out[2],Messages));assert!(!terminal(&out[1],Messages));
  }
  let mut f=RawFrames::default();assert!(f.push(b"data: {\"unfinished\":").unwrap().is_empty());assert!(!f.empty());
  assert!(terminal(&stream_failure(Chat,"cancelled"),Chat));assert!(terminal(&stream_failure(Responses,"cancelled"),Responses));
 }
}

