//! Isolated loopback raw-token SSE transport qualification. Not a public API.
//! The real mode is reachable only through the existing GPU reservation runner.
#[path="../src/native_batch_scheduler.rs"]
mod native_batch_scheduler;
#[path="../src/native_batch_actor.rs"]
mod native_batch_actor;
#[path="../src/native_batch_profile.rs"]
mod native_batch_profile;
#[path="support/batch_profile_lab.rs"]
mod batch_profile_lab;
#[path="support/batch_http_soak.rs"]
mod batch_http_soak;
#[allow(dead_code)]
#[path="../../engine/tests/batch_probe.rs"]
mod probe;
use native_batch_actor::{Actor,Command as WireCommand,Delivery,End,Failure,Reject,Sink};
use native_batch_scheduler::{Health,Profile,Sample};
use axum::{Router,Json,extract::{State,DefaultBodyLimit},http::{HeaderMap,StatusCode},response::{IntoResponse,Response,sse::{Sse,Event,KeepAlive}},routing::{get,post}};
use serde::{Deserialize,Serialize};
use serde_json::{Value,json};
use std::{collections::{BTreeMap,VecDeque},convert::Infallible,io::{BufRead,BufReader,Write},process::{Command,Stdio},sync::{Arc,mpsc as sync,atomic::{AtomicU64,Ordering}},time::{Duration,Instant}};
use tokio::sync::{mpsc,oneshot};

type R<T>=Result<T,String>;
const STREAM_CAP:usize=64;
const LIMIT:Duration=Duration::from_secs(180);
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
enum CacheTrial { Tail, TailReverse, Tail20, Tail20Reverse, Tail22, Tail22Reverse, Tail64, Tail64Reverse, Segment32, Segment64, Segment64Reverse, SegmentTail32, SegmentTail32Reverse, SegmentTail64, SegmentTail64Reverse, DraftControl, GdnControl, LookupControl, LookupOnControl, ZeroDraft { context: usize, reverse: bool, historical: bool }, Paced128(bool), HistoricalJson32(bool), StockCache32, StockCache32Reverse, StockSegment32, StockSegment32Reverse, StockSegment64, StockSegment64Reverse, StockJson32, StockJson32Reverse, StockJson32Full, StockJson64, StockJson64Reverse, Resident, Cap, Cold }
impl CacheTrial {
    fn name(self)->&'static str{match self{Self::Tail=>"long-cache-32k-tail",Self::TailReverse=>"long-cache-32k-tail-reverse",Self::Tail20=>"long-cache-32k-tail20",Self::Tail20Reverse=>"long-cache-32k-tail20-reverse",Self::Tail22=>"long-cache-32k-tail22",Self::Tail22Reverse=>"long-cache-32k-tail22-reverse",Self::Tail64=>"long-cache-64k-tail",Self::Tail64Reverse=>"long-cache-64k-tail-reverse",Self::Segment32=>"long-prefill-32k-segmented",Self::Segment64=>"long-prefill-64k-segmented",Self::Segment64Reverse=>"long-prefill-64k-segmented-reverse",Self::SegmentTail32=>"long-prefill-32k-tail-preserved",Self::SegmentTail32Reverse=>"long-prefill-32k-tail-preserved-reverse",Self::SegmentTail64=>"long-prefill-64k-tail-preserved",Self::SegmentTail64Reverse=>"long-prefill-64k-tail-preserved-reverse",Self::DraftControl=>"long-prefill-32k-no-draft",Self::GdnControl=>"long-prefill-32k-stock-gdn",Self::LookupControl=>"long-prefill-32k-stock-json-lookup-control",Self::LookupOnControl=>"long-prefill-32k-stock-json-lookup-on-control",Self::ZeroDraft{context:32768,reverse:false,historical:false}=>"long-prefill-32k-zero-draft",Self::ZeroDraft{context:32768,reverse:true,historical:false}=>"long-prefill-32k-zero-draft-reverse",Self::ZeroDraft{context:65536,reverse:false,historical:false}=>"long-prefill-64k-zero-draft",Self::ZeroDraft{context:65536,reverse:true,historical:false}=>"long-prefill-64k-zero-draft-reverse",Self::ZeroDraft{context:131072,reverse:false,historical:false}=>"long-prefill-128k-zero-draft",Self::ZeroDraft{context:131072,reverse:true,historical:false}=>"long-prefill-128k-zero-draft-reverse",Self::ZeroDraft{context:32768,reverse:false,historical:true}=>"long-cache-32k-zero-draft",Self::ZeroDraft{context:32768,reverse:true,historical:true}=>"long-cache-32k-zero-draft-reverse",Self::ZeroDraft{..}=>"invalid",Self::HistoricalJson32(false)=>"long-cache-32k-json-zero-draft",Self::HistoricalJson32(true)=>"long-cache-32k-json-zero-draft-reverse",Self::Paced128(false)=>"long-prefill-128k-zero-draft-paced",Self::Paced128(true)=>"long-prefill-128k-zero-draft-paced-reverse",Self::StockCache32=>"long-cache-32k-stock-gdn",Self::StockCache32Reverse=>"long-cache-32k-stock-gdn-reverse",Self::StockSegment32=>"long-prefill-32k-stock-segmented",Self::StockSegment32Reverse=>"long-prefill-32k-stock-segmented-reverse",Self::StockSegment64=>"long-prefill-64k-stock-segmented",Self::StockSegment64Reverse=>"long-prefill-64k-stock-segmented-reverse",Self::StockJson32=>"long-prefill-32k-stock-json",Self::StockJson32Reverse=>"long-prefill-32k-stock-json-reverse",Self::StockJson32Full=>"long-prefill-32k-stock-json-full-reverse",Self::StockJson64=>"long-prefill-64k-stock-json",Self::StockJson64Reverse=>"long-prefill-64k-stock-json-reverse",Self::Resident=>"long-cache-32k-resident",Self::Cap=>"long-cache-32k-cap",Self::Cold=>"long-cache-32k-cold"}}
    fn stride(self)->usize{match self{Self::Tail|Self::TailReverse=>16384,Self::Tail20|Self::Tail20Reverse=>20480,Self::Tail22|Self::Tail22Reverse=>22528,Self::Tail64|Self::Tail64Reverse=>32768,_=>2048}}
    fn context(self)->usize{if matches!(self,Self::Paced128(_)){return 131072}if let Self::ZeroDraft{context,..}=self{return context}if matches!(self,Self::Tail64|Self::Tail64Reverse|Self::Segment64|Self::Segment64Reverse|Self::SegmentTail64|Self::SegmentTail64Reverse|Self::StockSegment64|Self::StockSegment64Reverse|Self::StockJson64|Self::StockJson64Reverse){65536}else{32768}}
    fn reverse(self)->bool{if let Self::Paced128(reverse)|Self::HistoricalJson32(reverse)=self{return reverse}if let Self::ZeroDraft{reverse,..}=self{return reverse}matches!(self,Self::TailReverse|Self::Tail20Reverse|Self::Tail22Reverse|Self::Tail64Reverse|Self::Segment64Reverse|Self::SegmentTail32Reverse|Self::SegmentTail64Reverse|Self::StockCache32Reverse|Self::StockSegment32Reverse|Self::StockSegment64Reverse|Self::StockJson32Reverse|Self::StockJson32Full|Self::StockJson64Reverse)}
    fn start_gpu_c(self)->u64{match self{Self::Paced128(_)=>55,Self::HistoricalJson32(_)=>50,Self::ZeroDraft{historical:true,..}=>50,Self::ZeroDraft{context:131072,historical:false,..}=>50,Self::ZeroDraft{historical:false,..}=>55,Self::Cold|Self::TailReverse|Self::Tail64|Self::Tail64Reverse|Self::SegmentTail64|Self::SegmentTail64Reverse|Self::DraftControl|Self::GdnControl|Self::LookupControl|Self::LookupOnControl|Self::StockCache32|Self::StockCache32Reverse|Self::StockJson32Full=>50,Self::Tail20|Self::Tail20Reverse|Self::Tail22|Self::Tail22Reverse|Self::Segment32|Self::Segment64|Self::Segment64Reverse|Self::SegmentTail32|Self::SegmentTail32Reverse|Self::StockSegment32|Self::StockSegment32Reverse|Self::StockSegment64|Self::StockSegment64Reverse|Self::StockJson32|Self::StockJson32Reverse|Self::StockJson64|Self::StockJson64Reverse=>55,_=>60}}
    fn resident(self)->usize{if self==Self::Resident{4096}else{2048}}
    fn cap(self)->usize{if self==Self::Cap{16}else{8}}
    fn segment_tokens(self)->Option<usize>{match self{Self::Paced128(_)|Self::ZeroDraft{historical:false,..}=>Some(8192),Self::Segment32|Self::Segment64|Self::Segment64Reverse|Self::StockSegment32|Self::StockSegment32Reverse|Self::StockSegment64|Self::StockSegment64Reverse|Self::StockJson32|Self::StockJson32Reverse|Self::StockJson64|Self::StockJson64Reverse=>Some(8192),Self::SegmentTail32|Self::SegmentTail32Reverse|Self::SegmentTail64|Self::SegmentTail64Reverse=>Some(16384),Self::StockJson32Full=>Some(32768),_=>None}}
    fn json_contract(self)->bool{matches!(self,Self::HistoricalJson32(_)|Self::Paced128(_)|Self::ZeroDraft{historical:false,..}|Self::StockJson32|Self::StockJson32Reverse|Self::StockJson32Full|Self::StockJson64|Self::StockJson64Reverse)}
    fn stock(self)->bool{self.json_contract()||matches!(self,Self::ZeroDraft{..}|Self::GdnControl|Self::LookupControl|Self::LookupOnControl|Self::StockCache32|Self::StockCache32Reverse|Self::StockSegment32|Self::StockSegment32Reverse|Self::StockSegment64|Self::StockSegment64Reverse)}
    fn diagnostic(self)->bool{matches!(self,Self::DraftControl|Self::GdnControl|Self::LookupControl|Self::LookupOnControl)}
    fn checkpoints(self)->usize{if self==Self::Cold||self.segment_tokens().is_some()||self.diagnostic(){0}else{2}}
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
enum LabMode { Isolation, Wide(usize), Switch, AgentSwitch, Holdout, Mtp, Cache, Cache1024, Parked, OperationalCache, LongCache(usize), LongCacheReverse32, LongCacheTrial(CacheTrial), Soak }
impl LabMode {
    fn workload(self)->&'static str{match self{Self::Isolation=>"http-lab",Self::Wide(_)=>"http-wide",Self::Switch=>"profile-switch",Self::AgentSwitch=>"profile-agent",Self::Holdout=>"reasoning-holdout",Self::Mtp=>"batch-mtp",Self::Cache=>"natural-cache",Self::Cache1024=>"natural-cache-1024",Self::Parked=>"natural-cache-parked",Self::OperationalCache=>"operational-cache-128k",Self::LongCache(8192)=>"long-cache-8k",Self::LongCache(16384)=>"long-cache-16k",Self::LongCache(32768)=>"long-cache-32k",Self::LongCache(131072)=>"long-cache-128k",Self::LongCacheReverse32=>"long-cache-32k-reverse",Self::LongCacheTrial(t)=>t.name(),Self::LongCache(_)=>"invalid",Self::Soak=>"http-soak"}}
    fn is_cache(self)->bool{matches!(self,Self::Cache|Self::Cache1024|Self::Parked)}
    fn is_long_cache(self)->bool{matches!(self,Self::LongCache(_)|Self::LongCacheReverse32|Self::LongCacheTrial(_))}
    fn slots(self)->usize{match self{Self::Wide(n)=>n,Self::Mtp=>2,Self::OperationalCache=>1,_ if self.is_long_cache()=>1,_=>4}}
    fn context(self)->usize{match self{Self::OperationalCache=>131072,Self::LongCache(n)=>n,Self::LongCacheReverse32=>32768,Self::LongCacheTrial(t)=>t.context(),_=>if self.slots()==8||self==Self::Mtp{2048}else{4096}}}
    fn long_stride(self)->usize{match self{Self::LongCacheTrial(t)=>t.stride(),_=>2048}}
    fn long_resident(self)->usize{match self{Self::LongCacheTrial(t)=>t.resident(),_=>2048}}
    fn long_cap(self)->usize{match self{Self::LongCacheTrial(t)=>t.cap(),_=>8}}
    fn long_checkpoints(self)->usize{match self{Self::LongCacheTrial(t)=>t.checkpoints(),_=>2}}
    fn long_start_gpu_c(self)->u64{match self{Self::LongCacheTrial(t)=>t.start_gpu_c(),_=>60}}
    fn long_reverse(self)->bool{match self{Self::LongCacheReverse32=>true,Self::LongCacheTrial(t)=>t.reverse(),_=>false}}
    fn long_segment_tokens(self)->Option<usize>{match self{Self::LongCacheTrial(t)=>t.segment_tokens(),_=>None}}
    fn long_diagnostic(self)->bool{matches!(self,Self::LongCacheTrial(CacheTrial::DraftControl|CacheTrial::GdnControl|CacheTrial::LookupControl|CacheTrial::LookupOnControl))}
    fn stock_gdn(self)->bool{matches!(self,Self::LongCacheTrial(t) if t.stock())}
    fn long_json_contract(self)->bool{matches!(self,Self::LongCacheTrial(t) if t.json_contract())}
    fn lookup_requested(self)->Option<u32>{match self{Self::LongCacheTrial(CacheTrial::ZeroDraft{..}|CacheTrial::Paced128(_)|CacheTrial::HistoricalJson32(_))=>Some(0),Self::LongCacheTrial(CacheTrial::LookupControl)=>Some(0),Self::LongCacheTrial(CacheTrial::LookupOnControl)=>Some(3),_=>None}}
    fn paced128(self)->bool{matches!(self,Self::LongCacheTrial(CacheTrial::Paced128(_)))}
    fn gdn_override(self)->Option<&'static str>{if self.stock_gdn(){Some("0")}else if self==Self::LongCacheTrial(CacheTrial::DraftControl){Some("1")}else{None}}
    fn real()->R<Self>{
        let slots=std::env::var("QWEN_BATCH_PROBE_CONTROLLED").map_err(|_|"missing guarded width")?;
        match (std::env::var("QWEN_BATCH_PROBE_WORKLOAD").as_deref(),slots.as_str()){
            (Ok("http-lab"),"4")=>Ok(Self::Isolation),
            (Ok("http-wide"),"4")=>Ok(Self::Wide(4)),
            (Ok("http-wide"),"8")=>Ok(Self::Wide(8)),
            (Ok("profile-switch"),"4")=>Ok(Self::Switch),
            (Ok("profile-agent"),"4")=>Ok(Self::AgentSwitch),
            (Ok("reasoning-holdout"),"4")=>Ok(Self::Holdout),
            (Ok("batch-mtp"),"2")=>Ok(Self::Mtp),
            (Ok("natural-cache"),"4")=>Ok(Self::Cache),
            (Ok("natural-cache-1024"),"4")=>Ok(Self::Cache1024),
            (Ok("natural-cache-parked"),"4")=>Ok(Self::Parked),
            (Ok("operational-cache-128k"),"1")=>Ok(Self::OperationalCache),
            (Ok("long-cache-8k"),"1")=>Ok(Self::LongCache(8192)),
            (Ok("long-cache-16k"),"1")=>Ok(Self::LongCache(16384)),
            (Ok("long-cache-32k"),"1")=>Ok(Self::LongCache(32768)),
            (Ok("long-cache-32k-reverse"),"1")=>Ok(Self::LongCacheReverse32),
            (Ok("long-cache-32k-tail"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Tail)),
            (Ok("long-cache-32k-tail-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::TailReverse)),
            (Ok("long-cache-32k-tail20"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Tail20)),
            (Ok("long-cache-32k-tail20-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Tail20Reverse)),
            (Ok("long-cache-32k-tail22"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Tail22)),
            (Ok("long-cache-32k-tail22-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Tail22Reverse)),
            (Ok("long-cache-64k-tail"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Tail64)),
            (Ok("long-cache-64k-tail-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Tail64Reverse)),
            (Ok("long-prefill-32k-segmented"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Segment32)),
            (Ok("long-prefill-64k-segmented"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Segment64)),
            (Ok("long-prefill-64k-segmented-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Segment64Reverse)),
            (Ok("long-prefill-32k-tail-preserved"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::SegmentTail32)),
            (Ok("long-prefill-32k-tail-preserved-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::SegmentTail32Reverse)),
            (Ok("long-prefill-32k-no-draft"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::DraftControl)),
            (Ok("long-prefill-32k-stock-gdn"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::GdnControl)),
            (Ok("long-prefill-32k-stock-json-lookup-control"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::LookupControl)),
            (Ok("long-prefill-32k-zero-draft"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::ZeroDraft{context:32768,reverse:false,historical:false})),
            (Ok("long-cache-32k-zero-draft"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::ZeroDraft{context:32768,reverse:false,historical:true})),
            (Ok("long-prefill-32k-zero-draft-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::ZeroDraft{context:32768,reverse:true,historical:false})),
            (Ok("long-cache-32k-zero-draft-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::ZeroDraft{context:32768,reverse:true,historical:true})),
            (Ok("long-cache-32k-json-zero-draft"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::HistoricalJson32(false))),
            (Ok("long-cache-32k-json-zero-draft-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::HistoricalJson32(true))),
            (Ok("long-prefill-64k-zero-draft"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::ZeroDraft{context:65536,reverse:false,historical:false})),
            (Ok("long-prefill-64k-zero-draft-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::ZeroDraft{context:65536,reverse:true,historical:false})),
            (Ok("long-prefill-128k-zero-draft"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::ZeroDraft{context:131072,reverse:false,historical:false})),
            (Ok("long-prefill-128k-zero-draft-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::ZeroDraft{context:131072,reverse:true,historical:false})),
            (Ok("long-prefill-128k-zero-draft-paced"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Paced128(false))),
            (Ok("long-prefill-128k-zero-draft-paced-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Paced128(true))),
            (Ok("long-prefill-32k-stock-json-lookup-on-control"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::LookupOnControl)),
            (Ok("long-cache-32k-stock-gdn"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockCache32)),
            (Ok("long-cache-32k-stock-gdn-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockCache32Reverse)),
            (Ok("long-prefill-32k-stock-segmented"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockSegment32)),
            (Ok("long-prefill-32k-stock-segmented-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockSegment32Reverse)),
            (Ok("long-prefill-64k-stock-segmented"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockSegment64)),
            (Ok("long-prefill-64k-stock-segmented-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockSegment64Reverse)),
            (Ok("long-prefill-32k-stock-json"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockJson32)),
            (Ok("long-prefill-32k-stock-json-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockJson32Reverse)),
            (Ok("long-prefill-32k-stock-json-full-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockJson32Full)),
            (Ok("long-prefill-64k-stock-json"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockJson64)),
            (Ok("long-prefill-64k-stock-json-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::StockJson64Reverse)),
            (Ok("long-prefill-64k-tail-preserved"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::SegmentTail64)),
            (Ok("long-prefill-64k-tail-preserved-reverse"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::SegmentTail64Reverse)),
            (Ok("long-cache-32k-resident"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Resident)),
            (Ok("long-cache-32k-cap"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Cap)),
            (Ok("long-cache-32k-cold"),"1")=>Ok(Self::LongCacheTrial(CacheTrial::Cold)),
            (Ok("long-cache-128k"),"1")=>Ok(Self::LongCache(131072)),
            (Ok("http-soak"),"4")=>Ok(Self::Soak),
            _=>Err("unsupported guarded lab mode".into()),
        }
    }
}
#[derive(Default)]struct FinishCounts{done:AtomicU64,cancelled:AtomicU64,slow:AtomicU64,disconnected:AtomicU64,fault:AtomicU64}
impl FinishCounts{
    fn record(&self,end:End){match end{End::Completed{..}=>&self.done,End::Failed(Failure::Cancelled)=>&self.cancelled,End::Failed(Failure::SlowConsumer)=>&self.slow,End::Failed(Failure::Disconnected)=>&self.disconnected,End::Failed(Failure::EngineFault)=>&self.fault}.fetch_add(1,Ordering::Relaxed);}
    fn json(&self)->Value{json!({"completed":self.done.load(Ordering::Relaxed),"cancelled":self.cancelled.load(Ordering::Relaxed),"slow_consumer":self.slow.load(Ordering::Relaxed),"disconnected":self.disconnected.load(Ordering::Relaxed),"engine_fault":self.fault.load(Ordering::Relaxed)})}
}
struct ClientSink{tx:mpsc::Sender<u32>,end:oneshot::Sender<End>,counts:Arc<FinishCounts>}
impl Sink for ClientSink{
    fn closed(&self)->bool{self.tx.is_closed()}
    fn token(&mut self,id:u32)->Result<(),Delivery>{self.tx.try_send(id).map_err(|e|match e{mpsc::error::TrySendError::Full(_)=>Delivery::Full,mpsc::error::TrySendError::Closed(_)=>Delivery::Closed})}
    fn finish(self,end:End){self.counts.record(end);let _=self.end.send(end);}
}
enum Message{
    Generate{id:u64,ids:Vec<u32>,max:usize,sink:ClientSink,ack:oneshot::Sender<Result<(),Reject>>},
    Cancel{id:u64,ack:oneshot::Sender<bool>},
    Status(oneshot::Sender<Value>),
    ResetWindow(oneshot::Sender<Option<Value>>),
    Memory(oneshot::Sender<R<Value>>),
    Stop(oneshot::Sender<()>),
}
#[derive(Clone)]struct App{tx:mpsc::Sender<Message>,key:Arc<String>,ids:Arc<AtomicU64>,counts:Arc<FinishCounts>}
#[derive(Deserialize)]#[serde(deny_unknown_fields)]
struct Input{ids:Vec<u32>,max:usize,#[serde(default)]lab_pause_after_first_ms:u64}
#[derive(Deserialize)]#[serde(deny_unknown_fields)]
struct CancelInput{id:u64}
fn denied(a:&App,h:&HeaderMap)->bool{h.get("x-batch-lab-key").and_then(|x|x.to_str().ok())!=Some(a.key.as_str())}
fn fail(code:StatusCode,error:&str)->Response{(code,Json(json!({"error":error}))).into_response()}
async fn generate(State(a):State<App>,h:HeaderMap,Json(v):Json<Input>)->Response{
    if denied(&a,&h){return fail(StatusCode::FORBIDDEN,"private lab")}
    if v.lab_pause_after_first_ms>12000{return fail(StatusCode::BAD_REQUEST,"invalid lab pause")}
    let id=a.ids.fetch_add(1,std::sync::atomic::Ordering::Relaxed);
    let pause=v.lab_pause_after_first_ms;
    let(tx,mut rx)=mpsc::channel(STREAM_CAP);let(end,terminal)=oneshot::channel();let(ack,accepted)=oneshot::channel();
    if a.tx.try_send(Message::Generate{id,ids:v.ids,max:v.max,sink:ClientSink{tx,end,counts:a.counts.clone()},ack}).is_err(){return fail(StatusCode::TOO_MANY_REQUESTS,"admission inbox unavailable")}
    match tokio::time::timeout(Duration::from_secs(5),accepted).await{
        Ok(Ok(Ok(())))=>{},
        Ok(Ok(Err(Reject::Full)))=>return fail(StatusCode::TOO_MANY_REQUESTS,"queue full"),
        Ok(Ok(Err(Reject::Invalid|Reject::Unsupported|Reject::Duplicate)))=>return fail(StatusCode::BAD_REQUEST,"outside lab request contract"),
        _=>return fail(StatusCode::SERVICE_UNAVAILABLE,"admission unavailable"),
    }
    let stream=async_stream::stream!{
        yield Ok::<Event,Infallible>(Event::default().event("start").data(json!({"id":id}).to_string()));
        let mut first=true;
        while let Some(t)=rx.recv().await{
            yield Ok(Event::default().event("token").data(json!({"id":id,"token":t}).to_string()));
            // Deliberately stall the SSE consumer of the bounded actor channel.
            // This is a lab-only injection, not a claim about TCP buffering.
            if first&&pause>0{tokio::time::sleep(Duration::from_millis(pause)).await;}
            first=false;
        }
        let end=terminal.await.unwrap_or(End::Failed(Failure::EngineFault));
        match end{
            End::Completed{generated,prompt,reused,length}=>yield Ok(Event::default().event("done").data(json!({"id":id,"generated":generated,"prompt":prompt,"reused":reused,"length":length}).to_string())),
            End::Failed(why)=>yield Ok(Event::default().event("error").data(json!({"id":id,"reason":format!("{why:?}")}).to_string()))
        }
    };
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(2))).into_response()
}
async fn cancel(State(a):State<App>,h:HeaderMap,Json(v):Json<CancelInput>)->Response{
    if denied(&a,&h){return fail(StatusCode::FORBIDDEN,"private lab")}
    let(ack,rx)=oneshot::channel();
    if a.tx.try_send(Message::Cancel{id:v.id,ack}).is_err(){return fail(StatusCode::SERVICE_UNAVAILABLE,"actor unavailable")}
    match tokio::time::timeout(Duration::from_secs(5),rx).await{
        Ok(Ok(found))=>(StatusCode::OK,Json(json!({"found":found}))).into_response(),
        _=>fail(StatusCode::SERVICE_UNAVAILABLE,"cancel unavailable")
    }
}
async fn status(State(a):State<App>,h:HeaderMap)->Response{
    if denied(&a,&h){return fail(StatusCode::FORBIDDEN,"private lab")}
    let(tx,rx)=oneshot::channel();if a.tx.try_send(Message::Status(tx)).is_err(){return fail(StatusCode::SERVICE_UNAVAILABLE,"actor unavailable")}
    match tokio::time::timeout(Duration::from_secs(5),rx).await{Ok(Ok(v))=>Json(v).into_response(),_=>fail(StatusCode::SERVICE_UNAVAILABLE,"status unavailable")}
}
enum Read{Line(String),Idle,Eof}
struct Live{child:probe::OwnedChild,tx:sync::SyncSender<Vec<u8>>,rx:sync::Receiver<String>}
impl Live{
    fn start(args:&[String],safety:&mut probe::Safety,mode:LabMode,basin:bool)->R<Self>{
        Self::start_opts(args,safety,mode,basin,false,"controlled")
    }
    fn start_opts(args:&[String],safety:&mut probe::Safety,mode:LabMode,basin:bool,mtp:bool,tag:&str)->R<Self>{
        if args.len()<5||args[0]!="--real"||args[3]!="--"{return Err("invalid guarded real invocation".into())}
        let extra=&args[4..];
        if LabMode::real()?!=mode || (basin&&!mode.is_long_cache()&&!matches!(mode,LabMode::Switch|LabMode::AgentSwitch|LabMode::Holdout|LabMode::Cache|LabMode::Cache1024|LabMode::Parked|LabMode::OperationalCache)) ||
            ((mode.is_long_cache()||mode==LabMode::OperationalCache)&&!basin) ||
            (mtp&&mode!=LabMode::Mtp) || !matches!(tag,"controlled"|"1"|"2"|"repeat") ||
            extra.iter().any(|x|x.starts_with("--batch")||x.starts_with("--basinkv")||x.starts_with("--slots")||x.starts_with("--bounded-prefill"))||
            extra.iter().filter(|x|x.as_str()=="--max-context").count()!=1||!extra.windows(2).any(|w|w[0]=="--max-context"&&w[1]==mode.context().to_string())||
            (mode!=LabMode::OperationalCache&&!extra.windows(2).any(|w|w[0]=="--cpu-share"&&w[1]=="0")){
            return Err("unexpected HTTP lab engine profile".into())
        }
        safety.sample(true)?;
        let mut cmd=Command::new(&args[1]);cmd.current_dir(&args[2]).arg("--serve");
        let mut profile=false;
        for a in extra{if profile{cmd.arg(format!("{a}-{tag}"));profile=false}else{cmd.arg(a);profile=a=="--expert-profile";}}
        if basin{cmd.arg("--basinkv").arg("--basinkv-resident").arg(mode.long_resident().to_string()).arg("--basinkv-cap").arg(mode.long_cap().to_string()).args(["--basinkv-index","quest","--basinkv-kv-quant","int8"]);}else if !mode.is_cache(){cmd.arg("--batch").arg(mode.slots().to_string());}
        if mode.is_cache(){
            if extra.iter().any(|x|x.starts_with("--prompt-cache-every"))||extra.iter().filter(|x|x.as_str()=="--prompt-cache").count()!=1||!extra.windows(2).any(|w|w[0]=="--prompt-cache"&&w[1]=="2"){return Err("unexpected cache checkpoint profile".into())}
            if mode!=LabMode::Cache{cmd.args(["--prompt-cache-every","1024"]);}
        }
        if mode==LabMode::Parked{
            for (flag,value) in [("--conversation-cache-mib","1024"),("--conversation-cache-slots","2"),("--conversation-cache-min-free-mib","8192"),("--conversation-cache-min-tokens","1024")]{
                if extra.iter().filter(|x|x.as_str()==flag).count()!=1||!extra.windows(2).any(|w|w[0]==flag&&w[1]==value){return Err("unapproved parked-cache budget".into())}
            }
            if extra.iter().any(|x|x.starts_with("--conversation-spill")){return Err("unexpected spill override".into())}
            cmd.env_remove("STRATA_NO_SPILL");
        }
        if mode==LabMode::OperationalCache{
            for (flag,value) in [("--prompt-cache","2"),("--conversation-cache-mib","3072"),("--conversation-cache-slots","8"),("--conversation-cache-min-free-mib","3072"),("--conversation-cache-min-tokens","1024")]{
                if extra.iter().filter(|x|x.as_str()==flag).count()!=1||!extra.windows(2).any(|w|w[0]==flag&&w[1]==value){return Err("unapproved operational cache budget".into())}
            }
            if extra.iter().any(|x|x.starts_with("--conversation-spill")||["--prompt-cache-every","--cpu-share","--no-draft","--draft-model","--dflash2","--lookup"].iter().any(|f|x==f||x.starts_with(&format!("{f}=")))){return Err("unexpected operational numerical or disk override".into())}
            cmd.env_remove("STRATA_GDN_MMA").env_remove("STRATA_NO_SPILL");
        }
        if mode.is_long_cache(){
            let bridge=match std::env::var("QWEN_BATCH_HISTORICAL_BRIDGE").as_deref(){
                Err(std::env::VarError::NotPresent)=>false,
                Ok("1") if matches!(mode.workload(),"long-prefill-32k-zero-draft"|"long-prefill-64k-zero-draft"|"long-prefill-128k-zero-draft")=>true,
                _=>return Err("unapproved historical bridge".into()),
            };
            for (flag,value) in [("--prompt-cache",if bridge{"2".to_owned()}else{mode.long_checkpoints().to_string()}),("--conversation-cache-mib","0".to_owned())]{
                if extra.iter().filter(|x|x.as_str()==flag).count()!=1||!extra.windows(2).any(|w|w[0]==flag&&w[1]==value){return Err("unapproved long-cache budget".into())}
            }
            if extra.iter().any(|x|x.starts_with("--prompt-cache-every")||x.starts_with("--conversation-spill")||x.starts_with("--checkpoint-retain-turn")){return Err("unexpected long-cache override".into())}
            cmd.arg("--prompt-cache-every").arg(batch_profile_lab::historical_stride(mode,bridge)?.to_string());
            if batch_profile_lab::branch_retention(mode,bridge)?{cmd.arg("--checkpoint-retain-turn");}
            if batch_profile_lab::bounded_prefill(mode,bridge)?{cmd.arg("--bounded-prefill");}
        }
        if let Some(gdn)=mode.gdn_override(){
            if extra.iter().any(|x|x.starts_with("--no-draft")||x.starts_with("--draft-model")||x.starts_with("--dflash2")){return Err("unexpected draft override in diagnostic".into())}
            cmd.arg("--no-draft");
            cmd.env("STRATA_GDN_MMA",gdn);
        }
        if let Some(lookup)=mode.lookup_requested(){
            if extra.iter().any(|x|x.starts_with("--lookup")){return Err("unexpected existing lookup override".into())}
            cmd.arg("--lookup").arg(lookup.to_string());
        }
        if mtp{cmd.arg("--batch-mtp");}
        let mut child=probe::OwnedChild(cmd.env("STRATA_FREEZE_EXPERTS","1").env_remove("STRATA_BATCH_MTP").env_remove("QWEN_BATCH_PROBE_LEASE_OWNER").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit()).spawn().map_err(|e|e.to_string())?);
        let mut input=child.0.stdin.take().ok_or("missing input")?;let output=child.0.stdout.take().ok_or("missing output")?;
        let(tx,commands)=sync::sync_channel::<Vec<u8>>(8);
        std::thread::spawn(move||while let Ok(c)=commands.recv(){if input.write_all(&c).and_then(|_|input.flush()).is_err(){break}});
        let(lines,rx)=sync::sync_channel(128);
        std::thread::spawn(move||{
            let mut r=BufReader::new(output);
            loop{
                let mut b=Vec::new();
                // Bound line allocation, not merely the post-read check.
                let n=match std::io::Read::take(&mut r,16385).read_until(b'\n',&mut b){Ok(n)=>n,Err(_)=>break};
                if n==0||n>16384||!b.ends_with(b"\n"){break}
                let Ok(line)=String::from_utf8(b)else{break};
                if lines.send(line.trim_end_matches(['\r','\n']).to_owned()).is_err(){break}
            }
        });
        let mut live=Self{child,tx,rx};
        let end=Instant::now()+Duration::from_secs(150);let mut width=false;
        loop{
            safety.sample(false)?;if Instant::now()>end{return Err("engine startup deadline".into())}
            match live.read(){
                Read::Line(l) if l.starts_with("INFO ")=>{let expected=format!("batch_slots={}",if basin||mode.is_cache(){0}else{mode.slots()});width=l.split_whitespace().any(|x|x==expected);if mode==LabMode::Parked&&!l.split_whitespace().any(|x|x=="conversation_cache_mib=1024"){return Err("parked cache not negotiated".into())}if mode.is_long_cache()&&(!l.split_whitespace().any(|x|x=="bin_tok=1")||!l.split_whitespace().any(|x|x=="conversation_cache_mib=0")){return Err("long-cache binary transport or cache-off not negotiated".into())}if mode==LabMode::OperationalCache&&!(["context=131072","batch_slots=0","bin_tok=1","conversation_cache_mib=3072","conversation_cache_slots=8","conversation_cache_min_free_mib=3072"].iter().all(|f|l.split_whitespace().any(|x|x==*f))){return Err("operational cache limits not negotiated".into())}if mode.is_cache()||mode==LabMode::Mtp||mode.is_long_cache()||mode==LabMode::OperationalCache{eprintln!("LAB_NEGOTIATION {l}");}},
                Read::Line(l) if l.starts_with("READY ")=>{if !width||l.split_whitespace().nth(1).and_then(|n|n.parse::<usize>().ok())!=Some(mode.context()){return Err("unexpected engine negotiation".into())}break},
                Read::Line(l) if l.starts_with("ERR")||l.starts_with("FATAL")=>return Err(l),
                Read::Eof=>return Err("engine startup EOF".into()),
                _=>{}
            }
        }
        Ok(live)
    }
    fn send(&self,s:String)->R<()>{self.send_bytes(s.into_bytes())}
    fn send_bytes(&self,b:Vec<u8>)->R<()>{self.tx.try_send(b).map_err(|_|"engine writer unavailable".into())}
    fn read(&mut self)->Read{match self.rx.recv_timeout(Duration::from_millis(10)){Ok(s)=>Read::Line(s),Err(sync::RecvTimeoutError::Timeout)=>Read::Idle,Err(_)=>Read::Eof}}
    fn stop(mut self)->R<()>{self.send("QUIT\n".into())?;let end=Instant::now()+Duration::from_secs(10);while Instant::now()<end{if let Some(s)=self.child.0.try_wait().map_err(|e|e.to_string())?{return if s.success(){Ok(())}else{Err("engine exit failed".into())}}std::thread::sleep(Duration::from_millis(50))}Err("engine shutdown deadline".into())}
}
// Deterministic wire fixture for actual HTTP transport tests. The GPU result
// uses the real child path above, never this fixture.
struct Fake{lines:VecDeque<String>,active:BTreeMap<usize,(u32,usize,usize)>,cursor:usize}
impl Fake{
    fn new()->Self{Self{lines:VecDeque::new(),active:BTreeMap::new(),cursor:0}}
    fn send(&mut self,c:WireCommand)->R<()>{
        match c{
            WireCommand::Begin{lease,ids,max}=>{
                if self.active.contains_key(&lease.slot){return Err("busy fake slot".into())}
                let base=if ids[0]<1900{ids[0]*128+100}else{ids.iter().fold(0u32,|h,&t|h.wrapping_mul(31).wrapping_add(t))%240000};self.lines.push_back(format!("T {base}"));
                self.lines.push_back(format!("DONE 1 {} 1 1 length 0 0 0",ids.len()));
                self.lines.push_back(format!("BADM {} {}",lease.slot,if max>1{1}else{0}));
                if max>1{self.active.insert(lease.slot,(base,1,max));}
            }
            WireCommand::Stop(lease)=>{if let Some((_,n,_))=self.active.remove(&lease.slot){self.lines.push_back(format!("BDONE {} {n} cancel 1",lease.slot));}}
        }
        Ok(())
    }
    fn read(&mut self)->Read{
        if let Some(l)=self.lines.pop_front(){return Read::Line(l)}
        std::thread::sleep(Duration::from_millis(2));
        let Some((&slot,_))=self.active.range(self.cursor..).next().or_else(||self.active.iter().next()) else{return Read::Idle};
        self.cursor=slot+1;let(base,n,max)=self.active.get_mut(&slot).unwrap();let t=*base+*n as u32;*n+=1;
        if *n==*max{let n=*n;self.active.remove(&slot);self.lines.push_back(format!("BDONE {slot} {n} length 1"));}
        Read::Line(format!("BT {slot} {t}"))
    }
}
enum Engine{Live(Live),Fake(Fake)}
impl Engine{
    fn send(&mut self,c:WireCommand)->R<()>{match self{Self::Live(l)=>l.send(c.wire()),Self::Fake(f)=>f.send(c)}}
    fn read(&mut self)->Read{match self{Self::Live(l)=>l.read(),Self::Fake(f)=>f.read()}}
    fn stop(self)->R<()>{match self{Self::Live(l)=>l.stop(),Self::Fake(_)=>Ok(())}}
}
fn worker(args:Option<Vec<String>>,mut rx:mpsc::Receiver<Message>,ready:oneshot::Sender<Result<(),String>>,counts:Arc<FinishCounts>,mode:LabMode)->R<Value>{
    let real=args.is_some();let mut safety=probe::Safety::new(real);
    let mut engine=match args{Some(a)=>match Live::start(&a,&mut safety,mode,false){Ok(l)=>Engine::Live(l),Err(e)=>{let _=ready.send(Err(e.clone()));return Err(e)}},None=>Engine::Fake(Fake::new())};
    let mut actor=Actor::new(Profile::new(mode.slots(),mode.context(),8).unwrap());let begin=Instant::now();let mut last_sample=None;
    let mut peak=0;let mut peak_decoding=0;let mut peak_token_overlap=0;let mut window_peak_token_overlap=0;let mut commands=0;let mut stops=0;let mut accepted=0;let mut stopping=None;
    let mut health=Health::Paused;let mut window_paused_samples=0u64;let mut window_throttled_samples=0u64;
    let _=ready.send(Ok(()));
    let result=(||->R<()>{
        loop{
            if begin.elapsed()>if mode==LabMode::Soak{Duration::from_secs(420)}else if matches!(mode,LabMode::Wide(_)){Duration::from_secs(300)}else{LIMIT}{return Err("HTTP lab deadline".into())}
            safety.sample(false)?;
            let now=begin.elapsed().as_millis() as u64;
            let observed=if real{safety.last.saturating_duration_since(begin).as_millis() as u64}else{now};
            if last_sample!=Some(observed){
                let sample=if real{Sample{observed_ms:observed,gpu_c:safety.current_temp,vram_mib:safety.current_vram,ram_mib:safety.current_ram,lease_valid:true}}else{Sample{observed_ms:observed,gpu_c:50,vram_mib:6900,ram_mib:9500,lease_valid:true}};
                health=actor.observe(now,sample).map_err(str::to_owned)?;last_sample=Some(observed);
                if actor.count()>actor.active(){
                    if health==Health::Paused{window_paused_samples+=1;}
                    if health==Health::Throttled{window_throttled_samples+=1;}
                }
            }
            for _ in 0..32{
                match rx.try_recv(){
                    Ok(Message::Generate{id,ids,max,sink,ack})=>{
                        let r=if stopping.is_some()||ack.is_closed(){Err(Reject::Unavailable)}else{actor.submit(id,ids,max,sink)};
                        if r.is_ok(){accepted+=1}let _=ack.send(r);
                    },
                    Ok(Message::Cancel{id,ack})=>{let found=actor.cancel(id,Failure::Cancelled);let _=ack.send(found);},
                    Ok(Message::Status(tx))=>{let _=tx.send(json!({"active":actor.active(),"decoding":actor.decoding(),"requests":actor.count(),"peak_active":peak,"peak_decoding":peak_decoding,"peak_token_overlap":peak_token_overlap,"window_peak_token_overlap":window_peak_token_overlap,"window_paused_samples":window_paused_samples,"window_throttled_samples":window_throttled_samples,"starts":commands,"stops":stops,"accepted":accepted,"terminals":counts.json()}));},
                    Ok(Message::ResetWindow(tx))=>{
                        let idle=actor.count()==0&&actor.active()==0&&stopping.is_none();
                        let fresh=now>=observed&&now-observed<=2000;
                        let ready=idle&&fresh&&health==Health::Ready&&(!real||safety.current_temp<=60);
                        let info=if ready{
                            window_peak_token_overlap=0;window_paused_samples=0;window_throttled_samples=0;
                            Some(json!({"start_gpu_c":if real{Some(safety.current_temp)}else{None},"sample_age_ms":now-observed}))
                        }else{None};
                        let _=tx.send(info);
                    },
                    Ok(Message::Memory(tx))=>{
                        if actor.count()!=0||actor.active()!=0||mode!=LabMode::Soak{let _=tx.send(Err("memory observation requires drained soak window".into()));}
                        else{let pid=match &engine{Engine::Live(l)=>Some(l.child.0.id()),Engine::Fake(_)=>None};let result=batch_http_soak::sample_memory(pid,&mut safety);if let Err(e)=&result{let _=tx.send(Err(e.clone()));return Err(e.clone())}let _=tx.send(result);}
                    },
                    Ok(Message::Stop(tx))=>{stopping=Some(tx);},
                    Err(mpsc::error::TryRecvError::Empty)=>break,
                    Err(mpsc::error::TryRecvError::Disconnected) if stopping.is_some()=>break,
                    Err(mpsc::error::TryRecvError::Disconnected)=>return Err("HTTP actor inbox disconnected".into()),
                }
            }
            if stopping.is_some()&&actor.count()==0{break}
            for c in actor.tick(now).map_err(str::to_owned)?{
                match &c{WireCommand::Begin{..}=>commands+=1,WireCommand::Stop(_)=>stops+=1}
                engine.send(c)?;
            }
            peak=peak.max(actor.active());
            match engine.read(){Read::Line(l)=>{actor.line(&l).map_err(|e|format!("{e}: {l}"))?;if l.starts_with("BT "){let n=actor.decoding();peak_token_overlap=peak_token_overlap.max(n);window_peak_token_overlap=window_peak_token_overlap.max(n);}},Read::Idle=>{},Read::Eof=>return Err("engine EOF".into())}
            peak_decoding=peak_decoding.max(actor.decoding());
        }
        Ok(())
    })();
    if let Err(e)=result{actor.abort_all();return Err(e)}
    engine.stop()?;if let Some(tx)=stopping{let _=tx.send(());}
    Ok(json!({"peak_active":peak,"peak_decoding":peak_decoding,"peak_token_overlap":peak_token_overlap,"starts":commands,"stops":stops,"accepted":accepted,"terminals":counts.json(),"sampled_peak_gpu_c":if real{Some(safety.peak_temp)}else{None},"sampled_peak_vram_mib":if real{Some(safety.peak_vram)}else{None},"sampled_min_free_ram_mib":if real{Some(safety.min_ram)}else{None}}))
}
#[derive(Debug,Default,Serialize)]struct Trace{id:u64,tokens:Vec<u32>,terminal:Option<Value>}
struct Stream{response:reqwest::Response,buffer:Vec<u8>}
impl Stream{
    async fn event(&mut self)->R<Option<(String,Value)>>{
        loop{
            if let Some(i)=self.buffer.windows(2).position(|s|s==b"\n\n"){
                let frame=String::from_utf8(self.buffer.drain(..i+2).collect()).map_err(|e|e.to_string())?;
                let mut kind=None;let mut data=None;
                for l in frame.lines(){if let Some(x)=l.strip_prefix("event:"){kind=Some(x.trim().to_owned())}else if let Some(x)=l.strip_prefix("data:"){data=Some(serde_json::from_str::<Value>(x.trim()).map_err(|e|e.to_string())?)}}
                if let(Some(k),Some(d))=(kind,data){return Ok(Some((k,d)))}continue
            }
            match tokio::time::timeout(Duration::from_secs(30),self.response.chunk()).await.map_err(|_|"SSE read timeout")?.map_err(|e|e.to_string())?{
                Some(b)=>{if self.buffer.len()+b.len()>65536{return Err("SSE frame overflow".into())}self.buffer.extend_from_slice(&b)},
                None=>return Ok(None)
            }
        }
    }
    async fn start(&mut self)->R<u64>{match self.event().await?{Some((k,v)) if k=="start"=>v["id"].as_u64().ok_or("missing request id".into()),_=>Err("missing SSE start".into())}}
    async fn rest(mut self,id:u64)->R<Trace>{
        let mut t=Trace{id,..Default::default()};
        while let Some((k,v))=self.event().await?{
            if v["id"].as_u64()!=Some(id)||t.terminal.is_some(){return Err("cross-request SSE or duplicate terminal".into())}
            match k.as_str(){
                "token"=>t.tokens.push(v["token"].as_u64().filter(|x|*x<248320).ok_or("bad SSE token")? as u32),
                "done"|"error"=>{t.terminal=Some(json!({"kind":k,"data":v}));},
                _=>return Err("unexpected SSE event".into())
            }
        }
        if t.terminal.is_none(){return Err("missing SSE terminal".into())}Ok(t)
    }
}
fn prompt(i:usize)->Vec<u32>{(0..128).map(|k|40+i as u32+(k%8) as u32*100).collect()}
async fn open(c:&reqwest::Client,url:&str,key:&str,i:usize,max:usize)->R<Stream>{
    open_with_pause(c,url,key,i,max,0).await
}
async fn open_with_pause(c:&reqwest::Client,url:&str,key:&str,i:usize,max:usize,pause:u64)->R<Stream>{
    open_ids(c,url,key,&prompt(i),max,pause).await
}
async fn open_ids(c:&reqwest::Client,url:&str,key:&str,ids:&[u32],max:usize,pause:u64)->R<Stream>{
    let response=c.post(format!("{url}/lab/generate")).header("x-batch-lab-key",key).json(&json!({"ids":ids,"max":max,"lab_pause_after_first_ms":pause})).send().await.map_err(|e|e.to_string())?;
    if !response.status().is_success(){return Err(format!("HTTP admission {}",response.status()))}
    if !response.headers().get("content-type").and_then(|s|s.to_str().ok()).is_some_and(|s|s.starts_with("text/event-stream")){return Err("not SSE".into())}
    Ok(Stream{response,buffer:vec![]})
}
async fn full(c:&reqwest::Client,url:&str,key:&str,i:usize)->R<Trace>{let mut s=open(c,url,key,i,128).await?;let id=s.start().await?;s.rest(id).await}
fn completed(t:&Trace)->bool{t.tokens.len()==128&&t.terminal.as_ref().is_some_and(|v|v["kind"]=="done"&&v["data"]["generated"]==128&&v["data"]["prompt"]==128)}
async fn wide_trials(c:&reqwest::Client,url:&str,key:&str,n:usize,unauthorized:bool,invalid:bool,tx:&mpsc::Sender<Message>)->R<Value>{
    let mut arms=Vec::new();
    let mut reference:Vec<Vec<u32>>=Vec::new();
    let mut valid=true;let mut unique=std::collections::BTreeSet::new();
    for (index,width) in [1,n,n,1].into_iter().enumerate(){
        let waiting=Instant::now();
        let readiness=loop{
            let (ack,rx)=oneshot::channel();tx.send(Message::ResetWindow(ack)).await.map_err(|_|"window reset unavailable")?;
            if let Some(info)=tokio::time::timeout(Duration::from_secs(5),rx).await.map_err(|_|"window reset timeout")?.map_err(|_|"window reset lost")?{break info}
            if waiting.elapsed()>Duration::from_secs(60){return Err("fresh cool idle window unavailable".into())}
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        let pre_arm_wait_ms=waiting.elapsed().as_millis();
        let start=Instant::now();
        let traces=if width==1{
            let mut traces=Vec::with_capacity(n);for i in 0..n{traces.push(full(c,url,key,i).await?)}traces
        }else{
            futures_util::future::try_join_all((0..n).map(|i|full(c,url,key,i))).await?
        };
        let elapsed=start.elapsed().as_millis().max(1);
        let status=c.get(format!("{url}/lab/status")).header("x-batch-lab-key",key).send().await.map_err(|e|e.to_string())?.error_for_status().map_err(|e|e.to_string())?.json::<Value>().await.map_err(|e|e.to_string())?;
        let outputs:Vec<_>=traces.iter().map(|t|t.tokens.clone()).collect();
        if index==0{reference=outputs.clone();}
        let match_reference=outputs==reference;
        let peak=status["window_peak_token_overlap"].as_u64().unwrap_or(0);
        let drained=status["active"]==0&&status["decoding"]==0&&status["requests"]==0;
        let all_complete=traces.iter().all(|t|completed(t)&&unique.insert(t.id));
        valid&=match_reference&&all_complete&&drained&&peak==width as u64;
        let tokens:usize=traces.iter().map(|t|t.tokens.len()).sum();
        arms.push(json!({"mode":if width==1{"serial".into()}else{format!("batch{width}")},"elapsed_ms":elapsed,"pre_arm_wait_ms":pre_arm_wait_ms,"start_gpu_c":readiness["start_gpu_c"],"start_sample_age_ms":readiness["sample_age_ms"],"paused_samples":status["window_paused_samples"],"throttled_samples":status["window_throttled_samples"],"output_tokens":tokens,"tps":tokens as f64*1000./elapsed as f64,"peak_token_overlap":peak,"drained":drained,"exact_reference":match_reference,"traces":traces}));
        eprintln!("HTTP_WIDE_ARM width={width} index={index} output={tokens} elapsed_ms={elapsed} peak_token_overlap={peak} pre_arm_wait_ms={pre_arm_wait_ms} paused_samples={} throttled_samples={}",status["window_paused_samples"],status["window_throttled_samples"]);
    }
    let s=c.get(format!("{url}/lab/status")).header("x-batch-lab-key",key).send().await.map_err(|e|e.to_string())?.error_for_status().map_err(|e|e.to_string())?.json::<Value>().await.map_err(|e|e.to_string())?;
    let counts=json!({"completed":4*n,"cancelled":0,"slow_consumer":0,"disconnected":0,"engine_fault":0});
    let ok=valid&&unauthorized&&invalid&&s["terminals"]==counts&&s["accepted"]==4*n&&s["starts"]==4*n&&s["stops"]==0&&s["peak_token_overlap"]==n;
    Ok(json!({"ok":ok,"unauthorized_rejected":unauthorized,"invalid_context_rejected":invalid,"trial_order":"ABBA","pacing":"fresh_ready_max_60c","slots":n,"context_per_sequence":if n==8{2048}else{4096},"prompt_tokens":128,"max_new_per_request":128,"arms":arms,"status":s}))
}
async fn run(args:Option<Vec<String>>,mode:LabMode)->R<Value>{
    let real=args.is_some();let(tx,rx)=mpsc::channel(16);let(rtx,rrx)=oneshot::channel();
    let counts=Arc::new(FinishCounts::default());let wc=counts.clone();
    let w=tokio::task::spawn_blocking(move||worker(args,rx,rtx,wc,mode));
    tokio::time::timeout(Duration::from_secs(160),rrx).await.map_err(|_|"startup timeout")?.map_err(|_|"worker startup failure")??;
    let key=uuid::Uuid::new_v4().to_string();
    let app=App{tx:tx.clone(),key:Arc::new(key.clone()),ids:Arc::new(AtomicU64::new(1)),counts};
    let listener=tokio::net::TcpListener::bind(("127.0.0.1",0)).await.map_err(|e|e.to_string())?;
    let url=format!("http://{}",listener.local_addr().map_err(|e|e.to_string())?);
    let (close,sclosed)=oneshot::channel::<()>();
    let server=tokio::spawn(async move{axum::serve(listener,Router::new().route("/lab/generate",post(generate)).route("/lab/cancel",post(cancel)).route("/lab/status",get(status)).layer(DefaultBodyLimit::max(65536)).with_state(app)).with_graceful_shutdown(async{let _=sclosed.await;}).await});
    let client=reqwest::Client::builder().pool_max_idle_per_host(0).timeout(Duration::from_secs(90)).build().map_err(|e|e.to_string())?;
    let tests=async{
        let unauthorized=client.get(format!("{url}/lab/status")).send().await.map_err(|e|e.to_string())?.status()==StatusCode::FORBIDDEN;
        let invalid=client.post(format!("{url}/lab/generate")).header("x-batch-lab-key",&key).json(&json!({"ids":[42],"max":4096})).send().await.map_err(|e|e.to_string())?.status()==StatusCode::BAD_REQUEST;
        if let LabMode::Wide(n)=mode{
            return wide_trials(&client,&url,&key,n,unauthorized,invalid,&tx).await;
        }
        if mode==LabMode::Soak{return batch_http_soak::run(&client,&url,&key,&tx,real,unauthorized,invalid).await}
        let a=full(&client,&url,&key,0).await?;let b=full(&client,&url,&key,1).await?;
        let (x,y)=tokio::try_join!(full(&client,&url,&key,0),full(&client,&url,&key,1))?;
        let mut target=open(&client,&url,&key,0,128).await?;let target_id=target.start().await?;
        let mut survivor=open(&client,&url,&key,1,128).await?;let survivor_id=survivor.start().await?;
        // Wait for a target token before cancelling, so this exercises the
        // wire rather than just cancelling a queued request.
        let first=target.event().await?.ok_or("target ended before token")?;
        if first.0!="token"{return Err("target missing token".into())}
        let response=client.post(format!("{url}/lab/cancel")).header("x-batch-lab-key",&key).json(&json!({"id":target_id})).send().await.map_err(|e|e.to_string())?.json::<Value>().await.map_err(|e|e.to_string())?;
        let (mut cut,keep)=tokio::try_join!(target.rest(target_id),survivor.rest(survivor_id))?;
        cut.tokens.insert(0,first.1["token"].as_u64().ok_or("bad target token")? as u32);
        let cancellation=response["found"]==true&&cut.terminal.as_ref().is_some_and(|t|t["kind"]=="error"&&t["data"]["reason"]=="Cancelled")&&cut.tokens.len()<128&&a.tokens.starts_with(&cut.tokens)&&completed(&keep)&&keep.tokens==b.tokens;
        let mut dropped=open(&client,&url,&key,0,128).await?;let _=dropped.start().await?;let _=dropped.event().await?;drop(dropped);
        let after=full(&client,&url,&key,1).await?;
        let mut slow=open_with_pause(&client,&url,&key,0,128,if real{12000}else{1000}).await?;let slow_id=slow.start().await?;
        let (slow_trace,slow_survivor)=tokio::try_join!(slow.rest(slow_id),full(&client,&url,&key,1))?;
        let slow_isolation=slow_trace.terminal.as_ref().is_some_and(|t|t["kind"]=="error"&&t["data"]["reason"]=="SlowConsumer")&&
            !slow_trace.tokens.is_empty()&&slow_trace.tokens.len()<=STREAM_CAP+1&&a.tokens.starts_with(&slow_trace.tokens)&&completed(&slow_survivor)&&slow_survivor.tokens==b.tokens;
        let idle_end=Instant::now()+Duration::from_secs(30);
        let mut stats;
        loop{stats=client.get(format!("{url}/lab/status")).header("x-batch-lab-key",&key).send().await.map_err(|e|e.to_string())?.json::<Value>().await.map_err(|e|e.to_string())?;if stats["requests"]==0&&stats["active"]==0{break}if Instant::now()>idle_end{return Err("actor did not drain".into())}tokio::time::sleep(Duration::from_millis(50)).await}
        let equality=[&a,&b,&x,&y,&keep,&after].iter().all(|t|completed(t))&&a.tokens==x.tokens&&b.tokens==y.tokens&&after.tokens==b.tokens;
        let disconnect=stats["terminals"]["disconnected"]==1;
        let terminal_counts=stats["terminals"]==json!({"completed":7,"cancelled":1,"slow_consumer":1,"disconnected":1,"engine_fault":0});
        let ok=unauthorized&&invalid&&equality&&cancellation&&slow_isolation&&disconnect&&terminal_counts&&stats["peak_decoding"].as_u64().unwrap_or(0)>=2&&stats["stops"].as_u64().unwrap_or(0)>=3&&stats["accepted"]==10;
        Ok::<Value,String>(json!({"ok":ok,"unauthorized_rejected":unauthorized,"invalid_context_rejected":invalid,"raw_token_equivalence":equality,"cancel_isolation":cancellation,"slow_consumer_isolation":slow_isolation,"disconnect_isolation":disconnect,"terminal_counts_match":terminal_counts,"actor_drained":true,"status":stats,"serial":[a,b],"parallel":[x,y],"cancelled":cut,"survivor":keep,"after_disconnect":after,"slow_consumer":slow_trace,"slow_survivor":slow_survivor}))
    }.await;
    // Always stop the worker after all HTTP response bodies are dropped.
    let _=close.send(());
    let(s,done)=oneshot::channel();let _=tx.send(Message::Stop(s)).await;drop(tx);
    let _=tokio::time::timeout(Duration::from_secs(30),done).await;
    let metrics=w.await.map_err(|e|e.to_string())??;
    let _=tokio::time::timeout(Duration::from_secs(5),server).await;
    let mut report=tests?;report["scope"]=json!(if real{"actual engine through isolated loopback raw-token HTTP/SSE"}else{"synthetic engine through actual loopback HTTP/SSE"});report["workload"]=json!(mode.workload());report["metrics"]=metrics;report["production_modified"]=json!(false);
    Ok(report)
}
#[tokio::main]
async fn main(){
    let args:Vec<_>=std::env::args().skip(1).collect();
    let result=if args==["--evaluate-cost"]{batch_profile_lab::cost_report()}
    else if args==["--plan-prefill"]{batch_profile_lab::plan_prefill()}
    else if args==["--self-test"]{run(None,LabMode::Isolation).await}
    else if args==["--self-test-wide","4"]{run(None,LabMode::Wide(4)).await}
    else if args==["--self-test-wide","8"]{run(None,LabMode::Wide(8)).await}
    else if args==["--self-test-soak"]{run(None,LabMode::Soak).await}
    else if args.first().is_some_and(|a|a=="--real"){match LabMode::real(){
        Ok(mode @ (LabMode::Switch|LabMode::AgentSwitch))=>tokio::task::spawn_blocking(move||batch_profile_lab::run(&args,mode)).await.map_err(|e|e.to_string()).and_then(|r|r),
        Ok(LabMode::Holdout)=>tokio::task::spawn_blocking(move||batch_profile_lab::run_holdout(&args)).await.map_err(|e|e.to_string()).and_then(|r|r),
        Ok(LabMode::Mtp)=>tokio::task::spawn_blocking(move||batch_profile_lab::run_mtp(&args)).await.map_err(|e|e.to_string()).and_then(|r|r),
        Ok(mode @ (LabMode::Cache|LabMode::Cache1024|LabMode::Parked))=>tokio::task::spawn_blocking(move||batch_profile_lab::run_cache(&args,mode)).await.map_err(|e|e.to_string()).and_then(|r|r),
        Ok(LabMode::OperationalCache)=>tokio::task::spawn_blocking(move||batch_profile_lab::run_operational_cache(&args)).await.map_err(|e|e.to_string()).and_then(|r|r),
        Ok(mode @ (LabMode::LongCache(_)|LabMode::LongCacheReverse32|LabMode::LongCacheTrial(_)))=>tokio::task::spawn_blocking(move||batch_profile_lab::run_long_cache(&args,mode)).await.map_err(|e|e.to_string()).and_then(|r|r),
        Ok(mode)=>run(Some(args),mode).await,Err(e)=>Err(e)}}
    else{Err("use --self-test, --self-test-wide 4|8, or guarded --real".into())};
    match result{Ok(r)=>{println!("{r}");if r["ok"]!=true{std::process::exit(1)}},Err(e)=>{eprintln!("{e}");std::process::exit(1)}}
}
