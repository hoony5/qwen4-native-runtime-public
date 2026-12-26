//! Single-owner Rust inference backend. Function calls are returned to the client, never executed here.
#[path="native_domain_http.rs"]
mod domain_http;
use crate::{BASE,progress::{Err,invalid},native_tokens::Tok,native_engine::{Engine,Event,Snapshots,SLACK},native_wire::{Wire,Dialect},native_contract::{self,Mode}};
use axum::{Router,body::{Body,to_bytes},extract::State,http::{Request,Response,Method,StatusCode}};
use bytes::Bytes;
use serde_json::{json,Value};
use std::{fs,io,path::Path,sync::{Arc,Mutex},time::{Duration,Instant}};
use tokio::sync::{mpsc,Mutex as Gate};
type Http=Response<Body>;
fn response(code:StatusCode,b:Body,ct:&str)->Http{Response::builder().status(code).header("Content-Type",ct).header("Cache-Control","no-store").body(b).unwrap()}
fn json_response(code:StatusCode,v:Value)->Http{response(code,Body::from(v.to_string()),"application/json")}
fn fail(code:StatusCode,s:&str)->Http{json_response(code,json!({"error":{"type":"invalid_request_error","message":s}}))}
use crate::native_dialect::text;
use crate::native_vision as vision;
struct Job{ids:Vec<u32>,max:u32,keys:String,model:String,stream:bool,usage:bool,dialect:Dialect,plan:Value,thinking:bool,mode:Mode,images:vision::Input,ping:Duration,prefill:bool,inline:bool,continuation:bool,advanced:bool,language_ko:bool}
fn prepare(tok:&Tok,d:Dialect,mut b:Value,vision_enabled:bool,advanced_enabled:bool,language_enabled:bool,context:usize)->Result<Job,Err>{
 crate::native_options::normalize(&mut b,false)?;
 let advanced=crate::native_options::advanced(&b);
 if advanced&&!advanced_enabled{return Err(invalid("Advanced sampling is not available on the configured engine"))}
 let prefill=crate::native_options::prefill(&b);let continuation=crate::native_options::continuation(&b);let inline=crate::native_options::inline(&b);
 if prefill&&advanced{return Err(invalid("Prefill-only requests cannot sample tokens"))}
 if (prefill||continuation||inline)&&d!=Dialect::Chat{return Err(invalid("This request option requires Chat Completions"))}
 if prefill&&continuation{return Err(invalid("prefill and continuation are distinct operations"))}
 if b["store"]==true||(!b["n"].is_null()&&b["n"]!=1)||(!b["reasoning_budget_tokens"].is_null()&&b["reasoning_budget_tokens"]!=0)||(!b["truncation"].is_null()&&b["truncation"]!="disabled"){return Err(invalid("unsupported native option; use compatibility mode"))}
 let mode=Mode::prepare(d,&b)?;
 if continuation&&mode.buffered(){return Err(invalid("Continuation requires a text answer; a partial schema or tool call cannot be revalidated as a suffix"))}
 if inline&&matches!(&mode,Mode::Json{..}|Mode::Tools{final_schema:Some(_),..}){return Err(invalid("Inline reasoning conflicts with a JSON-only output contract"))}
 let images=vision::normalize(d,&mut b,vision_enabled)?;
 if prefill&&!images.empty(){return Err(invalid("The installed GENI engine does not support zero-token image KV prefill"))}
 if !images.empty()&&!b["_qwen_cache"].is_null(){return Err(invalid("image requests do not use text SSD snapshots"))}
 let language_ko=crate::language_policy::admit(&b,language_enabled,!mode.buffered()&&images.empty())?;
 let model=b["model"].as_str().unwrap_or(BASE).to_owned();if ![BASE,"Qwen4-35B-A3B-Single","qwen4-35b-a3b-ud-iq4_xs"].contains(&model.as_str()){return Err(invalid("unknown model"))}
 let mut msgs=vec![];
 let sys=match d{Dialect::Messages=>&b["system"],Dialect::Responses=>&b["instructions"],Dialect::Chat=>&Value::Null};
 if !sys.is_null(){msgs.push(json!({"role":"system","content":text(sys)?}));}
 let raw=crate::native_dialect::history(d,&b)?;
 if language_ko&&raw.iter().any(|m|m["role"]=="tool"||!native_contract::empty(&m["tool_calls"])){return Err(invalid("strict language policy does not accept tool history"))}
 let raw_len=raw.len();let mut open_reasoning=false;
 for (i,m) in raw.into_iter().enumerate(){
  let role=m["role"].as_str().ok_or_else(||invalid("role required"))?;
  if !matches!(role,"user"|"assistant"|"system"|"developer"|"tool"){return Err(invalid("unsupported message or tool history"))}
  let role=if role=="developer"{"system"}else{role};
  let mut reason=m["reasoning_content"].as_str().unwrap_or("").to_owned();
  let mut content=if role=="assistant"&&m["content"].is_null(){String::new()}else{text(&m["content"])?};
  let mut closed_reasoning=false;
  if role=="assistant"&&inline&&reason.is_empty(){
   if let Some(rest)=content.strip_prefix("<think>"){
    if let Some((r,c))=rest.split_once("</think>"){reason=r.to_owned();content=c.to_owned();closed_reasoning=true;}
    else{reason=rest.to_owned();content.clear();if continuation&&i+1==raw_len{open_reasoning=true;}}
   }
  }
  if continuation&&i+1==raw_len&&role=="assistant"&&content.is_empty()&&!reason.is_empty()&&!closed_reasoning{open_reasoning=true;}
  if role=="assistant"&&content.trim().is_empty()&&reason.is_empty()&&native_contract::empty(&m["tool_calls"])&&!(continuation&&i+1==raw_len){continue}
  msgs.push(json!({"role":role,"content":content,"reasoning_content":reason,"tool_calls":m["tool_calls"]}));
 }
 if continuation{
  if raw_len==0||msgs.last().is_none_or(|m|m["role"]!="assistant"||!native_contract::empty(&m["tool_calls"])){return Err(invalid("continue_final_message requires a final assistant text turn"))}
 }else if msgs.last().is_none_or(|m|m["role"]!="user"&&m["role"]!="tool"&&!(prefill&&m["role"]=="assistant")){return Err(invalid("final user or tool turn required"))}
 let effort=b["chat_template_kwargs"]["reasoning_effort"].as_str().or(b["reasoning_effort"].as_str()).or(b["reasoning"]["effort"].as_str()).or(b["output_config"]["effort"].as_str()).unwrap_or("xhigh");
 let effort=if b["chat_template_kwargs"]["enable_thinking"]==false{"off"}else{effort};
 if !matches!(effort,"xhigh"|"high"|"medium"|"low"|"off"){return Err(invalid("unsupported effort"))}
 let mut prompt=json!({"messages":msgs,"effort":effort,"preserve":b["chat_template_kwargs"]["preserve_thinking"].as_bool().unwrap_or(true),"tools":mode.specs(),"instruction":mode.instruction()});
 if prefill{prompt["prefill"]=json!(true);}
 if continuation{prompt["continuation"]=json!(true);prompt["open_reasoning"]=json!(open_reasoning);}
 if !images.empty(){prompt["image_marker"]=json!(images.marker);}
 let ids=tok.prompt(&prompt)?;
 if !images.empty(){
  vision::expand(&ids,&vec![1;images.len()],tok.id("<|vision_start|>").ok_or_else(||invalid("vision start token missing"))?,tok.id("<|image_pad|>").ok_or_else(||invalid("image pad token missing"))?,tok.id("<|vision_end|>").ok_or_else(||invalid("vision end token missing"))?)?;
 }
 let room=context.checked_sub(ids.len()+SLACK).filter(|n|*n>0).ok_or_else(||invalid("context overflow; no prompt truncation"))?;
 let cap=match d{Dialect::Chat=>if b["max_completion_tokens"].is_null(){&b["max_tokens"]}else{&b["max_completion_tokens"]},Dialect::Messages=>&b["max_tokens"],Dialect::Responses=>&b["max_output_tokens"]};
 let cap=if cap.is_null(){0}else{cap.as_i64().filter(|n|*n>=-1).ok_or_else(||invalid("invalid output cap"))?};
 if cap>room as i64&&room<1024{return Err(invalid("context leaves insufficient output room"))}
 let max=if prefill{0}else if cap<=0{room}else{(cap as usize).min(room)} as u32;
 let mut keys=String::new();
 for(src,dst,lo,hi,default)in [("temperature","temperature",0.,2.,0.),("top_p","top_p",0.,1.,1.),("min_p","min_p",0.,1.,0.),("repetition_penalty","penalty_repeat",0.1,4.,1.),("presence_penalty","penalty_present",-2.,2.,0.),("frequency_penalty","penalty_freq",-2.,2.,0.)]{
  if !b[src].is_null(){let n=b[src].as_f64().filter(|n|n.is_finite()&&*n>=lo&&*n<=hi).ok_or_else(||invalid("invalid sampling value"))?;if n!=default{keys+=&format!(" {dst}={n}")}}
 }
 if !b["top_k"].is_null(){let n=b["top_k"].as_u64().filter(|n|*n<=248320).ok_or_else(||invalid("invalid top_k"))?;keys+=&format!(" top_k={}",if advanced{n}else if n==0{64}else{n.min(64)})}
 if !b["seed"].is_null(){let n=b["seed"].as_i64().ok_or_else(||invalid("invalid seed"))?;if n>=0{keys+=&format!(" seed={n}")}}
 if keys.contains("penalty_"){
  let window=if b["penalty_last_n"].is_null(){64}else{b["penalty_last_n"].as_i64().filter(|n|(-1..=context as i64).contains(n)).ok_or_else(||invalid("invalid penalty_last_n"))?};
  if window==0{keys=keys.split_whitespace().filter(|k|!k.starts_with("penalty_")).map(|k|format!(" {k}")).collect();}
  else{keys+=&format!(" penalty_last_n={}",if window<0{context as i64}else{window});}
 }
 keys+=&crate::native_options::logit_bias(&b["logit_bias"],248320)?;
 keys+=&crate::native_options::advanced_keys(&b);
 if language_ko{keys+=" lang_profile=ko";}
 Ok(Job{ids,max,keys,model,stream:b["stream"]==true,usage:b["stream_options"]["include_usage"]==true,dialect:d,plan:b["_qwen_cache"].clone(),thinking:if continuation{open_reasoning}else{effort!="off"},mode,images,ping:crate::native_options::heartbeat(&b),prefill,inline,continuation,advanced,language_ko})
}
struct Status{v:Value,last:Instant,requests:u64}
struct App{tok:Arc<Tok>,cfg:Value,snap:Snapshots,engine:Mutex<Option<Engine>>,status:Mutex<Status>,gate:Arc<Gate<()>>,cancel_epoch:std::sync::atomic::AtomicU64,vision:Option<vision::Config>,vision_cache:Mutex<vision::Cache>,harness_lease_file:Option<std::path::PathBuf>,harness_lease_identity:Option<String>,context:usize,idle_unload:Duration,expert_ram_mib:Option<u64>}
impl App{
 fn update(&self,v:Value){let mut s=self.status.lock().unwrap();for(k,v)in v.as_object().unwrap(){s.v[k]=v.clone();}}
 fn phase(&self,p:&str,n:usize){self.update(json!({"busy":true,"phase":p,"prompt_tokens":n,"generated":0,"qwen_prefill_processed":0,"qwen_prefill_total":n,"qwen_prefill_reused":0}));}
 fn load(&self,e:&mut Option<Engine>)->Result<(),Err>{if e.is_none(){self.update(json!({"loaded":false,"phase":"loading"}));*e=Some(Engine::start(&self.cfg)?);self.update(json!({"loaded":true,"advanced_sampling_engine_verified":e.as_ref().is_some_and(|e|e.advanced_sampling)}));}Ok(())}
 fn event(&self,e:Event)->Result<(),Err>{match e{Event::Prefill(n,t)=>self.update(json!({"qwen_prefill_processed":n,"qwen_prefill_total":t})),Event::Reuse(n)=>self.update(json!({"qwen_prefill_reused":n})),Event::Session(n,t)=>self.update(json!({"phase":"SSD snapshot I/O","io_bytes":n,"io_total_bytes":t})),Event::Token(_)=>return Err(invalid("unexpected prefill token"))};Ok(())}
 fn encode_images(&self,j:&mut Job,allow_gpu:bool,cancel:&impl Fn()->bool)->Result<Option<vision::Encoded>,Err>{
  if j.images.empty(){return Ok(None)}
  let cfg=self.vision.as_ref().ok_or_else(||invalid("vision unavailable"))?;
  let mut cache=self.vision_cache.lock().map_err(|_|invalid("vision cache unavailable"))?;
  let encoded=cache.encode(cfg,&j.images,allow_gpu,cancel)?;
  let pad=self.tok.id("<|image_pad|>").ok_or_else(||invalid("missing image pad"))?;
  j.ids=vision::expand(&j.ids,&encoded.counts,self.tok.id("<|vision_start|>").ok_or_else(||invalid("missing vision start"))?,pad,self.tok.id("<|vision_end|>").ok_or_else(||invalid("missing vision end"))?)?;
  let room=self.context.checked_sub(j.ids.len()+SLACK).filter(|n|*n>0).ok_or_else(||invalid("image tokens exceed available context"))?;
  j.max=j.max.min(room as u32);
  j.keys+=&format!(" image_pad={pad} img_keys={}",encoded.keys);
  Ok(Some(encoded))
 }
}
enum Output{Ready(usize),Boundary(bool),Delta(bool,String),Done(Value),Error(&'static str)}
struct Decode{reason:bool,pending:Vec<u8>,reason_n:u64,buffer:Option<String>,tool_offsets:Vec<usize>,tools:bool}
impl Decode{
 fn flush(&mut self,tx:&mpsc::Sender<Output>,end:bool)->Result<(),Err>{
  let mut s=String::new();let mut pos=0;
  while pos<self.pending.len(){match std::str::from_utf8(&self.pending[pos..]){Ok(t)=>{s+=t;pos=self.pending.len()},Err(e)=>{let n=e.valid_up_to();s+=std::str::from_utf8(&self.pending[pos..pos+n])?;pos+=n;if let Some(k)=e.error_len(){s.push('\u{fffd}');pos+=k}else{if end{s.push('\u{fffd}');pos=self.pending.len()}break}}}}
  self.pending.drain(..pos);if !s.is_empty(){
   if let Some(b)=self.buffer.as_mut().filter(|_|!self.reason){if b.len().saturating_add(s.len())>native_contract::MAX_BUFFER{return Err(invalid("structured answer exceeds buffer budget"))}b.push_str(&s);}
   else{tx.blocking_send(Output::Delta(self.reason,s)).map_err(|_|invalid("cancelled"))?;}
  }Ok(())
 }
 fn push(&mut self,t:&Tok,id:u32,tx:&mpsc::Sender<Output>)->Result<(),Err>{
  match t.literal(id){"</think>"=>{self.flush(tx,true)?;self.reason=false;tx.blocking_send(Output::Boundary(false)).map_err(|_|invalid("cancelled"))?;return Ok(())},"<think>"=>{self.flush(tx,true)?;self.reason=true;tx.blocking_send(Output::Boundary(true)).map_err(|_|invalid("cancelled"))?;return Ok(())},"<|im_end|>"|"<|endoftext|>"=>return Ok(()),_=>{}}
  if self.tools&&!self.reason&&t.literal(id)=="<tool_call>"{self.flush(tx,true)?;self.tool_offsets.push(self.buffer.as_ref().unwrap().len());}
  if self.reason{self.reason_n+=1}self.pending.extend(t.raw_token(id)?);self.flush(tx,false)
 }
}
fn infer(a:Arc<App>,mut j:Job,tx:mpsc::Sender<Output>,guard:tokio::sync::OwnedMutexGuard<()>,epoch:u64){
 let mut e=a.engine.lock().unwrap();
 let cancel=||tx.is_closed()||a.cancel_epoch.load(std::sync::atomic::Ordering::SeqCst)!=epoch;
 let mut engine_touched=false;
 let result=(||->Result<Value,Err>{
  if cancel(){return Err(invalid("cancelled"))}
  let encoded=if j.images.empty(){None}else{
   a.phase("encoding images",j.ids.len());
   a.encode_images(&mut j,e.is_none(),&cancel)?
  };
  let vision_info=encoded.as_ref().map(|v|json!({"images":v.counts.len(),"image_tokens":v.counts.iter().sum::<usize>(),"cache_hits":v.hits,"encoder":v.mode})).unwrap_or(Value::Null);
  a.update(json!({"vision":vision_info}));
  tx.blocking_send(Output::Ready(j.ids.len())).map_err(|_|invalid("cancelled"))?;
  a.phase("loading",j.ids.len());if cancel(){return Err(invalid("cancelled"))}engine_touched=true;a.load(&mut e)?;
  let mut obs=Value::Null;
  if !j.plan.is_null(){
   if j.plan["auth"]!=a.snap.cfg.secret{return Err(invalid("invalid cache authorization"))}
   let id=j.plan["request_id"].as_str().filter(|s|s.len()==32&&s.bytes().all(|b|b.is_ascii_hexdigit())).ok_or_else(||invalid("invalid cache correlation"))?;
   let mut c=json!({"action":"miss","tokens":0,"bytes":0,"native_ms":0.});
   let plan=(||->Result<(),Err>{
    let r=j.plan["restore"].as_array().ok_or_else(||invalid("invalid cache plan"))?;if r.len()>8{return Err(invalid("too many cache keys"))}
    if let Some(common)=e.as_ref().unwrap().longer_warm_prefix(&j.ids,a.snap.max_tokens){
     c=json!({"action":"skipped","reason":"longer_warm_prefix","warm_prefix_candidate_tokens":common,"tokens":0,"bytes":0,"native_ms":0.});
     return Ok(())
    }
    for k in r{a.phase("restoring SSD cache",j.ids.len());if let Some(v)=a.snap.restore(e.as_mut().unwrap(),&j.ids,k.as_str().ok_or_else(||invalid("invalid cache key"))?,&cancel,|ev|a.event(ev))?{c=v;return Ok(())}}
    if let Some(k)=j.plan["save"].as_str(){a.phase("reading prompt for SSD cache",j.ids.len());c=a.snap.save(e.as_mut().unwrap(),&j.ids,k,&cancel,|ev|a.event(ev))?.unwrap_or(json!({"action":"skipped","tokens":0,"bytes":0,"native_ms":0.}));}Ok(())
   })();
   if plan.is_err(){*e=None;if cancel(){return Err(invalid("cancelled"))}a.load(&mut e)?;c=json!({"action":"skipped","tokens":0,"bytes":0,"native_ms":0.});}
   c["request_id"]=json!(id);obs=c;
  }
  a.phase("reading the prompt",j.ids.len());
  let turn=j.ids.iter().rposition(|id|Some(*id)==a.tok.id("<|im_start|>"));
  let mut dec=Decode{reason:j.thinking,pending:vec![],reason_n:0,buffer:(!j.prefill&&j.mode.buffered()).then(String::new),tool_offsets:vec![],tools:!j.prefill&&matches!(&j.mode,Mode::Tools{..})};
  let mut n=0;let mut start=None;
  let event=|ev|match ev{Event::Token(id)=>{dec.push(&a.tok,id,&tx)?;n+=1;let t=*start.get_or_insert_with(Instant::now);a.update(json!({"phase":if dec.reason{"thinking"}else{"answering"},"generated":n,"tokens_per_s":n as f64/t.elapsed().as_secs_f64().max(0.001)}));Ok(())},_=>a.event(ev)};
  let engine=e.as_mut().unwrap();
  if j.language_ko&&!engine.language_policy{return Err(invalid("language policy engine capability mismatch"))}
 if j.advanced&&!engine.advanced_sampling{return Err(invalid("Advanced sampling engine capability mismatch"))}
  let d=if let Some(v)=&encoded{engine.gen_image(&j.ids,j.max,&j.keys,turn,&v.path,&cancel,event)?}else{engine.gen(&j.ids,j.max,&j.keys,turn,&cancel,event)?};
  if j.advanced&&d.sampling_trace.as_ref().is_none_or(|v|v["draws"].as_u64().is_none_or(|n|n!=d.generated)){
   return Err(invalid("advanced sampling did not execute for every generated token"))
  }
  if !j.advanced&&d.sampling_trace.is_some(){return Err(invalid("unexpected advanced sampler state"))}
  dec.flush(&tx,true)?;
  if !matches!(d.finish.as_str(),"stop"|"length"){return Err(invalid("unexpected finish reason"))}
  let mut calls=vec![];
  if let Some(content)=dec.buffer.take(){
   let answer=j.mode.finish_buffered(content,&dec.tool_offsets,&d.finish)?;
   if !answer.text.is_empty(){tx.blocking_send(Output::Delta(false,answer.text)).map_err(|_|invalid("cancelled"))?;}
   calls=answer.calls;
  }
  let finish=if calls.is_empty(){d.finish.as_str()}else{"tool_calls"};
  a.update(json!({"qwen_cache":obs,"generated":d.generated,"advanced_sampling_request":j.advanced,"sampling_trace":d.sampling_trace}));
  let reused=d.reused.min(d.prompt);
  Ok(json!({"finish":finish,"tool_calls":calls,"prefill_only":j.prefill,"usage":{"prompt_tokens":d.prompt,"completion_tokens":d.generated,"total_tokens":d.prompt+d.generated,"prompt_tokens_details":{"cached_tokens":reused},"completion_tokens_details":{"reasoning_tokens":dec.reason_n}},"timings":{"cache_n":reused,"prompt_n":d.prompt-reused,"prompt_ms":d.prompt_ms,"prompt_per_second":(d.prompt-reused) as f64*1000./d.prompt_ms.max(0.001),"predicted_n":d.generated,"predicted_ms":d.decode_ms,"predicted_per_second":d.generated as f64*1000./d.decode_ms.max(0.001),"sampling_trace":d.sampling_trace,"language_policy":if j.language_ko{"strict;profile=ko"}else{"off"}}}))
 })();
 if result.is_err()&&engine_touched{*e=None;}
 {let mut s=a.status.lock().unwrap();s.last=Instant::now();s.v["busy"]=json!(false);s.v["loaded"]=json!(e.is_some());s.v["phase"]=json!(if result.is_ok(){"complete"}else{"failed"});}
 drop(e);drop(guard);
 match result{Ok(v)=>{let _=tx.blocking_send(Output::Done(v));},Err(err)=>{eprintln!("[native] {err}");let _=tx.blocking_send(Output::Error(if !engine_touched{"Image preparation failed or request cancelled"}else{"Native inference failed; retry after the engine drains"}));}}
}
async fn handle(State(a):State<Arc<App>>,req:Request<Body>)->Http{
 let method=req.method().clone();let path=req.uri().path().to_owned();
 // A scoped Gateway request may never be accepted by the legacy
 // shared engine, even across a backend restart/config mismatch.
 if req.headers().contains_key("x-qwen-auth-domain"){return fail(StatusCode::FORBIDDEN,"Authenticated native domain required")}
 if method==Method::GET{
  let s=a.status.lock().unwrap();let loaded=s.v["loaded"]==true;let vision=a.vision.is_some();
  let v=match path.as_str(){
   "/health"=>json!({"status":"ok","service":"strata","native_backend":true,"native_text_only":!vision,"native_function_tools":["chat_completions","messages","responses"],"native_structured_output":"prompt_and_validate","max_context":a.context,"expert_ram_mib":a.expert_ram_mib,"hardware_profile":a.cfg["hardware_profile"],"model":BASE,"loaded":loaded,"images":vision,"audio":false,"video":false,"api_key":false,"api_monitor":false,"image_generation":false,"advanced_sampling":a.cfg["advanced_sampling"]==true,"advanced_sampling_engine_verified":s.v["advanced_sampling_engine_verified"]==true,"language_policy_ko_configured":!a.cfg["language_policy_ko"].is_null()}),
   "/status"=>s.v.clone(),
   "/v1/status"=>json!({"activity":{"in_flight":if a.gate.try_lock().is_err(){1}else{0},"requests":s.requests},"loaded":loaded,"harness_reservation_identity":a.harness_lease_identity,"gateway_only_generation":a.cfg["gateway_only_generation"]==true}),
   "/slots"=>if s.v["busy"]==true{json!([{"id":0,"is_processing":true,"n_ctx":a.context}])}else{json!([])},
   "/v1/models"|"/models"=>json!({"object":"list","data":([BASE,"qwen4-35b-a3b-ud-iq4_xs","Qwen4-35B-A3B-Single"].iter().map(|m|json!({"id":m,"object":"model","status":{"value":if loaded{"loaded"}else{"unloaded"}},"context_length":a.context,"max_model_len":a.context,"max_context_length":a.context,"meta":{"n_ctx":a.context},"architecture":{"input_modalities":if vision{vec!["text","image"]}else{vec!["text"]},"output_modalities":["text"]}})).collect::<Vec<_>>()) }),
   "/props"=>json!({"model_alias":BASE,"default_generation_settings":{"n_ctx":a.context},"total_slots":1,"modalities":{"vision":vision,"audio":false,"video":false},"native_text_only":!vision,"advanced_sampling":a.cfg["advanced_sampling"]==true}),
   _=>return fail(StatusCode::NOT_FOUND,"not found")
  };return json_response(StatusCode::OK,v)
 }
 if method!=Method::POST{return fail(StatusCode::NOT_FOUND,"not found")}
 if path=="/qwen-internal/cancel"{
  if req.headers().get("X-Qwen-Thermal-Token").and_then(|x|x.to_str().ok())!=Some(a.snap.cfg.secret.as_str()){return fail(StatusCode::FORBIDDEN,"internal control denied")}
  a.cancel_epoch.fetch_add(1,std::sync::atomic::Ordering::SeqCst);
  return json_response(StatusCode::OK,json!({"cancel_requested":true}))
 }
 let epoch=a.cancel_epoch.load(std::sync::atomic::Ordering::SeqCst);
 let guard=match a.gate.clone().try_lock_owned(){Ok(g)=>g,Err(_)=>return fail(StatusCode::TOO_MANY_REQUESTS,"native backend busy")};
 if path=="/unload"{let c=a.clone();let r=tokio::task::spawn_blocking(move||{let _g=guard;*c.engine.lock().unwrap()=None;c.update(json!({"loaded":false,"busy":false,"phase":"idle"}));}).await;return if r.is_ok(){json_response(StatusCode::OK,json!({"status":"unloaded"}))}else{fail(StatusCode::BAD_GATEWAY,"unload failed")}}
 let counting=matches!(path.as_str(),"/v1/messages/count_tokens"|"/v1/responses/input_tokens");
 let d=match path.as_str(){"/v1/messages/count_tokens"=>Dialect::Messages,"/v1/responses/input_tokens"=>Dialect::Responses,_=>match Dialect::path(&path){Some(d)=>d,None=>return fail(StatusCode::NOT_FOUND,"not found")}};
 if !crate::harness_reservation::native(a.harness_lease_file.as_deref(),req.headers(),&a.snap.cfg.secret){return fail(StatusCode::TOO_MANY_REQUESTS,"GPU reserved by the local harness")}
 if a.cfg["gateway_only_generation"]==true&&!crate::harness_reservation::private_gateway(req.headers(),&a.snap.cfg.secret){return fail(StatusCode::FORBIDDEN,"Inference requires the local Gateway")}
 let b=match tokio::time::timeout(Duration::from_secs(30),to_bytes(req.into_body(),8*1024*1024)).await{Ok(Ok(b))=>b,_=>return fail(StatusCode::BAD_REQUEST,"invalid body")};
 let v:Value=match serde_json::from_slice(&b){Ok(v)=>v,Err(_)=>return fail(StatusCode::BAD_REQUEST,"invalid JSON")};
 if !v["_qwen_cache"].is_null()&&v["_qwen_cache"]["auth"]!=a.snap.cfg.secret{return fail(StatusCode::BAD_REQUEST,"invalid cache authorization")}
 let t=a.tok.clone();let vision_enabled=a.vision.is_some();let advanced_enabled=a.cfg["advanced_sampling"]==true;let language_enabled=!a.cfg["language_policy_ko"].is_null();
 let context=a.context;
 let mut j=match tokio::task::spawn_blocking(move||prepare(&t,d,v,vision_enabled,advanced_enabled,language_enabled,context)).await{Ok(Ok(j))=>j,Ok(Err(e))=>return fail(StatusCode::BAD_REQUEST,&e.to_string()),Err(_)=>return fail(StatusCode::BAD_GATEWAY,"native preparation failed")};
 if counting{
  if !j.images.empty(){
   let c=a.clone();let r=tokio::task::spawn_blocking(move||{
    let _guard=guard;
    let cancel=||c.cancel_epoch.load(std::sync::atomic::Ordering::SeqCst)!=epoch;
    c.encode_images(&mut j,false,&cancel)?;
    Ok::<_,Err>(j.ids.len())
   }).await;
   let n=match r{Ok(Ok(n))=>n,_=>return fail(StatusCode::BAD_REQUEST,"Image token calculation failed")};
   return json_response(StatusCode::OK,if d==Dialect::Responses{json!({"object":"response.input_tokens","input_tokens":n})}else{json!({"input_tokens":n})});
  }
  // The same prompt renderer/tokenizer as inference, with no engine load or request count.
  return json_response(StatusCode::OK,if d==Dialect::Responses{json!({"object":"response.input_tokens","input_tokens":j.ids.len()})}else{json!({"input_tokens":j.ids.len()})});
 }
 let mut w=Wire::new(j.dialect,j.model.clone(),j.ids.len());w.set_inline(j.inline,j.continuation,j.thinking&&!j.prefill);let stream=j.stream;let usage=j.usage;let ping=j.ping;
 {let mut s=a.status.lock().unwrap();s.requests+=1;s.v["busy"]=json!(true);s.v["qwen_cache"]=Value::Null;s.v["vision"]=Value::Null;s.v["advanced_sampling_request"]=Value::Null;s.v["sampling_trace"]=Value::Null;}
 let(tx,rx)=mpsc::channel(64);let app=a.clone();tokio::task::spawn_blocking(move||infer(app,j,tx,guard,epoch));
 render(w,stream,usage,ping,d,rx).await
}
async fn render(mut w:Wire,stream:bool,usage:bool,ping:Duration,d:Dialect,mut rx:mpsc::Receiver<Output>)->Http{
 if stream{
  let body=async_stream::stream!{
   let mut beat=tokio::time::interval(ping);
   beat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
   loop{let out=tokio::select!{x=rx.recv()=>x,_=beat.tick()=>{yield Ok::<Bytes,io::Error>(Bytes::from_static(b": keepalive\n\n"));continue}};
    let Some(out)=out else{break};
    match out{
    Output::Ready(n)=>{w.set_prompt(n);for v in w.start(){yield Ok(w.frame(&v));}},
    Output::Boundary(reason)=>for v in w.boundary(reason){yield Ok(w.frame(&v));},
    Output::Delta(r,t)=>for v in w.delta(r,&t){yield Ok(w.frame(&v));},
    Output::Done(v)=>{for v in w.finish(v,usage){yield Ok(w.frame(&v));}if d==Dialect::Chat{yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));}return;},
    Output::Error(message)=>{let e=w.error(message);yield Ok(w.frame(&e));if d==Dialect::Chat{yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));}return;}
   }}
   let e=w.error("native inference disconnected");yield Ok(w.frame(&e));
  };return response(StatusCode::OK,Body::from_stream(body),"text/event-stream")
 }
 while let Some(out)=rx.recv().await{match out{Output::Ready(n)=>{w.set_prompt(n);w.start();},Output::Boundary(reason)=>{w.boundary(reason);},Output::Delta(r,t)=>{w.delta(r,&t);},Output::Done(v)=>{w.finish(v,true);return json_response(StatusCode::OK,w.final_json())},Output::Error(message)=>return fail(StatusCode::BAD_GATEWAY,message)}}
 fail(StatusCode::BAD_GATEWAY,"native inference disconnected")
}
pub async fn serve(config:&Path,cache_path:&Path)->Result<(),Err>{
 let cfg:Value=serde_json::from_slice(&fs::read(config)?)?;
 // Presence selects the isolated route set; malformed configuration
 // must never fall back to the legacy shared engine.
 if cfg.get("authenticated_cache_domain").is_some(){return domain_http::serve(cfg,cache_path).await;}
 let snap=Snapshots::open(cache_path)?;
 let context=crate::hardware_profile::context(&cfg)?;
 let idle_unload=crate::hardware_profile::idle(&cfg)?;
 let args:Vec<String>=serde_json::from_value(cfg["args"].clone())?;
 let expert_ram_mib=crate::hardware_profile::number_arg(&args,"--ram-experts-mib")?;
 let tok=Tok::load(Path::new(cfg["tokenizer"].as_str().ok_or_else(||invalid("missing tokenizer"))?))?;
 crate::language_policy::table(&cfg)?;
 let port=cfg["port"].as_u64().filter(|p|*p>=1024&&*p<=65535).ok_or_else(||invalid("invalid port"))? as u16;
 let vision=vision::Config::load(&cfg,&snap.cfg.directory)?;
 let harness_lease_file=crate::harness_reservation::configured(&cfg["harness_lease_file"])?;
 let harness_lease_identity=harness_lease_file.as_deref().map(crate::harness_reservation::identity).transpose()?;
 if !cfg["gateway_only_generation"].is_null()&&!cfg["gateway_only_generation"].is_boolean(){return Err(invalid("invalid Gateway-only generation flag"))}
 if cfg["gateway_only_generation"]==true&&(harness_lease_identity.is_none()||snap.cfg.secret.len()<32){return Err(invalid("Gateway-only generation requires private reservation identity"))}
 let a=Arc::new(App{tok:Arc::new(tok),cfg,snap,engine:Mutex::new(None),status:Mutex::new(Status{v:json!({"busy":false,"loaded":false,"phase":"idle","generated":0,"prompt_tokens":0}),last:Instant::now(),requests:0}),gate:Arc::new(Gate::new(())),cancel_epoch:std::sync::atomic::AtomicU64::new(0),vision,vision_cache:Mutex::new(vision::Cache::default()),harness_lease_file,harness_lease_identity,context,idle_unload,expert_ram_mib});
 let idle=a.clone();let task=tokio::spawn(async move{loop{tokio::time::sleep(Duration::from_secs(5)).await;if let Ok(g)=idle.gate.clone().try_lock_owned(){let expired={let s=idle.status.lock().unwrap();s.v["loaded"]==true&&s.last.elapsed()>=idle.idle_unload};if expired{let c=idle.clone();let _=tokio::task::spawn_blocking(move||{let _g=g;*c.engine.lock().unwrap()=None;c.update(json!({"loaded":false,"phase":"idle"}));}).await;}}}});
 let l=tokio::net::TcpListener::bind(("127.0.0.1",port)).await?;
 if let Some(v)=&a.vision{v.cleanup_abandoned()?;}
 println!("Native Rust backend 127.0.0.1:{port}; vision={}",a.vision.is_some());
 let result=axum::serve(l,Router::new().fallback(handle).with_state(a.clone())).with_graceful_shutdown(async{let _=tokio::signal::ctrl_c().await;}).await;
 task.abort();let _=tokio::task::spawn_blocking(move||{*a.engine.lock().unwrap()=None;}).await;result?;Ok(())
}

#[cfg(test)]
mod agent_flow_effort_tests {
    use super::*;

    // Explicit opt-in: verify the installed tokenizer, without loading the
    // model or touching a running inference server.
    #[test]
    #[ignore = "requires the installed Qwen tokenizer pack"]
    fn role_effort_reaches_real_model_prompt() {
        let pack = std::env::var_os("QWEN_AGENT_FLOW_TOKENIZER_PACK")
            .expect("set the installed tokenizer pack explicitly");
        let tok = Tok::load(Path::new(&pack)).unwrap();
        let body = json!({
            "model":crate::agent_flow_effort::MODEL,
            "messages":[{"role":"user","content":"Return the approved artifact."}],
            "stream":false,"parallel_tool_calls":false,"max_tokens":128,
            "reasoning_effort":"medium"
        });
        let render = |body| {
            let job = prepare(&tok, Dialect::Chat, body, false, false, false, crate::hardware_profile::MAX_CONTEXT).unwrap();
            assert_eq!(job.model, crate::agent_flow_effort::MODEL);
            assert_eq!(job.max, 128);
            assert!(job.thinking);
            let mut bytes = Vec::new();
            for id in job.ids {
                bytes.extend(tok.raw_token(id).unwrap());
            }
            String::from_utf8(bytes).unwrap()
        };
        let ordinary = render(crate::force_effort(crate::CHAT, body.clone()));
        let prefix = "<|im_start|>system\nReasoning effort is set to ";
        assert!(ordinary.starts_with(&format!("{prefix}xhigh.")));
        for effort in ["xhigh", "high", "medium", "low"] {
            let mut request = body.clone();
            request["reasoning_effort"] = json!(effort);
            let admitted = crate::agent_flow_effort::admit(&request).unwrap();
            let prompt = render(crate::agent_flow_effort::apply(request, admitted));
            assert_eq!(
                prompt,
                ordinary.replacen(&format!("{prefix}xhigh."), &format!("{prefix}{effort}."), 1),
                "only the requested native effort may change"
            );
        }
    }
}
