//! Text and validated client-owned function calls across all three dialects.
use serde_json::{json,Value};
use bytes::Bytes;
use std::time::{SystemTime,UNIX_EPOCH};
use uuid::Uuid;
#[derive(Clone,Copy,PartialEq,Eq)]
pub enum Dialect{Chat,Messages,Responses}
impl Dialect{
 pub fn path(p:&str)->Option<Self>{match p{"/v1/chat/completions"=>Some(Self::Chat),"/v1/messages"=>Some(Self::Messages),"/v1/responses"=>Some(Self::Responses),_=>None}}
}
fn uid(p:&str)->String{format!("{p}_{}",Uuid::new_v4().simple())}
struct Block{id:String,reason:bool,text:String}
impl Block{
 fn anthropic(&self)->Value{if self.reason{json!({"type":"thinking","thinking":self.text})}else{json!({"type":"text","text":self.text})}}
 fn part(&self)->Value{if self.reason{json!({"type":"reasoning_text","text":self.text})}else{json!({"type":"output_text","text":self.text,"annotations":[],"logprobs":[]})}}
 fn item(&self,status:&str)->Value{if self.reason{json!({"id":self.id,"type":"reasoning","status":status,"summary":[],"content":[self.part()]})}else{json!({"id":self.id,"type":"message","role":"assistant","status":status,"content":[self.part()]})}}
}
pub struct Wire{
 d:Dialect,id:String,model:String,created:u64,seq:u64,blocks:Vec<Block>,opened:bool,prompt:u64,done:Value,tool_items:Vec<Value>,
 inline:bool,inline_open:bool,inline_initial:bool,
}
impl Wire{
 pub fn new(d:Dialect,model:String,prompt:usize)->Self{Self{d,id:uid(match d{Dialect::Chat=>"chatcmpl",Dialect::Messages=>"msg",Dialect::Responses=>"resp"}),model,created:SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),seq:0,blocks:vec![],opened:false,prompt:prompt as u64,done:Value::Null,tool_items:vec![],inline:false,inline_open:false,inline_initial:false}}
 pub fn set_inline(&mut self,inline:bool,continuing:bool,initial_reason:bool){
  self.inline=inline&&self.d==Dialect::Chat;self.inline_open=self.inline&&continuing&&initial_reason;self.inline_initial=self.inline&&!continuing&&initial_reason;
 }
 pub fn boundary(&mut self,reason:bool)->Vec<Value>{
  if !self.inline||self.inline_open==reason{return vec![]}
  self.inline_open=reason;
  self.delta_raw(false,if reason{"<think>"}else{"</think>"})
 }
 pub fn set_prompt(&mut self,prompt:usize){self.prompt=prompt as u64;}
 fn chat(&self,delta:Value,finish:Value)->Value{json!({"id":self.id,"object":"chat.completion.chunk","created":self.created,"model":self.model,"choices":[{"index":0,"delta":delta,"finish_reason":finish}]})}
 fn event(&mut self,k:&str,mut data:Value)->Value{data["type"]=json!(k);if self.d==Dialect::Responses{data["sequence_number"]=json!(self.seq);self.seq+=1;}data}
 fn stop_reason(&self)->&'static str{match self.done["finish"].as_str(){Some("length")=>"max_tokens",Some("tool_calls")=>"tool_use",_=>"end_turn"}}
 fn message(&self,finished:bool)->Value{
  let u=&self.done["usage"];json!({"id":self.id,"type":"message","role":"assistant","model":self.model,
   "content":if finished{self.blocks.iter().map(Block::anthropic).chain(self.tool_items.iter().cloned()).collect::<Vec<_>>()}else{vec![]},
   "stop_reason":if finished{json!(self.stop_reason())}else{Value::Null},"stop_sequence":null,
   "usage":{"input_tokens":self.prompt,"output_tokens":u["completion_tokens"].as_u64().unwrap_or(0),"cache_read_input_tokens":u["prompt_tokens_details"]["cached_tokens"].as_u64().unwrap_or(0)}})
 }
 fn responses(&self,finished:bool)->Value{
  let u=&self.done["usage"];let length=self.done["finish"]=="length";
  json!({"id":self.id,"object":"response","created_at":self.created,"status":if !finished{"in_progress"}else if length{"incomplete"}else{"completed"},"model":self.model,
   "output":self.blocks.iter().enumerate().map(|(i,b)|b.item(if finished{if length&&i+1==self.blocks.len(){"incomplete"}else{"completed"}}else{"in_progress"})).chain(self.tool_items.iter().cloned()).collect::<Vec<_>>(),
   "error":null,"incomplete_details":if finished&&length{json!({"reason":"max_output_tokens"})}else{Value::Null},"store":false,"tools":[],
   "usage":if finished{json!({"input_tokens":self.prompt,"input_tokens_details":u["prompt_tokens_details"],"output_tokens":u["completion_tokens"],"output_tokens_details":u["completion_tokens_details"],"total_tokens":u["total_tokens"]})}else{Value::Null}})
 }
 pub fn start(&mut self)->Vec<Value>{match self.d{
  Dialect::Chat=>{let mut events=vec![self.chat(json!({"role":"assistant"}),Value::Null)];if self.inline_initial{self.inline_initial=false;events.extend(self.boundary(true));}events},
  Dialect::Messages=>vec![self.event("message_start",json!({"message":self.message(false)}))],
  Dialect::Responses=>{let v=self.responses(false);vec![self.event("response.created",json!({"response":v})),self.event("response.in_progress",json!({"response":v}))]}
 }}
 fn close(&mut self,status:&str)->Vec<Value>{
  if !self.opened{return vec![]}self.opened=false;let i=self.blocks.len()-1;
  if self.d==Dialect::Chat{return vec![]}
  if self.d==Dialect::Messages{return vec![self.event("content_block_stop",json!({"index":i}))]}
  let b=&self.blocks[i];let reason=b.reason;let item=b.item(status);let id=b.id.clone();let part=b.part();
  let mut out=vec![self.event(if reason{"response.reasoning_text.done"}else{"response.output_text.done"},json!({"item_id":id,"output_index":i,"content_index":0,"text":part["text"]}))];
  if !reason{out.push(self.event("response.content_part.done",json!({"item_id":id,"output_index":i,"content_index":0,"part":part})))}
  out.push(self.event("response.output_item.done",json!({"output_index":i,"item":item})));out
 }
 pub fn delta(&mut self,reason:bool,t:&str)->Vec<Value>{
  if self.inline{let mut out=self.boundary(reason);out.extend(self.delta_raw(false,t));out}
  else{self.delta_raw(reason,t)}
 }
 fn delta_raw(&mut self,reason:bool,t:&str)->Vec<Value>{
  let mut out=vec![];
  if !self.opened||self.blocks.last().is_none_or(|b|b.reason!=reason){
   out.extend(self.close("completed"));let i=self.blocks.len();
   self.blocks.push(Block{id:uid(if reason{"rs"}else{"msg"}),reason,text:String::new()});self.opened=true;
   let b=self.blocks.last().unwrap();
   if self.d==Dialect::Messages{out.push(self.event("content_block_start",json!({"index":i,"content_block":b.anthropic()})))}
   else if self.d==Dialect::Responses{let mut v=b.item("in_progress");if !reason{v["content"]=json!([]);}let id=b.id.clone();let part=b.part();out.push(self.event("response.output_item.added",json!({"output_index":i,"item":v})));if !reason{out.push(self.event("response.content_part.added",json!({"item_id":id,"output_index":i,"content_index":0,"part":part})));}}
  }
  let i=self.blocks.len()-1;self.blocks[i].text+=t;
  match self.d{
   Dialect::Chat=>out.push(self.chat(if reason{json!({"reasoning_content":t})}else{json!({"content":t})},Value::Null)),
   Dialect::Messages=>out.push(self.event("content_block_delta",json!({"index":i,"delta":if reason{json!({"type":"thinking_delta","thinking":t})}else{json!({"type":"text_delta","text":t})}}))),
   Dialect::Responses=>out.push(self.event(if reason{"response.reasoning_text.delta"}else{"response.output_text.delta"},json!({"item_id":self.blocks[i].id,"output_index":i,"content_index":0,"delta":t}))),
  }out
 }
 pub fn finish(&mut self,v:Value,include_usage:bool)->Vec<Value>{
  self.done=v;let length=self.done["finish"]=="length";let mut out=self.close(if length{"incomplete"}else{"completed"});
  match self.d{
  Dialect::Chat=>{
   if let Some(calls)=self.done["tool_calls"].as_array(){for(i,call)in calls.iter().enumerate(){let mut c=call.clone();c["index"]=json!(i);out.push(self.chat(json!({"tool_calls":[c]}),Value::Null));}}
   let mut f=self.chat(json!({}),self.done["finish"].clone());f["timings"]=self.done["timings"].clone();if self.done["prefill_only"]==true{f["prefill_only"]=json!(true);}out.push(f);if include_usage||self.done["prefill_only"]==true{out.push(json!({"id":self.id,"object":"chat.completion.chunk","created":self.created,"model":self.model,"choices":[],"usage":self.done["usage"],"timings":self.done["timings"]}));}
  },
   Dialect::Messages=>{
    let calls=self.done["tool_calls"].as_array().cloned().unwrap_or_default();
    for c in calls{
      let args=c["function"]["arguments"].as_str().unwrap_or("");
      let input:Value=serde_json::from_str(args).expect("validated function arguments");
      let index=self.blocks.len()+self.tool_items.len();
      let item=json!({"type":"tool_use","id":c["id"],"name":c["function"]["name"],"input":input});
      let mut start=item.clone();start["input"]=json!({});
      out.push(self.event("content_block_start",json!({"index":index,"content_block":start})));
      out.push(self.event("content_block_delta",json!({"index":index,"delta":{"type":"input_json_delta","partial_json":args}})));
      out.push(self.event("content_block_stop",json!({"index":index})));
      self.tool_items.push(item);
    }
    out.push(self.event("message_delta",json!({"delta":{"stop_reason":self.stop_reason(),"stop_sequence":null},"usage":{"output_tokens":self.done["usage"]["completion_tokens"]}})));
    out.push(self.event("message_stop",json!({})));
   },
   Dialect::Responses=>{
    let calls=self.done["tool_calls"].as_array().cloned().unwrap_or_default();
    for c in calls{
      let id=uid("fc");let index=self.blocks.len()+self.tool_items.len();
      let item=json!({"id":id,"type":"function_call","call_id":c["id"],"name":c["function"]["name"],"arguments":c["function"]["arguments"],"status":"completed"});
      let mut start=item.clone();start["arguments"]=json!("");start["status"]=json!("in_progress");
      out.push(self.event("response.output_item.added",json!({"output_index":index,"item":start})));
      out.push(self.event("response.function_call_arguments.delta",json!({"item_id":id,"output_index":index,"delta":item["arguments"]})));
      out.push(self.event("response.function_call_arguments.done",json!({"item_id":id,"output_index":index,"arguments":item["arguments"]})));
      out.push(self.event("response.output_item.done",json!({"output_index":index,"item":item})));
      self.tool_items.push(item);
    }
    let r=self.responses(true);out.push(self.event(if length{"response.incomplete"}else{"response.completed"},json!({"response":r,"timings":self.done["timings"]})));
   },
  }out
 }
 pub fn final_json(&self)->Value{match self.d{
  Dialect::Chat=>{
   let content=self.blocks.iter().filter(|b|!b.reason).map(|b|b.text.as_str()).collect::<String>();
   let mut message=json!({"role":"assistant","content":content,"reasoning_content":self.blocks.iter().filter(|b|b.reason).map(|b|b.text.as_str()).collect::<String>()});
   if self.done["finish"]=="tool_calls"{if content.is_empty(){message["content"]=Value::Null;}message["tool_calls"]=self.done["tool_calls"].clone();}
   if self.inline{message.as_object_mut().unwrap().remove("reasoning_content");}
   let mut response=json!({"id":self.id,"object":"chat.completion","created":self.created,"model":self.model,"choices":[{"index":0,"message":message,"finish_reason":self.done["finish"]}],"usage":self.done["usage"],"timings":self.done["timings"]});
   if self.done["prefill_only"]==true{response["prefill_only"]=json!(true);}response
  },
  Dialect::Messages=>self.message(true),Dialect::Responses=>self.responses(true)
 }}
 pub fn frame(&self,v:&Value)->Bytes{Bytes::from(if self.d==Dialect::Chat{format!("data: {v}\n\n")}else{format!("event: {}\ndata: {v}\n\n",v["type"].as_str().unwrap_or("error"))})}
 pub fn error(&mut self,message:&str)->Value{
   match self.d{
     Dialect::Responses=>self.event("error",json!({"code":"server_error","message":message,"param":null})),
     _=>json!({"type":"error","error":{"type":"server_error","message":message}})
   }
 }
}
#[cfg(test)]mod tests{
 use super::*;
 #[test]fn inline_reasoning_preserves_boundaries_and_suffix(){
  let mut w=Wire::new(Dialect::Chat,"m".into(),10);w.set_inline(true,false,true);
  let mut events=w.start();events.extend(w.delta(true,"thinking"));events.extend(w.boundary(false));events.extend(w.delta(false,"42"));
  w.finish(json!({"finish":"stop","usage":{"completion_tokens":3}}),true);
  let v=w.final_json();assert_eq!(v["choices"][0]["message"]["content"],"<think>thinking</think>42");assert!(v["choices"][0]["message"].get("reasoning_content").is_none());
  let joined=events.iter().filter_map(|v|v["choices"][0]["delta"]["content"].as_str()).collect::<String>();assert_eq!(joined,"<think>thinking</think>42");
  let mut w=Wire::new(Dialect::Chat,"m".into(),10);w.set_inline(true,true,true);w.start();w.delta(true,"more");w.boundary(false);w.delta(false,"42");
  w.finish(json!({"finish":"stop"}),false);assert_eq!(w.final_json()["choices"][0]["message"]["content"],"more</think>42");
  let mut w=Wire::new(Dialect::Chat,"m".into(),10);w.set_inline(true,false,false);w.start();w.finish(json!({"finish":"stop","prefill_only":true,"usage":{"completion_tokens":0}}),true);
  assert_eq!(w.final_json()["choices"][0]["message"]["content"],"");assert_eq!(w.final_json()["prefill_only"],true);
 }
 #[test]fn text_and_reasoning_contract(){
  for d in [Dialect::Chat,Dialect::Messages,Dialect::Responses]{
   let mut w=Wire::new(d,"m".into(),42);let mut events=w.start();events.extend(w.delta(true,"검토"));events.extend(w.delta(false,"정답"));events.extend(w.finish(json!({"finish":"stop","usage":{"completion_tokens":2}}),true));
   let v=w.final_json().to_string();assert!(v.contains("검토")&&v.contains("정답"));
   if d==Dialect::Responses{for(i,e)in events.iter().enumerate(){assert_eq!(e["sequence_number"],i as u64)}assert_eq!(events.last().unwrap()["type"],"response.completed")}
  }
 }
 #[test]fn function_call_wire_contract(){
  let call=json!({"id":"call_a","type":"function","function":{"name":"f","arguments":"{\"x\":2}"}});
  for d in [Dialect::Chat,Dialect::Messages,Dialect::Responses]{
   let mut w=Wire::new(d,"m".into(),12);let mut events=w.start();
   events.extend(w.delta(true,"compute"));events.extend(w.finish(json!({"finish":"tool_calls","tool_calls":[call.clone()],"usage":{"completion_tokens":5}}),true));
   let v=w.final_json();
   match d{
    Dialect::Chat=>{assert_eq!(v["choices"][0]["finish_reason"],"tool_calls");assert_eq!(v["choices"][0]["message"]["tool_calls"][0],call);}
    Dialect::Messages=>{
     assert_eq!(v["stop_reason"],"tool_use");assert_eq!(v["content"][1],json!({"type":"tool_use","id":"call_a","name":"f","input":{"x":2}}));
     assert!(events.iter().any(|e|e["type"]=="content_block_delta"&&e["delta"]["type"]=="input_json_delta"&&e["index"]==1));
     assert_eq!(events.last().unwrap()["type"],"message_stop");
    },
    Dialect::Responses=>{
     let item=&v["output"][1];assert_eq!(item["call_id"],"call_a");assert_eq!(item["arguments"],"{\"x\":2}");assert_eq!(v["status"],"completed");
     for(i,e)in events.iter().enumerate(){assert_eq!(e["sequence_number"],i as u64);}
     let e=events.iter().find(|e|e["type"]=="response.function_call_arguments.done").unwrap();assert_eq!(e["item_id"],item["id"]);
     assert_eq!(events.last().unwrap()["response"]["output"][1],*item);
    }
   }
  }
 }
 #[test]fn exhausted_buffered_wire_reports_usage_without_calls(){
  let done=json!({"finish":"length","tool_calls":[],"usage":{"prompt_tokens":12,"completion_tokens":32,"total_tokens":44}});
  for d in [Dialect::Chat,Dialect::Messages,Dialect::Responses]{
   let mut w=Wire::new(d,"m".into(),12);w.start();w.delta(true,"thinking");let events=w.finish(done.clone(),true);let v=w.final_json();
   match d{
    Dialect::Chat=>{assert_eq!(v["choices"][0]["finish_reason"],"length");assert_eq!(v["choices"][0]["message"]["content"],"");assert!(v["choices"][0]["message"].get("tool_calls").is_none());assert_eq!(v["usage"]["completion_tokens"],32);}
    Dialect::Messages=>{assert_eq!(v["stop_reason"],"max_tokens");assert_eq!(v["usage"]["output_tokens"],32);}
    Dialect::Responses=>{assert_eq!(v["status"],"incomplete");assert_eq!(v["usage"]["output_tokens"],32);assert_eq!(events.last().unwrap()["type"],"response.incomplete");}
   }
  }
 }
}
