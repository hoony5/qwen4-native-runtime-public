//! Native prompt-and-validate structured output and client-owned Chat function calls.
//! Buffer final content until validation. Remote schema resolution is disabled.
use crate::{native_wire::Dialect,progress::{Err,invalid}};
use serde_json::{json,Map,Value};
use std::collections::{HashMap,HashSet};
use uuid::Uuid;

const MAX_SCHEMA:usize=64*1024;
pub const MAX_BUFFER:usize=2*1024*1024;
const MAX_TOOLS:usize=32;
pub fn empty(v:&Value)->bool{v.is_null()||v.as_array().is_some_and(Vec::is_empty)}
pub fn name_ok(s:&str)->bool{!s.is_empty()&&s.len()<=64&&s.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'_'||b==b'-')}
fn validator(s:&Value)->Result<crate::schema::Validator,Err>{crate::schema::Validator::compile(s)}
pub struct Tool{pub name:String,pub spec:Value,validator:crate::schema::Validator}
pub enum Mode{
    Text,
    Json{schema:Value,validator:crate::schema::Validator},
    Tools{tools:Vec<Tool>,required:bool,parallel:bool,final_schema:Option<(Value,crate::schema::Validator)>},
}
pub struct Answer{pub text:String,pub calls:Vec<Value>}
impl Mode{
    pub fn prepare(d:Dialect,b:&Value)->Result<Self,Err>{
        let fmt=match d{Dialect::Chat=>&b["response_format"],Dialect::Responses=>&b["text"]["format"],Dialect::Messages=>&b["output_config"]["format"]};
        let schema=match fmt["type"].as_str(){
            None if fmt.is_null()=>None,
            Some("text")=>None,
            Some("json_object")=>Some(json!({"type":"object"})),
            Some("json_schema")=>{
                let s=if d==Dialect::Chat{&fmt["json_schema"]["schema"]}else{&fmt["schema"]};
                if !s.is_object()&&!s.is_boolean(){return Err(invalid("JSON schema required"))}
                Some(s.clone())
            }
            _=>return Err(invalid("unsupported response format"))
        };
        let normalized=crate::native_dialect::tools(d,b)?;
        let tools=&normalized.tools;let choice=&normalized.choice;
        if empty(tools){
            if !choice.is_null()&&choice!="auto"&&choice!="none"{return Err(invalid("tool choice requires tools"))}
            return Ok(if let Some(s)=schema{Self::Json{validator:validator(&s)?,schema:s}}else{Self::Text})
        }
        let list=tools.as_array().filter(|a|a.len()<=MAX_TOOLS).ok_or_else(||invalid("invalid tools"))?;
        if serde_json::to_vec(list)?.len()>MAX_SCHEMA{return Err(invalid("tool schemas exceed budget"))}
        let mut parsed=Vec::new();let mut names=HashSet::new();
        for t in list{
            if t["type"]!="function"{return Err(invalid("only function tools supported"))}
            let f=&t["function"];let n=f["name"].as_str().filter(|s|name_ok(s)).ok_or_else(||invalid("invalid function name"))?;
            if !names.insert(n){return Err(invalid("duplicate function name"))}
            let params=if f["parameters"].is_null(){json!({"type":"object","additionalProperties":false})}else{f["parameters"].clone()};
            if params["type"]!="object"{return Err(invalid("tool parameters must use an object schema"))}
            if params["properties"].as_object().is_some_and(|m|m.keys().any(|k|!name_ok(k))){return Err(invalid("invalid parameter name"))}
            let mut spec=t.clone();spec["function"]["parameters"]=params.clone();
            parsed.push(Tool{name:n.into(),spec,validator:validator(&params)?});
        }
        let required=match choice.as_str(){
            None if choice.is_null()=>false,Some("auto")=>false,Some("none")=>return Ok(if let Some(s)=schema{Self::Json{validator:validator(&s)?,schema:s}}else{Self::Text}),Some("required")=>true,
            _ if choice["type"]=="function"=>{
                let selected=choice["function"]["name"].as_str().ok_or_else(||invalid("named tool required"))?;
                parsed.retain(|t|t.name==selected);if parsed.is_empty(){return Err(invalid("unknown named tool"))}true
            }
            _=>return Err(invalid("unsupported tool choice"))
        };
        let final_schema=schema.map(|s|Ok::<_,Err>((s.clone(),validator(&s)?))).transpose()?;
        Ok(Self::Tools{tools:parsed,required,parallel:normalized.parallel,final_schema})
    }
    pub fn buffered(&self)->bool{!matches!(self,Self::Text)}
    // Exhaustion is not a transport error. Never publish a partial structured
    // answer or tool invocation; let the wire report length and actual usage.
    pub fn finish_buffered(&self,text:String,offsets:&[usize],finish:&str)->Result<Answer,Err>{
        match finish{
            "length" if self.buffered()=>Ok(Answer{text:String::new(),calls:vec![]}),
            "stop"=>self.answer(text,offsets,true),
            _=>Err(invalid("unexpected buffered finish reason"))
        }
    }
    pub fn specs(&self)->Vec<Value>{match self{Self::Tools{tools,..}=>tools.iter().map(|t|t.spec.clone()).collect(),_=>vec![]}}
    pub fn instruction(&self)->Option<String>{
        match self{
            Self::Text=>None,
            Self::Json{schema,..}=>Some(format!("Return exactly one valid JSON value matching this JSON Schema. No markdown fences or surrounding text. Schema: {schema}")),
            Self::Tools{required,parallel,final_schema,..}=>Some(format!("Use only the declared function names. {} {} After a tool result, answer normally when no further call is needed.{}",if *required{"You MUST call a declared function."}else{"Call a function only when needed."},if *parallel{"Multiple calls may be returned."}else{"Return at most one function call."},final_schema.as_ref().map(|(s,_)|format!(" When returning the final answer without a function call, return exactly one JSON value conforming to this schema: {s}")).unwrap_or_default())),
        }
    }
    pub fn answer(&self,text:String,offsets:&[usize],complete:bool)->Result<Answer,Err>{
        match self{
            Self::Text=>Ok(Answer{text,calls:vec![]}),
            Self::Json{validator,..}=>{
                if !complete{return Err(invalid("structured generation incomplete"))}
                let v:Value=serde_json::from_str(&text).map_err(|_|invalid("model did not return valid JSON"))?;
                if !validator.is_valid(&v){return Err(invalid("model output violates JSON schema"))}
                Ok(Answer{text:v.to_string(),calls:vec![]})
            }
            Self::Tools{tools,required,parallel,final_schema}=>{
                if offsets.is_empty(){
                    if *required{return Err(invalid("required tool call missing"))}
                    if let Some((_,validator))=final_schema{
                        if !complete{return Err(invalid("structured generation incomplete"))}
                        let v:Value=serde_json::from_str(&text).map_err(|_|invalid("model did not return valid JSON"))?;
                        if !validator.is_valid(&v){return Err(invalid("model output violates JSON schema"))}
                        return Ok(Answer{text:v.to_string(),calls:vec![]})
                    }
                    return Ok(Answer{text,calls:vec![]});
                }
                if !complete||offsets.len()>MAX_TOOLS||(!parallel&&offsets.len()>1){return Err(invalid("incomplete or excess tool calls"))}
                let mut calls=vec![];
                for (i,&start) in offsets.iter().enumerate(){
                    let end=offsets.get(i+1).copied().unwrap_or(text.len());
                    let block=text.get(start..end).ok_or_else(||invalid("invalid tool boundaries"))?;
                    calls.push(parse_call(block,tools)?);
                }
                Ok(Answer{text:text[..offsets[0]].trim_end().to_owned(),calls})
            }
        }
    }
}
fn parse_call(block:&str,tools:&[Tool])->Result<Value,Err>{
    let s=block.trim().strip_prefix("<tool_call>").ok_or_else(||invalid("invalid tool opener"))?.trim_start();
    let (name,mut rest)=s.strip_prefix("<function=").and_then(|s|s.split_once('>')).ok_or_else(||invalid("invalid function opener"))?;
    let tool=tools.iter().find(|t|t.name==name).ok_or_else(||invalid("undeclared function"))?;
    let mut args=Map::new();
    loop{
        rest=rest.trim_start();
        if let Some(tail)=rest.strip_prefix("</function>"){
            if tail.trim()!="</tool_call>"{return Err(invalid("invalid tool closing or suffix"))}
            break
        }
        let (key,value)=rest.strip_prefix("<parameter=").and_then(|s|s.split_once('>')).ok_or_else(||invalid("invalid parameter opener"))?;
        if !name_ok(key)||args.contains_key(key){return Err(invalid("invalid or duplicate parameter"))}
        let (value,tail)=value.split_once("</parameter>").ok_or_else(||invalid("unclosed parameter"))?;
        // Strip only the template's framing newline, not meaningful string spaces.
        let value=value.strip_prefix("\r\n").or_else(||value.strip_prefix('\n')).unwrap_or(value);
        let value=value.strip_suffix("\r\n").or_else(||value.strip_suffix('\n')).unwrap_or(value);
        let schema=&tool.spec["function"]["parameters"]["properties"][key];
        let v=if schema["type"]=="string"{json!(value)}else{
            let parsed=serde_json::from_str::<Value>(value);
            match parsed{
                Ok(v)=>{
                    // An enum/union may intentionally contain a numeric-looking string.
                    if !schema.is_null()&&validator(schema).is_ok_and(|s|!s.is_valid(&v)&&s.is_valid(&json!(value))){json!(value)}else{v}
                }
                Err(_)=>json!(value)
            }
        };
        args.insert(key.into(),v);rest=tail;
    }
    let args=Value::Object(args);
    if !tool.validator.is_valid(&args){return Err(invalid("tool arguments violate schema"))}
    Ok(json!({"id":format!("call_{}",Uuid::new_v4().simple()),"type":"function","function":{"name":name,"arguments":args.to_string()}}))
}
// Normalize prior client-owned calls and results. Reject unresolved or duplicate result IDs.
pub fn history(raw:&[Value])->Result<Vec<Value>,Err>{
    let mut out=Vec::new();let mut pending:Vec<String>=vec![];let mut results=HashMap::new();let mut seen=HashSet::new();
    for m in raw{
        let role=m["role"].as_str().ok_or_else(||invalid("message role required"))?;
        if role=="tool"{
            let id=m["tool_call_id"].as_str().filter(|s|pending.iter().any(|p|p==s)).ok_or_else(||invalid("unresolved tool result"))?;
            if !m["content"].is_string()||results.insert(id.to_owned(),m.clone()).is_some(){return Err(invalid("invalid or duplicate tool result"))}
            continue
        }
        for id in pending.drain(..){out.push(results.remove(&id).ok_or_else(||invalid("missing tool result"))?)}
        let mut m=m.clone();
        if !empty(&m["tool_calls"]){
            if role!="assistant"{return Err(invalid("tool calls require assistant role"))}
            let calls=m["tool_calls"].as_array_mut().filter(|a|a.len()<=MAX_TOOLS).ok_or_else(||invalid("invalid tool history"))?;
            for c in calls{
                let id=c["id"].as_str().filter(|s|!s.is_empty()&&s.len()<=128).ok_or_else(||invalid("invalid call identifier"))?;
                if c["type"]!="function"||!seen.insert(id.to_owned())||!c["function"]["name"].as_str().is_some_and(name_ok){return Err(invalid("invalid or duplicate historical function"))}
                pending.push(id.into());
                let a=&c["function"]["arguments"];let a=if let Some(s)=a.as_str(){serde_json::from_str(s)?}else{a.clone()};
                if !a.as_object().is_some_and(|m|m.keys().all(|k|name_ok(k))){return Err(invalid("invalid historical arguments"))}
                c["function"]["arguments"]=a;
            }
        }
        out.push(m);
    }
    for id in pending{out.push(results.remove(&id).ok_or_else(||invalid("missing tool result"))?)}
    Ok(out)
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn schema_contract(){
        let b=json!({"response_format":{"type":"json_schema","json_schema":{"schema":{"type":"object","required":["n"],"properties":{"n":{"type":"integer","minimum":1}},"additionalProperties":false}}}});
        let m=Mode::prepare(Dialect::Chat,&b).unwrap();
        assert_eq!(m.answer(r#"{"n":2}"#.into(),&[],true).unwrap().text,r#"{"n":2}"#);
        for v in [r#"{"n":"2"}"#,r#"{"n":0}"#,r#"{"n":2,"x":0}"#,"not json"]{assert!(m.answer(v.into(),&[],true).is_err())}
        assert!(m.answer(r#"{"n":2}"#.into(),&[],false).is_err());
        assert!(validator(&json!({"$ref":"file:///C:/secret.json"})).is_err());
        assert!(validator(&json!({"$ref":"https://example.test/schema"})).is_err());
        assert!(validator(&json!({"$defs":{"n":{"type":"integer"}},"$ref":"#/$defs/n"})).unwrap().is_valid(&json!(2)));
    }
    #[test]fn strict_tool_contract(){
        let b=json!({"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{"n":{"type":"integer"},"s":{"type":"string"}},"required":["n","s"],"additionalProperties":false}}}],"tool_choice":"required"});
        let m=Mode::prepare(Dialect::Chat,&b).unwrap();
        let t="<tool_call>\n<function=f>\n<parameter=n>\n2\n</parameter>\n<parameter=s>\n 123 \n</parameter>\n</function>\n</tool_call>";
        let a=m.answer(t.into(),&[0],true).unwrap();
        assert_eq!(serde_json::from_str::<Value>(a.calls[0]["function"]["arguments"].as_str().unwrap()).unwrap(),json!({"n":2,"s":" 123 "}));
        for t in [t.replace("function=f","function=other"),t.replace("\n2\n","\nfalse\n"),format!("{t} bad"),t.replace("</tool_call>","")]{assert!(m.answer(t,&[0],true).is_err())}
        assert!(m.answer(t.into(),&[0],false).is_err());
        assert!(m.answer("plain text".into(),&[],true).is_err());
    }
    #[test]fn history_order(){
        let a=json!([{"role":"user","content":"q"},{"role":"assistant","content":null,"tool_calls":[{"id":"a","type":"function","function":{"name":"f","arguments":"{}"}},{"id":"b","type":"function","function":{"name":"f","arguments":"{}"}}]},{"role":"tool","tool_call_id":"b","content":"2"},{"role":"tool","tool_call_id":"a","content":"1"}]);
        let r=history(a.as_array().unwrap()).unwrap();assert_eq!(r[2]["tool_call_id"],"a");assert_eq!(r[3]["tool_call_id"],"b");
        assert!(history(&a.as_array().unwrap()[..3]).is_err());
    }
    #[test]fn exhausted_structure_never_publishes_partial_output(){
        for b in [json!({"response_format":{"type":"json_schema","json_schema":{"schema":{"type":"integer"}}}}),json!({"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object"}}}],"tool_choice":"required"})]{
            let m=Mode::prepare(Dialect::Chat,&b).unwrap();
            for partial in ["", "24", "{", "<tool_call>\n<function=f>"]{
                let a=m.finish_buffered(partial.into(),&[],"length").unwrap();
                assert!(a.text.is_empty()&&a.calls.is_empty());
            }
            assert!(m.finish_buffered("invalid".into(),&[],"stop").is_err());
            assert!(m.finish_buffered("invalid".into(),&[],"unknown").is_err());
        }
    }
    #[test]fn combined_tools_and_schema(){
        let b=json!({"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","additionalProperties":false}}}],"response_format":{"type":"json_schema","json_schema":{"schema":{"type":"integer"}}}});
        let m=Mode::prepare(Dialect::Chat,&b).unwrap();
        assert!(m.answer("42".into(),&[],true).is_ok());
        assert!(m.answer("\"42\"".into(),&[],true).is_err());
        assert_eq!(m.answer("<tool_call>\n<function=f>\n</function>\n</tool_call>".into(),&[0],true).unwrap().calls.len(),1);
        let mut b=b;b["tool_choice"]=json!("none");
        assert!(Mode::prepare(Dialect::Chat,&b).unwrap().answer("oops".into(),&[],true).is_err());
    }
}
