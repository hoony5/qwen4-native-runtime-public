//! Stateless text/function API adapters. External tools remain caller-owned.
use crate::{native_wire::Dialect,native_contract,progress::{Err,invalid}};
use serde_json::{Value,json};

pub fn text(v:&Value)->Result<String,Err>{
    if let Some(s)=v.as_str(){return Ok(s.into())}
    let a=v.as_array().ok_or_else(||invalid("text content required"))?;
    let mut s=String::new();
    for p in a{
        if let Some(t)=p.as_str(){s.push_str(t)}
        else if matches!(p["type"].as_str(),Some("text"|"input_text"|"output_text")){
            s.push_str(p["text"].as_str().ok_or_else(||invalid("text part required"))?)
        }else{return Err(invalid("native mode supports text content only"))}
    }
    Ok(s)
}

pub struct ToolSpec{pub tools:Value,pub choice:Value,pub parallel:bool}
pub fn tools(d:Dialect,b:&Value)->Result<ToolSpec,Err>{
    let mut out=vec![];
    if !b["tools"].is_null(){
        let list=b["tools"].as_array().ok_or_else(||invalid("tools must be an array"))?;
        for t in list{
            let f=match d{
                Dialect::Chat=>{if t["type"]!="function"{return Err(invalid("only function tools supported"))}t["function"].clone()},
                Dialect::Messages=>{
                    if !t["type"].is_null()&&t["type"]!="custom"{return Err(invalid("server tools unsupported"))}
                    json!({"name":t["name"],"description":t["description"],"parameters":t["input_schema"],"strict":t["strict"]})
                },
                Dialect::Responses=>{
                    if t["type"]!="function"{return Err(invalid("only function tools supported"))}
                    json!({"name":t["name"],"description":t["description"],"parameters":t["parameters"],"strict":t["strict"]})
                },
            };
            if !f.is_object(){return Err(invalid("function declaration required"))}
            out.push(json!({"type":"function","function":f}));
        }
    }
    let choice=&b["tool_choice"];
    let mut parallel=b["parallel_tool_calls"].as_bool().unwrap_or(true);
    if !b["parallel_tool_calls"].is_null()&&!b["parallel_tool_calls"].is_boolean(){return Err(invalid("invalid parallel_tool_calls"))}
    let choice=if choice.is_null(){Value::Null}else{match d{
        Dialect::Chat=>choice.clone(),
        Dialect::Messages=>{
            if !choice.is_object(){return Err(invalid("Messages tool_choice must be an object"))}
            if let Some(v)=choice.get("disable_parallel_tool_use"){parallel=!v.as_bool().ok_or_else(||invalid("invalid disable_parallel_tool_use"))?;}
            match choice["type"].as_str(){
                Some("auto")=>json!("auto"),Some("any")=>json!("required"),Some("none")=>json!("none"),
                Some("tool")=>json!({"type":"function","function":{"name":choice["name"]}}),
                _=>return Err(invalid("unsupported Messages tool choice"))
            }
        },
        Dialect::Responses=>{
            if choice.is_string(){choice.clone()}
            else if choice["type"]=="function"{json!({"type":"function","function":{"name":choice["name"]}})}
            else{return Err(invalid("unsupported Responses tool choice"))}
        }
    }};
    Ok(ToolSpec{tools:Value::Array(out),choice,parallel})
}

fn call(id:&Value,name:&Value,args:Value)->Value{
    json!({"id":id,"type":"function","function":{"name":name,"arguments":args}})
}
fn result(id:&Value,content:String)->Value{
    json!({"role":"tool","tool_call_id":id,"content":content})
}
#[derive(Default)]
struct Assistant{reason:String,text:String,calls:Vec<Value>}
impl Assistant{
    fn flush(&mut self,out:&mut Vec<Value>){
        if !self.reason.is_empty()||!self.text.is_empty()||!self.calls.is_empty(){
            out.push(json!({"role":"assistant","reasoning_content":std::mem::take(&mut self.reason),"content":std::mem::take(&mut self.text),"tool_calls":std::mem::take(&mut self.calls)}));
        }
    }
    fn push_text(&mut self,t:&str)->Result<(),Err>{
        if !self.calls.is_empty(){return Err(invalid("text after a tool call in one assistant turn is unsupported"))}
        self.text.push_str(t);Ok(())
    }
    fn push_reason(&mut self,t:&str)->Result<(),Err>{
        if !self.calls.is_empty()||!self.text.is_empty(){return Err(invalid("reasoning after assistant output is unsupported"))}
        self.reason.push_str(t);Ok(())
    }
}
fn messages(b:&Value)->Result<Vec<Value>,Err>{
    let raw=b["messages"].as_array().ok_or_else(||invalid("messages required"))?;
    let mut out=vec![];
    for m in raw{
        let role=m["role"].as_str().ok_or_else(||invalid("message role required"))?;
        if !matches!(role,"user"|"assistant"){return Err(invalid("invalid Messages role"))}
        if m["content"].is_string(){out.push(json!({"role":role,"content":m["content"]}));continue}
        let blocks=m["content"].as_array().ok_or_else(||invalid("Messages content blocks required"))?;
        if role=="assistant"{
            let mut a=Assistant::default();
            for p in blocks{
                match p["type"].as_str(){
                    Some("text")=>a.push_text(p["text"].as_str().ok_or_else(||invalid("text required"))?)?,
                    Some("thinking")=>a.push_reason(p["thinking"].as_str().ok_or_else(||invalid("thinking required"))?)?,
                    Some("tool_use")=>a.calls.push(call(&p["id"],&p["name"],p["input"].clone())),
                    _=>return Err(invalid("unsupported assistant content block"))
                }
            }
            a.flush(&mut out);
        }else{
            let mut user=String::new();
            for p in blocks{
                match p["type"].as_str(){
                    Some("text")=>user.push_str(p["text"].as_str().ok_or_else(||invalid("text required"))?),
                    Some("tool_result")=>{
                        if !user.is_empty(){return Err(invalid("tool results must precede user text"))}
                        let s=if p["content"].is_null(){String::new()}else{text(&p["content"])?};
                        if !p["is_error"].is_null()&&!p["is_error"].is_boolean(){return Err(invalid("invalid tool result error flag"))}
                        out.push(result(&p["tool_use_id"],if p["is_error"]==true{json!({"is_error":true,"content":s}).to_string()}else{s}));
                    },
                    _=>return Err(invalid("unsupported user content block"))
                }
            }
            if !user.is_empty(){out.push(json!({"role":"user","content":user}));}
        }
    }
    Ok(out)
}
fn responses(b:&Value)->Result<Vec<Value>,Err>{
    if b["input"].is_string(){return Ok(vec![json!({"role":"user","content":b["input"]})])}
    let raw=b["input"].as_array().ok_or_else(||invalid("Responses input required"))?;
    let mut out=vec![];let mut a=Assistant::default();
    for item in raw{
        match item["type"].as_str(){
            Some("function_call")=>{
                if !item["arguments"].is_string(){return Err(invalid("function arguments must be JSON text"))}
                a.calls.push(call(&item["call_id"],&item["name"],item["arguments"].clone()));
            },
            Some("function_call_output")=>{
                a.flush(&mut out);
                out.push(result(&item["call_id"],text(&item["output"])?));
            },
            Some("reasoning")=>{
                if !item["encrypted_content"].is_null(){return Err(invalid("encrypted reasoning history unsupported"))}
                // Do not reconstruct a hidden reasoning trace from summaries.
                if let Some(c)=item["content"].as_array(){
                    for p in c{
                        if p["type"]!="reasoning_text"{return Err(invalid("unsupported reasoning content"))}
                        a.push_reason(p["text"].as_str().ok_or_else(||invalid("reasoning text required"))?)?;
                    }
                }else if !item["content"].is_null(){return Err(invalid("invalid reasoning content"))}
            },
            None|Some("message")=>{
                let role=item["role"].as_str().ok_or_else(||invalid("message role required"))?;
                let s=text(&item["content"])?;
                if role=="assistant"{a.push_text(&s)?;}
                else{
                    if !matches!(role,"user"|"system"|"developer"){return Err(invalid("invalid Responses role"))}
                    a.flush(&mut out);out.push(json!({"role":role,"content":s}));
                }
            },
            _=>return Err(invalid("unsupported Responses input item"))
        }
    }
    a.flush(&mut out);Ok(out)
}
pub fn history(d:Dialect,b:&Value)->Result<Vec<Value>,Err>{
    let raw=match d{
        Dialect::Chat=>b["messages"].as_array().ok_or_else(||invalid("messages required"))?.clone(),
        Dialect::Messages=>messages(b)?,
        Dialect::Responses=>responses(b)?,
    };
    native_contract::history(&raw)
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn equivalent_tool_histories(){
        let chat=json!({"messages":[{"role":"user","content":"q"},{"role":"assistant","content":"","tool_calls":[{"id":"call_a","type":"function","function":{"name":"f","arguments":"{\"x\":2}"}}]},{"role":"tool","tool_call_id":"call_a","content":"4"}]});
        let msg=json!({"messages":[{"role":"user","content":"q"},{"role":"assistant","content":[{"type":"tool_use","id":"call_a","name":"f","input":{"x":2}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_a","content":[{"type":"text","text":"4"}]}]}]});
        let rsp=json!({"input":[{"role":"user","content":[{"type":"input_text","text":"q"}]},{"type":"function_call","call_id":"call_a","name":"f","arguments":"{\"x\":2}"},{"type":"function_call_output","call_id":"call_a","output":"4"}]});
        let base=history(Dialect::Chat,&chat).unwrap();
        for (d,b) in [(Dialect::Messages,msg),(Dialect::Responses,rsp)]{
            let h=history(d,&b).unwrap();assert_eq!(h.len(),3);
            assert_eq!(h[1]["tool_calls"],base[1]["tool_calls"]);assert_eq!(h[2],base[2]);
        }
    }
    #[test]fn reject_unresolved_duplicate_and_unsupported(){
        assert!(history(Dialect::Messages,&json!({"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"missing","content":"4"}]}]})).is_err());
        assert!(history(Dialect::Responses,&json!({"input":[{"role":"user","content":"q"},{"type":"function_call","call_id":"a","name":"f","arguments":"{}"},{"type":"function_call_output","call_id":"a","output":"1"},{"type":"function_call_output","call_id":"a","output":"2"}]})).is_err());
        assert!(history(Dialect::Responses,&json!({"input":[{"type":"web_search_call"}]})).is_err());
        assert!(history(Dialect::Messages,&json!({"messages":[{"role":"user","content":[{"type":"image","source":{}}]}]})).is_err());
    }
    #[test]fn tool_choice_mapping(){
        let a=tools(Dialect::Messages,&json!({"tools":[{"name":"f","input_schema":{"type":"object"}}],"tool_choice":{"type":"tool","name":"f","disable_parallel_tool_use":true}})).unwrap();
        let b=tools(Dialect::Responses,&json!({"tools":[{"type":"function","name":"f","parameters":{"type":"object"}}],"tool_choice":{"type":"function","name":"f"},"parallel_tool_calls":false})).unwrap();
        assert_eq!(a.tools,b.tools);assert_eq!(a.choice,b.choice);assert!(!a.parallel&&!b.parallel);
        assert!(tools(Dialect::Responses,&json!({"tools":[{"type":"web_search"}]})).is_err());
    }
}
