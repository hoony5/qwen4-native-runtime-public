//! Normalize the shipped llama Web UI's request dialect before dispatch.
//! Optional UI hints are not model capabilities; semantic sampling options
//! are mapped only where the native engine actually implements them.
use crate::progress::{Err,invalid};
use serde_json::{Value,Map,json};
use std::time::Duration;

const PARAMETERS:&[&str]=&[
    "model","messages","input","instructions","system","max_tokens","max_completion_tokens",
    "max_output_tokens","stream","stream_options","temperature","top_p","top_k","min_p","seed",
    "repetition_penalty","penalty_last_n","frequency_penalty","presence_penalty",
    "reasoning_effort","reasoning","chat_template_kwargs","thinking","output_config",
    "reasoning_budget_tokens","tools","tool_choice","functions","function_call","parallel_tool_calls",
    "response_format","text","n","stop","logprobs","top_logprobs","user","metadata","store",
    "background","previous_response_id","conversation","truncation","_qwen_cache","strata_mcp",
    "strata_pin","strata_prefix","n_predict","continue_final_message","add_generation_prompt","reasoning_format","logit_bias","language_policy"
];

fn unsupported(key:&str)->Err{
    let name=if key.len()<=80&&key.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'_'){key}else{"(invalid name)"};
    invalid(&format!("Unsupported native option: {name}"))
}
fn alias(o:&mut Map<String,Value>,old:&str,new:&str)->Result<(),Err>{
    if let Some(v)=o.remove(old).filter(|v|!v.is_null()){
        if let Some(existing)=o.get(new).filter(|v|!v.is_null()){
            if existing!=&v{return Err(invalid(&format!("Conflicting options: {old} and {new}")))}
        }else{o.insert(new.into(),v);}
    }
    Ok(())
}
fn flag(o:&mut Map<String,Value>,key:&str)->Result<Option<bool>,Err>{
    o.remove(key).filter(|v|!v.is_null()).map(|v|v.as_bool().ok_or_else(||invalid(&format!("{key} must be boolean")))).transpose()
}
const ADVANCED_FIELDS:&[&str]=&["typ_p","dynatemp_range","dynatemp_exponent","xtc_probability","xtc_threshold","dry_multiplier","dry_base","dry_allowed_length","dry_penalty_last_n","dry_breaker_ids","samplers"];
const STAGES:&[&str]=&["penalties","dry","top_k","typ_p","top_p","min_p","xtc","temperature"];

fn float_option(o:&Map<String,Value>,k:&str,lo:f64,hi:f64,default:f64)->Result<f64,Err>{
    match o.get(k){None=>Ok(default),Some(v)=>v.as_f64().filter(|n|n.is_finite()&&(*n>=lo)&&(*n<=hi)).ok_or_else(||invalid(&format!("Invalid {k}: expected [{lo}, {hi}]")))}
}
fn int_option(o:&Map<String,Value>,k:&str,lo:i64,hi:i64,default:i64)->Result<i64,Err>{
    match o.get(k){None=>Ok(default),Some(v)=>v.as_i64().filter(|n|(*n>=lo)&&(*n<=hi)).ok_or_else(||invalid(&format!("Invalid {k}: expected [{lo}, {hi}]")))}
}
fn normalize_advanced(o:&mut Map<String,Value>)->Result<(),Err>{
    let typ=float_option(o,"typ_p",0.,1.,1.)?;
    let range=float_option(o,"dynatemp_range",0.,2.,0.)?;
    let exponent=float_option(o,"dynatemp_exponent",0.01,16.,1.)?;
    let xtc=float_option(o,"xtc_probability",0.,1.,0.)?;
    let threshold=float_option(o,"xtc_threshold",0.,1.,0.1)?;
    let dry=float_option(o,"dry_multiplier",0.,100.,0.)?;
    let base=float_option(o,"dry_base",1.,16.,1.75)?;
    let allowed=int_option(o,"dry_allowed_length",1,131072,2)?;
    let window=int_option(o,"dry_penalty_last_n",-1,131072,-1)?;
    let breakers=match o.get("dry_breaker_ids"){
        None=>vec![],
        Some(v)=>{
            let a=v.as_array().filter(|a|a.len()<=4096).ok_or_else(||invalid("dry_breaker_ids requires a token-ID array (max 4096)"))?;
            let mut ids=a.iter().map(|v|v.as_u64().filter(|n|*n<248320).ok_or_else(||invalid("dry_breaker_ids token outside vocabulary"))).collect::<Result<Vec<_>,_>>()?;
            ids.sort_unstable();ids.dedup();ids
        }
    };
    let mut order=match o.get("samplers"){
        None=>vec![],
        Some(Value::String(s)) if s.is_empty()=>vec![],
        Some(Value::String(s))=>s.split(';').map(str::to_owned).collect::<Vec<_>>(),
        Some(Value::Array(a))=>a.iter().map(|v|v.as_str().map(str::to_owned).ok_or_else(||invalid("Invalid sampler name"))).collect::<Result<Vec<_>,_>>()?,
        _=>return Err(invalid("samplers must be a semicolon-delimited string or an array"))
    };
    if order.len()>STAGES.len()||order.iter().enumerate().any(|(i,x)|!STAGES.contains(&x.as_str())||order[..i].contains(x)){return Err(invalid("Invalid or duplicate sampler stage"))}
    // The shipped UI uses these two legacy default orders. Treat them as
    // default selection, so enabling DRY/XTC does not silently omit a stage.
    if order==["top_k","typ_p","top_p","min_p","temperature"]||order==["top_k","top_p","min_p","temperature"]{order.clear();}
    if !order.is_empty(){
        for (active,stage) in [(typ<1.,"typ_p"),(range>0.,"temperature"),(xtc>0.,"xtc"),(dry>0.,"dry")]{
            if active&&!order.iter().any(|s|s==stage){return Err(invalid(&format!("samplers omits active {stage} stage")))}
        }
        // Penalties were applied ahead of the UI's sampler order historically.
        if !order.iter().any(|s|s=="penalties"){order.insert(0,"penalties".into());}
        if !order.iter().any(|s|s=="temperature"){order.push("temperature".into());}
    }
    for k in ADVANCED_FIELDS{o.remove(*k);}
    if typ<1.{o.insert("typ_p".into(),json!(typ));}
    if range>0.{o.insert("dynatemp_range".into(),json!(range));o.insert("dynatemp_exponent".into(),json!(exponent));}
    if xtc>0.{o.insert("xtc_probability".into(),json!(xtc));o.insert("xtc_threshold".into(),json!(threshold));}
    if dry>0.{o.insert("dry_multiplier".into(),json!(dry));o.insert("dry_base".into(),json!(base));o.insert("dry_allowed_length".into(),json!(allowed));o.insert("dry_penalty_last_n".into(),json!(window));if !breakers.is_empty(){o.insert("dry_breaker_ids".into(),json!(breakers));}}
    if !order.is_empty(){o.insert("samplers".into(),json!(order));}
    Ok(())
}
pub fn advanced(b:&Value)->bool{ADVANCED_FIELDS.iter().any(|k|b.get(*k).is_some_and(|v|!v.is_null()))}
pub fn advanced_keys(b:&Value)->String{
    // Only invoked after normalize_advanced. All names are fixed and
    // numeric/string values have been restricted to the engine grammar.
    let mut keys=String::new();
    for k in ADVANCED_FIELDS{
        let v=&b[*k];if v.is_null(){continue}
        let value=if *k=="samplers"{v.as_array().unwrap().iter().map(|v|v.as_str().unwrap()).collect::<Vec<_>>().join(";")}
        else if *k=="dry_breaker_ids"{v.as_array().unwrap().iter().map(Value::to_string).collect::<Vec<_>>().join(",")}
        else{v.to_string()};
        keys+=&format!(" {k}={value}");
    }
    keys
}
pub fn normalize(b:&mut Value,gateway:bool)->Result<(),Err>{
    let o=b.as_object_mut().ok_or_else(||invalid("Expected a JSON object"))?;
    // Null-valued optional fields are equivalent to absence, not feature requests.
    o.retain(|_,v|!v.is_null());
    alias(o,"repeat_penalty","repetition_penalty")?;
    alias(o,"repeat_last_n","penalty_last_n")?;
    if let Some(v)=o.remove("n_predict"){
        let n=v.as_i64().ok_or_else(||invalid("n_predict must be an integer"))?;
        if n< -1{return Err(invalid("Invalid n_predict"))}
        let key=if o.contains_key("max_completion_tokens"){"max_completion_tokens"}else{"max_tokens"};
        if let Some(existing)=o.get(key){
            if existing.as_i64()!=Some(n){return Err(invalid("Conflicting output token limits"))}
        }else{o.insert(key.into(),v);}
        if n==0{o.insert("n_predict".into(),json!(0));}
    }
    alias(o,"thinking_budget_tokens","reasoning_budget_tokens")?;
    if o.get("reasoning_budget_tokens").and_then(Value::as_i64)==Some(-1){
        o.insert("reasoning_budget_tokens".into(),json!(0));
    }

    let progress=flag(o,"return_progress")?;
    let timing=flag(o,"timings_per_token")?;
    let ping=o.remove("sse_ping_interval").map(|v|v.as_u64().ok_or_else(||invalid("sse_ping_interval must be a nonnegative integer"))).transpose()?;
    // These are UI preferences. The engine owns the sampler implementation,
    // and native reasoning control uses the existing explicit stop API.
    let _=flag(o,"backend_sampling")?;
    let _=flag(o,"reasoning_control")?;
    if let Some(v)=o.remove("reasoning_format"){
        match v.as_str(){
            Some("auto"|"deepseek")=>{},
            Some("none")=>{o.insert("reasoning_format".into(),v);},
            _=>return Err(invalid("Invalid reasoning_format; use auto, deepseek or none"))
        }
    }
    let continuation=flag(o,"continue_final_message")?==Some(true);
    let add=flag(o,"add_generation_prompt")?;
    let prefill=o.get("n_predict").and_then(Value::as_i64)==Some(0);
    if continuation{
        if add==Some(true){return Err(invalid("continue_final_message conflicts with add_generation_prompt=true"))}
        o.insert("continue_final_message".into(),json!(true));
    }else if !prefill&&add==Some(false){return Err(invalid("add_generation_prompt=false requires continuation or prefill-only"))}
    normalize_advanced(o)?;
    crate::language_policy::normalize(o)?;

    if o.get("stream_options").is_some_and(|v|!v.is_object()){
        return Err(invalid("stream_options must be an object"));
    }
    if o.get("stream")==Some(&Value::Bool(true))&&(progress.is_some()||timing==Some(true)||ping.is_some()){
        let opts=o.entry("stream_options").or_insert_with(||json!({})).as_object_mut().unwrap();
        if let Some(p)=progress{opts.entry("include_progress").or_insert(json!(p));}
        // Actual measured aggregate usage/timings are already returned by Wire.
        if timing==Some(true){opts.entry("include_usage").or_insert(json!(true));}
        if let Some(p)=ping{opts.entry("sse_ping_interval").or_insert(json!(if p==0{3}else{p.min(3)}));}
    }
    for k in o.keys(){
        if !PARAMETERS.contains(&k.as_str())&&!ADVANCED_FIELDS.contains(&k.as_str())&&!(gateway&&k=="qwen_inputs"){
            return Err(unsupported(k))
        }
    }
    logit_bias(o.get("logit_bias").unwrap_or(&Value::Null),248320)?;
    // Keep the engine's strict unsupported-feature checks ahead of checkpoint
    // creation too. False/empty/null options do not activate a feature.
    for k in ["functions","function_call","strata_mcp","strata_pin","strata_prefix","stop","logprobs","top_logprobs","previous_response_id","conversation","background"]{
        if let Some(v)=o.get(k){
            let inactive=v==false||v.as_array().is_some_and(Vec::is_empty)||v.as_object().is_some_and(Map::is_empty)
                ||k=="top_logprobs"&&v.as_u64()==Some(0);
            if !inactive{return Err(unsupported(k))}
        }
    }
    Ok(())
}
pub fn prefill(b:&Value)->bool{b["n_predict"].as_i64()==Some(0)}
pub fn continuation(b:&Value)->bool{b["continue_final_message"]==true}
pub fn inline(b:&Value)->bool{b["reasoning_format"]=="none"}
// Extended requests execute exactly once, rather than being rewritten into a
// multi-agent workflow or an incompatible text-checkpoint replay.
pub fn direct(b:&Value)->bool{crate::language_policy::active(b)||prefill(b)||continuation(b)||inline(b)||advanced(b)||b.get("logit_bias").is_some_and(|v|!v.is_null()&&!v.as_array().is_some_and(Vec::is_empty)&&!v.as_object().is_some_and(Map::is_empty))}
pub fn logit_bias(v:&Value,vocab:usize)->Result<String,Err>{
    if v.is_null(){return Ok(String::new())}
    let mut pairs=Vec::new();
    if let Some(m)=v.as_object(){for(k,val)in m{pairs.push((k.parse::<u32>().map_err(|_|invalid("invalid logit_bias token id"))?,val));}}
    else if let Some(a)=v.as_array(){for item in a{
        let p=item.as_array().filter(|p|p.len()==2).ok_or_else(||invalid("invalid logit_bias pair"))?;
        let id=p[0].as_u64().and_then(|n|u32::try_from(n).ok()).ok_or_else(||invalid("invalid logit_bias token id"))?;
        pairs.push((id,&p[1]));
    }}else{return Err(invalid("logit_bias must be an object or pair list"))}
    if pairs.len()>1024{return Err(invalid("logit_bias exceeds 1024 entries"))}
    pairs.sort_by_key(|p|p.0);
    if pairs.windows(2).any(|a|a[0].0==a[1].0){return Err(invalid("duplicate logit_bias token id"))}
    let mut out=Vec::new();
    for(id,val)in pairs{
        if id as usize>=vocab{return Err(invalid("logit_bias token outside vocabulary"))}
        let bias=if val==false{-100.}else{val.as_f64().filter(|n|n.is_finite()&&(-100.0..=100.0).contains(n)).ok_or_else(||invalid("logit_bias must be between -100 and 100"))?};
        if bias!=0.{out.push(format!("{id}:{bias}"))}
    }
    Ok(if out.is_empty(){String::new()}else{format!(" logit_bias={}",out.join(","))})
}
pub fn heartbeat(b:&Value)->Duration{
    Duration::from_secs(b["stream_options"]["sse_ping_interval"].as_u64().filter(|n|*n>0).unwrap_or(3).min(3))
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn actual_ui_defaults_are_idempotent(){
        let mut b=json!({"model":"Qwen4-35B-A3B-Single","messages":[{"role":"user","content":"test"}],"return_progress":true,"sse_ping_interval":1,"stream":true,"reasoning_format":"auto","reasoning_control":true,"backend_sampling":false,"timings_per_token":true});
        normalize(&mut b,true).unwrap();
        assert_eq!(b["stream_options"],json!({"include_progress":true,"include_usage":true,"sse_ping_interval":1}));
        let once=b.clone();normalize(&mut b,false).unwrap();assert_eq!(b,once);
        assert_eq!(heartbeat(&b),Duration::from_secs(1));
    }
    #[test]fn aliases_and_inactive_samplers(){
        let mut b=json!({"repeat_penalty":1.1,"repeat_last_n":128,"n_predict":64,"thinking_budget_tokens":-1,"dynatemp_range":0,"dynatemp_exponent":1,"typ_p":1,"xtc_probability":0,"xtc_threshold":0.1,"dry_multiplier":0,"dry_base":1.75,"dry_penalty_last_n":-1,"samplers":["top_k","typ_p","top_p","min_p","temperature"],"top_logprobs":0,"unused":null});
        normalize(&mut b,true).unwrap();assert_eq!(b["repetition_penalty"],1.1);assert_eq!(b["penalty_last_n"],128);assert_eq!(b["max_tokens"],64);assert_eq!(b["reasoning_budget_tokens"],0);
        assert!(b.get("repeat_penalty").is_none()&&b.get("unused").is_none());
    }
    #[test]fn explicit_unsupported_or_conflicting_options_are_named(){
        for (mut b,field) in [(json!({"unknown_parameter":1}),"unknown_parameter"),(json!({"dynatemp_range":2.1}),"dynatemp_range"),(json!({"repeat_penalty":1.1,"repetition_penalty":1.2}),"repeat_penalty"),(json!({"n_predict":-2}),"n_predict"),(json!({"reasoning_format":"wrong"}),"reasoning_format"),(json!({"stream_options":false}),"stream_options"),(json!({"previous_response_id":"x"}),"previous_response_id")]{
            assert!(normalize(&mut b,true).unwrap_err().to_string().contains(field));
        }
    }
    #[test]fn advanced_options_canonical_and_bounded(){
        let mut b=json!({"typ_p":0.8,"dynatemp_range":0.4,"dynatemp_exponent":1.5,"xtc_probability":0.3,"xtc_threshold":0.25,"dry_multiplier":1.2,"dry_allowed_length":3,"dry_breaker_ids":[9,2,9],"samplers":["top_k","typ_p","top_p","min_p","temperature"]});
        normalize(&mut b,true).unwrap();let once=b.clone();normalize(&mut b,false).unwrap();assert_eq!(b,once);assert!(advanced(&b)&&direct(&b));
        let keys=advanced_keys(&b);assert!(keys.contains(" typ_p=0.8")&&keys.contains(" dynatemp_exponent=1.5")&&keys.contains(" dry_breaker_ids=2,9"));
        let mut b=json!({"samplers":"temperature;top_p"});normalize(&mut b,true).unwrap();assert_eq!(b["samplers"],json!(["penalties","temperature","top_p"]));let once=b.clone();normalize(&mut b,false).unwrap();assert_eq!(b,once);
        for mut b in [json!({"samplers":["typ_p","typ_p"]}),json!({"samplers":["top_k","temperature"],"xtc_probability":1}),json!({"dry_breaker_ids":[248320]}),json!({"typ_p":"0.1"}),json!({"dry_allowed_length":0})]{assert!(normalize(&mut b,true).is_err());}
    }
    #[test]fn extended_request_identity(){
        for mut b in [json!({"n_predict":0}),json!({"continue_final_message":true,"add_generation_prompt":false}),json!({"reasoning_format":"none"})]{
            normalize(&mut b,true).unwrap();assert!(direct(&b));let once=b.clone();normalize(&mut b,false).unwrap();assert_eq!(b,once);
        }
        assert_eq!(logit_bias(&json!({"7":100,"1":-100}),10).unwrap()," logit_bias=1:-100,7:100");
        assert_eq!(logit_bias(&json!([[3,false]]),10).unwrap()," logit_bias=3:-100");
        assert!(logit_bias(&json!([[3,0],[3,1]]),10).is_err());assert!(logit_bias(&json!({"10":1}),10).is_err());
        let mut b=json!({"messages":[{"role":"user","content":"q"},{"role":"assistant","content":"a"}],"n_predict":0});
        normalize(&mut b,true).unwrap();let mut forwarded=crate::force_effort(crate::CHAT,b);normalize(&mut forwarded,false).unwrap();assert!(prefill(&forwarded));assert_eq!(forwarded["max_tokens"],0);
    }
}
