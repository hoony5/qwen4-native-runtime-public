//! Bounded natural-language HTTP/SSE soak. All observations belong to the
//! isolated lab process and its single owned engine, never production.
use super::{R,Message,Trace,probe,open_ids};
use serde_json::{json,Value};
use std::{collections::BTreeSet,time::{Duration,Instant}};
use tokio::sync::{mpsc,oneshot};

pub(super) const ROUNDS:usize=16;
#[cfg(windows)]
fn process_memory(pid:u32)->R<Value>{
    use std::ffi::c_void;
    #[repr(C)]
    struct Counters{
        cb:u32,page_fault_count:u32,peak_working_set:usize,working_set:usize,
        quota_peak_paged_pool:usize,quota_paged_pool:usize,
        quota_peak_non_paged_pool:usize,quota_non_paged_pool:usize,
        pagefile:usize,peak_pagefile:usize,private_usage:usize,
    }
    #[link(name="kernel32")]
    unsafe extern "system"{
        fn OpenProcess(access:u32,inherit:i32,pid:u32)->*mut c_void;
        fn K32GetProcessMemoryInfo(process:*mut c_void,counters:*mut Counters,cb:u32)->i32;
        fn CloseHandle(handle:*mut c_void)->i32;
    }
    let handle=unsafe{OpenProcess(0x1000|0x10,0,pid)};
    if handle.is_null(){return Err(format!("cannot query owned process {pid}"))}
    let mut c:Counters=unsafe{std::mem::zeroed()};c.cb=std::mem::size_of::<Counters>() as u32;
    let size=c.cb;
    let ok=unsafe{K32GetProcessMemoryInfo(handle,&mut c,size)};
    unsafe{CloseHandle(handle)};
    if ok==0{return Err(format!("process memory sample failed for {pid}"))}
    Ok(json!({"pid":pid,"private_bytes":c.private_usage as u64,"working_set_bytes":c.working_set as u64,"peak_working_set_bytes":c.peak_working_set as u64}))
}
#[cfg(not(windows))]
fn process_memory(_pid:u32)->R<Value>{Err("actual memory sampling requires Windows".into())}

pub(super) fn sample_memory(engine_pid:Option<u32>,s:&mut probe::Safety)->R<Value>{
    let Some(pid)=engine_pid else{return Ok(Value::Null)};
    probe::verify_reservation()?;
    s.last=Instant::now()-Duration::from_secs(2);s.sample(false)?;
    Ok(json!({"engine":process_memory(pid)?,"adapter":process_memory(std::process::id())?,"gpu_c":s.current_temp,"vram_mib":s.current_vram,"available_ram_mib":s.current_ram}))
}
fn inputs()->R<Vec<Vec<u32>>>{
    let rows=include_str!("../../../engine/tests/agent_batch_contract_tokens.txt").lines().map(|l|l.split(',').map(|x|x.trim().parse::<u32>().map_err(|_|"invalid natural soak token".to_owned())).collect::<R<Vec<u32>>>()).collect::<R<Vec<_>>>()?;
    if rows.len()!=4||rows.iter().any(|a|a.is_empty()||a.len()>1024||a.iter().any(|&t|t>=248320)){return Err("invalid natural soak corpus".into())}
    Ok(rows)
}
async fn fetch(c:&reqwest::Client,url:&str,key:&str,ids:&[u32])->R<Trace>{
    let mut s=open_ids(c,url,key,ids,128,0).await?;let id=s.start().await?;s.rest(id).await
}
async fn state(c:&reqwest::Client,url:&str,key:&str)->R<Value>{
    c.get(format!("{url}/lab/status")).header("x-batch-lab-key",key).send().await.map_err(|e|e.to_string())?.error_for_status().map_err(|e|e.to_string())?.json::<Value>().await.map_err(|e|e.to_string())
}
async fn memory(tx:&mpsc::Sender<Message>)->R<Value>{
    let(a,r)=oneshot::channel();
    tx.send(Message::Memory(a)).await.map_err(|_|"memory sample unavailable")?;
    tokio::time::timeout(Duration::from_secs(5),r).await.map_err(|_|"memory sample timeout")?.map_err(|_|"memory response lost")?
}
async fn ready(tx:&mpsc::Sender<Message>)->R<(Value,u128)>{
    let start=Instant::now();
    loop{
        let(a,r)=oneshot::channel();
        tx.send(Message::ResetWindow(a)).await.map_err(|_|"window reset unavailable")?;
        if let Some(v)=tokio::time::timeout(Duration::from_secs(5),r).await.map_err(|_|"window reset timeout")?.map_err(|_|"window response lost")?{return Ok((v,start.elapsed().as_millis()))}
        if start.elapsed()>Duration::from_secs(60){return Err("natural soak cooldown deadline".into())}
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
fn completed(t:&Trace,n:usize)->bool{
    !t.tokens.is_empty()&&t.tokens.len()<=128&&t.terminal.as_ref().is_some_and(|v|
        v["kind"]=="done"&&v["data"]["generated"]==t.tokens.len()&&v["data"]["prompt"]==n&&v["data"]["length"].is_boolean()&&
        (v["data"]["length"]==false||t.tokens.len()==128))
}
fn exact(a:&Trace,b:&Trace)->bool{
    a.tokens==b.tokens&&a.terminal.as_ref().map(|v|&v["data"]["length"])==b.terminal.as_ref().map(|v|&v["data"]["length"])
}
fn drained(s:&Value)->bool{s["active"]==0&&s["decoding"]==0&&s["requests"]==0}
pub(super) async fn run(c:&reqwest::Client,url:&str,key:&str,tx:&mpsc::Sender<Message>,real:bool,unauthorized:bool,invalid:bool)->R<Value>{
    let ids=inputs()?;let rounds=if real{ROUNDS}else{2};
    let start=Instant::now();let mut references=Vec::new();let mut after=Vec::new();let mut windows=Vec::new();let mut samples=Vec::new();let mut unique=BTreeSet::new();let mut valid=true;let mut all_exact=true;
    let (_,baseline_wait_ms)=ready(tx).await?;
    let baseline_start=Instant::now();
    for input in &ids{references.push(fetch(c,url,key,input).await?)}
    let baseline_ms=baseline_start.elapsed().as_millis();
    let s=state(c,url,key).await?;
    valid&=drained(&s)&&references.iter().enumerate().all(|(i,t)|completed(t,ids[i].len())&&unique.insert(t.id));
    samples.push(json!({"after_rounds":0,"accepted":s["accepted"],"elapsed_ms":start.elapsed().as_millis(),"sample":memory(tx).await?}));
    for index in 0..rounds{
        let (r,wait_ms)=ready(tx).await?;
        // Rotate assignment order rather than assuming an input always
        // receives the same physical slot.
        let order:Vec<usize>=(0..4).map(|i|(i+index)%4).collect();
        let t=Instant::now();
        let traces=futures_util::future::try_join_all(order.iter().map(|&i|fetch(c,url,key,&ids[i]))).await?;
        let elapsed_ms=t.elapsed().as_millis().max(1);let s=state(c,url,key).await?;
        let matched=order.iter().zip(&traces).filter(|(i,t)|exact(t,&references[**i])).count();
        all_exact&=matched==4;
        let group_ok=drained(&s)&&order.iter().zip(&traces).all(|(&i,t)|completed(t,ids[i].len())&&unique.insert(t.id));
        valid&=group_ok;
        let generated:usize=traces.iter().map(|t|t.tokens.len()).sum();
        let peak=s["window_peak_token_overlap"].as_u64().unwrap_or(0);
        eprintln!("NATURAL_SOAK round={} completed={} elapsed_ms={elapsed_ms} overlap={peak} matched={matched}",index+1,4*(index+2));
        windows.push(json!({"round":index,"order":order,"elapsed_ms":elapsed_ms,"pre_arm_wait_ms":wait_ms,"start_gpu_c":r["start_gpu_c"],"sample_age_ms":r["sample_age_ms"],"paused_samples":s["window_paused_samples"],"throttled_samples":s["window_throttled_samples"],"peak_token_overlap":peak,"generated_tokens":generated,"matches_reference":matched,"drained":drained(&s),"traces":traces}));
        samples.push(json!({"after_rounds":index+1,"accepted":s["accepted"],"elapsed_ms":start.elapsed().as_millis(),"sample":memory(tx).await?}));
    }
    let (_,final_wait_ms)=ready(tx).await?;
    let final_start=Instant::now();for input in &ids{after.push(fetch(c,url,key,input).await?)}
    let final_ms=final_start.elapsed().as_millis();let s=state(c,url,key).await?;
    valid&=drained(&s)&&after.iter().enumerate().all(|(i,t)|completed(t,ids[i].len())&&unique.insert(t.id));
    all_exact&=after.iter().zip(&references).all(|(a,b)|exact(a,b));
    let final_sample=memory(tx).await?;
    let total=4*(rounds+2);
    let counts=json!({"completed":total,"cancelled":0,"slow_consumer":0,"disconnected":0,"engine_fault":0});
    let ok=valid&&unauthorized&&invalid&&s["terminals"]==counts&&s["starts"]==total&&s["accepted"]==total&&s["stops"]==0&&unique.len()==total;
    Ok(json!({"ok":ok,"execution_ok":ok,"raw_exact":all_exact,"workload":"http-soak","slots":4,"context_per_sequence":4096,
        "rounds":rounds,"prompt_lengths":ids.iter().map(Vec::len).collect::<Vec<_>>(),"max_new_per_request":128,
        "unauthorized_rejected":unauthorized,"invalid_context_rejected":invalid,"baseline_wait_ms":baseline_wait_ms,"baseline_ms":baseline_ms,"baseline":references,
        "windows":windows,"memory_samples":samples,"final_wait_ms":final_wait_ms,"final_ms":final_ms,"final":after,"final_memory":final_sample,"status":s,"wall_ms":start.elapsed().as_millis()}))
}
