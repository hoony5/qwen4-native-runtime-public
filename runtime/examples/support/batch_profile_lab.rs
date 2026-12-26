//! Real, bounded BasinKV -> general KV -> BasinKV process transition probe.
//! It deliberately uses 4096 context for both profiles, not production's
//! full 131072 context. Every child belongs to the guarded laboratory.
use super::{LabMode,Live,Read,R,probe,prompt};
use crate::native_batch_profile::{self as profile,Action,Observation,Owner,Profile,Transition,State};
use crate::native_batch_scheduler::{self as scheduler,Sample};
use crate::native_batch_actor::{Actor,Delivery,DraftStats,End,Sink};
use serde_json::{json,Value};
use std::{cell::RefCell,rc::Rc,process::{Command,Stdio},io::Read as _,thread,time::{Duration,Instant}};

// Offline evaluator. No GPU access, engine launch or profile change.
pub(super) fn cost_report()->R<Value>{
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Input{basin_ms:Vec<u64>,batch_ms:Vec<u64>,enter_ms:u64,return_ms:u64,
        same_workload:bool,quality_passed:bool,eligible:bool,horizon:u64}
    let input:Input=serde_json::from_reader(std::io::Read::take(std::io::stdin(),65536)).map_err(|e|e.to_string())?;
    let e=profile::CostEvidence{basin_ms:&input.basin_ms,batch_ms:&input.batch_ms,
        enter_ms:input.enter_ms,return_ms:input.return_ms,same_workload:input.same_workload,
        quality_passed:input.quality_passed,eligible:input.eligible,horizon:input.horizon};
    let r=profile::evaluate_cost(e).ok_or("invalid cost evidence")?;
    Ok(json!({"ok":true,"scope":"offline advisory cost evaluation; not production admission",
        "decision":format!("{:?}",r.decision),"basin_fast_ms":r.basin_fast_ms,"batch_slow_ms":r.batch_slow_ms,
        "roundtrip_ms":r.roundtrip_ms,"break_even_cohorts":r.break_even_cohorts,
        "stay_ms":r.stay_ms,"switch_ms":r.switch_ms,"horizon":input.horizon,"minimum_savings_percent":10,
        "basin_observations":input.basin_ms.len(),"batch_observations":input.batch_ms.len(),
        "same_workload":input.same_workload,"quality_passed":input.quality_passed,"eligible":input.eligible,
        "production_modified":false}))
}

fn children()->R<Vec<u32>>{
    let mut child=probe::OwnedChild(Command::new("powershell.exe")
        .args(["-NoProfile","-NonInteractive","-Command","[Console]::WriteLine((@(Get-Process -Name strata-poly -ErrorAction SilentlyContinue).Id -join ','))"])
        .stdout(Stdio::piped()).stderr(Stdio::null()).spawn().map_err(|e|e.to_string())?);
    let end=Instant::now()+Duration::from_secs(5);
    loop{
        if let Some(status)=child.0.try_wait().map_err(|e|e.to_string())?{
            if !status.success(){return Err("process inventory unavailable".into())}break
        }
        if Instant::now()>=end{return Err("process inventory timeout".into())}
        thread::sleep(Duration::from_millis(20));
    }
    let mut s=String::new();child.0.stdout.take().ok_or("missing process inventory")?.read_to_string(&mut s).map_err(|e|e.to_string())?;
    let s=s.trim();if s.is_empty(){return Ok(vec![])}
    s.split(',').map(|x|x.parse::<u32>().map_err(|_|"invalid process inventory".into())).collect()
}
fn fresh(s:&mut probe::Safety,cold:bool)->R<()>{
    probe::verify_reservation()?;
    s.last=Instant::now()-Duration::from_secs(2);
    s.sample(cold)
}
fn cold_ready(s:&mut probe::Safety)->R<u128>{
    let start=Instant::now();
    loop{
        fresh(s,false)?;
        if s.current_ram>=14336&&s.current_temp<=64{break}
        if start.elapsed()>Duration::from_secs(60){return Err("cold readiness timeout".into())}
        thread::sleep(Duration::from_millis(500));
    }
    Ok(start.elapsed().as_millis())
}
fn observation(ids:&[u32],active:usize)->Observation{
    Observation{active,queued:0,children:ids.len(),reservation_valid:true,resources_ready:true}
}
fn receive(live:&mut Live,s:&mut probe::Safety,end:Instant)->R<String>{
    loop{
        s.sample(false)?;
        if Instant::now()>=end{return Err("profile inference deadline".into())}
        match live.read(){Read::Line(l)=>return Ok(l),Read::Idle=>{},Read::Eof=>return Err("profile child disconnected".into())}
    }
}
fn solo(live:&mut Live,s:&mut probe::Safety,i:usize,ids:&[u32])->R<Value>{
    solo_with_deadline(live,s,i,ids,false,Duration::from_secs(45))
}
fn binary_frame(ids:&[u32],prefill_only:bool)->R<Vec<u8>>{
    binary_frame_with_turn(ids,prefill_only,None)
}
fn binary_frame_with_turn(ids:&[u32],prefill_only:bool,turn:Option<usize>)->R<Vec<u8>>{
    if ids.is_empty()||ids.len()>131072-136||ids.iter().any(|&id|id>=248320){return Err("invalid binary prompt".into())}
    if turn.is_some_and(|p|p==0||p>=ids.len()-1||p%16!=0){return Err("invalid explicit checkpoint turn".into())}
    let hint=turn.map_or_else(String::new,|p|format!(" turn_at={p}"));
    let mut data=if prefill_only{format!("GEN 0 prefill=1{hint} bin={}\n",ids.len())}else{format!("GEN 128 temperature=0 seed=42{hint} bin={}\n",ids.len())}.into_bytes();
    data.reserve(ids.len()*4);for &id in ids{data.extend_from_slice(&id.to_le_bytes());}
    Ok(data)
}
fn solo_with_deadline(live:&mut Live,s:&mut probe::Safety,i:usize,ids:&[u32],binary:bool,timeout:Duration)->R<Value>{
    solo_with_reuse_guard(live,s,i,ids,binary,timeout,None,None)
}
// RESUME precedes bulk prefill. A deep restore must not silently fall back
// to an unsegmented long read. Fail closed on missing/duplicate/mismatched
// early evidence; the owned child is dropped on error.
fn historical_resume(line:&str,prompt:usize,expected:usize,previous:Option<usize>)->R<usize>{
    let fields=line.split_whitespace().collect::<Vec<_>>();
    let actual=fields.get(1).and_then(|v|v.parse::<usize>().ok()).ok_or("invalid historical RESUME")?;
    if fields.len()!=2||fields[0]!="RESUME"||previous.is_some()||actual>prompt{return Err("invalid or repeated historical RESUME".into())}
    if actual!=expected{return Err(format!("historical RESUME rejected: prompt={prompt} actual={actual} expected={expected}"))}
    Ok(actual)
}
fn solo_with_reuse_guard(live:&mut Live,s:&mut probe::Safety,i:usize,ids:&[u32],binary:bool,timeout:Duration,expected_reuse:Option<usize>,turn:Option<usize>)->R<Value>{
    let max=128;
    let start=Instant::now();let end=start+timeout;
    if binary{
        if let Some(p)=turn{eprintln!("BRANCH_CHECKPOINT input={i} prompt={} turn_at={p}",ids.len());}
        live.send_bytes(binary_frame_with_turn(ids,false,turn)?)?;
    }else{live.send(format!("GEN {max} temperature=0 seed=42 {}\n",ids.iter().map(u32::to_string).collect::<Vec<_>>().join(",")))?;}
    let mut tokens=Vec::new();let mut first=None;let mut resume=None;
    loop{
        let line=receive(live,s,end)?;let f:Vec<_>=line.split_whitespace().collect();
        let n=|i:usize|f.get(i).and_then(|x|x.parse::<usize>().ok());
        if let Some(expected)=expected_reuse{
            if f.first()==Some(&"RESUME"){
                eprintln!("HISTORICAL_RESUME input={i} prompt={} expected={expected} wire={line}",ids.len());
                resume=Some(historical_resume(&line,ids.len(),expected,resume)?);
            }else if matches!(f.first().copied(),Some("PP"|"T"|"DONE"))&&resume!=Some(expected){
                return Err("historical request advanced without accepted RESUME".into())
            }
        }
        match f.first().copied(){
            Some("T") if f.len()==2=>{
                let t=n(1).filter(|&n|n<248320).ok_or("invalid serial token")? as u32;
                if tokens.len()>=max{return Err("serial output cap exceeded".into())}
                first.get_or_insert(start.elapsed().as_millis());tokens.push(t);
            },
            Some("DONE") if f.len()>=9=>{
                let reused=n(8).filter(|&n|n<=ids.len()).ok_or("invalid serial reuse")?;
                if expected_reuse.is_some_and(|e|resume!=Some(e)||reused!=e){return Err("historical DONE reuse disagrees with RESUME".into())}
                let drafts_accepted=n(6).ok_or("invalid accepted draft count")?;
                let drafts_offered=n(7).filter(|&n|n>=drafts_accepted).ok_or("invalid offered draft count")?;
                let ms=|i:usize|f.get(i).and_then(|v|v.parse::<f64>().ok()).filter(|x|x.is_finite()&&*x>=0.);
                let prompt_ms=ms(3).ok_or("invalid prefill timing")?;let decode_ms=ms(4).ok_or("invalid decode timing")?;
                if n(1)!=Some(tokens.len())||n(2)!=Some(ids.len())||!matches!(f[5],"stop"|"length")||
                    (f[5]=="length"&&tokens.len()!=max){return Err(format!("invalid serial terminal: {line}"))}
                let mut row=json!({"input":i,"prompt_tokens":ids.len(),"tokens":tokens,"finish":f[5],"reused":reused,"prompt_ms":prompt_ms,"decode_ms":decode_ms,"first_ms":first,"elapsed_ms":start.elapsed().as_millis(),"drafts_accepted":drafts_accepted,"drafts_offered":drafts_offered});
                if expected_reuse.is_some(){row["resume_reused"]=json!(resume);}
                if let Some(p)=turn{row["checkpoint_turn"]=json!(p);}
                return Ok(row)
            },
            Some("PP"|"RESUME")=>{},
            _=>return Err(format!("unexpected serial event: {line}"))
        }
    }
}

fn long_cache_inputs(context:usize)->R<Vec<Vec<u32>>>{
    let fixture=match context{
        8192=>include_str!("../../../engine/tests/long_cache_8192.txt"),
        16384=>include_str!("../../../engine/tests/long_cache_16384.txt"),
        32768=>include_str!("../../../engine/tests/long_cache_32768.txt"),
        65536=>include_str!("../../../engine/tests/long_cache_65536.txt"),
        131072=>include_str!("../../../engine/tests/long_cache_131072.txt"),
        _=>return Err("unqualified long-context size".into()),
    };
    parse_long_inputs(fixture,context,32)
}
fn parse_long_inputs(fixture:&str,context:usize,suffix_limit:usize)->R<Vec<Vec<u32>>>{
    let rows=fixture.lines().map(|l|l.split(',').map(|v|v.trim().parse::<u32>().map_err(|_|"invalid long-cache token".to_owned())).collect::<R<Vec<u32>>>()).collect::<R<Vec<_>>>()?;
    if rows.len()!=3||rows.iter().any(|r|r.is_empty()||r.iter().any(|&v|v>=248320))||rows[1][0]==rows[2][0]{return Err("invalid long-cache fixture".into())}
    let mut out=Vec::new();
    for suffix in &rows[1..]{
        let n=rows[0].len().checked_add(suffix.len()).ok_or("long-cache size overflow")?;
        if n+136>=context||n*100<context*70||n*100>context*86||suffix.len()>suffix_limit{return Err("long-cache input outside measured envelope".into())}
        let mut ids=Vec::with_capacity(n);ids.extend_from_slice(&rows[0]);ids.extend_from_slice(suffix);out.push(ids);
    }
    Ok(out)
}
fn long_json_inputs(context:usize)->R<(Vec<Vec<u32>>,String)>{
    use sha2::{Digest,Sha256};
    let fixture=match context{
        32768=>include_str!("../../../engine/tests/long_json_32768.txt"),
        65536=>include_str!("../../../engine/tests/long_json_65536.txt"),
        131072=>include_str!("../../../engine/tests/long_json_131072.txt"),
        _=>return Err("unqualified JSON corpus context".into()),
    };
    let ids=parse_long_inputs(fixture,context,96)?;
    let digest=format!("{:x}",Sha256::digest(fixture.replace("\r\n","\n").as_bytes()));
    Ok((ids,digest))
}
fn long_memory_sample(pid:u32,safety:&mut probe::Safety)->R<Value>{
    let mut sample=super::batch_http_soak::sample_memory(Some(pid),safety)?;
    sample["commit_headroom_mib"]=json!(safety.current_commit_headroom_mib);
    Ok(sample)
}
// Each stage is a complete zero-output engine request. It extends the live
// prefix, not a snapshot file or a deep historical checkpoint. If the
// engine re-reads more than one token of the previous stage, fail closed.
fn stage_reuse(prompt:usize,previous:usize,reused:usize,chunk:usize)->R<usize>{
    if previous>=prompt||prompt-previous>chunk||reused>previous||
       (previous==0&&reused!=0)||(previous>0&&reused<previous-1){
        return Err(format!("unexpected staged reuse: prompt={prompt} previous={previous} reused={reused}"))
    }
    Ok(prompt-reused)
}
fn prefill_terminal(line:&str,prompt:usize)->R<(usize,f64,&str)>{
    let f:Vec<_>=line.split_whitespace().collect();
    let n=|i:usize|f.get(i).and_then(|v|v.parse::<usize>().ok());
    let ms=|i:usize|f.get(i).and_then(|v|v.parse::<f64>().ok()).filter(|v|v.is_finite()&&*v>=0.);
    if f.first()!=Some(&"DONE")||f.len()<9||n(1)!=Some(0)||n(2)!=Some(prompt)||n(6)!=Some(0)||n(7)!=Some(0)||
       !matches!(f[5],"stop"|"length"|"prefill")||ms(4).is_none(){return Err(format!("invalid zero-output terminal: {line}"))}
    let reused=n(8).filter(|&n|n<=prompt).ok_or("invalid staged reuse count")?;
    Ok((reused,ms(3).ok_or("invalid staged prefill time")?,f[5]))
}
fn prefill_stage(live:&mut Live,s:&mut probe::Safety,ids:&[u32])->R<Value>{
    let start=Instant::now();let end=start+Duration::from_secs(90);
    live.send_bytes(binary_frame(ids,true)?)?;
    loop{
        let line=receive(live,s,end)?;
        match line.split_whitespace().next(){
            Some("DONE")=>{
                let (reused,ms,finish)=prefill_terminal(&line,ids.len())?;
                return Ok(json!({"prompt_tokens":ids.len(),"reused":reused,"prompt_ms":ms,"finish":finish,"generated":0,"elapsed_ms":start.elapsed().as_millis(),"drafts_accepted":0,"drafts_offered":0}))
            },
            Some("PP"|"RESUME")=>{},
            // In particular, T is a contract violation, even if followed by
            // a valid-looking terminal. Never continue an ambiguous state.
            _=>return Err(format!("unexpected zero-output prefill event: {line}"))
        }
    }
}
fn stage_limit(chunk:usize)->R<usize>{
    match chunk{8192=>Ok(8192),16384=>Ok(18432),32768=>Ok(32768),_=>Err("invalid staged prefill budget".into())}
}
fn stage_plan(prompt:usize,chunk:usize)->R<Vec<usize>>{
    let limit=stage_limit(chunk)?;
    if prompt==0||prompt>131072-136||chunk==32768&&prompt+136>=32768{return Err("invalid staged prefill length".into())}
    let mut ends=Vec::new();let mut previous=0;
    // The tail-preserving profile stops adding boundaries once the
    // remaining read fits its approved thermal budget. This is an
    // experiment-specific plan, not a guarantee of arbitrary prompt quality.
    while previous<prompt{
        let budget=if prompt-previous<=limit{limit}else{chunk};
        previous=profile::next_aligned_prefix(prompt,previous,budget).ok_or("invalid aligned prefill boundary")?;
        ends.push(previous);
    }
    Ok(ends)
}
// Periodic checkpoint creation is anchored to the start of the final
// generation request, not necessarily to an earlier prefill-only boundary.
// Leave one full checkpoint interval before the desired branch checkpoint.
fn historical_tail_plan(prompt:usize,common:usize,chunk:usize)->R<Vec<usize>>{
    let stride=2048;
    let checkpoint=common/stride*stride;
    let anchor=checkpoint.checked_sub(stride).ok_or("historical tail anchor underflow")?;
    if common>=prompt||anchor==0||prompt-anchor>chunk||anchor%16!=0{return Err("historical tail outside bounded stage budget".into())}
    let mut ends=stage_plan(anchor,chunk)?;
    ends.push(prompt);
    Ok(ends)
}
/// Offline dynamic boundary planner: no GPU work, no scheduler activation.
pub(super) fn plan_prefill()->R<Value>{
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Input{total:usize,budgets:Vec<usize>}
    let input:Input=serde_json::from_reader(std::io::Read::take(std::io::stdin(),65536)).map_err(|e|e.to_string())?;
    if input.budgets.is_empty()||input.budgets.len()>64||input.budgets.iter().any(|b|*b==0||*b>8192){return Err("invalid partition budget sequence".into())}
    let mut ends=Vec::new();let mut at=0;
    while at<input.total{
        let budget=input.budgets[ends.len()%input.budgets.len()];
        at=profile::next_aligned_prefix(input.total,at,budget).ok_or("invalid dynamic prefill boundary")?;
        ends.push(at);
        if ends.len()>8192{return Err("partition too fragmented".into())}
    }
    if ends.is_empty(){return Err("empty partition".into())}
    Ok(json!({"ok":true,"total":input.total,"budgets":input.budgets,"ends":ends,"block_tokens":16,"production_modified":false}))
}
struct PacingPlan{sha256:String,caps:Vec<u64>}
fn validate_pacing_plan(text:&str,expected_hash:&str,fixture_hash:&str,prompt:usize)->R<PacingPlan>{
    use sha2::{Digest,Sha256};
    if text.len()>65536{return Err("pacing plan too large".into())}
    let sha256=format!("{:x}",Sha256::digest(text.as_bytes()));
    if sha256!=expected_hash{return Err("pacing plan identity mismatch".into())}
    let p:Value=serde_json::from_str(text).map_err(|e|e.to_string())?;
    if p["version"]!="128k-endpoint-pacing-v1"||p["context"]!=131072||p["segment_tokens"]!=8192||
       p["fixture_sha256"]!=fixture_hash||p["engine_sha256"]!="f81614278d952e6c264ba2609d371ee37f25514e6e7b99a9d2b8303b0370b8cb"||
       p["baseline_start_gpu_c"]!=50||p["max_start_gpu_c"]!=55||p["target_endpoint_c"]!=72||p["hard_gpu_c"]!=78||p["production_selection_enabled"]!=false{
        return Err("unapproved pacing plan".into())
    }
    let rows=p["stages"].as_array().ok_or("missing pacing stages")?;
    let ends=stage_plan(prompt,8192)?;
    if rows.len()!=13||rows.len()!=ends.len(){return Err("pacing stage count mismatch".into())}
    let mut caps=Vec::new();let mut previous=0;
    for (i,(row,&end)) in rows.iter().zip(&ends).enumerate(){
        let rise=row["max_observed_endpoint_rise_c"].as_u64().ok_or("missing endpoint observation")?;
        let cap=row["start_gpu_limit_c"].as_u64().ok_or("missing stage temperature limit")?;
        if row["stage"]!=i||row["prompt_tokens"]!=end||row["newly_read"]!=end-previous||row["observations"]!=4||
           !(50..=55).contains(&cap)||rise>=78||cap!=72u64.saturating_sub(rise).clamp(50,55){
            return Err("invalid pacing stage".into())
        }
        caps.push(cap);previous=end;
    }
    if !caps.iter().any(|&cap|cap>50){return Err("pacing plan has no changed stage".into())}
    Ok(PacingPlan{sha256,caps})
}
fn load_pacing_plan(mode:LabMode,fixture_hash:Option<&str>,inputs:&[Vec<u32>])->R<Option<PacingPlan>>{
    if !mode.paced128(){return Ok(None)}
    let prompt=inputs.first().ok_or("missing pacing input")?.len();
    if mode.context()!=131072||inputs.len()!=2||inputs.iter().any(|v|v.len()!=prompt){return Err("invalid pacing workload".into())}
    let path=std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../engine/tests/long_thermal_131072.json");
    let text=std::fs::read_to_string(path).map_err(|e|e.to_string())?.replace("\r\n","\n");
    let expected=std::env::var("QWEN_BATCH_PACING_PLAN_SHA256").map_err(|_|"missing guarded pacing plan identity")?;
    Ok(Some(validate_pacing_plan(&text,&expected,fixture_hash.ok_or("missing pacing fixture hash")?,prompt)?))
}
pub(super) fn historical_stride(mode:LabMode,bridge:bool)->R<usize>{
    match std::env::var("QWEN_BATCH_CHECKPOINT_STRIDE").as_deref(){
        Err(std::env::VarError::NotPresent)=>Ok(mode.long_stride()),
        Ok("4096") if bridge&&mode.workload()=="long-prefill-64k-zero-draft"=>Ok(4096),
        _=>Err("unapproved checkpoint stride".into()),
    }
}
pub(super) fn branch_retention(mode:LabMode,bridge:bool)->R<bool>{
    match std::env::var("QWEN_BATCH_BRANCH_RETENTION").as_deref(){
        Err(std::env::VarError::NotPresent)=>Ok(false),
        Ok("1") if bridge&&mode.workload()=="long-prefill-64k-zero-draft"&&historical_stride(mode,bridge)?==2048=>Ok(true),
        _=>Err("unapproved branch retention profile".into()),
    }
}
pub(super) fn bounded_prefill(mode:LabMode,bridge:bool)->R<bool>{
    match std::env::var("QWEN_BATCH_BOUNDED_PREFILL").as_deref(){
        Err(std::env::VarError::NotPresent)=>Ok(false),
        Ok("1") if bridge&&mode.workload()=="long-prefill-32k-zero-draft"&&historical_stride(mode,bridge)?==2048=>Ok(true),
        _=>Err("unapproved bounded-prefill profile".into()),
    }
}
fn rejected_budget(live:&mut Live,s:&mut probe::Safety,ids:&[u32],prefill_only:bool,at:usize,kind:&str)->R<Value>{
    if ids.len().saturating_sub(at)!=8194{return Err("invalid rejection fixture geometry".into())}
    let start=Instant::now();
    live.send_bytes(binary_frame(ids,prefill_only)?)?;
    let line=receive(live,s,start+Duration::from_secs(20))?;
    if line!="ERR read_budget_exceeded"{return Err(format!("unexpected budget rejection event: {line}"))}
    eprintln!("READ_BUDGET_REJECT kind={kind} prompt={} expected_reuse={at} prefill={} wire={line}",ids.len(),u8::from(prefill_only));
    Ok(json!({"kind":kind,"prompt_tokens":ids.len(),"expected_reuse":at,"expected_newly_read":8194,"prefill_only":prefill_only,"wire":line,"elapsed_ms":start.elapsed().as_millis()}))
}
fn run_segmented(args:&[String],mode:LabMode,chunk:usize)->R<Value>{
    let context=mode.context();
    let bridge=match std::env::var("QWEN_BATCH_HISTORICAL_BRIDGE").as_deref(){
        Err(std::env::VarError::NotPresent)=>false,
        Ok("1") if matches!(mode.workload(),"long-prefill-32k-zero-draft"|"long-prefill-64k-zero-draft"|"long-prefill-128k-zero-draft")=>true,
        _=>return Err("unapproved historical bridge profile".into()),
    };
    let stride=historical_stride(mode,bridge)?;
    let branch=branch_retention(mode,bridge)?;
    let bounded=bounded_prefill(mode,bridge)?;
    let checkpoint_tail=match std::env::var("QWEN_BATCH_CHECKPOINT_TAIL").as_deref(){
        Err(std::env::VarError::NotPresent)=>false,Ok("1") if bridge&&stride==2048=>true,
        _=>return Err("unapproved checkpoint tail profile".into()),
    };
    let pilot=match std::env::var("QWEN_BATCH_THERMAL_PILOT").as_deref(){
        Err(std::env::VarError::NotPresent)=>false,
        Ok("1") if matches!(mode.workload(),"long-prefill-128k-zero-draft"|"long-prefill-128k-zero-draft-paced")=>true,
        _=>return Err("unapproved thermal pilot profile".into()),
    };
    if chunk==32768&&mode!=LabMode::LongCacheTrial(super::CacheTrial::StockJson32Full){return Err("full-read control requires exact guarded profile".into())}
    let (inputs,fixture_hash)=if mode.long_json_contract(){let (ids,hash)=long_json_inputs(context)?;(ids,Some(hash))}else{(long_cache_inputs(context)?,None)};
    if bounded&&(!checkpoint_tail||branch||pilot||inputs.iter().any(|ids|ids.len()!=25665)){return Err("bounded-prefill requires qualified 32K tail geometry".into())}
    let branch_turn=if branch{
        let common=inputs[0].iter().zip(&inputs[1]).take_while(|(a,b)|a==b).count();
        let p=common/stride*stride;
        if checkpoint_tail||pilot||p!=49152||inputs.iter().any(|ids|ids.len()!=51215){return Err("branch retention fixture mismatch".into())}
        Some(p)
    }else{None};
    let pacing=load_pacing_plan(mode,fixture_hash.as_deref(),&inputs)?;
    let limit=stage_limit(chunk)?;
    let order=if pilot{vec![0usize]}else if bridge{vec![1usize]}else if mode.long_reverse(){vec![1usize,0]}else{vec![0usize,1]};
    let mut safety=probe::Safety::new(true);safety.require_commit_headroom(8192);
    let cold_ready_ms=cold_ready(&mut safety)?;let before=children()?;
    if !before.is_empty(){return Err("segmented prefill requires zero existing children".into())}
    fresh(&mut safety,true)?;let start=Instant::now();
    let mut live=Live::start(args,&mut safety,mode,true)?;
    let startup_ms=start.elapsed().as_millis();let pid=live.child.0.id();let running=children()?;
    if running!=[pid]{return Err("segmented prefill ownership mismatch".into())}
    let inference=Instant::now();let mut traces=Vec::new();let mut samples=vec![long_memory_sample(pid,&mut safety)?];
    let mut rejected=Vec::new();let mut boundary=None;
    if bounded{
        rejected.push(rejected_budget(&mut live,&mut safety,&inputs[1][..8194],true,0,"cold-prefill")?);
        rejected.push(rejected_budget(&mut live,&mut safety,&inputs[1][..8194],false,0,"cold-generate")?);
    }
    for (index,&input) in order.iter().enumerate(){
        let request_start=Instant::now();let ids=&inputs[input];let mut plan=stage_plan(ids.len(),chunk)?;
        if checkpoint_tail{
            let common=inputs[0].iter().zip(&inputs[1]).take_while(|(a,b)|a==b).count();
            plan=historical_tail_plan(ids.len(),common,chunk)?;
        }
        if pilot{plan.truncate(4);if plan!=[8192,16384,24576,32768]{return Err("invalid thermal pilot prefix".into())}}
        let mut previous=0;let mut stages=Vec::new();
        for (stage,&end) in plan.iter().enumerate(){
            if bounded&&stage==1{
                rejected.push(rejected_budget(&mut live,&mut safety,&ids[..previous+8194],true,previous,"live-extension")?);
            }
            let final_stage=!pilot&&stage+1==plan.len();
            let start_limit=pacing.as_ref().map_or(mode.long_start_gpu_c(),|p|p.caps[stage]);
            let cooldown_ms=cool_at_most(&mut safety,start_limit)?;
            let start_gpu_c=safety.current_temp;
            safety.stage_peak_temp=start_gpu_c;
            let mut row=if final_stage&&branch{
                if branch_turn!=Some(previous){return Err("branch checkpoint must begin final stage".into())}
                solo_with_reuse_guard(&mut live,&mut safety,input,&ids[..end],true,Duration::from_secs(90),None,branch_turn)?
            }else if final_stage{solo_with_deadline(&mut live,&mut safety,input,&ids[..end],true,Duration::from_secs(90))?}
                        else{prefill_stage(&mut live,&mut safety,&ids[..end])?};
            let reused=row["reused"].as_u64().ok_or("missing staged reuse")? as usize;
            let processed=stage_reuse(end,previous,reused,limit)?;
            let generated=if final_stage{row["tokens"].as_array().ok_or("missing final tokens")?.len()}else{0};
            eprintln!("SEGMENTED_PREFILL context={context} request={index} input={input} stage={stage} prompt={end} reused={reused} newly_read={processed} generated={generated} prompt_ms={} start_gpu={start_gpu_c}",row["prompt_ms"]);
            row["stage"]=json!(stage);row["previous_prefix"]=json!(previous);row["newly_read"]=json!(processed);
            row["generated"]=json!(generated);row["final_stage"]=json!(final_stage);row["cooldown_ms"]=json!(cooldown_ms);row["start_gpu_c"]=json!(start_gpu_c);
            let sample=long_memory_sample(pid,&mut safety)?;
            if pacing.is_some()||pilot{
                row["start_gpu_limit_c"]=json!(start_limit);
                row["sampled_stage_peak_gpu_c"]=json!(safety.stage_peak_temp);
            }
            previous=end;stages.push(row);samples.push(sample);
        }
        let last=stages.last().ok_or("no final stage")?;
        let tokens=last["tokens"].clone();let finish=last["finish"].clone();
        let total_read:usize=stages.iter().map(|r|r["newly_read"].as_u64().unwrap_or(0) as usize).sum();
        let total_prefill_ms:f64=stages.iter().map(|r|r["prompt_ms"].as_f64().unwrap_or(0.)).sum();
        let total_cooldown_ms:u64=stages.iter().map(|r|r["cooldown_ms"].as_u64().unwrap_or(0)).sum();
        traces.push(json!({"index":index,"input":input,"prompt_tokens":if pilot{previous}else{ids.len()},"tokens":tokens,"finish":finish,
            "newly_read":total_read,"prompt_ms":total_prefill_ms,"cooldown_ms":total_cooldown_ms,"elapsed_ms":request_start.elapsed().as_millis(),"stages":stages}));
    }
    let mut warm=Vec::new();
    if bridge{
        let common=inputs[0].iter().zip(&inputs[1]).take_while(|(a,b)|a==b).count();
        let expected=common/stride*stride;
        if expected<context/2||inputs.iter().any(|ids|ids.len()-expected>8192){return Err("unsafe historical tail envelope".into())}
        for (index,input) in [0usize,1,0].into_iter().enumerate(){
            if bounded&&index==0{
                let mut unrelated=inputs[0][..8194].to_vec();
                unrelated[0]=(unrelated[0]+1)%248320;
                rejected.push(rejected_budget(&mut live,&mut safety,&unrelated,false,0,"unrelated-generate")?);
            }
            let cooldown_ms=cool_at_most(&mut safety,50)?;let start_gpu_c=safety.current_temp;
            let mut row=solo_with_reuse_guard(&mut live,&mut safety,input,&inputs[input],true,Duration::from_secs(90),Some(expected),branch_turn)?;
            let reused=row["reused"].as_u64().ok_or("missing historical bridge reuse")? as usize;
            if reused>common{return Err("historical reuse exceeds shared prefix".into())}
            row["index"]=json!(index+1);row["common_prefix"]=json!(common);row["expected_reuse"]=json!(expected);
            row["cooldown_ms"]=json!(cooldown_ms);row["start_gpu_c"]=json!(start_gpu_c);
            eprintln!("HISTORICAL_BRIDGE context={context} index={} input={input} prompt={} reused={reused} expected={expected}",index+1,inputs[input].len());
            warm.push(row);samples.push(long_memory_sample(pid,&mut safety)?);
            // Preserve the first counterexample; do not repeatedly reread an
            // unqualified long prefix.
            if reused!=expected{break}
        }
    }
    if bounded{
        // Independent cold boundary after all quality-sensitive aligned stages.
        let mut unrelated=inputs[0][..8193].to_vec();
        unrelated[0]=(unrelated[0]+1)%248320;
        let cooldown=cool_at_most(&mut safety,50)?;let start_gpu_c=safety.current_temp;
        let mut row=prefill_stage(&mut live,&mut safety,&unrelated)?;
        if row["reused"]!=0||row["prompt_tokens"]!=8193{return Err("exact read-budget boundary not observed".into())}
        row["cooldown_ms"]=json!(cooldown);row["start_gpu_c"]=json!(start_gpu_c);
        eprintln!("READ_BUDGET_ACCEPT prompt=8193 reused=0 generated=0");
        boundary=Some(row);samples.push(long_memory_sample(pid,&mut safety)?);
    }
    let inference_ms=inference.elapsed().as_millis();probe::verify_reservation()?;
    if children()?!=[pid]{return Err("segmented prefill owner changed".into())}
    let stop=Instant::now();live.stop()?;let stop_ms=stop.elapsed().as_millis();let after=children()?;fresh(&mut safety,false)?;
    if !after.is_empty(){return Err("segmented prefill owner not drained".into())}
    let complete=if pilot{traces.len()==1&&traces[0]["stages"].as_array().is_some_and(|a|a.len()==4&&a.iter().all(|s|s["generated"]==0&&s["drafts_offered"]==0&&s["drafts_accepted"]==0&&s["final_stage"]==false))}else{traces.len()==order.len()&&traces.iter().all(|t|t["tokens"].as_array().is_some_and(|a|!a.is_empty()&&a.len()<=128)&&matches!(t["finish"].as_str(),Some("stop"|"length")))&&(!bridge||warm.len()==3&&warm.iter().all(|t|t["reused"]==t["expected_reuse"]))};
    let mut result=json!({"ok":complete,"complete":complete,"scope":if bridge{"actual staged cold and deep historical checkpoint bridge"}else if pilot{"actual 128K allocation four-stage zero-output thermal pilot"}else{"actual single-owner thermally staged BasinKV live-prefix continuation"},"workload":mode.workload(),"profile":"BasinSingle","allocated_slots":1,
        "context_per_sequence":context,"checkpoint_interval_tokens":stride,"checkpoint_count":if bridge{2}else{0},"parked_cache_mib":0,"basin_resident_tokens":2048,"basin_cap":8,
        "segment_tokens":chunk,"segment_limit_tokens":limit,"pre_request_max_gpu_c":mode.long_start_gpu_c(),"max_new_per_request":128,"prompt_lengths":inputs.iter().map(Vec::len).collect::<Vec<_>>(),"order":order,
        "gdn_mma_override":mode.gdn_override(),"no_draft_requested":mode.gdn_override().is_some(),
        "lookup_requested":mode.lookup_requested(),
        "pid":pid,"children_before":before,"children_running":running,"children_after":after,"cold_ready_ms":cold_ready_ms,"startup_ms":startup_ms,"stop_ms":stop_ms,"inference_ms":inference_ms,
        "traces":traces,"memory_samples":samples,"production_modified":false,
        "metrics":{"sampled_peak_gpu_c":safety.peak_temp,"sampled_peak_vram_mib":safety.peak_vram,"sampled_min_free_ram_mib":safety.min_ram,"sampled_min_commit_headroom_mib":safety.min_commit_headroom_mib,"minimum_commit_headroom_mib":8192}});
    if let Some(hash)=fixture_hash{
        result["output_contract"]=json!("registry-json-v1");result["fixture_sha256"]=json!(hash);
        result["constrained_generation"]=json!(false);
    }
    if let Some(p)=pacing{
        result["pacing_plan_sha256"]=json!(p.sha256);
        result["pacing_start_caps"]=json!(p.caps);
    }
    if pilot{result["thermal_pilot"]=json!(true);result["pilot_prefix_tokens"]=json!(32768);}
    if bridge{result["historical_bridge"]=json!(true);result["historical_warm"]=json!(warm);}
    if checkpoint_tail{result["checkpoint_tail"]=json!(true);}
    if bounded{result["bounded_prefill"]=json!(true);result["max_newly_read"]=json!(8193);result["budget_rejections"]=json!(rejected);result["budget_boundary"]=json!(boundary);}
    if let Some(p)=branch_turn{result["branch_retention"]=json!(true);result["checkpoint_turn"]=json!(p);}
    Ok(result)
}
pub(super) fn run_long_cache(args:&[String],mode:LabMode)->R<Value>{
    if !mode.is_long_cache(){return Err("invalid long-cache mode".into())}
    let soak=match std::env::var("QWEN_BATCH_ROLLBACK_SOAK").as_deref(){
        Err(std::env::VarError::NotPresent)=>false,
        Ok("1") if mode.workload()=="long-cache-32k-zero-draft-reverse"=>true,
        _=>return Err("unapproved historical rollback soak profile".into()),
    };
    if mode.long_diagnostic(){return run_prefill_diagnostic(args,mode)}
    if let Some(chunk)=mode.long_segment_tokens(){return run_segmented(args,mode,chunk)}
    let context=mode.context();
    let (inputs,json_fixture)=if mode.long_json_contract(){let (ids,hash)=long_json_inputs(context)?;(ids,Some(hash))}else{(long_cache_inputs(context)?,None)};
    let prefix=inputs[0].iter().zip(&inputs[1]).take_while(|(a,b)|a==b).count();
    let mut safety=probe::Safety::new(true);
    safety.require_commit_headroom(8192);
    let cold_ready_ms=cold_ready(&mut safety)?;let before=children()?;
    if !before.is_empty(){return Err("long-cache requires zero existing children".into())}
    fresh(&mut safety,true)?;let start=Instant::now();
    let mut live=Live::start(args,&mut safety,mode,true)?;
    let startup_ms=start.elapsed().as_millis();let pid=live.child.0.id();let running=children()?;
    if running!=[pid]{return Err("long-cache ownership mismatch".into())}
    let order=if soak{[1usize,0].repeat(6)}else if mode.long_reverse(){vec![1usize,0,1,0]}else{vec![0usize,1,0,1]};let mut traces=Vec::new();let mut samples=Vec::new();let inference=Instant::now();
    samples.push(long_memory_sample(pid,&mut safety)?);
    for (index,&input) in order.iter().enumerate(){
        let cooldown_ms=cool_at_most(&mut safety,mode.long_start_gpu_c())?;
        let start_gpu_c=safety.current_temp;
        let timeout=Duration::from_secs(if context==131072{600}else{180});
        let mut row=solo_with_deadline(&mut live,&mut safety,input,&inputs[input],true,timeout)?;
        let reused=row["reused"].as_u64().ok_or("missing reuse")?;
        let expected_bound=if index==0{0}else{prefix as u64};
        if reused>expected_bound{return Err("reuse exceeds immediate common prefix".into())}
        row["index"]=json!(index);row["common_prefix"]=json!(expected_bound);row["cooldown_ms"]=json!(cooldown_ms);row["start_gpu_c"]=json!(start_gpu_c);
        eprintln!("LONG_CACHE context={context} index={index} input={input} prompt={} reused={reused} prompt_ms={} first_ms={}",inputs[input].len(),row["prompt_ms"],row["first_ms"]);
        traces.push(row);
        samples.push(long_memory_sample(pid,&mut safety)?);
    }
    let inference_ms=inference.elapsed().as_millis();probe::verify_reservation()?;
    if children()?!=[pid]{return Err("long-cache owner changed".into())}
    let stop=Instant::now();live.stop()?;let stop_ms=stop.elapsed().as_millis();let after=children()?;fresh(&mut safety,false)?;
    if !after.is_empty(){return Err("long-cache owner not drained".into())}
    let complete=traces.len()==order.len()&&traces.iter().all(|t|t["tokens"].as_array().is_some_and(|a|!a.is_empty()&&a.len()<=128)&&matches!(t["finish"].as_str(),Some("stop"|"length")));
    let exact=traces.len()==order.len()&&traces.iter().enumerate().all(|(i,t)|equal(t,&traces[i%2]));
    let hits=traces.iter().skip(1).filter(|t|t["reused"].as_u64().unwrap_or(0)>0).count();
    // Preserve a complete diagnostic receipt even if output equivalence
    // or cache hits fail. The independent verifier decides promotion.
    let mut result=json!({"ok":complete,"complete":complete,"exact_repeat":exact,"warm_hits":hits,
        "scope":if soak{"actual single-owner 32K historical rollback twelve-request soak"}else{"actual single-owner long-context BasinKV binary-token cache experiment"},"workload":mode.workload(),"profile":"BasinSingle","allocated_slots":1,
        "context_per_sequence":context,"checkpoint_interval_tokens":mode.long_stride(),"checkpoint_count":mode.long_checkpoints(),"basin_resident_tokens":mode.long_resident(),"basin_cap":mode.long_cap(),"pre_request_max_gpu_c":mode.long_start_gpu_c(),"parked_cache_mib":0,"max_new_per_request":128,
        "prompt_lengths":inputs.iter().map(Vec::len).collect::<Vec<_>>(),"common_prefix":prefix,"order":order,
        "gdn_mma_override":mode.gdn_override(),"no_draft_requested":mode.gdn_override().is_some(),
        "lookup_requested":mode.lookup_requested(),
        "pid":pid,"children_before":before,"children_running":running,"children_after":after,"cold_ready_ms":cold_ready_ms,"startup_ms":startup_ms,"stop_ms":stop_ms,"inference_ms":inference_ms,
        "traces":traces,"memory_samples":samples,"production_modified":false,
        "metrics":{"sampled_peak_gpu_c":safety.peak_temp,"sampled_peak_vram_mib":safety.peak_vram,"sampled_min_free_ram_mib":safety.min_ram,"sampled_min_commit_headroom_mib":safety.min_commit_headroom_mib,"minimum_commit_headroom_mib":8192}});
    if let Some(hash)=json_fixture{
        result["output_contract"]=json!("registry-json-v1");result["fixture_sha256"]=json!(hash);result["constrained_generation"]=json!(false);
    }
    if soak{result["rollback_soak"]=json!(true);}
    Ok(result)
}

// The same previously failing question is evaluated in two fresh processes.
// No snapshots, prior logical requests or historical checkpoints. The only
// within-profile variable is full GEN versus 16K prefill-only + tail GEN.
fn run_prefill_diagnostic(args:&[String],mode:LabMode)->R<Value>{
    let input=1;
    let (inputs,fixture_hash)=if mode.lookup_requested().is_some(){let (ids,hash)=long_json_inputs(32768)?;(ids,Some(hash))}else{(long_cache_inputs(32768)?,None)};
    let ids=&inputs[input];
    let mut safety=probe::Safety::new(true);safety.require_commit_headroom(8192);
    let mut arms=Vec::new();let begin=Instant::now();
    for split in [false,true]{
        let cold_ready_ms=cold_ready(&mut safety)?;let before=children()?;
        if !before.is_empty(){return Err("prefill diagnostic requires zero existing children".into())}
        fresh(&mut safety,true)?;let start=Instant::now();
        let mut live=Live::start_opts(args,&mut safety,mode,true,false,if split{"2"}else{"1"})?;
        let startup_ms=start.elapsed().as_millis();let pid=live.child.0.id();let running=children()?;
        if running!=[pid]{return Err("prefill diagnostic ownership mismatch".into())}
        let mut samples=vec![long_memory_sample(pid,&mut safety)?];
        let read=Instant::now();let mut stages=Vec::new();let mut previous=0;
        let plan=if !split{vec![ids.len()]}else if mode.lookup_requested().is_some(){stage_plan(ids.len(),8192)?}else{vec![16384,ids.len()]};
        for (index,&end) in plan.iter().enumerate(){
            let final_stage=index+1==plan.len();
            let cooldown_ms=cool_at_most(&mut safety,50)?;
            let start_gpu_c=safety.current_temp;
            let mut row=if final_stage{solo_with_deadline(&mut live,&mut safety,input,&ids[..end],true,Duration::from_secs(180))?}
                        else{prefill_stage(&mut live,&mut safety,&ids[..end])?};
            let reused=row["reused"].as_u64().ok_or("missing diagnostic reuse")? as usize;
            let newly_read=stage_reuse(end,previous,reused,32768)?;
            let generated=if final_stage{row["tokens"].as_array().ok_or("missing final tokens")?.len()}else{0};
            eprintln!("PREFILL_DIAGNOSTIC mode={} split={split} stage={index} prompt={end} reused={reused} newly_read={newly_read} generated={generated} prompt_ms={} start_gpu={start_gpu_c}",mode.workload(),row["prompt_ms"]);
            row["stage"]=json!(index);row["previous_prefix"]=json!(previous);row["newly_read"]=json!(newly_read);row["generated"]=json!(generated);row["final_stage"]=json!(final_stage);row["cooldown_ms"]=json!(cooldown_ms);row["start_gpu_c"]=json!(start_gpu_c);
            stages.push(row);samples.push(long_memory_sample(pid,&mut safety)?);previous=end;
        }
        let inference_ms=read.elapsed().as_millis();probe::verify_reservation()?;
        if children()?!=[pid]{return Err("prefill diagnostic owner changed".into())}
        let stop=Instant::now();live.stop()?;let stop_ms=stop.elapsed().as_millis();let after=children()?;fresh(&mut safety,false)?;
        if !after.is_empty(){return Err("prefill diagnostic owner not drained".into())}
        let last=stages.last().ok_or("missing final response")?;
        let tokens=last["tokens"].clone();let finish=last["finish"].clone();
        arms.push(json!({"split":split,"input":input,"prompt_tokens":ids.len(),"pid":pid,"children_before":before,"children_running":running,"children_after":after,
            "cold_ready_ms":cold_ready_ms,"startup_ms":startup_ms,"stop_ms":stop_ms,"inference_ms":inference_ms,"tokens":tokens,"finish":finish,"stages":stages,"memory_samples":samples}));
    }
    let complete=arms.len()==2&&arms.iter().all(|r|r["tokens"].as_array().is_some_and(|a|!a.is_empty()&&a.len()<=128)&&matches!(r["finish"].as_str(),Some("stop"|"length")));
    let exact=equal(&arms[0],&arms[1]);
    let mut result=json!({"ok":complete,"complete":complete,"scope":"actual isolated full-versus-split prefill numerical diagnostic","workload":mode.workload(),"profile":"BasinSingle","allocated_slots":1,
        "context_per_sequence":32768,"checkpoint_count":0,"checkpoint_interval_tokens":2048,"parked_cache_mib":0,"basin_resident_tokens":2048,"basin_cap":8,
        "draft_disabled_requested":true,"gdn_mma_requested":mode==LabMode::LongCacheTrial(super::CacheTrial::DraftControl),"max_new_per_request":128,"pre_request_max_gpu_c":50,
        "input":input,"prompt_tokens":ids.len(),"exact_pair":exact,"arms":arms,"wall_ms":begin.elapsed().as_millis(),"production_modified":false,
        "metrics":{"sampled_peak_gpu_c":safety.peak_temp,"sampled_peak_vram_mib":safety.peak_vram,"sampled_min_free_ram_mib":safety.min_ram,"sampled_min_commit_headroom_mib":safety.min_commit_headroom_mib,"minimum_commit_headroom_mib":8192}});
    if let Some(hash)=fixture_hash{
        result["output_contract"]=json!("registry-json-v1");result["fixture_sha256"]=json!(hash);
        result["constrained_generation"]=json!(false);result["lookup_requested"]=json!(mode.lookup_requested());
    }
    Ok(result)
}

#[cfg(test)]
mod long_cache_tests{
    use super::*;
    #[test]fn checkpoint_tail_retains_an_interval_before_shared_boundary(){
        assert_eq!(historical_tail_plan(25665,25642,8192).unwrap(),[8192,16384,22528,25665]);
        assert_eq!(historical_tail_plan(51215,51192,8192).unwrap(),[8192,16384,24576,32768,40960,47104,51215]);
        let p=historical_tail_plan(102321,102297,8192).unwrap();
        assert_eq!(p[p.len()-2],98304);
        assert!(historical_tail_plan(51215,100,8192).is_err());
        assert!(historical_tail_plan(51215,40960,8192).is_err());
    }
    #[test]fn historical_resume_is_exact_and_single(){
        assert_eq!(historical_resume("RESUME 49152",51215,49152,None).unwrap(),49152);
        for line in ["RESUME 0","RESUME 32768","RESUME 49151","RESUME 51216","RESUME -1","RESUME 49152 extra","PP 49152","RESUME"]{
            assert!(historical_resume(line,51215,49152,None).is_err(),"{line}");
        }
        assert!(historical_resume("RESUME 49152",51215,49152,Some(49152)).is_err());
    }
    #[test]fn pacing_plan_is_hash_bound_and_bounded(){
        use sha2::{Digest,Sha256};
        let (ids,fixture)=long_json_inputs(131072).unwrap();
        let prompt=ids[0].len();
        let mut previous=0;
        let stages=stage_plan(prompt,8192).unwrap().into_iter().enumerate().map(|(i,end)|{
            let rise=if i<7{17}else{23};
            let row=json!({"stage":i,"prompt_tokens":end,"newly_read":end-previous,"observations":4,"max_observed_endpoint_rise_c":rise,"start_gpu_limit_c":if i<7{55}else{50}});
            previous=end;row
        }).collect::<Vec<_>>();
        let plan=json!({"version":"128k-endpoint-pacing-v1","context":131072,"segment_tokens":8192,"fixture_sha256":fixture,
            "engine_sha256":"f81614278d952e6c264ba2609d371ee37f25514e6e7b99a9d2b8303b0370b8cb","baseline_start_gpu_c":50,"max_start_gpu_c":55,
            "target_endpoint_c":72,"hard_gpu_c":78,"production_selection_enabled":false,"stages":stages});
        let encode=|v:&Value|{let text=v.to_string();let digest=format!("{:x}",Sha256::digest(text.as_bytes()));(text,digest)};
        let (text,digest)=encode(&plan);
        let valid=validate_pacing_plan(&text,&digest,&fixture,prompt).unwrap();
        assert_eq!(valid.caps,[vec![55;7],vec![50;6]].concat());
        assert!(validate_pacing_plan(&text,"wrong",&fixture,prompt).is_err());
        for (field,value) in [("start_gpu_limit_c",json!(56)),("prompt_tokens",json!(8191)),("observations",json!(3)),("max_observed_endpoint_rise_c",json!(25))]{
            let mut bad=plan.clone();bad["stages"][0][field]=value;
            let (text,digest)=encode(&bad);
            assert!(validate_pacing_plan(&text,&digest,&fixture,prompt).is_err(),"{field}");
        }
        let mut bad=plan;bad["production_selection_enabled"]=json!(true);
        let (text,digest)=encode(&bad);
        assert!(validate_pacing_plan(&text,&digest,&fixture,prompt).is_err());
        for rev in [false,true]{
            let m=LabMode::LongCacheTrial(super::super::CacheTrial::Paced128(rev));
            assert!(m.paced128()&&m.long_json_contract());
            assert_eq!((m.context(),m.long_reverse(),m.long_segment_tokens(),m.long_checkpoints(),m.gdn_override(),m.lookup_requested(),m.long_start_gpu_c()),(131072,rev,Some(8192),0,Some("0"),Some(0),55));
        }
    }
    #[test]fn json_contract_fixtures_are_separate_and_bounded(){
        use super::super::CacheTrial::*;
        for (ctx,forward,reverse,len,digest) in [
            (32768,StockJson32,StockJson32Reverse,25665,"54d3684d301390bfabd207e0371247d07829623d1fce47ec0b52816cb461cbc8"),
            (65536,StockJson64,StockJson64Reverse,51215,"c65bb2d8c8db69f167f4a4013dda7241d3e36ea0c3035ebc4b758c4b792829cc")]{
            let (ids,hash)=long_json_inputs(ctx).unwrap();
            assert_eq!(hash,digest);assert_eq!(ids.iter().map(Vec::len).collect::<Vec<_>>(),vec![len,len]);
            assert_ne!(ids,long_cache_inputs(ctx).unwrap());
            for (trial,rev) in [(forward,false),(reverse,true)]{
                let m=LabMode::LongCacheTrial(trial);
                assert!(m.long_json_contract());assert_eq!((m.context(),m.long_reverse(),m.long_segment_tokens(),m.long_checkpoints(),m.gdn_override()),(ctx,rev,Some(8192),0,Some("0")));
                let m=LabMode::LongCacheTrial(ZeroDraft{context:ctx,reverse:rev,historical:false});
                assert!(m.long_json_contract());assert_eq!((m.context(),m.long_reverse(),m.long_segment_tokens(),m.long_checkpoints(),m.gdn_override(),m.lookup_requested(),m.long_start_gpu_c()),(ctx,rev,Some(8192),0,Some("0"),Some(0),55));
            }
        }
        let (ids,hash)=long_json_inputs(131072).unwrap();
        assert_eq!(hash,"bca1d168903132202bd9a40991353462a69b13b689dc43c3aada463fc1afc653");
        assert_eq!(ids.iter().map(Vec::len).collect::<Vec<_>>(),vec![102321,102321]);
        assert_eq!(stage_plan(102321,8192).unwrap().len(),13);
        assert!(long_json_inputs(262144).is_err());
        for rev in [false,true]{
            let m=LabMode::LongCacheTrial(ZeroDraft{context:131072,reverse:rev,historical:false});
            assert_eq!((m.context(),m.long_reverse(),m.long_segment_tokens(),m.long_checkpoints(),m.gdn_override(),m.lookup_requested(),m.long_start_gpu_c()),(131072,rev,Some(8192),0,Some("0"),Some(0),50));
        }
        let full=LabMode::LongCacheTrial(StockJson32Full);
        assert_eq!((full.context(),full.long_segment_tokens(),full.long_start_gpu_c(),full.long_reverse(),full.gdn_override()),(32768,Some(32768),50,true,Some("0")));
        assert_eq!(stage_plan(25665,32768).unwrap(),vec![25665]);
        for rev in [false,true]{
            let m=LabMode::LongCacheTrial(ZeroDraft{context:32768,reverse:rev,historical:true});
            assert!(!m.long_json_contract());assert_eq!((m.context(),m.long_reverse(),m.long_segment_tokens(),m.long_checkpoints(),m.gdn_override(),m.lookup_requested(),m.long_start_gpu_c()),(32768,rev,None,2,Some("0"),Some(0),50));
            let m=LabMode::LongCacheTrial(HistoricalJson32(rev));
            assert!(m.long_json_contract());assert_eq!((m.context(),m.long_reverse(),m.long_segment_tokens(),m.long_checkpoints(),m.gdn_override(),m.lookup_requested(),m.long_start_gpu_c()),(32768,rev,None,2,Some("0"),Some(0),50));
        }
    }
    #[test]fn stock_profiles_preserve_guards_and_isolate_override(){
        use super::super::CacheTrial::*;
        for (t,ctx,checkpoints,chunk,reverse) in [
            (StockCache32,32768,2,None,false),(StockCache32Reverse,32768,2,None,true),
            (StockSegment32,32768,0,Some(8192),false),(StockSegment32Reverse,32768,0,Some(8192),true),
            (StockSegment64,65536,0,Some(8192),false),(StockSegment64Reverse,65536,0,Some(8192),true)]{
            let m=LabMode::LongCacheTrial(t);
            assert_eq!((m.context(),m.long_checkpoints(),m.long_segment_tokens(),m.long_reverse()),(ctx,checkpoints,chunk,reverse));
            assert_eq!((m.slots(),m.long_resident(),m.long_cap(),m.long_stride(),m.gdn_override()),(1,2048,8,2048,Some("0")));
            assert!(!m.long_diagnostic());
        }
        assert_eq!(LabMode::LongCache(131072).gdn_override(),None);
        assert_eq!(LabMode::LongCacheTrial(DraftControl).gdn_override(),Some("1"));
    }
    #[test]fn staged_binary_zero_output_and_bounds(){
        let bytes=binary_frame(&[1,256,248319],true).unwrap();
        let header=b"GEN 0 prefill=1 bin=3\n";
        assert!(bytes.starts_with(header));assert_eq!(&bytes[header.len()..],&[1,0,0,0,0,1,0,0,255,201,3,0]);
        assert!(binary_frame(&[248320],true).is_err());
        let ids=vec![1;64];
        let header=b"GEN 128 temperature=0 seed=42 turn_at=32 bin=64\n";
        let framed=binary_frame_with_turn(&ids,false,Some(32)).unwrap();
        assert!(framed.starts_with(header));assert_eq!(framed.len(),header.len()+256);
        for turn in [0,17,63,64]{assert!(binary_frame_with_turn(&ids,false,Some(turn)).is_err());}
        assert_eq!(stage_plan(25552,8192).unwrap(),vec![8192,16384,24576,25552]);
        assert_eq!(stage_plan(51101,8192).unwrap(),vec![8192,16384,24576,32768,40960,49152,51101]);
        assert_eq!(stage_plan(25552,16384).unwrap(),vec![16384,25552]);
        assert_eq!(stage_plan(51101,16384).unwrap(),vec![16384,32768,51101]);
        assert!(stage_plan(51101,32768).is_err());
        assert_eq!(stage_reuse(51101,32768,32768,18432),Ok(18333));
        assert_eq!(stage_reuse(16384,8192,8191,8192),Ok(8193));
        assert!(stage_reuse(16384,8192,0,8192).is_err());
        assert!(stage_reuse(16384,8192,8193,8192).is_err());
        assert!(stage_reuse(8192,0,8191,8192).is_err());
        assert_eq!(prefill_terminal("DONE 0 8192 100.1 0 stop 0 0 0",8192).unwrap(),(0,100.1,"stop"));
        for l in ["T 1","DONE 1 8192 1 0 stop 0 0 0","DONE 0 8192 NaN 0 stop 0 0 0","DONE 0 8192 1 0 cancel 0 0 0","DONE 0 8192 1 0 stop 0 0 8193"]{assert!(prefill_terminal(l,8192).is_err());}
    }
    #[test]fn fixture_sizes_preserve_capacity_and_distinct_suffix(){
        for context in [8192,16384,32768,65536,131072]{
            let ids=long_cache_inputs(context).unwrap();
            assert_eq!(ids.len(),2);assert!(ids[0].len()+136<context&&ids[1].len()+136<context);
            let prefix=ids[0].iter().zip(&ids[1]).take_while(|(x,y)|x==y).count();
            assert!(prefix>=ids[0].len()-32&&prefix<ids[0].len());
        }
        assert!(long_cache_inputs(49152).is_err());
    }
    #[test]fn intermediate_candidates_do_not_change_original_128k(){
        use super::super::CacheTrial::*;
        for (trial,ctx,stride,temp,reverse) in [(Tail20,32768,20480,55,false),(Tail20Reverse,32768,20480,55,true),(Tail22,32768,22528,55,false),(Tail22Reverse,32768,22528,55,true),(Tail64,65536,32768,50,false),(Tail64Reverse,65536,32768,50,true)]{
            let m=LabMode::LongCacheTrial(trial);
            assert_eq!((m.context(),m.long_stride(),m.long_start_gpu_c(),m.long_reverse()),(ctx,stride,temp,reverse));
            assert_eq!((m.slots(),m.long_resident(),m.long_cap(),m.long_checkpoints()),(1,2048,8,2));
        }
        assert_eq!(LabMode::LongCache(131072).long_stride(),2048);
    }
}
#[derive(Default)]struct Collected{tokens:Vec<u32>,first:Option<u128>,end:Option<(End,u128)>}
struct Collector{row:Rc<RefCell<Collected>>,start:Instant}
impl Sink for Collector{
    fn closed(&self)->bool{false}
    fn token(&mut self,t:u32)->Result<(),Delivery>{let mut r=self.row.borrow_mut();r.first.get_or_insert(self.start.elapsed().as_millis());r.tokens.push(t);Ok(())}
    fn finish(self,e:End){self.row.borrow_mut().end=Some((e,self.start.elapsed().as_millis()));}
}
fn batch(live:&mut Live,s:&mut probe::Safety,inputs:&[Vec<u32>],offset:usize,slots:usize,context:usize)->R<(Vec<Value>,usize,DraftStats)>{
    let start=Instant::now();let mut actor=Actor::new(scheduler::Profile::new(slots,context,8).ok_or("profile unavailable")?);
    let mut traces=Vec::new();for (i,ids) in inputs.iter().enumerate(){
        let row=Rc::new(RefCell::new(Collected::default()));traces.push(row.clone());
        actor.submit((i+1) as u64,ids.clone(),128,Collector{row,start}).map_err(|e|format!("batch admission: {e:?}"))?;
    }
    fresh(s,false)?;let mut last_sample=None;let mut peak=0;
    while actor.count()!=0{
        if start.elapsed()>Duration::from_secs(90){return Err("batch transition inference timeout".into())}
        s.sample(false)?;
        let now=start.elapsed().as_millis() as u64;let observed=s.last.saturating_duration_since(start).as_millis() as u64;
        if last_sample!=Some(observed){actor.observe(now,Sample{observed_ms:observed,gpu_c:s.current_temp,vram_mib:s.current_vram,ram_mib:s.current_ram,lease_valid:true}).map_err(str::to_owned)?;last_sample=Some(observed);}
        for c in actor.tick(now).map_err(str::to_owned)?{live.send(c.wire())?;}
        match live.read(){
            Read::Line(l)=>{actor.line(&l).map_err(|e|format!("{e}: {l}"))?;if l.starts_with("BT "){peak=peak.max(actor.decoding());}},
            Read::Idle=>{},Read::Eof=>return Err("batch child disconnected".into()),
        }
    }
    if actor.active()!=0{return Err("batch ownership did not drain".into())}
    let mut rows=Vec::new();
    for (i,row) in traces.into_iter().enumerate(){
        let r=row.borrow();let (End::Completed{generated,prompt,reused,length},elapsed)=r.end.ok_or("missing batch terminal")? else{return Err("non-completed batch terminal".into())};
        if generated!=r.tokens.len()||prompt!=inputs[i].len(){return Err("batch token/prompt count mismatch".into())}
        rows.push(json!({"input":offset+i,"prompt_tokens":prompt,"tokens":r.tokens,"finish":if length{"length"}else{"stop"},"reused":reused,"first_ms":r.first,"elapsed_ms":elapsed}));
    }
    Ok((rows,peak,actor.draft_stats()))
}
fn equal(a:&Value,b:&Value)->bool{a["tokens"]==b["tokens"]&&a["finish"]==b["finish"]}
fn full(r:&Value)->bool{r["tokens"].as_array().is_some_and(|x|x.len()==128)&&r["finish"]=="length"}
fn agent_inputs()->R<Vec<Vec<u32>>>{
    let inputs=include_str!("../../../engine/tests/agent_batch_extended_tokens.txt").lines().map(|l|l.split(',').map(|v|v.trim().parse::<u32>().map_err(|_|"invalid extended corpus token".to_owned())).collect::<R<Vec<u32>>>()).collect::<R<Vec<_>>>()?;
    if inputs.len()!=12||inputs.iter().any(|ids|ids.is_empty()||ids.len()>1024||ids.iter().any(|&id|id>=248320)){return Err("invalid extended corpus envelope".into())}
    Ok(inputs)
}
fn cool_agent_group(s:&mut probe::Safety)->R<u128>{
    cool_at_most(s,60)
}
fn cool_at_most(s:&mut probe::Safety,limit:u64)->R<u128>{
    let start=Instant::now();
    loop{
        fresh(s,false)?;
        if s.current_temp<=limit{return Ok(start.elapsed().as_millis())}
        if start.elapsed()>Duration::from_secs(60){return Err("agent group cooldown timeout".into())}
        thread::sleep(Duration::from_millis(250));
    }
}
pub(super) fn run_holdout(args:&[String])->R<Value>{
    let inputs=include_str!("../../../engine/tests/agent_batch_holdout_tokens.txt").lines().map(|l|l.split(',').map(|v|v.trim().parse::<u32>().map_err(|_|"invalid holdout token".to_owned())).collect::<R<Vec<u32>>>()).collect::<R<Vec<_>>>()?;
    if inputs.len()!=24||inputs.iter().any(|ids|ids.is_empty()||ids.len()>1024||ids.iter().any(|&id|id>=248320)){return Err("invalid holdout fixture".into())}
    let mut safety=probe::Safety::new(true);
    let before=children()?;if !before.is_empty(){return Err("holdout requires zero existing children".into())}
    fresh(&mut safety,true)?;let start=Instant::now();
    let mut live=Live::start(args,&mut safety,LabMode::Holdout,true)?;
    let startup_ms=start.elapsed().as_millis();let pid=live.child.0.id();let running=children()?;
    if running!=[pid]{return Err("holdout process ownership mismatch".into())}
    let mut traces=Vec::new();let mut groups=Vec::new();let inference=Instant::now();
    for (g,group) in inputs.chunks(4).enumerate(){
        let cooldown_ms=cool_agent_group(&mut safety)?;let started=Instant::now();
        for (j,ids) in group.iter().enumerate(){traces.push(solo(&mut live,&mut safety,g*4+j,ids)?);}
        let elapsed_ms=started.elapsed().as_millis();
        groups.push(json!({"group":g,"elapsed_ms":elapsed_ms,"cooldown_ms":cooldown_ms}));
        eprintln!("HOLDOUT_GROUP index={g} completed={} elapsed_ms={elapsed_ms}",traces.len());
    }
    let inference_ms=inference.elapsed().as_millis();probe::verify_reservation()?;
    if children()?!=[pid]{return Err("holdout owner changed".into())}
    let stopped=Instant::now();live.stop()?;let stop_ms=stopped.elapsed().as_millis();
    let after=children()?;fresh(&mut safety,false)?;
    let complete=traces.len()==24&&traces.iter().all(|r|r["tokens"].as_array().is_some_and(|a|!a.is_empty()&&a.len()<=128)&&matches!(r["finish"].as_str(),Some("stop"|"length")));
    Ok(json!({"ok":complete&&after.is_empty(),"complete":complete,"scope":"actual paired unseen reasoning variants on isolated BasinKV","workload":"reasoning-holdout","profile":"BasinSingle",
        "allocated_slots":1,"context_per_sequence":4096,"max_new_per_request":128,"prompt_lengths":inputs.iter().map(Vec::len).collect::<Vec<_>>(),"pid":pid,"children_before":before,"children_running":running,"children_after":after,
        "startup_ms":startup_ms,"stop_ms":stop_ms,"inference_ms":inference_ms,"groups":groups,"traces":traces,"production_modified":false,
        "metrics":{"sampled_peak_gpu_c":safety.peak_temp,"sampled_peak_vram_mib":safety.peak_vram,"sampled_min_free_ram_mib":safety.min_ram}}))
}

pub(super) fn run_cache(args:&[String],mode:LabMode)->R<Value>{
    if !mode.is_cache(){return Err("invalid cache mode".into())}
    let inputs=include_str!("../../../engine/tests/cache_natural_tokens.txt").lines().map(|l|l.split(',').map(|v|v.trim().parse::<u32>().map_err(|_|"invalid cache corpus token".to_owned())).collect::<R<Vec<u32>>>()).collect::<R<Vec<_>>>()?;
    if inputs.len()!=4||inputs.iter().any(|ids|ids.len()<1024||ids.len()>3072||ids.iter().any(|&id|id>=248320)){return Err("invalid cache corpus envelope".into())}
    let prefix=|a:&[u32],b:&[u32]|a.iter().zip(b).take_while(|(x,y)|x==y).count();
    if prefix(&inputs[0],&inputs[1])<1024||prefix(&inputs[2],&inputs[3])<1024||(0..2).any(|i|(2..4).any(|j|prefix(&inputs[i],&inputs[j])>128)){return Err("cache corpus discrimination failed".into())}
    let order=[0usize,2,1,3,0,1,2,3,0,1,2,3];
    let mut safety=probe::Safety::new(true);let mut legs=Vec::new();
    for (li,basin) in [true,false].into_iter().enumerate(){
        let cold_ready_ms=cold_ready(&mut safety)?;let before=children()?;
        if !before.is_empty(){return Err("cache probe requires zero existing children".into())}
        fresh(&mut safety,true)?;let start=Instant::now();
        let mut live=Live::start_opts(args,&mut safety,mode,basin,false,if basin{"1"}else{"2"})?;
        let startup_ms=start.elapsed().as_millis();let pid=live.child.0.id();let running=children()?;
        if running!=[pid]{return Err("cache owner mismatch".into())}
        let mut traces=Vec::new();let inference=Instant::now();
        for (index,&input) in order.iter().enumerate(){
            let cooldown_ms=if index%4==0{cool_agent_group(&mut safety)?}else{0};
            let mut row=solo(&mut live,&mut safety,input,&inputs[input])?;
            let common=if index==0{0}else{prefix(&inputs[order[index-1]],&inputs[input])};
            let historical=order[..index].iter().map(|&previous|prefix(&inputs[previous],&inputs[input])).max().unwrap_or(0);
            if mode==LabMode::Parked{
                if row["reused"].as_u64().unwrap_or(u64::MAX)>historical as u64{return Err("reuse exceeds any prior matching prompt".into())}
                row["historical_prefix"]=json!(historical);
                row["nonadjacent_candidate"]=json!(historical>=1024&&common<1024);
            }
            row["index"]=json!(index);row["common_prefix"]=json!(common);row["warm_candidate"]=json!(index>=4&&index%2==1);row["cooldown_ms"]=json!(cooldown_ms);
            eprintln!("NATURAL_CACHE leg={li} index={index} input={input} common={common} reused={} prompt_ms={} first_ms={}",row["reused"],row["prompt_ms"],row["first_ms"]);
            traces.push(row);
        }
        let inference_ms=inference.elapsed().as_millis();probe::verify_reservation()?;
        if children()?!=[pid]{return Err("cache owner changed".into())}
        let stopped=Instant::now();live.stop()?;let stop_ms=stopped.elapsed().as_millis();
        let after=children()?;fresh(&mut safety,false)?;
        if !after.is_empty(){return Err("cache owner not drained".into())}
        legs.push(json!({"profile":if basin{"BasinSingle"}else{"GeneralSolo"},"pid":pid,"children_before":before,"children_running":running,"children_after":after,"cold_ready_ms":cold_ready_ms,"startup_ms":startup_ms,"stop_ms":stop_ms,"inference_ms":inference_ms,"traces":traces}));
    }
    Ok(json!({"ok":true,"scope":"actual natural-language prefix reuse across isolated solo KV profiles","workload":mode.workload(),"checkpoint_interval_tokens":if mode==LabMode::Cache{2048}else{1024},"checkpoint_count":2,"parked_cache_mib":if mode==LabMode::Parked{1024}else{0},"parked_slots":if mode==LabMode::Parked{2}else{0},"parked_min_free_mib":if mode==LabMode::Parked{8192}else{0},"context_per_sequence":4096,"max_new_per_request":128,"order":order,"prompt_lengths":inputs.iter().map(Vec::len).collect::<Vec<_>>(),"legs":legs,"production_modified":false,"metrics":{"sampled_peak_gpu_c":safety.peak_temp,"sampled_peak_vram_mib":safety.peak_vram,"sampled_min_free_ram_mib":safety.min_ram}}))
}

/// The configured 128K RAM-cache envelope, with two synthetic histories
/// and bounded requests. Keep disk spill and actual service traffic out.
pub(super) fn run_operational_cache(args:&[String])->R<Value>{
    let mode=LabMode::OperationalCache;
    let pressure=match std::env::var("QWEN_BATCH_PARKED_PRESSURE").as_deref(){
        Err(std::env::VarError::NotPresent)=>false,Ok("1")=>true,
        _=>return Err("invalid parked pressure mode".into()),
    };
    let prefix=|a:&[u32],b:&[u32]|a.iter().zip(b).take_while(|(x,y)|x==y).count();
    let (inputs,order)=if pressure{
        let ids=include_str!("../../../engine/tests/cache_pressure_tokens.txt").lines()
            .map(|l|l.split(',').map(|v|v.trim().parse::<u32>().map_err(|_|"invalid pressure corpus token".to_owned())).collect::<R<Vec<u32>>>()).collect::<R<Vec<_>>>()?;
        if ids.len()!=10||ids.iter().any(|a|!(1024..=2048).contains(&a.len()))||
            (0..ids.len()).any(|i|(i+1..ids.len()).any(|j|prefix(&ids[i],&ids[j])>128)){return Err("pressure fixture mismatch".into())}
        (ids,vec![0usize,1,2,3,4,5,6,7,8,9,8,0,7,1,9])
    }else{
        let mut ids=long_cache_inputs(8192)?;
        ids.extend(include_str!("../../../engine/tests/cache_natural_tokens.txt").lines().take(2)
            .map(|l|l.split(',').map(|v|v.trim().parse::<u32>().map_err(|_|"invalid cache corpus token".to_owned())).collect::<R<Vec<u32>>>()).collect::<R<Vec<_>>>()?);
        if ids.len()!=4||ids.iter().map(Vec::len).collect::<Vec<_>>()!=[6370,6370,1543,1543]||prefix(&ids[0],&ids[1])!=6360||
            (0..2).any(|i|(2..4).any(|j|prefix(&ids[i],&ids[j])>128)){return Err("operational fixture mismatch".into())}
        (ids,vec![0usize,2,1,3,0,2,1,3])
    };
    if inputs.iter().flatten().any(|&t|t>=248320){return Err("operational fixture token mismatch".into())}
    let mut safety=probe::Safety::new(true);safety.require_commit_headroom(8192);
    let cold_ready_ms=cold_ready(&mut safety)?;let before=children()?;
    if !before.is_empty(){return Err("operational probe requires zero existing children".into())}
    fresh(&mut safety,true)?;let start=Instant::now();
    let mut live=Live::start(args,&mut safety,mode,true)?;
    let startup_ms=start.elapsed().as_millis();let pid=live.child.0.id();let running=children()?;
    if running!=[pid]{return Err("operational owner mismatch".into())}
    let inference=Instant::now();let mut traces=Vec::new();let mut samples=vec![long_memory_sample(pid,&mut safety)?];
    for (index,&input) in order.iter().enumerate(){
        let cooldown_ms=cool_at_most(&mut safety,50)?;let start_gpu_c=safety.current_temp;
        let mut row=solo_with_deadline(&mut live,&mut safety,input,&inputs[input],true,Duration::from_secs(90))?;
        let common=if index==0{0}else{prefix(&inputs[order[index-1]],&inputs[input])};
        let historical=order[..index].iter().map(|&p|prefix(&inputs[p],&inputs[input])).max().unwrap_or(0);
        let reused=row["reused"].as_u64().ok_or("missing operational reuse")?;
        if reused>historical as u64{return Err("reuse exceeds matching historical prefix".into())}
        row["index"]=json!(index);row["common_prefix"]=json!(common);row["historical_prefix"]=json!(historical);
        row["cooldown_ms"]=json!(cooldown_ms);row["start_gpu_c"]=json!(start_gpu_c);
        eprintln!("OPERATIONAL_CACHE index={index} input={input} common={common} historical={historical} reused={reused}");
        traces.push(row);samples.push(long_memory_sample(pid,&mut safety)?);
    }
    let inference_ms=inference.elapsed().as_millis();probe::verify_reservation()?;
    if children()?!=[pid]{return Err("operational owner changed".into())}
    let stop=Instant::now();live.stop()?;let stop_ms=stop.elapsed().as_millis();let after=children()?;fresh(&mut safety,false)?;
    if !after.is_empty(){return Err("operational child not drained".into())}
    let complete=traces.len()==order.len()&&traces.iter().all(|t|t["tokens"].as_array().is_some_and(|a|!a.is_empty()&&a.len()<=128));
    let mut result=json!({"ok":complete,"complete":complete,"scope":if pressure{"actual isolated 128K allocation ten-history RAM-cache pressure diagnostic"}else{"actual isolated 128K allocation mixed-history RAM-cache diagnostic"},
        "workload":mode.workload(),"profile":"BasinSingle","allocated_slots":1,"context_per_sequence":131072,
        "checkpoint_count":2,"checkpoint_interval":"engine-default","parked_cache_mib":3072,"parked_slots":8,"parked_min_free_mib":3072,"parked_min_tokens":1024,"conversation_spill_override":false,
        "numerical_overrides":false,"pre_request_max_gpu_c":50,"max_new_per_request":128,"order":order,
        "prompt_lengths":inputs.iter().map(Vec::len).collect::<Vec<_>>(),"pid":pid,"children_before":before,"children_running":running,"children_after":after,
        "cold_ready_ms":cold_ready_ms,"startup_ms":startup_ms,"stop_ms":stop_ms,"inference_ms":inference_ms,
        "traces":traces,"memory_samples":samples,"production_modified":false,
        "metrics":{"sampled_peak_gpu_c":safety.peak_temp,"sampled_peak_vram_mib":safety.peak_vram,"sampled_min_free_ram_mib":safety.min_ram,"sampled_min_commit_headroom_mib":safety.min_commit_headroom_mib,"minimum_commit_headroom_mib":8192}});
    if pressure{result["parked_pressure"]=json!(true);}
    Ok(result)
}

pub(super) fn run_mtp(args:&[String])->R<Value>{
    // Two short raw patterns and two previously recorded natural-language
    // prompts. All arms use identical token IDs and caps. The only deliberate
    // engine option difference is --batch-mtp. Do not infer activation from
    // CLI success: require positive BDONE draft telemetry.
    let agent=agent_inputs()?;
    let inputs=vec![prompt(0),prompt(1),agent[4].clone(),agent[9].clone()];
    let mut safety=probe::Safety::new(true);let mut arms:Vec<Value>=Vec::new();
    for (i,mtp) in [false,true,true,false].into_iter().enumerate(){
        let cold_ready_ms=cold_ready(&mut safety)?;
        let before=children()?;if !before.is_empty(){return Err("MTP probe requires zero existing children".into())}
        fresh(&mut safety,true)?;let started=Instant::now();
        let tag=["1","2","repeat","controlled"][i];
        let mut live=Live::start_opts(args,&mut safety,LabMode::Mtp,false,mtp,tag)?;
        let startup_ms=started.elapsed().as_millis();let pid=live.child.0.id();let running=children()?;
        if running!=[pid]{return Err("MTP probe ownership mismatch".into())}
        let start=Instant::now();let mut traces=Vec::new();let mut groups=Vec::new();
        for (g,group) in inputs.chunks(2).enumerate(){
            let cooldown_ms=cool_agent_group(&mut safety)?;let group_start=Instant::now();
            let (mut rows,overlap,drafts)=batch(&mut live,&mut safety,group,g*2,2,2048)?;
            let elapsed_ms=group_start.elapsed().as_millis().max(1);
            let n:usize=rows.iter().map(|r|r["tokens"].as_array().map_or(0,Vec::len)).sum();
            groups.push(json!({"group":g,"elapsed_ms":elapsed_ms,"cooldown_ms":cooldown_ms,"generated_tokens":n,"peak_token_overlap":overlap,"draft_reports":drafts.reports,"drafts_offered":drafts.offered,"drafts_accepted":drafts.accepted}));
            traces.append(&mut rows);
            eprintln!("MTP_GROUP arm={i} enabled={mtp} group={g} elapsed_ms={elapsed_ms} overlap={overlap} offered={} accepted={}",drafts.offered,drafts.accepted);
        }
        let inference_ms=start.elapsed().as_millis().max(1);probe::verify_reservation()?;
        if children()?!=[pid]{return Err("MTP owner changed".into())}
        let stopped=Instant::now();live.stop()?;let stop_ms=stopped.elapsed().as_millis();
        let after=children()?;fresh(&mut safety,false)?;
        if !after.is_empty(){return Err("MTP child not drained".into())}
        let n:usize=traces.iter().map(|r|r["tokens"].as_array().map_or(0,Vec::len)).sum();
        arms.push(json!({"arm":i,"batch_mtp":mtp,"pid":pid,"children_before":before,"children_running":running,"children_after":after,"cold_ready_ms":cold_ready_ms,"startup_ms":startup_ms,"stop_ms":stop_ms,"inference_ms":inference_ms,"generated_tokens":n,"tps":n as f64*1000./inference_ms as f64,"groups":groups,"traces":traces}));
    }
    let reference=arms[0]["traces"].as_array().unwrap();
    let exact=arms.iter().all(|a|a["traces"].as_array().is_some_and(|r|r.len()==reference.len()&&r.iter().zip(reference).all(|(x,y)|equal(x,y))));
    let complete=arms.iter().all(|a|a["traces"].as_array().is_some_and(|r|r.len()==4&&r.iter().all(|t|t["tokens"].as_array().is_some_and(|v|!v.is_empty()&&v.len()<=128)&&matches!(t["finish"].as_str(),Some("stop"|"length")))));
    let overlap=arms.iter().all(|a|a["groups"].as_array().is_some_and(|g|g.iter().all(|r|r["peak_token_overlap"]==2)));
    let drafts=arms.iter().all(|a|a["groups"].as_array().is_some_and(|g|g.iter().all(|r|{
        if a["batch_mtp"]==true{r["draft_reports"]==2&&r["drafts_offered"].as_u64().unwrap_or(0)>0&&r["drafts_accepted"].as_u64().unwrap_or(0)>0}else{r["drafts_offered"]==0&&r["drafts_accepted"]==0}
    })));
    Ok(json!({"ok":complete&&exact&&overlap&&drafts,"complete":complete,"exact_reference":exact,"actual_overlap":overlap,"draft_telemetry_qualified":drafts,"scope":"actual isolated two-slot MTP ABBA","workload":"batch-mtp","trial_order":"ABBA",
        "allocated_slots":2,"context_per_sequence":2048,"prompt_lengths":inputs.iter().map(Vec::len).collect::<Vec<_>>(),"max_new_per_request":128,"arms":arms,"production_modified":false,
        "metrics":{"sampled_peak_gpu_c":safety.peak_temp,"sampled_peak_vram_mib":safety.peak_vram,"sampled_min_free_ram_mib":safety.min_ram}}))
}
pub(super) fn run(args:&[String],mode:LabMode)->R<Value>{
    let agent=mode==LabMode::AgentSwitch;
    let inputs=if agent{agent_inputs()?}else{(0..4).map(prompt).collect()};
    let mut t=Transition::new();
    let mut safety=probe::Safety::new(true);
    let demand=[profile::Demand{kind:profile::RequestKind::GreedyText,prompt:128,output:128};4];
    let batch_target=profile::choose(true,&demand);
    if batch_target!=Profile::GeneralBatch4||profile::choose(false,&demand)!=Profile::BasinSingle{return Err("profile policy mismatch".into())}
    let mut legs:Vec<Value>=Vec::new();let mut switch_start=None;
    for (i,target) in [Profile::BasinSingle,batch_target,Profile::BasinSingle].into_iter().enumerate(){
        let cold_ms=cold_ready(&mut safety)?;
        let before=children()?;fresh(&mut safety,true)?;
        let Action::Start(ticket)=t.advance(observation(&before,0))else{return Err("cold start barrier not satisfied".into())};
        if ticket.profile!=target{return Err("wrong startup ticket".into())}
        let start=Instant::now();let basin=target==Profile::BasinSingle;
        let mut live=Live::start(args,&mut safety,mode,basin)?;
        let startup_ms=start.elapsed().as_millis();
        let pid=live.child.0.id();let running=children()?;fresh(&mut safety,false)?;
        if running!=[pid]||!t.started(ticket,pid,observation(&running,0)){t.fail();return Err("live ownership reconciliation failed".into())}
        let owner=Owner{pid,generation:ticket.generation};
        let switch_ms=switch_start.take().map(|s:Instant|s.elapsed().as_millis());
        eprintln!("PROFILE_READY leg={i} profile={target:?} pid={pid} generation={} startup_ms={startup_ms} switch_ms={switch_ms:?}",ticket.generation);
        let inference=Instant::now();let mut rows=Vec::new();let mut peak=0;let mut groups=Vec::new();
        for (g,group) in inputs.chunks(4).enumerate(){
            let cooldown_ms=if agent{cool_agent_group(&mut safety)?}else{0};
            let gstart=Instant::now();let offset=g*4;
            let (mut traces,width)=if basin{
                let mut traces=Vec::new();for (j,ids) in group.iter().enumerate(){traces.push(solo(&mut live,&mut safety,offset+j,ids)?)}(traces,1)
            }else{let (rows,peak,_)=batch(&mut live,&mut safety,group,offset,4,4096)?;(rows,peak)};
            let elapsed_ms=gstart.elapsed().as_millis().max(1);
            let count:usize=traces.iter().map(|r|r["tokens"].as_array().map_or(0,Vec::len)).sum();
            groups.push(json!({"group":g,"elapsed_ms":elapsed_ms,"cooldown_ms":cooldown_ms,"peak_token_overlap":width,"generated_tokens":count}));
            peak=peak.max(width);rows.append(&mut traces);
            if agent{eprintln!("PROFILE_AGENT_GROUP leg={i} group={g} elapsed_ms={elapsed_ms} cooldown_ms={cooldown_ms} peak_token_overlap={width} tokens={count}");}
        }
        let inference_ms=inference.elapsed().as_millis().max(1);
        let generated:usize=rows.iter().map(|r|r["tokens"].as_array().map_or(0,Vec::len)).sum();
        let next=if i==0{Some(batch_target)}else if i==1{Some(Profile::BasinSingle)}else{None};
        switch_start=next.map(|_|Instant::now());
        if !next.map_or_else(||t.request_unload(),|_|true){return Err("unload rejected".into())}
        if let Some(next)=next{if !t.request(next){return Err("switch rejected".into())}}
        if t.admission_profile().is_some(){return Err("switch left admission open".into())}
        // The state machine must refuse stopping while an active request exists.
        if t.advance(observation(&running,1))!=Action::None{return Err("active drain barrier failed".into())}
        probe::verify_reservation()?;let still_running=children()?;
        if still_running!=[pid]||t.advance(observation(&still_running,0))!=Action::Stop(owner){return Err("stop barrier failed".into())}
        let stop=Instant::now();live.stop()?;let stop_ms=stop.elapsed().as_millis();
        let after=children()?;fresh(&mut safety,false)?;
        if !after.is_empty()||!t.exited(owner,after.len()){t.fail();return Err("child not reconciled after stop".into())}
        eprintln!("PROFILE_EXIT leg={i} pid={pid} stop_ms={stop_ms} children={}",after.len());
        legs.push(json!({"profile":if basin{"BasinSingle"}else{"GeneralBatch4"},"pid":pid,"generation":ticket.generation,
            "children_before":before,"children_running":running,"children_after":after,"cold_ready_ms":cold_ms,"startup_ms":startup_ms,"switch_ms":switch_ms,
            "stop_ms":stop_ms,"inference_ms":inference_ms,"generated_tokens":generated,"tps":generated as f64*1000./inference_ms as f64,"peak_token_overlap":peak,"groups":groups,"traces":rows}));
    }
    let trace=|leg:usize|legs[leg]["traces"].as_array().unwrap();
    let repeated=trace(0).iter().zip(trace(2)).all(|(a,b)|equal(a,b));
    let cross=trace(0).iter().zip(trace(1)).all(|(a,b)|equal(a,b));
    let complete=legs.iter().all(|leg|leg["traces"].as_array().is_some_and(|r|r.len()==inputs.len()&&r.iter().enumerate().all(|(i,t)|{
        t["input"]==i&&t["prompt_tokens"]==inputs[i].len()&&if agent{t["tokens"].as_array().is_some_and(|ids|!ids.is_empty()&&ids.len()<=128)&&matches!(t["finish"].as_str(),Some("stop"|"length"))}else{full(t)}
    })));
    let lifecycle=matches!(t.state(),State::Cold(Profile::BasinSingle))&&children()?.is_empty();
    let overlap=legs[1]["peak_token_overlap"]==4;
    if agent{
        let repeat_matches=trace(0).iter().zip(trace(2)).filter(|(a,b)|equal(a,b)).count();
        let cross_matches=trace(0).iter().zip(trace(1)).filter(|(a,b)|equal(a,b)).count();
        // Execution success is distinct from output quality/equality. Preserve
        // complete traces even when the independent semantic scorer rejects them.
        return Ok(json!({"ok":lifecycle&&complete,"lifecycle_ok":lifecycle,"complete":complete,"basin_repeat_equal":repeated,"cross_profile_equal":cross,
            "basin_repeat_matches":repeat_matches,"cross_profile_matches":cross_matches,"actual_batch_overlap":overlap,"scope":"actual extended agent corpus across isolated KV profiles",
            "workload":"profile-agent","context_per_sequence":4096,"prompt_lengths":inputs.iter().map(Vec::len).collect::<Vec<_>>(),
            "max_new_per_request":128,"legs":legs,"production_modified":false,
            "metrics":{"sampled_peak_gpu_c":safety.peak_temp,"sampled_peak_vram_mib":safety.peak_vram,"sampled_min_free_ram_mib":safety.min_ram}}));
    }
    Ok(json!({"ok":lifecycle&&repeated&&cross&&complete&&overlap,"lifecycle_ok":lifecycle,"basin_repeat_equal":repeated,"cross_profile_equal":cross,
        "complete":complete,"actual_batch_overlap":overlap,"scope":"actual bounded BasinKV/general KV process transitions","workload":"profile-switch",
        "context_per_sequence":4096,"prompt_tokens":128,"max_new_per_request":128,"legs":legs,"production_modified":false,
        "metrics":{"sampled_peak_gpu_c":safety.peak_temp,"sampled_peak_vram_mib":safety.peak_vram,"sampled_min_free_ram_mib":safety.min_ram}}))
}
