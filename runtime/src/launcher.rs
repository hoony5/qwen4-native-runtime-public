//! Rust launcher for the immutable portable kit. State lives outside the kit.
//! The verified upstream tokenizer/IPC server is retained as the compatibility backend.
use crate::{hash_file,progress::{Err,invalid,Frames},instance_profile::Instance};
use serde::{Deserialize,Serialize};
use serde_json::{json,Value};
use sha2::{Sha256,Digest};
use futures_util::StreamExt;
use std::{path::{Path,PathBuf},io::Read,fs,time::Duration};
use tokio::process::{Command,Child};

#[derive(Deserialize)] struct Entry{path:String,size:u64,sha256:String}
#[derive(Deserialize)] struct Manifest{files:Vec<Entry>}
#[derive(Deserialize)] struct ModelManifest{repo:String,revision:String,files:Vec<Entry>}
#[derive(Serialize,Deserialize,PartialEq)] struct FileRecord{path:String,size:u64,modified_ns:u128}
#[derive(Serialize,Deserialize)] struct Install{kit:PathBuf,models:PathBuf,files:Vec<FileRecord>,runtime_manifest:String,model_manifest:String}
fn parse<T:serde::de::DeserializeOwned>(p:&Path)->Result<T,Err>{
    let b=fs::read(p)?;Ok(serde_json::from_slice(b.strip_prefix(&[239,187,191]).unwrap_or(&b))?)
}
fn child(root:&Path,rel:&str)->Result<PathBuf,Err>{
    let p=Path::new(rel);
    if p.is_absolute()||p.components().any(|c|!matches!(c,std::path::Component::Normal(_))){return Err(invalid("unsafe relative manifest path"));}
    let result=fs::canonicalize(root.join(p))?;
    if !result.starts_with(root)||!result.is_file(){return Err(invalid("manifest path escapes root or is not a file"));}
    Ok(result)
}
fn verify_entry(root:&Path,e:&Entry)->Result<(),Err>{
    let p=child(root,&e.path)?;
    if fs::metadata(&p)?.len()!=e.size||hash_file(&p)?!=e.sha256{return Err(invalid(&format!("integrity failure: {}",e.path)));}
    Ok(())
}
fn verify(root:&Path,manifest:&Path)->Result<usize,Err>{
    let root=fs::canonicalize(root)?;let m:Manifest=parse(manifest)?;
    if m.files.is_empty(){return Err(invalid("empty runtime manifest"));}
    for e in &m.files{verify_entry(&root,e)?;}
    Ok(m.files.len())
}
fn model_manifest(kit:&Path)->Result<ModelManifest,Err>{
    let m:ModelManifest=parse(&kit.join("model-manifest.json"))?;
    if m.repo!="unsloth/Qwen4-35B-A3B-GGUF"||m.revision!="252c8a4e6592fd0e6e9a603f0230eb55eddcbe5c"||!(2..=3).contains(&m.files.len())
      ||m.files[0].path!="UD-IQ4_XS/Qwen4-35B-A3B-UD-IQ4_XS-00001-of-00002.gguf"
      ||m.files[1].path!="UD-IQ4_XS/Qwen4-35B-A3B-UD-IQ4_XS-00002-of-00002.gguf"
      ||m.files.get(2).is_some_and(|e|e.path!="mmproj-F16.gguf"||e.size!=899283200||e.sha256!="3805de49141d2695d7d399ec67766b9f9d9b5f7b00050c1f3e78b3793be77ac6"){
        return Err(invalid("unexpected model revision or projector"));
    }
    Ok(m)
}
fn model_records(models:&Path,m:&ModelManifest,full:bool)->Result<Vec<FileRecord>,Err>{
    m.files.iter().map(|e|{
        if full{println!("Verify model SHA256: {}",e.path);verify_entry(models,e)?;}
        let p=child(models,&e.path)?;let meta=fs::metadata(p)?;
        if meta.len()!=e.size{return Err(invalid("model size mismatch"));}
        Ok(FileRecord{path:e.path.clone(),size:meta.len(),modified_ns:meta.modified()?.duration_since(std::time::UNIX_EPOCH)?.as_nanos()})
    }).collect()
}
fn write_json(p:&Path,v:&impl Serialize)->Result<(),Err>{
    let tmp=p.with_extension("json.tmp");
    fs::write(&tmp,serde_json::to_vec_pretty(v)?)?;
    fs::rename(tmp,p)?;Ok(())
}
fn valid_fingerprint(s:&str)->bool{s.len()==64&&s.bytes().all(|b|b.is_ascii_digit()||(b'a'..=b'f').contains(&b))}
fn workflow_identity(state:&Path,root:&Path,initial:&str)->Result<String,Err>{
    // A stable workflow identity is independent of CUDA binary upgrades.
    let file=state.join("workflow-native.json");
    if file.exists(){
        let v:Value=parse(&file)?;
        return v["fingerprint"].as_str().filter(|x|valid_fingerprint(x)).map(str::to_owned).ok_or_else(||invalid("invalid saved workflow identity"));
    }
    let old=state.join("cache-local.json");
    let previous=if old.is_file(){
        let v:Value=parse(&old)?;
        let old_dir=v["directory"].as_str().and_then(|x|fs::canonicalize(x).ok());
        if old_dir.as_deref()==Some(root){v["fingerprint"].as_str().filter(|s|valid_fingerprint(s)).map(str::to_owned)}else{None}
    }else{None};
    let jobs=root.join("workflow-checkpoints");
    if previous.is_none()&&jobs.is_dir()&&fs::read_dir(jobs)?.filter_map(Result::ok).any(|e|e.path().extension().is_some_and(|x|x=="json")){
        return Err(invalid("existing checkpoints have no matching prior identity; preserve state and migrate explicitly"));
    }
    let fp=previous.unwrap_or_else(||initial.to_owned());
    write_json(&file,&json!({"fingerprint":fp}))?;
    Ok(fp)
}
fn private_acl(path:&Path)->Result<(),Err>{
    let sid=std::process::Command::new("powershell.exe").args(["-NoProfile","-NonInteractive","-Command","[Security.Principal.WindowsIdentity]::GetCurrent().User.Value"]).output()?;
    let sid=String::from_utf8_lossy(&sid.stdout).trim().to_owned();
    if !sid.starts_with("S-1-")||!sid.bytes().all(|b|b.is_ascii_digit()||b==b'S'||b==b'-'){return Err(invalid("current user SID unavailable"));}
    let acl=std::process::Command::new("icacls.exe").arg(path).args(["/inheritance:r","/grant:r",&format!("*{sid}:(OI)(CI)F"),"*S-1-5-18:(OI)(CI)F"]).output()?;
    if !acl.status.success(){return Err(invalid("private directory ACL setup failed"));}
    Ok(())
}
fn state_dir(kit:&Path,state:&Path)->Result<PathBuf,Err>{
    fs::create_dir_all(state)?;
    let state=fs::canonicalize(state)?;
    if state.starts_with(kit){return Err(invalid("state must be outside immutable kit"));}
    if !state.join("install.json").exists() && fs::read_dir(&state)?.next().is_some(){
        // An interrupted setup may be retried only in our own marked state.
        if !state.join(".qwen-state-v1").is_file(){return Err(invalid("choose a new dedicated state directory"));}
    }
    private_acl(&state)?;
    fs::write(state.join(".qwen-state-v1"),b"Qwen runtime private state")?;
    Ok(state)
}
fn overlaps(a:&Path,b:&Path)->bool{a.starts_with(b)||b.starts_with(a)}
fn future_dir(p:&Path)->Result<PathBuf,Err>{
    match fs::canonicalize(p){
        Ok(d) if d.is_dir()=>Ok(d),
        Ok(_)=>Err(invalid("instance path is not a directory")),
        Err(e) if e.kind()==std::io::ErrorKind::NotFound=>{
            let parent=p.parent().ok_or_else(||invalid("directory parent missing"))?;
            let leaf=p.file_name().ok_or_else(||invalid("invalid new directory path"))?;
            Ok(future_dir(parent)?.join(leaf))
        }
        Err(e)=>Err(e.into()),
    }
}
fn instance_layout(i:&Instance,kit:&Path,models:&Path,state:&Path)->Result<(),Err>{
    if overlaps(kit,models)||overlaps(kit,state)||overlaps(models,state){return Err(invalid("kit, models and state must be separate directories"))}
    let roots=[i.paths.cache_root.as_deref(),i.paths.log_root.as_deref()].into_iter().flatten().map(future_dir).collect::<Result<Vec<_>,_>>()?;
    for d in &roots{
        if overlaps(d,kit)||overlaps(d,models)||state.starts_with(d){return Err(invalid("storage root overlaps protected installation/state path"))}
    }
    if roots.len()==2&&overlaps(&roots[0],&roots[1]){return Err(invalid("cache and log roots overlap"))}
    Ok(())
}
fn storage_owner(state:&Path)->Result<String,Err>{
    let path=state.join(".qwen-instance-id");
    if !path.exists(){
        use std::io::Write;
        let id=uuid::Uuid::new_v4().simple().to_string();
        let mut f=fs::OpenOptions::new().write(true).create_new(true).open(&path)?;
        f.write_all(id.as_bytes())?;
    }
    let id=fs::read_to_string(path)?;
    if id.len()!=32||!id.bytes().all(|b|b.is_ascii_digit()||(b'a'..=b'f').contains(&b)){return Err(invalid("invalid private instance identity"))}
    Ok(id)
}
struct Storage{cache:Option<PathBuf>,logs:Option<PathBuf>,_locks:Vec<fs::File>}
fn storage_root(p:&Path,owner:&str,kind:&str)->Result<(PathBuf,fs::File),Err>{
    fs::create_dir_all(p)?;
    let p=fs::canonicalize(p)?;
    let marker=p.join(".qwen-storage-v1");
    let expected=format!("{owner}:{kind}");
    if !marker.exists(){
        if fs::read_dir(&p)?.next().is_some(){return Err(invalid("storage root must be new or already owned by this instance"))}
        private_acl(&p)?;
        use std::io::Write;
        fs::OpenOptions::new().write(true).create_new(true).open(&marker)?.write_all(expected.as_bytes())?;
    }
    if fs::read_to_string(&marker)?!=expected{return Err(invalid("storage root belongs to another instance or purpose"))}
    let lock=fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(p.join(".qwen-storage.lock"))?;
    lock.try_lock()?;
    Ok((p,lock))
}
fn instance_storage(i:&Instance,kit:&Path,models:&Path,state:&Path)->Result<Storage,Err>{
    instance_layout(i,kit,models,state)?;
    let owner=storage_owner(state)?;
    let mut s=Storage{cache:None,logs:None,_locks:vec![]};
    for (path,kind) in [(i.paths.cache_root.as_deref(),"cache"),(i.paths.log_root.as_deref(),"logs")]{
        if let Some(path)=path{
            let (p,lock)=storage_root(path,&owner,kind)?;
            if overlaps(&p,kit)||overlaps(&p,models)||state.starts_with(&p){return Err(invalid("storage root overlaps installation"))}
            if kind=="cache"{s.cache=Some(p)}else{s.logs=Some(p)}
            s._locks.push(lock);
        }
    }
    if let (Some(a),Some(b))=(&s.cache,&s.logs){if overlaps(a,b){return Err(invalid("storage roots overlap"))}}
    Ok(s)
}
async fn hardware(profile:&crate::hardware_profile::Profile)->Result<String,Err>{
    // Read Windows' physical-memory counters without a Python process.
    if !cfg!(all(windows,target_arch="x86_64")){return Err(invalid("Windows x64 is required"));}
    let mem=tokio::time::timeout(Duration::from_secs(15),Command::new("powershell.exe")
        .args(["-NoProfile","-NonInteractive","-Command","$o=Get-CimInstance Win32_OperatingSystem; Write-Output ($o.TotalVisibleMemorySize.ToString()+','+$o.FreePhysicalMemory.ToString())"]).output()).await??;
    if !mem.status.success(){return Err(invalid("RAM preflight unavailable"));}
    let s=String::from_utf8_lossy(&mem.stdout);
    let vals:Vec<u64>=s.trim().split(',').map(str::parse).collect::<Result<_,_>>()?;
    if vals.len()!=2{return Err(invalid("invalid RAM counters"));}
    let gpu=tokio::time::timeout(Duration::from_secs(10),Command::new("nvidia-smi").args(["--query-gpu=name,memory.total,memory.free,driver_version,compute_cap","--format=csv,noheader,nounits"]).output()).await??;
    if !gpu.status.success(){return Err(invalid("NVIDIA GPU preflight failed"));}
    let s=String::from_utf8_lossy(&gpu.stdout);let lines:Vec<_>=s.lines().filter(|l|!l.trim().is_empty()).collect();
    if lines.len()!=1{return Err(invalid("one GPU required"));}
    let parts:Vec<_>=lines[0].split(',').map(str::trim).collect();
    if parts.len()!=5{return Err(invalid("invalid GPU counters"));}
    profile.admit(vals[0]/1024,vals[1]/1024,parts[1].parse()?,parts[2].parse()?,parts[3].split('.').next().unwrap_or("0").parse()?,parts[4])?;
    println!("HARDWARE PASS {} / available RAM {:.2} GiB / profile {}",lines[0],vals[1] as f64/1048576.0,profile.id);Ok(parts[4].to_owned())
}
async fn setup(args:&[String],instance:Option<&Instance>)->Result<(),Err>{
    let kit=fs::canonicalize(&args[1])?;
    fs::create_dir_all(&args[2])?;
    let models=fs::canonicalize(&args[2])?;
    if let Some(i)=instance{instance_layout(i,&kit,&models,&future_dir(Path::new(&args[3]))?)?;}
    let state=state_dir(&kit,Path::new(&args[3]))?;
    let lock=fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(state.join("run.lock"))?;lock.try_lock()?;
    let n=verify(&kit,&kit.join("runtime-manifest.json"))?;println!("Runtime SHA256 verified: {n} files");
    let (profile,_)=if let Some(i)=instance{i.hardware(&state)?}else{crate::hardware_profile::Profile::from_state(&state)?};
    let _=hardware(&profile).await?;
    let _storage=if let Some(i)=instance{
        i.lease(&state)?;
        Some(instance_storage(i,&kit,&models,&state)?)
    }else{None};
    let m=model_manifest(&kit)?;
    if args.get(4).is_some_and(|v|v=="--download"){
        for e in &m.files {
            let rel=Path::new(&e.path);
            if rel.is_absolute()||rel.components().any(|c|!matches!(c,std::path::Component::Normal(_)))||!e.path.bytes().all(|b|b.is_ascii_alphanumeric()||b"/_-. ".contains(&b)){return Err(invalid("unsafe model path"));}
            let dest=models.join(rel);
            if dest.exists(){continue;}
            let parent=dest.parent().ok_or_else(||invalid("missing model parent"))?;
            fs::create_dir_all(parent)?;
            if !fs::canonicalize(parent)?.starts_with(&models){return Err(invalid("model directory escapes root"));}
            let partial=dest.with_extension("gguf.part");
            if partial.exists() && (fs::symlink_metadata(&partial)?.file_type().is_symlink()||fs::metadata(&partial)?.len()>e.size){return Err(invalid("invalid partial model file"));}
            if !partial.exists()||fs::metadata(&partial)?.len()!=e.size{
                let url=format!("https://huggingface.co/{}/resolve/{}/{}",m.repo,m.revision,e.path);
                println!("Download (resumable): {}",e.path);
                let status=Command::new("curl.exe").args(["--fail","--location","--retry","3","--continue-at","-","--output"]).arg(&partial).arg(url).status().await?;
                if !status.success(){return Err(invalid("model download failed; partial retained"));}
            }
            if fs::metadata(&partial)?.len()!=e.size||hash_file(&partial)?!=e.sha256{return Err(invalid("downloaded model hash mismatch"));}
            fs::rename(&partial,&dest)?;
        }
    }
    let files=model_records(&models,&m,true)?;
    write_json(&state.join("install.json"),&Install{runtime_manifest:hash_file(&kit.join("runtime-manifest.json"))?,model_manifest:hash_file(&kit.join("model-manifest.json"))?,kit,models,files})?;
    println!("RUST SETUP PASS");Ok(())
}
fn client()->Result<reqwest::Client,Err>{Ok(reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none()).connect_timeout(Duration::from_secs(3)).build()?)}
async fn wait_ready(p:&mut Child,c:&reqwest::Client,port:u16)->Result<Value,Err>{
    for _ in 0..75{
        if p.try_wait()?.is_some(){return Err(invalid("child exited during startup"));}
        if let Ok(r)=c.get(format!("http://127.0.0.1:{port}/health")).timeout(Duration::from_secs(2)).send().await{
            if r.status().is_success(){if let Ok(v)=r.json::<Value>().await{if v["status"]=="ok"&&(v["runtime"]!="rust"||v["thermal"]["ready"]==true){return Ok(v);}}}
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    Err(invalid("startup timeout"))
}
async fn stop_tree(p:&mut Child){
    // Terminate only the child process tree owned by this launcher.
    if p.try_wait().ok().flatten().is_none(){
        if let Some(id)=p.id(){let _=Command::new("taskkill.exe").args(["/PID",&id.to_string(),"/T","/F"]).output().await;}
        let _=p.kill().await;
    }
    let _=p.wait().await;
}
async fn chat(c:&reqwest::Client,base:&str,model:&str,prompt:&str,expected:&str)->Result<Value,Err>{
    let response=c.post(format!("{base}/v1/chat/completions")).timeout(Duration::from_secs(300))
        .json(&json!({"model":model,"messages":[{"role":"user","content":prompt}],"stream":true,"stream_options":{"include_usage":true},"temperature":0,"max_tokens":512})).send().await?;
    if !response.status().is_success(){return Err(invalid("verification inference failed"));}
    let mut stream=response.bytes_stream();let mut frames=Frames::default();let mut text=String::new();let mut done=false;let mut finish=false;let mut progress=0usize;let mut agents=Value::Null;let mut usage=Value::Null;let mut disk=Value::Null;
    while let Some(chunk)=stream.next().await{
        for data in frames.push(&chunk?)?{
            if data=="[DONE]"{done=true;continue;}
            let v:Value=serde_json::from_str(&data)?;
            if v.get("error").is_some(){return Err(invalid("verification SSE error"));}
            if let Some(p)=v.get("qwen_progress"){progress+=1;if !p["metrics"]["ssd_cache"].is_null(){disk=p["metrics"]["ssd_cache"].clone();}}
            if !v["usage"].is_null(){usage=v["usage"].clone();}
            if !v["agent_runs"].is_null(){agents=v["agent_runs"].clone();}
            if let Some(choices)=v["choices"].as_array(){for ch in choices{if let Some(s)=ch["delta"]["content"].as_str(){text.push_str(s);}finish|=ch["finish_reason"]=="stop";}}
        }
    }
    frames.finish()?;
    let multi_ok=model.ends_with("-Single")||agents.as_array().is_some_and(|a|a.len()==3&&a.iter().all(|x|x["status"]=="complete"));
    if text.trim()!=expected||!done||!finish||progress==0||!multi_ok{return Err(invalid("verification answer, terminal event or agent state mismatch"));}
    Ok(json!({"model":model,"answer":text.trim(),"progress_events":progress,"agents":agents,"usage":usage,"ssd_cache":disk}))
}
async fn verify_api(c:&reqwest::Client,port:u16,backend:u16,state:&Path,long:bool,context:usize)->Result<Value,Err>{
    let base=format!("http://127.0.0.1:{port}");
    let h:Value=c.get(format!("{base}/health")).send().await?.error_for_status()?.json().await?;
    if h["runtime"]!="rust"||h["max_context"]!=context||h["ssd_cache_enabled"]!=true{return Err(invalid("wrong runtime, context or cache state"));}
    if !c.get(format!("{base}/")).send().await?.status().is_success(){return Err(invalid("UI unavailable"));}
    if c.get(format!("{base}/health")).header("Origin","http://untrusted.invalid").send().await?.status().as_u16()!=403{return Err(invalid("untrusted origin allowed"));}
    let a=chat(c,&base,"Qwen4-35B-A3B-Single","Calculate 19+23. Return only the integer.","42").await?;
    println!("SINGLE PASS {a}");
    let b=chat(c,&base,"Qwen4-35B-A3B","Calculate 17*19+21. Return only the integer.","344").await?;
    println!("AGENTS PASS {b}");
    let marker=format!("RUBY-{}",uuid::Uuid::new_v4().simple());
    let mut prompt=String::from("Find record 0217. Return only its marker, without explanation.\n");
    for i in 0..360{prompt+=&format!("Record {i:04}: category general; count {}; state ready; marker {}.\n",i%97,if i==217{&marker}else{"NONE"});}
    prompt+="Return only the marker of record 0217.";
    let saved=chat(c,&base,"Qwen4-35B-A3B-Single",&prompt,&marker).await?;
    if saved["ssd_cache"]["action"]!="saved"||saved["usage"]["prompt_tokens"].as_u64().unwrap_or(0)<4097{return Err(invalid("SSD save not demonstrated"));}
    println!("SSD SAVE PASS {}",saved["ssd_cache"]);
    let control=format!("http://127.0.0.1:{backend}/unload");
    // The verification instance has no LAN listener and no other admitted client.
    let unloaded:Value=c.post(&control).json(&json!({})).timeout(Duration::from_secs(30)).send().await?.error_for_status()?.json().await?;
    if unloaded["status"]!="unloaded"{return Err(invalid("native unload not confirmed"));}
    let restored=chat(c,&base,"Qwen4-35B-A3B-Single",&prompt,&marker).await?;
    if restored["ssd_cache"]["action"]!="restored"||restored["usage"]["prompt_tokens_details"]["cached_tokens"].as_u64().unwrap_or(0)<4096{return Err(invalid("cold SSD restore not demonstrated"));}
    println!("SSD RESTORE PASS {}",restored["ssd_cache"]);
    // Verify corruption handling with a deliberately damaged synthetic snapshot.
    let dir=state.join("ssd-cache");
    let files:Vec<_>=fs::read_dir(&dir)?.filter_map(Result::ok).map(|e|e.path()).filter(|p|p.extension().and_then(|x|x.to_str())==Some("bin")).collect();
    if files.len()!=1{return Err(invalid("verification cache is not isolated"));}
    use std::io::{Seek,SeekFrom,Write};
    let mut f=fs::OpenOptions::new().read(true).write(true).open(&files[0])?;
    let mut byte=[0u8;1];f.read_exact(&mut byte)?;f.seek(SeekFrom::Start(0))?;byte[0]^=0x80;f.write_all(&byte)?;f.sync_all()?;drop(f);
    let _:Value=c.post(&control).json(&json!({})).timeout(Duration::from_secs(30)).send().await?.error_for_status()?.json().await?;
    let repaired=chat(c,&base,"Qwen4-35B-A3B-Single",&prompt,&marker).await?;
    if files[0].exists()||repaired["ssd_cache"]["action"]=="restored"{return Err(invalid("damaged snapshot was not rejected"));}
    println!("SSD CORRUPTION REJECTION PASS");
    let mut report=json!({"single":a,"multi":b,"ssd_saved":saved,"ssd_restored":restored,"corruption_rejected":true});
    if long{
        let marker="LONG-CONTEXT-58271";
        let mut prompt=String::from("Find record 2717. Return only its marker.\n");
        for i in 0..5100{prompt+=&format!("Record {i:05}: category general; count {}; state ready; marker {}.\n",i%97,if i==2717{marker}else{"NONE"});}
        prompt+="Return only the marker of record 2717.";
        let started=std::time::Instant::now();
        let row=chat(c,&base,"Qwen4-35B-A3B-Single",&prompt,marker).await?;
        let n=row["usage"]["prompt_tokens"].as_u64().unwrap_or(0);
        if !(100000..131072).contains(&n){return Err(invalid("long test token length outside intended range"));}
        println!("LONG CONTEXT PASS {n} tokens {:.3} s",started.elapsed().as_secs_f64());
        report["long"]=json!({"result":row,"elapsed_s":started.elapsed().as_secs_f64()});
    }
    Ok(report)
}
async fn verify_native_dialects(c:&reqwest::Client,port:u16,backend:u16)->Result<Value,Err>{
    let base=format!("http://127.0.0.1:{port}");
    let mut checked=Vec::new();
    for (path,body) in [
      ("/v1/messages",json!({"model":"Qwen4-35B-A3B-Single","messages":[{"role":"user","content":"Calculate 19+23. Return only the integer."}],"max_tokens":512,"temperature":0})),
      ("/v1/responses",json!({"model":"Qwen4-35B-A3B-Single","input":"Calculate 19+23. Return only the integer.","max_output_tokens":512,"temperature":0}))
    ]{
      for streaming in [false,true]{
        let mut b=body.clone();b["stream"]=json!(streaming);
        let r=c.post(format!("{base}{path}")).timeout(Duration::from_secs(90)).json(&b).send().await?.error_for_status()?;
        let (answer,terminal)=if streaming{
          let mut a=String::new();let mut terminal=false;let mut frames=Frames::default();let mut stream=r.bytes_stream();let mut seq=0u64;
          while let Some(chunk)=stream.next().await{for raw in frames.push(&chunk?)?{
            let v:Value=serde_json::from_str(&raw)?;
            if v.get("error").is_some()&&v["type"]=="error"{return Err(invalid("native dialect returned error"));}
            if path=="/v1/messages"{
              if v["type"]=="content_block_delta"&&v["delta"]["type"]=="text_delta"{a+=v["delta"]["text"].as_str().unwrap_or("");}
              terminal|=v["type"]=="message_stop";
            }else{
              if v["sequence_number"].as_u64()!=Some(seq){return Err(invalid("native response sequence mismatch"));}seq+=1;
              if v["type"]=="response.output_text.delta"{a+=v["delta"].as_str().unwrap_or("");}
              terminal|=v["type"]=="response.completed";
            }
          }}
          frames.finish()?;(a,terminal)
        }else{
          let v:Value=r.json().await?;
          if path=="/v1/messages"{(v["content"].as_array().ok_or_else(||invalid("message blocks missing"))?.iter().filter(|p|p["type"]=="text").filter_map(|p|p["text"].as_str()).collect::<String>(),v["stop_reason"]=="end_turn")}
          else{(v["output"].as_array().ok_or_else(||invalid("response items missing"))?.iter().filter(|p|p["type"]=="message").flat_map(|p|p["content"].as_array().into_iter().flatten()).filter_map(|p|p["text"].as_str()).collect::<String>(),v["status"]=="completed")}
        };
        if answer.trim()!="42"||!terminal{return Err(invalid("native dialect verification failed"));}
        checked.push(json!({"path":path,"stream":streaming,"answer":answer.trim(),"terminal":terminal}));
        println!("NATIVE DIALECT PASS {path} stream={streaming}");
      }
    }
    let model="Qwen4-35B-A3B-Single";
    let url=format!("{base}/v1/chat/completions");
    let tools=json!([{"type":"function","function":{"name":"calculate_add","description":"Add the two supplied integers.","parameters":{"type":"object","properties":{"left":{"type":"integer"},"right":{"type":"integer"}},"required":["left","right"],"additionalProperties":false}}}]);
    let mut body=json!({"model":model,"messages":[{"role":"user","content":"Call calculate_add using left 19 and right 23. Use its result, then return only the integer."}],"tools":tools,"tool_choice":{"type":"function","function":{"name":"calculate_add"}},"max_tokens":512,"temperature":0});
    let x:Value=c.post(&url).json(&body).timeout(Duration::from_secs(90)).send().await?.error_for_status()?.json().await?;
    let choice=&x["choices"][0];let calls=choice["message"]["tool_calls"].as_array().filter(|a|a.len()==1).ok_or_else(||invalid("native function call missing"))?;
    let call=&calls[0];let args:Value=serde_json::from_str(call["function"]["arguments"].as_str().ok_or_else(||invalid("native function arguments missing"))?)?;
    if choice["finish_reason"]!="tool_calls"||call["function"]["name"]!="calculate_add"||args!=json!({"left":19,"right":23}){return Err(invalid("native function call contract failed"));}
    let id=call["id"].as_str().ok_or_else(||invalid("native function id missing"))?;
    body["messages"].as_array_mut().unwrap().extend([choice["message"].clone(),json!({"role":"tool","tool_call_id":id,"content":"42"})]);body["tool_choice"]=json!("none");
    let x:Value=c.post(&url).json(&body).timeout(Duration::from_secs(90)).send().await?.error_for_status()?.json().await?;
    if x["choices"][0]["finish_reason"]!="stop"||x["choices"][0]["message"]["content"].as_str().map(str::trim)!=Some("42"){return Err(invalid("native tool result continuation failed"));}
    let structured=json!({"model":model,"messages":[{"role":"user","content":"Compute 19 + 23 and return a JSON object with answer as the integer."}],"response_format":{"type":"json_schema","json_schema":{"name":"answer","strict":true,"schema":{"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"],"additionalProperties":false}}},"max_tokens":512,"temperature":0});
    let x:Value=c.post(&url).json(&structured).timeout(Duration::from_secs(90)).send().await?.error_for_status()?.json().await?;
    if x["choices"][0]["finish_reason"]!="stop"||serde_json::from_str::<Value>(x["choices"][0]["message"]["content"].as_str().unwrap_or(""))?!=json!({"answer":42}){return Err(invalid("native JSON schema response failed"));}
    let unsupported=c.post(&url).json(&json!({"model":model,"messages":[{"role":"user","content":"Test"}],"tools":[{"type":"web_search"}]})).send().await?;
    if unsupported.status().as_u16()!=400{return Err(invalid("unsupported native nonfunction tool must be rejected"));}
    let unsupported=c.post(&url).json(&json!({"model":model,"messages":[{"role":"user","content":"Test"}],"response_format":{"type":"json_schema","json_schema":{"schema":{"$ref":"file:///untrusted.json"}}}})).send().await?;
    if unsupported.status().as_u16()!=400{return Err(invalid("external schema reference must be rejected"));}
    // Cancellation: drop a live response, then wait for the owning backend to drain.
    let r=c.post(format!("{base}/v1/chat/completions")).json(&json!({"model":"Qwen4-35B-A3B-Single","messages":[{"role":"user","content":"Explain dynamic programming in great detail."}],"stream":true,"max_tokens":2048})).send().await?;
    let mut bytes=r.bytes_stream();let _=bytes.next().await;drop(bytes);
    let mut idle=false;
    for _ in 0..80{let v:Value=c.get(format!("http://127.0.0.1:{backend}/v1/status")).timeout(Duration::from_secs(3)).send().await?.json().await?;if v["activity"]["in_flight"]==0{idle=true;break;}tokio::time::sleep(Duration::from_millis(250)).await;}
    if !idle{return Err(invalid("native cancellation did not drain"));}
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after=chat(c,&base,"Qwen4-35B-A3B-Single","Calculate 19+23. Return only the integer.","42").await?;
    println!("NATIVE CANCELLATION PASS");
    Ok(json!({"text":checked,"native_function_call":true,"native_tool_result":true,"native_json_schema":true,"unsupported_tools_rejected":true,"unsupported_schema_rejected":true,"cancelled_and_recovered":after}))
}
async fn run(args:&[String],instance:Option<&Instance>)->Result<(),Err>{
    let state=fs::canonicalize(&args[1])?;let install:Install=parse(&state.join("install.json"))?;
    let native=args[0].ends_with("-native");
    let verifying=args[0].starts_with("verify");
    let kit=fs::canonicalize(&install.kit)?;let models=fs::canonicalize(&install.models)?;
    if state.starts_with(&kit)||kit!=install.kit||models!=install.models{return Err(invalid("installation moved or invalid state directory"));}
    if let Some(i)=instance{
        if fs::canonicalize(&i.paths.kit)?!=kit||fs::canonicalize(&i.paths.models)?!=models{return Err(invalid("instance installation changed; rerun setup-instance"))}
        instance_layout(i,&kit,&models,&state)?;
    }
    let lock=fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(state.join("run.lock"))?;lock.try_lock()?;
    if install.runtime_manifest!=hash_file(&kit.join("runtime-manifest.json"))?||install.model_manifest!=hash_file(&kit.join("model-manifest.json"))?{return Err(invalid("manifest changed; rerun setup"));}
    let m=model_manifest(&kit)?;
    if model_records(&models,&m,false)?!=install.files{return Err(invalid("model changed; rerun setup"));}
    let n=verify(&kit,&kit.join("runtime-manifest.json"))?;println!("Runtime SHA256 verified: {n} files");
    let (hardware_profile,explicit_profile)=if let Some(i)=instance{i.hardware(&state)?}else{crate::hardware_profile::Profile::from_state(&state)?};
    if explicit_profile&&!native{return Err(invalid("custom hardware profiles require run-native/verify-native"))}
    if verifying&&(hardware_profile.engine.context_tokens<32768||
        args[0].contains("long")&&hardware_profile.engine.context_tokens!=131072||
        hardware_profile.ssd_cache.min_tokens!=4096||hardware_profile.ssd_cache.max_entry_tokens<4096){
        return Err(invalid("selected hardware profile does not fit the fixed verification corpus"))
    }
    let arch=hardware(&hardware_profile).await?;
    let shared_lease=instance.map(|i|i.lease(&state)).transpose()?;
    if let Some(path)=&shared_lease{
        if !crate::harness_reservation::gateway(Some(path),&axum::http::HeaderMap::new(),true){return Err(invalid("GPU reservation is held or invalid"))}
    }
    let storage=if !verifying{instance.map(|i|instance_storage(i,&kit,&models,&state)).transpose()?}else{None};
    // Each verification owns a separate cache and log directory.
    let evidence_dir=state.clone();
    let state=if verifying{let p=state.join(format!("verify-{}",uuid::Uuid::new_v4().simple()));fs::create_dir(&p)?;p}else{state};
    let logs=storage.as_ref().and_then(|s|s.logs.as_ref()).unwrap_or(&state);
    let port:u16=args.get(2).map(String::as_str).unwrap_or("8090").parse()?;
    let backend:u16=args.get(3).map(String::as_str).unwrap_or("18090").parse()?;
    if port<1024||backend<1024||port==backend{return Err(invalid("invalid ports"));}
    for p in [port,backend]{let _=std::net::TcpListener::bind(("127.0.0.1",p))?;}
    let network=instance.filter(|_|!verifying).map(|i|i.network.clone()).unwrap_or_default();
    let guest=network.listener(port,backend)?;
    if let Some(p)=&guest{let _=std::net::TcpListener::bind(p.address())?;}
    let mut v:Value=parse(&kit.join("config.template.json"))?;
    if native&&(explicit_profile||instance.is_some()){hardware_profile.apply(&mut v)?;}
    let lease=shared_lease.or_else(||if native&&explicit_profile{Some(state.join("harness-live.lock"))}else{None});
    if let Some(path)=&lease{
        v["harness_lease_file"]=json!(path);
        v["gateway_only_generation"]=json!(true);
    }
    v["exe"]=json!(kit.join("bin/strata-poly.exe"));v["cwd"]=json!(kit.join(if native{"bin"}else{"source/terminal"}));v["tokenizer"]=json!(kit.join("tokenizer"));v["log"]=json!(logs.join("engine.log"));v["lib_dirs"]=json!([kit.join("bin")]);v["host"]=json!("127.0.0.1");v["port"]=json!(backend);
    let sm86=native&&arch=="8.6"&&kit.join("bin/strata-poly-sm86.exe").is_file();
    if sm86{v["exe"]=json!(child(&kit,"bin/strata-poly-sm86.exe")?);}
    if native{
        v["advanced_sampling"]=json!(sm86);
        v["runtime_dll_dir"]=json!(kit.join("bin"));
        if let Some(projector)=m.files.get(2){
            v["vision"]=json!({"exe":child(&kit,"bin/strata-vision.exe")?,"mmproj":child(&models,&projector.path)?,"gpu":false,"max_tokens":512,"cpu_threads":4});
        }
    }
    let a=v["args"].as_array_mut().ok_or_else(||invalid("invalid engine template"))?;
    let model=a.iter().position(|x|x=="--model").ok_or_else(||invalid("missing model arg"))?;
    let profile=a.iter().position(|x|x=="--expert-profile").ok_or_else(||invalid("missing profile arg"))?;
    if model+1>=a.len()||profile+1>=a.len(){return Err(invalid("invalid engine argument value"));}
    a[model+1]=json!(child(&models,&m.files[0].path)?);a[profile+1]=json!(state.join("expert-profile.txt"));
    let cfg=state.join("strata-qwen4.json");write_json(&cfg,&v)?;
    // Stable content identity, independent of the absolute installation path.
    let mut identity=format!("{}:{}:{}:{}",install.runtime_manifest,install.model_manifest,hash_file(&kit.join("config.template.json"))?,hash_file(&kit.join(if native{"qwen-runtime.exe"}else{"backend_handover.py"}))?);
    if explicit_profile||instance.is_some(){identity.push(':');identity.push_str(&hardware_profile.fingerprint()?);}
    let fp=format!("{:x}",Sha256::digest(identity.as_bytes()));
    let root=storage.as_ref().and_then(|s|s.cache.clone()).unwrap_or_else(||state.join(if native&&!verifying{"ssd-cache-native"}else{"ssd-cache"}));fs::create_dir_all(&root)?;
    let cache_dir=if native&&!verifying{root.join(format!("ssd-{}",&fp[..16]))}else{root.clone()};fs::create_dir_all(&cache_dir)?;
    let cache_config=state.join(if native&&!verifying{"cache-native.json"}else{"cache-local.json"});
    let secret=format!("{}{}",uuid::Uuid::new_v4().simple(),uuid::Uuid::new_v4().simple());
    let mut cache=hardware_profile.cache(&cache_dir,&secret,&fp);
    if native&&!verifying{
        let root=fs::canonicalize(&root)?;
        cache["workflow_fingerprint"]=json!(workflow_identity(&state,&root,&fp)?);
        cache["workflow_root"]=json!(root);
    }
    write_json(&cache_config,&cache)?;
    let gcfg=state.join("gateway.json");
    let mut gateway=json!({"port":port,"backend_port":backend,"ui_dir":kit.join("llama-ui"),"lan":null,"allowed_client":null,"cache_config":cache_config});
    if instance.is_some(){gateway["network_access"]=serde_json::to_value(&network)?;}
    if let Some(path)=lease{
        gateway["harness_lease_file"]=json!(path);
        gateway["gpu_queue"]=serde_json::to_value(&hardware_profile.gpu_queue)?;
    }
    write_json(&gcfg,&gateway)?;
    let c=client()?;
    let mut p=if native{
        let mut p=Command::new(std::env::current_exe()?);
        p.arg("native-backend").arg(&cfg).arg(&cache_config).current_dir(kit.join("bin"));p
    }else{
        let mut p=Command::new(kit.join("python/python.exe"));
        p.args(["-I","-B","-u"]).arg(kit.join("backend_handover.py"))
          .env("QWEN_SOURCE_DIR",kit.join("source/terminal"))
          .env("QWEN_CACHE_CONFIG",&cache_config)
          .args(["--engine","strata","--config"]).arg(&cfg).args(["--host","127.0.0.1","--port",&backend.to_string(),"--parallel","1","--lazy","--idle-unload","120","--no-api-key","--offline"])
          .current_dir(kit.join("source/terminal"));p
    };
    p.kill_on_drop(true).stdout(fs::File::create(logs.join("backend.log"))?).stderr(fs::File::create(logs.join("backend-err.log"))?);
    for k in ["PYTHONHOME","PYTHONPATH","STRATA_API_KEY","STRATA_ALLOWED_HOSTS","STRATA_MCP_CONFIG","STRATA_MEMORY_LIMIT_MIB"]{p.env_remove(k);}
    let mut p=p.spawn()?;let mut g:Option<Child>=None;
    let result:Result<(),Err>=async{
        let h=wait_ready(&mut p,&c,backend).await?;
        if native&&h["native_backend"]!=true{return Err(invalid("native backend was not selected"));}
        g=Some(Command::new(std::env::current_exe()?).arg("serve").arg(&gcfg).kill_on_drop(true).spawn()?);
        wait_ready(g.as_mut().unwrap(),&c,port).await?;
        println!("READY http://127.0.0.1:{port}");
        if let Some(guest)=&guest{println!("GUEST LISTENER {}",guest.address());}
        if verifying{
            let mut details=verify_api(&c,port,backend,&state,args[0].contains("long"),hardware_profile.engine.context_tokens).await?;
            if native{details["native_dialects"]=verify_native_dialects(&c,port,backend).await?;}
            write_json(&evidence_dir.join("verification.json"),&json!({"ok":true,"runtime":"rust","context":hardware_profile.engine.context_tokens,"expert_ram_mib":hardware_profile.engine.ram_experts_mib,"hardware_profile":hardware_profile.id,"hardware_profile_sha256":hardware_profile.fingerprint()?,"ssd_cache":true,"native_backend":native,"details":details}))?;
            println!("RUST LAUNCHER VERIFICATION PASS");
        }
        else{
            tokio::select!{r=tokio::signal::ctrl_c()=>{r?;},r=p.wait()=>return Err(invalid(&format!("backend exited: {}",r?))),r=g.as_mut().unwrap().wait()=>return Err(invalid(&format!("gateway exited: {}",r?)))}
        }
        Ok(())
    }.await;
    if let Some(g)=&mut g{stop_tree(g).await;}stop_tree(&mut p).await;
    if verifying{
        // The only deleted directory is this run's synthetic state, after shutdown.
        if let Err(e)=fs::remove_dir_all(state.join("ssd-cache")){if e.kind()!=std::io::ErrorKind::NotFound{eprintln!("synthetic cache cleanup: {e}");}}
    }
    result
}
pub async fn command(args:&[String])->Result<(),Err>{
    match args.first().map(String::as_str){
        Some("instance-profile") if args.len()==2||args.len()==3&&args[2]=="--check-host"=>{
            let i=Instance::read(Path::new(&args[1]))?;
            let (p,_)=i.hardware(&i.paths.state)?;
            if args.len()==3{let _=hardware(&p).await?;}
            println!("{}",json!({"ok":true,"instance":i,"hardware_profile":p.id,"host_checked":args.len()==3,"model_started":false}));Ok(())
        },
        Some("setup-instance") if args.len()==2||args.len()==3&&args[2]=="--download"=>{
            let i=Instance::read(Path::new(&args[1]))?;
            let mut a=vec!["setup".into(),Instance::path_string(&i.paths.kit)?,Instance::path_string(&i.paths.models)?,Instance::path_string(&i.paths.state)?];
            if args.len()==3{a.push("--download".into())}
            setup(&a,Some(&i)).await
        },
        Some("run-instance"|"verify-instance") if args.len()==2=>{
            let i=Instance::read(Path::new(&args[1]))?;
            let a=vec![if args[0]=="run-instance"{"run-native"}else{"verify-native"}.into(),Instance::path_string(&i.paths.state)?,i.ports.gateway.to_string(),i.ports.native.to_string()];
            run(&a,Some(&i)).await
        },
        Some("hardware-profile") if args.len()==2||args.len()==3&&args[2]=="--check-host"=>{
            let p=crate::hardware_profile::Profile::read(Path::new(&args[1]))?;
            if args.len()==3{let _=hardware(&p).await?;}
            println!("{}",json!({"ok":true,"profile":p,"sha256":p.fingerprint()?,"host_checked":args.len()==3,"model_started":false}));Ok(())
        },
        Some("check") if args.len()==3=>{let n=verify(Path::new(&args[1]),Path::new(&args[2]))?;println!("SHA256 verified {n} files");Ok(())}
        Some("setup") if args.len()==4||(args.len()==5&&args[4]=="--download")=>setup(args,None).await,
        Some("verify"|"verify-long"|"run"|"run-native"|"verify-native"|"verify-long-native") if (2..=4).contains(&args.len())=>run(args,None).await,
        _=>Err(invalid("usage: qwen-runtime check <root> <manifest.json> | setup <kit> <model-dir> <state-dir> [--download] | run/verify <state-dir> [port] [backend-port]")),
    }
}
#[cfg(test)]mod tests{
    use super::*;
    #[cfg(windows)]
    #[test]fn instance_storage_ownership_and_exclusive_writer(){
        let root=std::env::temp_dir().join(format!("qwen-instance-storage-{}",uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(root.join("state")).unwrap();
        let state=fs::canonicalize(root.join("state")).unwrap();
        let id=storage_owner(&state).unwrap();
        assert_eq!(storage_owner(&state).unwrap(),id);
        let (cache,lock)=storage_root(&root.join("cache"),&id,"cache").unwrap();
        assert!(storage_root(&cache,&id,"cache").is_err(),"duplicate storage writer");
        drop(lock);
        assert!(storage_root(&cache,&id,"logs").is_err(),"storage role collision");
        assert!(storage_root(&cache,&uuid::Uuid::new_v4().simple().to_string(),"cache").is_err(),"foreign owner");
        let (_,lock)=storage_root(&cache,&id,"cache").unwrap();drop(lock);
        let foreign=root.join("foreign");fs::create_dir(&foreign).unwrap();
        fs::write(foreign.join("existing.txt"),"keep").unwrap();
        assert!(storage_root(&foreign,&id,"cache").is_err());
        assert_eq!(fs::read_to_string(foreign.join("existing.txt")).unwrap(),"keep");
        fs::remove_dir_all(root).unwrap();
    }
    #[test]fn manifest_path_boundary(){
        let dir=std::env::temp_dir().join(format!("qwen-launch-test-{}",uuid::Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();let root=fs::canonicalize(&dir).unwrap();
        fs::write(root.join("a"),b"data").unwrap();
        assert!(child(&root,"a").is_ok());assert!(child(&root,"../a").is_err());assert!(child(&root,"missing").is_err());
        let e=Entry{path:"a".into(),size:4,sha256:"3a6eb0790f39ac87c94f3856b2dd2c5d110e6811602261a9a923d3bb23adc8b7".into()};verify_entry(&root,&e).unwrap();fs::write(root.join("a"),b"FAIL").unwrap();assert!(verify_entry(&root,&e).is_err());fs::remove_dir_all(dir).unwrap();
    }
    #[test]fn portable_workflow_identity_survives_engine_upgrade(){
        let dir=std::env::temp_dir().join(format!("qwen-workflow-test-{}",uuid::Uuid::new_v4().simple()));
        fs::create_dir_all(dir.join("ssd-cache-native")).unwrap();
        let root=fs::canonicalize(dir.join("ssd-cache-native")).unwrap();
        let old="a".repeat(64);let new="b".repeat(64);
        write_json(&dir.join("cache-local.json"),&json!({"directory":root,"fingerprint":old})).unwrap();
        assert_eq!(workflow_identity(&dir,&root,&new).unwrap(),old);
        fs::remove_file(dir.join("cache-local.json")).unwrap();
        assert_eq!(workflow_identity(&dir,&root,&new).unwrap(),old);
        fs::remove_dir_all(dir).unwrap();
    }
}
