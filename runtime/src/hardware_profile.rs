//! Local, operator-owned hardware settings. Model/effort policy is separate.
//! An admitted profile is a configuration contract, not GPU qualification.
use crate::progress::{Err,invalid};
use serde::{Deserialize,Serialize};
use serde_json::{json,Value};
use sha2::{Digest,Sha256};
use std::{fs,io::{self,Read},path::Path};

const MIB:u64=1024*1024;
pub const MAX_CONTEXT:usize=131072;
pub const SLACK:usize=8;

#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Profile {
    pub schema_version:u32,
    pub id:String,
    pub minimum:Minimum,
    pub engine:Engine,
    pub ssd_cache:Ssd,
    pub gpu_queue:Queue,
}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Minimum {
    pub ram_total_mib:u64,
    pub ram_free_mib:u64,
    pub vram_total_mib:u64,
    pub vram_free_mib:u64,
    pub driver_major:u32,
}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Engine {
    pub context_tokens:usize,
    pub vram_reserve_mib:u64,
    pub ram_experts_mib:u64,
    pub prompt_checkpoints:u32,
    pub conversation_cache_mib:u64,
    pub conversation_cache_slots:u32,
    pub conversation_cache_min_tokens:u32,
    pub conversation_cache_min_free_mib:u64,
    pub idle_unload_s:u64,
}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Ssd {
    pub min_tokens:u64,
    pub max_entry_tokens:u64,
    pub max_entry_mib:u64,
    pub disk_reserve_mib:u64,
    pub max_total_mib:u64,
    pub max_entries:u32,
    pub ttl_seconds:u64,
}
#[derive(Debug,Clone,Serialize,Deserialize,PartialEq,Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Queue {
    pub capacity:usize,
    pub wait_ms:u64,
}
impl Default for Profile{
    fn default()->Self{
        Self{schema_version:1,id:"nvidia-8g-32g-baseline".into(),
            minimum:Minimum{ram_total_mib:30720,ram_free_mib:14336,vram_total_mib:8192,vram_free_mib:6500,driver_major:580},
            engine:Engine{context_tokens:MAX_CONTEXT,vram_reserve_mib:1536,ram_experts_mib:10240,prompt_checkpoints:2,
                conversation_cache_mib:3072,conversation_cache_slots:8,conversation_cache_min_tokens:1024,
                conversation_cache_min_free_mib:3072,idle_unload_s:120},
            ssd_cache:Ssd{min_tokens:4096,max_entry_tokens:32768,max_entry_mib:2048,disk_reserve_mib:10240,
                max_total_mib:8192,max_entries:32,ttl_seconds:604800},
            gpu_queue:Queue{capacity:4,wait_ms:30000}}
    }
}
pub(crate) fn valid_context(n:usize)->bool{
    (8192..=MAX_CONTEXT).contains(&n)&&n%256==0
}
impl Profile {
    pub(crate) fn validate(&self)->Result<(),Err>{
        let m=&self.minimum;let e=&self.engine;let s=&self.ssd_cache;
        if self.schema_version!=1||self.id.is_empty()||self.id.len()>64||
            !self.id.bytes().all(|b|b.is_ascii_lowercase()||b.is_ascii_digit()||b==b'-'){
            return Err(invalid("invalid hardware profile identity"))
        }
        // Keep the established single-NVIDIA-GPU Windows admission floor.
        // More memory is allowed; lowering the floor needs new model evidence.
        if m.ram_total_mib<30720||m.ram_free_mib<14336||m.ram_free_mib>m.ram_total_mib||
            m.vram_total_mib<8192||m.vram_free_mib<6500||m.vram_free_mib>m.vram_total_mib||m.driver_major<580{
            return Err(invalid("hardware profile below supported resource floor"))
        }
        if !valid_context(e.context_tokens)||!(1024..=65536).contains(&e.ram_experts_mib)||
            e.ram_experts_mib.checked_add(4096).is_none_or(|v|v>m.ram_free_mib)||
            !(1536..=32768).contains(&e.vram_reserve_mib)||e.vram_reserve_mib>=m.vram_free_mib||
            !(1..=8).contains(&e.prompt_checkpoints)||e.conversation_cache_mib>m.ram_total_mib/4||
            e.conversation_cache_slots>8||
            (e.conversation_cache_mib==0)!=(e.conversation_cache_slots==0)||
            !(1024..=e.context_tokens as u32).contains(&e.conversation_cache_min_tokens)||
            !(3072..=m.ram_total_mib).contains(&e.conversation_cache_min_free_mib)||
            !(30..=3600).contains(&e.idle_unload_s){
            return Err(invalid("invalid engine hardware budget"))
        }
        if !(4096..=32768).contains(&s.min_tokens)||s.max_entry_tokens<s.min_tokens||
            s.max_entry_tokens>32768||s.max_entry_tokens+SLACK as u64>=e.context_tokens as u64||
            !(1..=2048).contains(&s.max_entry_mib)||s.disk_reserve_mib<10240||
            s.max_total_mib<s.max_entry_mib||s.max_total_mib>1048576||s.disk_reserve_mib>1048576||
            !(1..=128).contains(&s.max_entries)||!(60..=31536000).contains(&s.ttl_seconds){
            return Err(invalid("invalid SSD hardware budget"))
        }
        if !(1..=8).contains(&self.gpu_queue.capacity)||!(100..=60000).contains(&self.gpu_queue.wait_ms){
            return Err(invalid("invalid bounded GPU queue"))
        }
        Ok(())
    }
    pub(crate) fn read(path:&Path)->Result<Self,Err>{
        let mut bytes=Vec::new();fs::File::open(path)?.take(65537).read_to_end(&mut bytes)?;
        if bytes.len()>65536{return Err(invalid("hardware profile exceeds 64 KiB"))}
        let p:Self=serde_json::from_slice(bytes.strip_prefix(&[239,187,191]).unwrap_or(&bytes))?;
        p.validate()?;Ok(p)
    }
    pub(crate) fn from_state(state:&Path)->Result<(Self,bool),Err>{
        match Self::read(&state.join("hardware-profile.json")){
            Ok(p)=>Ok((p,true)),
            Err(e) if e.downcast_ref::<io::Error>().is_some_and(|e|e.kind()==io::ErrorKind::NotFound)=>{
                let p=Self::default();p.validate()?;Ok((p,false))
            }
            Err(e)=>Err(e),
        }
    }
    pub(crate) fn fingerprint(&self)->Result<String,Err>{
        Ok(format!("{:x}",Sha256::digest(serde_json::to_vec(self)?)))
    }
    pub(crate) fn admit(&self,total_ram_mib:u64,free_ram_mib:u64,total_vram_mib:u64,free_vram_mib:u64,driver:u32,arch:&str)->Result<(),Err>{
        self.validate()?;
        let m=&self.minimum;
        if !matches!(arch,"7.5"|"8.0"|"8.6"|"8.9"|"12.0")||total_ram_mib<m.ram_total_mib||free_ram_mib<m.ram_free_mib||
            total_vram_mib<m.vram_total_mib||free_vram_mib<m.vram_free_mib||driver<m.driver_major{
            return Err(invalid("detected hardware does not meet selected profile"))
        }
        Ok(())
    }
    /// Only replace the exact existing typed arguments. No arbitrary extra
    /// flags, environment changes, experimental engine switching or paths.
    pub(crate) fn apply(&self,cfg:&mut Value)->Result<(),Err>{
        self.validate()?;
        let e=&self.engine;
        let a=cfg["args"].as_array_mut().ok_or_else(||invalid("invalid engine template"))?;
        for (flag,n) in [
            ("--max-context",e.context_tokens as u64),("--vram-reserve-mib",e.vram_reserve_mib),
            ("--ram-experts-mib",e.ram_experts_mib),("--prompt-cache",e.prompt_checkpoints as u64),
            ("--conversation-cache-mib",e.conversation_cache_mib),("--conversation-cache-slots",e.conversation_cache_slots as u64),
            ("--conversation-cache-min-tokens",e.conversation_cache_min_tokens as u64),
            ("--conversation-cache-min-free-mib",e.conversation_cache_min_free_mib)]{
            let mut matches=a.iter().enumerate().filter(|(_,v)|v.as_str().is_some_and(|s|s==flag||s.starts_with(&format!("{flag}="))));
            let (i,v)=matches.next().ok_or_else(||invalid("missing profiled engine argument"))?;
            if v!=flag||matches.next().is_some()||a.get(i+1).and_then(Value::as_str).and_then(|s|s.parse::<u64>().ok()).is_none(){
                return Err(invalid("ambiguous profiled engine argument"))
            }
            a[i+1]=json!(n.to_string());
        }
        cfg["idle_unload_s"]=json!(e.idle_unload_s);
        cfg["hardware_profile"]=json!({"id":self.id,"sha256":self.fingerprint()?});
        Ok(())
    }
    pub(crate) fn cache(&self,directory:&Path,secret:&str,fingerprint:&str)->Value{
        let s=&self.ssd_cache;
        json!({"directory":directory,"secret":secret,"fingerprint":fingerprint,"min_tokens":s.min_tokens,
            "max_entry_tokens":s.max_entry_tokens,"max_entry_bytes":s.max_entry_mib*MIB,
            "disk_reserve_bytes":s.disk_reserve_mib*MIB,"max_bytes":s.max_total_mib*MIB,
            "max_entries":s.max_entries,"ttl_seconds":s.ttl_seconds})
    }
}
// Use the same engine argument for host admission, token rendering, health
// metadata and IPC. A missing argument keeps the legacy 128K contract.
pub(crate) fn context(cfg:&Value)->Result<usize,Err>{
    let args:Vec<String>=serde_json::from_value(cfg["args"].clone())?;
    let n=number_arg(&args,"--max-context")?.unwrap_or(MAX_CONTEXT as u64);
    let n=usize::try_from(n)?;
    if !valid_context(n){return Err(invalid("unsupported engine context"))}
    Ok(n)
}
pub(crate) fn number_arg(args:&[String],key:&str)->Result<Option<u64>,Err>{
    let prefix=format!("{key}=");
    let mut found=None;
    for (i,arg) in args.iter().enumerate(){
        if arg.starts_with(&prefix){return Err(invalid("use separate engine argument values"))}
        if arg==key{
            let n=args.get(i+1).and_then(|x|x.parse::<u64>().ok()).ok_or_else(||invalid("invalid numeric engine argument"))?;
            if found.replace(n).is_some(){return Err(invalid("duplicate numeric engine argument"))}
        }
    }
    Ok(found)
}
pub(crate) fn idle(cfg:&Value)->Result<std::time::Duration,Err>{
    let n=if cfg["idle_unload_s"].is_null(){120}else{cfg["idle_unload_s"].as_u64().ok_or_else(||invalid("invalid idle timeout"))?};
    if !(30..=3600).contains(&n){return Err(invalid("idle timeout outside 30..3600 seconds"))}
    Ok(std::time::Duration::from_secs(n))
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn baseline_and_candidate_match_profile_contract(){
        let p=Profile::default();p.validate().unwrap();
        let q:Profile=serde_json::from_str(include_str!("../../release/hardware-profiles/rtx3070-8g-32g.json")).unwrap();
        assert_eq!(p,q);
        let mut c:Value=serde_json::from_str(include_str!("../../release/portable/config.template.json")).unwrap();
        let args=c["args"].clone();p.apply(&mut c).unwrap();assert_eq!(args,c["args"]);assert_eq!(context(&c).unwrap(),131072);
        let q:Profile=serde_json::from_str(include_str!("../../release/hardware-profiles/rtx3090-24g-64g.example.json")).unwrap();
        q.validate().unwrap();q.apply(&mut c).unwrap();assert_eq!(context(&c).unwrap(),q.engine.context_tokens);
        assert_eq!(idle(&c).unwrap().as_secs(),q.engine.idle_unload_s);
        assert_ne!(p.fingerprint().unwrap(),q.fingerprint().unwrap());
        assert!(p.admit(32000,15000,8192,7000,580,"8.6").is_ok());
        assert!(q.admit(32000,15000,8192,7000,580,"8.6").is_err());
        assert!(q.admit(64000,32000,24576,22000,580,"8.6").is_ok());
    }
    #[test]fn unsafe_profile_and_ambiguous_template_are_rejected(){
        let mut p=Profile::default();p.engine.context_tokens=8192;assert!(p.validate().is_err());
        p.ssd_cache.max_entry_tokens=4096;assert!(p.validate().is_ok());
        p.minimum.ram_free_mib=1024;assert!(p.validate().is_err());
        let mut p=Profile::default();p.engine.ram_experts_mib=14336;assert!(p.validate().is_err());
        let p=Profile::default();
        for a in [json!(["--max-context","8192","--max-context","131072"]),json!(["--max-context=8192"]),json!(["--max-context","0"]),json!(["--max-context"])]{
            assert!(context(&json!({"args":a})).is_err());
        }
        let mut c:Value=serde_json::from_str(include_str!("../../release/portable/config.template.json")).unwrap();
        c["args"].as_array_mut().unwrap().push(json!("--ram-experts-mib=1"));
        assert!(p.apply(&mut c).is_err());
        let mut v=serde_json::to_value(&p).unwrap();v["extra_args"]=json!(["--batch","8"]);assert!(serde_json::from_value::<Profile>(v).is_err());
    }
    #[test]fn profile_identity_and_limits_change_deterministically(){
        let p=Profile::default();
        for ctx in [8192,16384,32768,65536,131072]{
            let mut q=p.clone();q.engine.context_tokens=ctx;q.ssd_cache.max_entry_tokens=(ctx/2).min(32768) as u64;
            q.validate().unwrap();
            let mut c:Value=serde_json::from_str(include_str!("../../release/portable/config.template.json")).unwrap();q.apply(&mut c).unwrap();
            let args=c["args"].clone();q.apply(&mut c).unwrap();assert_eq!(c["args"],args);
            assert_eq!(context(&c).unwrap(),ctx);
            assert_eq!(q.fingerprint().unwrap(),q.clone().fingerprint().unwrap());
        }
    }
}
