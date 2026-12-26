//! Bounded persistent exact-prefix cache. Native engine validates token identity.
#[path = "cache_domain.rs"]
pub(crate) mod domain;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::VecDeque, fs, io, path::{Path, PathBuf}, time::{Duration, SystemTime}};

#[derive(Clone, Deserialize)]
pub struct Config {
    pub directory: PathBuf,
    pub secret: String,
    pub fingerprint: String,
    pub min_tokens: u64,
    pub max_entry_bytes: u64,
    pub disk_reserve_bytes: u64,
    pub max_bytes: u64,
    pub max_entries: usize,
    pub ttl_seconds: u64,
}
#[derive(Clone, Deserialize)]
struct Meta {
    fingerprint: String,
    tokens: u64,
    size: u64,
    token_digest: String,
    sha256: String,
}
#[derive(Clone)]
struct Entry { key: String, meta: Meta, updated: SystemTime }

#[derive(Clone, Debug, Serialize)]
pub struct Plan {
    pub request_id: String,
    pub restore: Vec<String>,
    pub save: Option<String>,
}
pub struct Store {
    cfg: Config,
    recent: VecDeque<String>,
}

fn hex64(s: &str) -> bool { s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) }
fn sha(v: &[u8]) -> String { format!("{:x}", Sha256::digest(v)) }
fn msg_text(m: &Value) -> bool {
    matches!(m["role"].as_str(), Some("system" | "developer" | "user" | "assistant"))
        && m.get("tool_calls").is_none_or(|x| x.is_null() || x.as_array().is_some_and(|a| a.is_empty()))
        && m.get("function_call").is_none_or(Value::is_null)
        && (m["content"].is_string() || m["content"].as_array().is_some_and(|a| a.iter().all(|p| p["type"] == "text" && p["text"].is_string())))
}
pub fn eligible(body: &Value) -> bool {
    !crate::native_options::direct(body)
        && body["messages"].as_array().is_some_and(|a| !a.is_empty() && a.iter().all(msg_text) && a.last().is_some_and(|m| m["role"]=="user"))
        && body.get("tools").is_none_or(|x| x.is_null() || x.as_array().is_some_and(|a| a.is_empty()))
        && body.get("functions").is_none_or(|x| x.is_null() || x.as_array().is_some_and(|a| a.is_empty()))
        && body.get("strata_pin").is_none_or(Value::is_null)
        && body.get("strata_prefix").is_none_or(Value::is_null)
        && body.get("strata_mcp").is_none_or(|x| x.is_null() || x==false)
        && body.get("tool_choice").is_none_or(|x| x.is_null() || x=="none")
        && body.get("function_call").is_none_or(Value::is_null)
        && body.get("n").is_none_or(|x| x.is_null() || x==1)
}
fn key(body: &Value, messages: &[Value], fingerprint: &str) -> String {
    // The native adapter independently verifies SHA256 of actual token IDs.
    // Keep template-affecting request options in the key; never persist raw text.
    let v=json!({
        "version":1,"fingerprint":fingerprint,"model":body["model"],
        "messages":messages,"template":body["chat_template_kwargs"],
        "reasoning":body["reasoning"],"effort":body["reasoning_effort"],
        "response_format":body["response_format"],"tools":body["tools"],
        "tool_choice":body["tool_choice"],"preserve_thinking":body["preserve_thinking"]
    });
    sha(&serde_json::to_vec(&v).expect("JSON values serialize"))
}

impl Store {
    pub fn open(cfg: Config) -> io::Result<Self> {
        if !hex64(&cfg.fingerprint) || cfg.secret.len()<32 || cfg.min_tokens<4096 || cfg.max_entry_bytes==0
            || cfg.max_entry_bytes>cfg.max_bytes || cfg.disk_reserve_bytes==0 || cfg.max_entries==0 || cfg.max_entries>128 || cfg.ttl_seconds==0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput,"invalid cache settings"));
        }
        fs::create_dir_all(&cfg.directory)?;
        if fs::symlink_metadata(&cfg.directory)?.file_type().is_symlink() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput,"cache path is a symlink"));
        }
        let store=Self{cfg,recent:VecDeque::new()};
        store.prune()?;
        Ok(store)
    }
    fn file(&self, key:&str, suffix:&str)->PathBuf { self.cfg.directory.join(format!("{key}{suffix}")) }
    fn plain_file(path:&Path)->bool { fs::symlink_metadata(path).is_ok_and(|m|m.is_file() && !m.file_type().is_symlink()) }
    fn remove_pair(&self,key:&str) {
        if !hex64(key) { return; }
        for ext in [".json",".bin",".pending",".json.tmp"] {
            let p=self.file(key,ext);
            if Self::plain_file(&p) { let _=fs::remove_file(p); }
        }
    }
    fn entries(&self)->io::Result<Vec<Entry>> {
        let now=SystemTime::now(); let mut out=Vec::new();
        for dir in fs::read_dir(&self.cfg.directory)? {
            let d=dir?;let p=d.path();
            if p.extension().and_then(|s|s.to_str())!=Some("json") || !Self::plain_file(&p) { continue; }
            let Some(k)=p.file_stem().and_then(|s|s.to_str()).filter(|s|hex64(s)) else {continue;};
            let raw=self.file(k,".bin");
            let result=(||->Option<Entry>{
                let stat=fs::metadata(&p).ok()?;
                if stat.len()>4096 || !Self::plain_file(&raw) { return None; }
                let m:Meta=serde_json::from_slice(&fs::read(&p).ok()?).ok()?;
                let updated=stat.modified().ok()?;
                if now.duration_since(updated).unwrap_or_default()>Duration::from_secs(self.cfg.ttl_seconds)
                    || m.fingerprint!=self.cfg.fingerprint || m.tokens<self.cfg.min_tokens
                    || m.size==0 || m.size>self.cfg.max_entry_bytes || fs::metadata(&raw).ok()?.len()!=m.size
                    || !hex64(&m.sha256) || !hex64(&m.token_digest) { return None; }
                Some(Entry{key:k.to_owned(),meta:m,updated})
            })();
            if let Some(e)=result { out.push(e); } else { self.remove_pair(k); }
        }
        // Recover only our own orphan snapshot/temp files after a crash.
        for dir in fs::read_dir(&self.cfg.directory)? {
            let d=dir?; let p=d.path(); let Some(name)=p.file_name().and_then(|s|s.to_str()) else {continue;};
            for ext in [".bin",".pending",".json.tmp"] {
                if let Some(k)=name.strip_suffix(ext).filter(|k|hex64(k)) {
                    if (ext!=".bin" || !out.iter().any(|e|e.key==k)) && Self::plain_file(&p) { let _=fs::remove_file(&p); }
                }
            }
        }
        out.sort_by_key(|e|e.updated);
        Ok(out)
    }
    fn prune(&self)->io::Result<Vec<Entry>> {
        let mut entries=self.entries()?;
        let mut bytes=entries.iter().map(|e|e.meta.size).sum::<u64>();
        while entries.len()>self.cfg.max_entries || bytes>self.cfg.max_bytes {
            let e=entries.remove(0);
            self.remove_pair(&e.key);
            if self.file(&e.key,".bin").exists(){return Err(io::Error::other("cache eviction failed"));}
            bytes=bytes.saturating_sub(e.meta.size);
        }
        Ok(entries)
    }
    fn reserve(&self, entries:&mut Vec<Entry>, preserve:&[String])->bool {
        let mut total=entries.iter().map(|e|e.meta.size).sum::<u64>();
        while total.saturating_add(self.cfg.max_entry_bytes)>self.cfg.max_bytes || entries.len()>=self.cfg.max_entries {
            let Some(pos)=entries.iter().position(|e|!preserve.contains(&e.key)) else{return false;};
            let e=entries.remove(pos); self.remove_pair(&e.key); total=total.saturating_sub(e.meta.size);
            if self.file(&e.key,".bin").exists() { return false; }
        }
        true
    }
    pub fn plan(&mut self, body:&Value, loaded:bool, request_id:&str)->io::Result<Option<(Plan,Value)>> {
        if !loaded { self.recent.clear(); }
        let mut entries=self.prune()?;
        if !eligible(body) { return Ok(None); }
        let ms=body["messages"].as_array().expect("eligible");
        let encoded=serde_json::to_vec(ms)?;
        // A cheap guard; native code checks the actual token count, not bytes.
        if encoded.len()<8192 { return Ok(None); }
        let current=key(body,ms,&self.cfg.fingerprint);
        let mut candidates=Vec::new();
        let mut longest_bytes=0usize;
        // No disk entries means no possible prefix hit. Stop once every entry has been found.
        for i in (1..=ms.len()).rev().filter(|i|ms[*i-1]["role"]=="user").take(64) {
            if candidates.len() == entries.len() { break; }
            let k=if i==ms.len(){current.clone()}else{key(body,&ms[..i],&self.cfg.fingerprint)};
            if entries.iter().any(|e|e.key==k) && !candidates.contains(&k) {
                if longest_bytes==0 {longest_bytes=serde_json::to_vec(&ms[..i])?.len();}
                candidates.push(k);
                if candidates.len()==8 { break; }
            }
        }
        // RAM tier wins for recently used histories; disk is used after unload or
        // when a conversation leaves the conservative recent working set.
        let restore:Vec<String>=if loaded && candidates.iter().any(|k|self.recent.contains(k)) {
            Vec::new()
        } else { candidates.clone() };
        let grew=longest_bytes==0 || encoded.len().saturating_sub(longest_bytes)>=8192;
        let save=if !grew || entries.iter().any(|e|e.key==current) || !self.reserve(&mut entries,&candidates) {None} else {Some(current)};
        if restore.is_empty() && save.is_none() { return Ok(None); }
        let p=Plan{request_id:request_id.into(),restore,save};
        let mut wire=serde_json::to_value(&p)?;
        wire["auth"]=Value::String(self.cfg.secret.clone());
        Ok(Some((p,wire)))
    }
    pub fn observe(&mut self, body:&Value, complete:bool) {
        if !complete || !eligible(body) || serde_json::to_vec(&body["messages"]).map_or(true,|v|v.len()<8192) {return;}
        let k=key(body,body["messages"].as_array().unwrap(),&self.cfg.fingerprint);
        self.recent.retain(|x|x!=&k);
        self.recent.push_back(k);
        while self.recent.len()>8 {self.recent.pop_front();}
    }
    pub fn reset_if_cold(&mut self,loaded:bool){if !loaded{self.recent.clear();}}
}
#[cfg(test)]
mod tests {
    use super::*;
    fn fixture()->(Store,PathBuf){
        let dir=std::env::temp_dir().join(format!("qwen-cache-test-{}",uuid::Uuid::new_v4()));
        let cfg=Config{directory:dir.clone(),secret:"s".repeat(64),fingerprint:"f".repeat(64),min_tokens:4096,max_entry_bytes:100,disk_reserve_bytes:1,max_bytes:200,max_entries:2,ttl_seconds:60};
        (Store::open(cfg).unwrap(),dir)
    }
    fn put(s:&Store,key:&str,age:u64,size:usize,fp:&str){
        let raw=s.file(key,".bin");fs::write(raw,vec![0u8;size]).unwrap();
        let meta=s.file(key,".json");
        fs::write(&meta,serde_json::to_vec(&json!({"fingerprint":fp,"tokens":4096,"size":size,"token_digest":"0".repeat(64),"sha256":"1".repeat(64)})).unwrap()).unwrap();
        fs::OpenOptions::new().write(true).open(meta).unwrap().set_modified(SystemTime::now()-Duration::from_secs(age)).unwrap();
    }
    #[test] fn lru_and_quota(){
        let (s,dir)=fixture();let fp=s.cfg.fingerprint.clone();
        put(&s,&"a".repeat(64),30,90,&fp);put(&s,&"b".repeat(64),20,90,&fp);put(&s,&"c".repeat(64),10,90,&fp);
        let mut entries=s.prune().unwrap();assert_eq!(entries.len(),2);assert!(!s.file(&"a".repeat(64),".bin").exists());
        assert!(s.reserve(&mut entries,&["c".repeat(64)]));assert_eq!(entries.len(),1);assert_eq!(entries[0].key,"c".repeat(64));
        assert!(!s.file(&"b".repeat(64),".bin").exists());fs::remove_dir_all(dir).unwrap();
    }
    #[test] fn expired_mismatched_and_orphan_cleanup(){
        let (s,dir)=fixture();let fp=s.cfg.fingerprint.clone();
        put(&s,&"a".repeat(64),120,90,&fp);put(&s,&"b".repeat(64),0,90,&"e".repeat(64));put(&s,&"c".repeat(64),0,90,&fp);
        fs::write(s.file(&"d".repeat(64),".pending"),b"orphan").unwrap();
        fs::write(s.file(&"c".repeat(64),".pending"),b"stale").unwrap();
        fs::write(dir.join("keep.txt"),b"unrelated").unwrap();
        let entries=s.prune().unwrap();assert_eq!(entries.len(),1);assert_eq!(entries[0].key,"c".repeat(64));
        assert!(!s.file(&"d".repeat(64),".pending").exists());assert!(!s.file(&"c".repeat(64),".pending").exists());
        assert_eq!(fs::read(dir.join("keep.txt")).unwrap(),b"unrelated");fs::remove_dir_all(dir).unwrap();
    }
    #[test] fn wrong_size_rejected(){
        let(s,dir)=fixture();let k="a".repeat(64);put(&s,&k,0,90,&s.cfg.fingerprint);
        fs::write(s.file(&k,".bin"),b"bad").unwrap();assert!(s.prune().unwrap().is_empty());assert!(!s.file(&k,".bin").exists());fs::remove_dir_all(dir).unwrap();
    }
    #[test] fn key_contract() {
        let a=json!({"model":"m","messages":[{"role":"user","content":"a"}],"reasoning_effort":"xhigh","temperature":0});
        let mut b=a.clone();b["temperature"]=json!(1);b["stream"]=json!(true);
        let k=|v:&Value|key(v,v["messages"].as_array().unwrap(),"fp");
        assert_eq!(k(&a),k(&b));
        b["messages"][0]["content"]=json!("b");assert_ne!(k(&a),k(&b));
        b=a.clone();b["response_format"]=json!({"type":"json_object"});assert_ne!(k(&a),k(&b));
    }
    #[test] fn tool_and_image_boundary() {
        let mut a=json!({"messages":[{"role":"user","content":"ok"}]});
        assert!(eligible(&a));
        a["tools"]=json!([{"type":"function"}]);assert!(!eligible(&a));
        a["tools"]=json!([]);a["messages"][0]["content"]=json!([{"type":"image_url"}]);assert!(!eligible(&a));
    }
    #[test] fn sparse_disk_index_preserves_long_history_plan(){
        let (mut s,dir)=fixture();
        let mut messages=Vec::new();
        for _ in 0..63 {
            messages.push(json!({"role":"user","content":"a".repeat(8192)}));
            messages.push(json!({"role":"assistant","content":"ok"}));
        }
        messages.push(json!({"role":"user","content":"last".repeat(2048)}));
        let body=json!({"model":"m","messages":messages});
        let ms=body["messages"].as_array().unwrap();
        let current=key(&body,ms,&s.cfg.fingerprint);
        let previous=key(&body,&ms[..ms.len()-2],&s.cfg.fingerprint);
        let (empty,_)=s.plan(&body,false,"empty").unwrap().unwrap();
        assert!(empty.restore.is_empty());assert_eq!(empty.save.as_deref(),Some(current.as_str()));
        put(&s,&previous,0,90,&s.cfg.fingerprint);
        let (partial,_)=s.plan(&body,false,"partial").unwrap().unwrap();
        assert_eq!(partial.restore,vec![previous.clone()]);assert_eq!(partial.save.as_deref(),Some(current.as_str()));
        put(&s,&current,0,90,&s.cfg.fingerprint);
        let (full,_)=s.plan(&body,false,"full").unwrap().unwrap();
        assert_eq!(full.restore,vec![current,previous]);assert!(full.save.is_none());
        fs::remove_dir_all(dir).unwrap();
    }
    #[test] fn prefix_key_is_stable() {
        let a=json!({"model":"m","messages":[{"role":"user","content":"a"}]});
        let mut b=a.clone();b["messages"].as_array_mut().unwrap().extend([json!({"role":"assistant","content":"b"}),json!({"role":"user","content":"c"})]);
        assert_eq!(key(&a,a["messages"].as_array().unwrap(),"fp"),key(&b,&b["messages"].as_array().unwrap()[..1],"fp"));
    }
    #[test] fn shared_domain_cache_is_not_authenticated_tenant_isolation() {
        // Synthetic metadata only; no model, actual snapshot restore or service
        // traffic. Untrusted request labels cannot create an auth boundary.
        let (mut s,dir)=fixture();
        let a=json!({"model":"m","user":"synthetic-a","messages":[{"role":"user","content":"a".repeat(9000)}]});
        let mut b=a.clone();b["user"]=json!("synthetic-b");b["metadata"]=json!({"session":"synthetic-b"});
        let k=key(&a,a["messages"].as_array().unwrap(),&s.cfg.fingerprint);
        put(&s,&k,0,90,&s.cfg.fingerprint);
        let (shared,_)=s.plan(&b,false,"synthetic-shared").unwrap().unwrap();
        assert_eq!(shared.restore,vec![k.clone()]);
        b["messages"][0]["content"]=json!("b".repeat(9000));
        let (distinct,_)=s.plan(&b,false,"synthetic-distinct").unwrap().unwrap();
        assert!(distinct.restore.is_empty());
        assert_ne!(distinct.save.as_deref(),Some(k.as_str()));
        fs::remove_dir_all(dir).unwrap();
    }
    #[test] fn authenticated_scopes_do_not_share_keys_or_snapshot_directories() {
        let (legacy,dir)=fixture();
        let (a,b)=domain::tests::identities();
        let mut sa=domain::open_store(&legacy.cfg,a).unwrap();
        let mut sb=domain::open_store(&legacy.cfg,b).unwrap();
        let prompt=json!({"model":"m","user":"untrusted-label","messages":[{"role":"user","content":"a".repeat(9000)}]});
        let ac=sa.get(&a).unwrap().cfg.clone();
        let bc=sb.get(&b).unwrap().cfg.clone();
        assert_ne!(ac.directory,bc.directory);
        assert_ne!(ac.fingerprint,bc.fingerprint);
        assert_ne!(ac.fingerprint,legacy.cfg.fingerprint);
        let ak=key(&prompt,prompt["messages"].as_array().unwrap(),&ac.fingerprint);
        let bk=key(&prompt,prompt["messages"].as_array().unwrap(),&bc.fingerprint);
        assert_ne!(ak,bk);
        put(sa.get(&a).unwrap(),&ak,0,90,&ac.fingerprint);
        assert!(sa.get_mut(&b).is_err());
        assert!(sb.get_mut(&a).is_err());
        let (p,_)=sa.get_mut(&a).unwrap().plan(&prompt,false,"a").unwrap().unwrap();
        assert_eq!(p.restore,vec![ak.clone()]);
        let (p,_)=sb.get_mut(&b).unwrap().plan(&prompt,false,"b").unwrap().unwrap();
        assert!(p.restore.is_empty());assert_eq!(p.save,Some(bk.clone()));
        // Even copying metadata and bytes to the destination's expected
        // key cannot admit a snapshot under a different fingerprint.
        let target=sb.get(&b).unwrap();
        for ext in [".json",".bin"] {
            fs::copy(sa.get(&a).unwrap().file(&ak,ext),target.file(&bk,ext)).unwrap();
        }
        let (p,_)=sb.get_mut(&b).unwrap().plan(&prompt,false,"b-copy").unwrap().unwrap();
        assert!(p.restore.is_empty());assert_eq!(p.save,Some(bk));
        assert!(sa.get(&a).unwrap().file(&ak,".bin").is_file());
        assert!(legacy.entries().unwrap().is_empty());
        fs::remove_dir_all(dir).unwrap();
    }
    #[test] fn scope_rejects_non_directory_without_touching_legacy_cache() {
        let (legacy,dir)=fixture();let (a,_)=domain::tests::identities();
        fs::write(dir.join("tenant-v1"),b"do not overwrite").unwrap();
        assert!(domain::open_store(&legacy.cfg,a).is_err());
        assert_eq!(fs::read(dir.join("tenant-v1")).unwrap(),b"do not overwrite");
        fs::remove_dir_all(dir).unwrap();
    }
}

