//! Opt-in authenticated cache trust domains. No public route or credential
//! issuance is installed by this module. Use only behind an authenticated,
//! protected transport; never treat body/user/session labels as principals.
use super::{hex64, sha, Config, Store};
use axum::http::{header::AUTHORIZATION, HeaderMap};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, fs, io::{self,Write}, path::{Path, PathBuf}};
use uuid::Uuid;

fn denied() -> io::Error { io::Error::new(io::ErrorKind::PermissionDenied, "cache domain denied") }
fn invalid() -> io::Error { io::Error::new(io::ErrorKind::InvalidInput, "invalid cache domain configuration") }

/// Minted only by the configured credential registry. No deserialization,
/// public constructor, or extraction from caller-supplied identifiers.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Principal(Uuid);

/// Server-side allowlist of SHA-256 digests of independently generated
/// 256-bit random capabilities encoded as 64 lowercase hex characters.
/// Never use passwords or predictable strings as production capabilities.
#[derive(Clone)]
pub(crate) struct Credentials { grants: HashMap<[u8; 32], Principal> }

impl Credentials {
    /// Explicit administrative denial of all access; never an auth fallback.
    #[cfg(test)]
    pub(crate) fn deny_all() -> Self { Self { grants:HashMap::new() } }
    pub(crate) fn new(entries: &[(String, String)]) -> io::Result<Self> {
        if entries.is_empty() || entries.len() > 128 { return Err(invalid()); }
        let mut grants = HashMap::with_capacity(entries.len());
        for (id, digest) in entries {
            let id = Uuid::parse_str(id).map_err(|_| invalid())?;
            if id.is_nil() || !hex64(digest) { return Err(invalid()); }
            let mut d = [0; 32];
            for (i, byte) in d.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&digest[2*i..2*i+2], 16).map_err(|_| invalid())?;
            }
            if grants.insert(d, Principal(id)).is_some() { return Err(invalid()); }
        }
        Ok(Self { grants })
    }

    pub(crate) fn authenticate(&self, headers: &HeaderMap) -> io::Result<Principal> {
        let all = headers.get_all(AUTHORIZATION);
        let mut values = all.iter();
        let token = values.next().and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer ")).filter(|s| hex64(s))
            .ok_or_else(denied)?;
        if values.next().is_some() { return Err(denied()); }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.grants.get(&digest).copied().ok_or_else(denied)
    }
}

/// No mutable access or transfer of a resource without a matching verified
/// principal. Switching owners requires destruction of the old resource and
/// fresh construction; no owner-switch or unbind API is exposed.
pub(crate) struct Owned<T> { owner: Principal, value: T }

impl<T> Owned<T> {
    fn new(owner: Principal, value: T) -> Self { Self { owner, value } }
    #[cfg(test)]
    pub(crate) fn get(&self, caller: &Principal) -> io::Result<&T> {
        if self.owner != *caller { return Err(denied()); }
        Ok(&self.value)
    }
    pub(crate) fn get_mut(&mut self, caller: &Principal) -> io::Result<&mut T> {
        if self.owner != *caller { return Err(denied()); }
        Ok(&mut self.value)
    }
}

fn directory(path: &Path, create: bool) -> io::Result<PathBuf> {
    if create {
        match fs::create_dir(path) {
            Ok(()) => {},
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {},
            Err(e) => return Err(e),
        }
    }
    let m = fs::symlink_metadata(path)?;
    if !m.is_dir() || m.file_type().is_symlink() { return Err(denied()); }
    #[cfg(windows)] {
        use std::os::windows::fs::MetadataExt;
        // Includes directory junctions and other reparse points, not just
        // the symbolic links recognized by file_type().is_symlink().
        if m.file_attributes() & 0x400 != 0 { return Err(denied()); }
    }
    fs::canonicalize(path)
}

/// Scope both the filesystem location and the existing content fingerprint.
/// The root must already exist and be controlled by the service account.
/// Directory quotas are per scope; aggregate capacity must be provisioned
/// externally before enabling this mode. Hostile local filesystem writers
/// and concurrent processes sharing one scoped directory are out of scope.
pub(crate) fn config(base: &Config, owner: &Principal, create: bool) -> io::Result<Config> {
    if !hex64(&base.fingerprint) { return Err(invalid()); }
    let root = directory(&base.directory, false)?;
    let tenant_root = directory(&root.join("tenant-v1"), create)?;
    if tenant_root.parent() != Some(root.as_path()) { return Err(denied()); }
    let mut h = Sha256::new();
    h.update(b"qwen-cache-principal-v1\0");
    h.update(owner.0.as_bytes());
    let namespace = format!("{:x}", h.finalize());
    let path = directory(&tenant_root.join(&namespace), create)?;
    if path.parent() != Some(tenant_root.as_path()) { return Err(denied()); }
    let mut cfg = base.clone();
    cfg.directory = path;
    cfg.fingerprint = sha(format!("qwen-cache-domain-v1\0{}\0{}", base.fingerprint, namespace).as_bytes());
    Ok(cfg)
}

pub(crate) fn open_store(base: &Config, owner: Principal) -> io::Result<Owned<Store>> {
    Ok(Owned::new(owner, Store::open(config(base, &owner, true)?)?))
}

/// Native instance and its persistent snapshot directory are inseparable.
/// A different principal must use a separately started process, never a
/// logical relabel of the current RAM, parked or pinned state.
struct NativeDomain {
    owner: Principal,
    engine: crate::native_engine::Engine,
    snapshots: crate::native_engine::Snapshots,
    usable: bool,
}

impl NativeDomain {
    fn start(base: &Config, max_tokens: usize, owner: Principal,
                        engine_config: &serde_json::Value) -> Result<Self, crate::progress::Err> {
        // No inherited pin files, automatic pin directory or shared
        // on-disk restore path at startup. Native snapshot restore must
        // go through this instance's private snapshot configuration.
        let args: Vec<String> = serde_json::from_value(engine_config["args"].clone())?;
        if args.iter().any(|v| {
            v.starts_with("--pinned-session") || v.starts_with("--pin-") ||
            v.starts_with("--conversation-spill") || v.starts_with("--restore") ||
            v.starts_with("--batch") || v.starts_with("--slots")
        }) { return Err(denied().into()); }
        let snapshots = crate::native_engine::Snapshots::for_domain(base, max_tokens, &owner)?;
        let engine = crate::native_engine::Engine::start_scoped(engine_config)?;
        Ok(Self { owner, engine, snapshots, usable: true })
    }
    fn check(&self, caller: &Principal) -> io::Result<()> {
        if self.owner != *caller || !self.usable { return Err(denied()); }
        Ok(())
    }
    fn retire(&mut self) -> Result<(), crate::progress::Err> {
        self.usable = false;
        self.engine.retire()
    }
    fn settle<T>(&mut self, result: Result<T, crate::progress::Err>) -> Result<T, crate::progress::Err> {
        if result.is_err() { self.retire()?; } else { self.usable = true; }
        result
    }
    fn gen(&mut self, caller: &Principal, ids: &[u32], max: u32,
                      keys: &str, turn: Option<usize>, cancel: &impl Fn()->bool,
                      event: impl FnMut(crate::native_engine::Event)->Result<(),crate::progress::Err>)
        -> Result<crate::native_engine::Done,crate::progress::Err> {
        self.check(caller)?;
        if keys.contains(['\r','\n','\0']) { return Err(denied().into()); }
        if cancel() { return Err(denied().into()); }
        self.usable = false; // poison before IPC, including an unwinding callback
        let r = self.engine.gen(ids,max,keys,turn,cancel,event);
        // Even a terminal response may have been cancelled or rejected by
        // the caller; never retain uncertain live state after an error.
        let r = if cancel() { Err(denied().into()) } else { r };
        self.settle(r)
    }
    fn restore(&mut self, caller: &Principal, ids: &[u32], key: &str,
                          cancel: &impl Fn()->bool,
                          event: impl FnMut(crate::native_engine::Event)->Result<(),crate::progress::Err>)
        -> Result<Option<serde_json::Value>,crate::progress::Err> {
        self.check(caller)?;
        if cancel() { return Err(denied().into()); }
        self.usable = false;
        let r = self.snapshots.restore(&mut self.engine,ids,key,cancel,event);
        let r = if cancel() { Err(denied().into()) } else { r };
        self.settle(r)
    }
    fn save(&mut self, caller: &Principal, ids: &[u32], key: &str,
                       cancel: &impl Fn()->bool,
                       event: impl FnMut(crate::native_engine::Event)->Result<(),crate::progress::Err>)
        -> Result<Option<serde_json::Value>,crate::progress::Err> {
        self.check(caller)?;
        if ids.is_empty() { return Err(invalid().into()); }
        if cancel() { return Err(denied().into()); }
        self.usable = false;
        let r = self.snapshots.save(&mut self.engine,ids,key,cancel,event);
        let r = if cancel() { Err(denied().into()) } else { r };
        self.settle(r)
    }
}

/// One active owner. The surrounding service must hold its existing GPU
/// admission gate throughout a call, including process retirement/start.
/// Startup/retirement failures latch until an explicit service recovery.
/// No authority is taken from a cached Principal supplied by a client.
pub(crate) struct DomainRuntime {
    credentials: Credentials,
    base: Config,
    engine_config: serde_json::Value,
    max_tokens: usize,
    context: usize,
    budget: DiskBudget,
    active: Option<NativeDomain>,
    faulted: bool,
    lease: RootLease,
}
impl DomainRuntime {
    pub(crate) fn new(credentials: Credentials, base: Config, max_tokens: usize,
                      engine_config: serde_json::Value, max_total_bytes: u64,
                      max_total_entries: usize) -> io::Result<Self> {
        let lease=RootLease::acquire(&base.directory)?;
        let budget=DiskBudget::new(&base,max_total_bytes,max_total_entries)?;
        let context=crate::hardware_profile::context(&engine_config).map_err(|_|invalid())?;
        if !(4096..=32768).contains(&max_tokens)||base.min_tokens>max_tokens as u64||max_tokens+crate::native_engine::SLACK>=context{return Err(invalid());}
        Ok(Self{credentials,base,engine_config,max_tokens,context,budget,active:None,faulted:false,lease})
    }
    pub(crate) fn retire(&mut self) -> Result<(), crate::progress::Err> {
        if let Some(active)=self.active.as_mut(){
            if let Err(e)=active.retire(){self.faulted=true;return Err(e);}
        }
        self.active=None;
        Ok(())
    }
    fn activate(&mut self, headers:&HeaderMap, cancel:&impl Fn()->bool)
        -> Result<Principal,crate::progress::Err> {
        let owner=self.credentials.authenticate(headers)?;
        if self.faulted || cancel(){return Err(denied().into());}
        if self.active.as_ref().is_some_and(|e|e.owner==owner&&e.usable){return Ok(owner);}
        self.retire()?;
        if cancel(){return Err(denied().into());}
        match NativeDomain::start(&self.base,self.max_tokens,owner,&self.engine_config){
            Ok(e)=>self.active=Some(e),
            Err(e)=>{self.faulted=true;return Err(e);}
        }
        if cancel(){self.retire()?;return Err(denied().into());}
        Ok(owner)
    }
    pub(crate) fn loaded(&self)->bool{
        // Control-plane safety is conservative: an unconfirmed startup
        // or retirement must never be advertised as a drained GPU.
        self.active.is_some()||self.faulted
    }
    /// Trusted adapter recovery. Never expose this as an unauthenticated
    /// user endpoint; a different owner cannot retire the active process.
    pub(crate) fn retire_owner(&mut self, headers:&HeaderMap)->Result<(),crate::progress::Err>{
        let owner=self.credentials.authenticate(headers)?;
        if self.active.as_ref().is_some_and(|e|e.owner==owner){self.retire()?;}
        Ok(())
    }
    /// Apply a server-created plan in the same serialized owner scope.
    /// Caller-supplied snapshot keys never cross the HTTP boundary.
    pub(crate) fn cache_prompt(&mut self,headers:&HeaderMap,body:&serde_json::Value,
        request_id:&str,ids:&[u32],cancel:&impl Fn()->bool,
        mut event:impl FnMut(crate::native_engine::Event)->Result<(),crate::progress::Err>)
        ->Result<Option<serde_json::Value>,crate::progress::Err>{
        let owner=self.credentials.authenticate(headers)?;
        if self.faulted||cancel()||ids.is_empty(){return Err(denied().into());}
        if self.active.as_ref().filter(|e|e.owner==owner&&e.usable)
            .and_then(|e|e.engine.longer_warm_prefix(ids,self.max_tokens)).is_some(){
            return Ok(None);
        }
        let Some(plan)=self.plan(headers,body,request_id)? else{return Ok(None)};
        for key in &plan.restore{
            if let Some(v)=self.restore(headers,ids,key,cancel,&mut event)?{return Ok(Some(v));}
        }
        if let Some(key)=plan.save.as_ref(){return self.save(headers,ids,key,cancel,event);}
        Ok(None)
    }
    /// Registry replacement is atomic and drains prior active state. A bad
    /// replacement must be rejected by Credentials::new before this call.
    #[cfg(test)]
    pub(crate) fn replace_credentials(&mut self, credentials:Credentials)
        -> Result<(),crate::progress::Err>{
        if self.faulted{return Err(denied().into());}
        self.retire()?;
        self.credentials=credentials;
        Ok(())
    }
    /// Plan only inside the freshly authenticated scope. Do not return the
    /// legacy shared service secret. Disk is conservatively considered cold:
    /// its real residency remains an engine observation, not a promise.
    pub(crate) fn plan(&mut self, headers:&HeaderMap, body:&serde_json::Value, request_id:&str)
        -> io::Result<Option<super::Plan>> {
        let owner=self.credentials.authenticate(headers)?;
        if self.faulted{return Err(denied());}
        // A caught panic can leave a save running in the child. Confirm
        // retirement before scanning or pruning that child's cache files.
        if self.active.as_ref().is_some_and(|e|!e.usable){
            self.retire().map_err(|_|io::Error::other("native retirement unconfirmed"))?;
        }
        self.budget.check(&self.base)?;
        let mut store=open_store(&self.base,owner)?;
        let Some((mut p,_))=store.get_mut(&owner)?.plan(body,false,request_id)? else{return Ok(None)};
        if let Some(key)=p.save.as_ref(){
            if !self.budget.admit(&self.base,&owner,key)?{p.save=None;}
        }
        Ok((!p.restore.is_empty()||p.save.is_some()).then_some(p))
    }
    pub(crate) fn gen(&mut self, headers:&HeaderMap, ids:&[u32], max:u32, keys:&str,
                      turn:Option<usize>,cancel:&impl Fn()->bool,
                      event:impl FnMut(crate::native_engine::Event)->Result<(),crate::progress::Err>)
        -> Result<crate::native_engine::Done,crate::progress::Err>{
        if ids.is_empty()||ids.len().checked_add(max as usize).and_then(|n|n.checked_add(crate::native_engine::SLACK)).is_none_or(|n|n>self.context)||
           ids.iter().any(|&id|id>=248320)||keys.contains(['\r','\n','\0'])||turn.is_some_and(|p|p>=ids.len()){return Err(invalid().into());}
        let owner=self.activate(headers,cancel)?;
        let r=self.active.as_mut().unwrap().gen(&owner,ids,max,keys,turn,cancel,event);
        if self.active.as_ref().is_some_and(|e|!e.usable){self.retire()?;}
        r
    }
    pub(crate) fn restore(&mut self, headers:&HeaderMap, ids:&[u32], key:&str,
                          cancel:&impl Fn()->bool,
                          event:impl FnMut(crate::native_engine::Event)->Result<(),crate::progress::Err>)
        -> Result<Option<serde_json::Value>,crate::progress::Err>{
        if ids.is_empty()||!hex64(key){return Err(invalid().into());}
        let owner=self.activate(headers,cancel)?;
        let r=self.active.as_mut().unwrap().restore(&owner,ids,key,cancel,event);
        if self.active.as_ref().is_some_and(|e|!e.usable){self.retire()?;}
        r
    }
    pub(crate) fn save(&mut self, headers:&HeaderMap, ids:&[u32], key:&str,
                       cancel:&impl Fn()->bool,
                       event:impl FnMut(crate::native_engine::Event)->Result<(),crate::progress::Err>)
        -> Result<Option<serde_json::Value>,crate::progress::Err>{
        let owner=self.credentials.authenticate(headers)?;
        if self.faulted||cancel()||!hex64(key)||ids.is_empty(){return Err(denied().into());}
        if self.active.as_ref().is_some_and(|e|!e.usable){self.retire()?;}
        // Reserve before switching/starting an engine; a full cache must
        // not disrupt the active owner's warm context.
        if !self.budget.admit(&self.base,&owner,key)?{return Ok(None);}
        let owner=self.activate(headers,cancel)?;
        let r=self.active.as_mut().unwrap().save(&owner,ids,key,cancel,event);
        if self.active.as_ref().is_some_and(|e|!e.usable){self.retire()?;}
        if self.budget.check(&self.base).is_err(){
            self.faulted=true;self.retire()?;
            return Err(invalid().into());
        }
        r
    }
}
impl Drop for DomainRuntime {
    fn drop(&mut self){
        if self.retire().is_err()||self.faulted{self.lease.retain=true;}
    }
}

/// Cross-process cooperative writer admission. A crash or an unconfirmed
/// child exit leaves a marker for explicit operator recovery, not a TTL.
/// The trusted root is not writable by unrelated local principals.
struct RootLease { path:PathBuf, token:String, retain:bool }
impl RootLease {
    fn acquire(root:&Path)->io::Result<Self>{
        let root=directory(root,false)?;
        let path=root.join(".tenant-v1.writer");
        let token=Uuid::new_v4().simple().to_string();
        let mut file=fs::OpenOptions::new().write(true).create_new(true).open(&path)?;
        let lease=Self{path,token,retain:false};
        if let Err(e)=file.write_all(lease.token.as_bytes()).and_then(|_|file.sync_all()){
            // Uncertain marker ownership: leave it rather than deleting
            // a possibly replaced or partially written marker.
            let mut lease=lease;lease.retain=true;
            return Err(e);
        }
        Ok(lease)
    }
}
impl Drop for RootLease {
    fn drop(&mut self){
        if !self.retain&&fs::read_to_string(&self.path).is_ok_and(|s|s==self.token){
            let _=fs::remove_file(&self.path);
        }
    }
}

/// Conservative aggregate admission over the actual tenant files, including
/// old/revoked scopes and temporary files. No automatic cross-owner eviction.
/// Counts logical file lengths, not filesystem allocation or temporary spill.
/// Requires exclusive service ownership of the root and serialized writes.
struct DiskBudget { bytes:u64, entries:usize }
#[derive(Default)]
struct Usage { bytes:u64, entries:usize }
impl DiskBudget {
    fn new(base:&Config,bytes:u64,entries:usize)->io::Result<Self>{
        if bytes==0||entries==0||!hex64(&base.fingerprint)||base.secret.len()<32||base.min_tokens<4096||
           base.max_entry_bytes==0||base.max_entry_bytes>2*1024*1024*1024||base.max_entries==0||base.max_entries>128||
           base.max_entry_bytes.checked_add(4096).is_none_or(|n|n>base.max_bytes||n>bytes)||
           base.disk_reserve_bytes==0||base.ttl_seconds==0{return Err(invalid());}
        let b=Self{bytes,entries};b.check(base)?;Ok(b)
    }
    fn usage(base:&Config,owner:Option<&Principal>)->io::Result<Usage>{
        let root=directory(&base.directory,false)?;
        let scopes=root.join("tenant-v1");
        let scopes=match directory(&scopes,false){
            Ok(v)=>v,Err(e) if e.kind()==io::ErrorKind::NotFound=>return Ok(Usage::default()),
            Err(e)=>return Err(e),
        };
        let only=owner.map(|o|config(base,o,false)).transpose();
        let only=match only{
            Ok(v)=>v.map(|c|c.directory),
            Err(e) if e.kind()==io::ErrorKind::NotFound=>return Ok(Usage::default()),
            Err(e)=>return Err(e),
        };
        let mut usage=Usage::default();
        for d in fs::read_dir(&scopes)?{
            let d=d?;
            if !d.file_name().to_str().is_some_and(hex64){return Err(denied());}
            let dir=directory(&d.path(),false)?;
            if dir.parent()!=Some(scopes.as_path()){return Err(denied());}
            if only.as_ref().is_some_and(|p|p!=&dir){continue;}
            for f in fs::read_dir(dir)?{
                let f=f?;let m=fs::symlink_metadata(f.path())?;
                if !m.is_file()||m.file_type().is_symlink(){return Err(denied());}
                #[cfg(windows)] {
                    use std::os::windows::fs::MetadataExt;
                    if m.file_attributes()&0x400!=0{return Err(denied());}
                }
                let name=f.file_name();let name=name.to_str().ok_or_else(denied)?;
                let ext=[".bin",".json",".pending",".json.tmp"].into_iter()
                    .find(|ext|name.strip_suffix(ext).is_some_and(hex64)).ok_or_else(denied)?;
                usage.bytes=usage.bytes.checked_add(m.len()).ok_or_else(invalid)?;
                if ext==".bin"||ext==".pending"{usage.entries=usage.entries.checked_add(1).ok_or_else(invalid)?;}
            }
        }
        Ok(usage)
    }
    fn check(&self,base:&Config)->io::Result<()>{
        let u=Self::usage(base,None)?;
        if u.bytes>self.bytes||u.entries>self.entries{return Err(invalid());}Ok(())
    }
    fn admit(&self,base:&Config,owner:&Principal,key:&str)->io::Result<bool>{
        if !hex64(key){return Err(denied());}
        let all=Self::usage(base,None)?;
        let own=Self::usage(base,Some(owner))?;
        // Snapshot metadata is bounded to 4096 bytes by the planner.
        // Reserve one complete new entry including its metadata.
        let add=base.max_entry_bytes.checked_add(4096).ok_or_else(invalid)?;
        Ok(all.bytes.checked_add(add).is_some_and(|v|v<=self.bytes)&&
           own.bytes.checked_add(add).is_some_and(|v|v<=base.max_bytes)&&
           all.entries<self.entries&&own.entries<base.max_entries)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    struct TempRoot(PathBuf);
    impl TempRoot {
        fn new()->Self{
            let root=std::env::temp_dir().join(format!("qwen-domain-lab-{}",Uuid::new_v4()));
            fs::create_dir(&root).unwrap();Self(root)
        }
        fn config(&self)->Config{
            Config{directory:self.0.clone(),secret:"s".repeat(64),fingerprint:"f".repeat(64),
                min_tokens:4096,max_entry_bytes:1048576,disk_reserve_bytes:1,
                max_bytes:3*1048576,max_entries:2,ttl_seconds:60}
        }
        fn engine_config(&self)->serde_json::Value{
            serde_json::json!({"exe":std::env::var("QWEN_TEST_NATIVE_DOMAIN_STUB").expect("build the synthetic fixture"),
                "cwd":self.0,"log":self.0.join("native.log"),"args":[]})
        }
    }
    impl Drop for TempRoot{fn drop(&mut self){let _=fs::remove_dir_all(&self.0);}}
    fn credentials()->Credentials{
        Credentials::new(&[
            ("00000000-0000-4000-8000-000000000001".into(),sha("1".repeat(64).as_bytes())),
            ("00000000-0000-4000-8000-000000000002".into(),sha("2".repeat(64).as_bytes())),
        ]).unwrap()
    }
    pub(crate) fn identities() -> (Principal, Principal) {
        // Public deterministic fixtures, never installed credentials.
        let a = "1".repeat(64); let b = "2".repeat(64);
        let registry = Credentials::new(&[
            ("00000000-0000-4000-8000-000000000001".into(), sha(a.as_bytes())),
            ("00000000-0000-4000-8000-000000000002".into(), sha(b.as_bytes())),
        ]).unwrap();
        (registry.authenticate(&headers(&a)).unwrap(), registry.authenticate(&headers(&b)).unwrap())
    }
    fn headers(token: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {token}")).unwrap());
        h
    }
    #[test]
    fn authentication_is_not_a_user_label() {
        let a = "1".repeat(64);
        let id = "00000000-0000-4000-8000-000000000001".to_owned();
        let digest = sha(a.as_bytes());
        let registry = Credentials::new(&[(id.clone(), digest.clone())]).unwrap();
        let p = registry.authenticate(&headers(&a)).unwrap();
        let mut forged = HeaderMap::new();
        forged.insert("X-Qwen-User-Id", HeaderValue::from_str(&id).unwrap());
        assert!(registry.authenticate(&forged).is_err());
        for token in ["", "wrong", &"2".repeat(64), &digest, &"A".repeat(64)] {
            assert!(registry.authenticate(&headers(token)).is_err());
        }
        let mut duplicate = headers(&a);
        duplicate.append(AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {a}")).unwrap());
        assert!(registry.authenticate(&duplicate).is_err());
        let mut labels = headers(&a);
        labels.insert("X-Qwen-User-Id", HeaderValue::from_static("some-other-user"));
        assert!(registry.authenticate(&labels).unwrap() == p);
        assert!(Credentials::new(&[]).is_err());
        assert!(Credentials::new(&[(id.clone(), digest.clone()), (id, digest)]).is_err());
    }
    #[test]
    fn resource_cannot_be_rebound_or_accessed_by_foreign_principal() {
        let (a,b) = identities();
        struct EngineState(Arc<AtomicUsize>, Vec<u32>);
        impl Drop for EngineState { fn drop(&mut self) { self.0.fetch_add(1, Ordering::SeqCst); } }
        let drops = Arc::new(AtomicUsize::new(0));
        let mut live = Owned::new(a, EngineState(drops.clone(), vec![1,2,3]));
        assert!(live.get(&b).is_err());
        assert!(live.get_mut(&b).is_err());
        live.get_mut(&a).unwrap().1.push(4);
        assert_eq!(live.get(&a).unwrap().1, vec![1,2,3,4]);
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        drop(live);
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        let fresh = Owned::new(b, EngineState(drops.clone(), vec![]));
        assert!(fresh.get(&b).unwrap().1.is_empty());
        assert!(fresh.get(&a).is_err());
    }
    #[test]
    #[ignore = "requires the explicitly built synthetic native protocol fixture"]
    fn scoped_native_process_and_snapshot_roundtrip() {
        let exe=std::env::var("QWEN_TEST_NATIVE_DOMAIN_STUB").expect("build the synthetic protocol fixture first");
        let root=std::env::temp_dir().join(format!("qwen-domain-wire-{}",Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {fn drop(&mut self){let _=fs::remove_dir_all(&self.0);}}
        let _cleanup=Cleanup(root.clone());
        let base=Config{directory:root.clone(),secret:"s".repeat(64),fingerprint:"f".repeat(64),
            min_tokens:4096,max_entry_bytes:1048576,disk_reserve_bytes:1,max_bytes:2097152,max_entries:2,ttl_seconds:60};
        let (a,b)=identities();
        let configuration=|name:&str|serde_json::json!({"exe":exe,"cwd":root,"log":root.join(name),"args":[]});
        // Startup rejects a shared pin path before starting a process.
        let mut bad=configuration("forbidden.log");bad["args"]=serde_json::json!(["--pin-dir","ignored"]);
        assert!(NativeDomain::start(&base,8192,a,&bad).is_err());
        assert!(!root.join("forbidden.log").exists());
        let mut first=NativeDomain::start(&base,8192,a,&configuration("a.log")).unwrap();
        let mut second=NativeDomain::start(&base,8192,b,&configuration("b.log")).unwrap();
        let ids=vec![7u32;4097];
        let ka="a".repeat(64);let kb="b".repeat(64);
        let cancel=||false;
        let mut observed=Vec::new();
        let d=first.gen(&a,&ids,1,"",None,&cancel,|e|{
            if let crate::native_engine::Event::Token(t)=e{observed.push(t);}Ok(())
        }).unwrap();
        assert_eq!((d.reused,d.generated),(0,1));assert_eq!(observed,[42]);
        assert!(first.gen(&b,&ids,1,"",None,&cancel,|_|Ok(())).is_err());
        assert!(first.restore(&b,&ids,&ka,&cancel,|_|Ok(())).is_err());
        assert!(first.save(&b,&ids,&ka,&cancel,|_|Ok(())).is_err());
        assert_eq!(first.gen(&a,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,4096);
        // Same content under a separately authenticated owner starts cold.
        assert_eq!(second.gen(&b,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,0);
        let saved=first.save(&a,&ids,&ka,&cancel,|_|Ok(())).unwrap().expect("snapshot host capacity required");
        assert_eq!(saved["action"],"saved");assert_eq!(saved["tokens"],4096);
        assert!(second.restore(&b,&ids,&ka,&cancel,|_|Ok(())).unwrap().is_none());
        let ca=config(&base,&a,false).unwrap();let cb=config(&base,&b,false).unwrap();
        for ext in [".bin",".json"]{
            fs::copy(ca.directory.join(format!("{ka}{ext}")),cb.directory.join(format!("{kb}{ext}"))).unwrap();
        }
        assert!(second.restore(&b,&ids,&kb,&cancel,|_|Ok(())).unwrap().is_none());
        // Actual snapshot adapter restores within the owning scope.
        let restored=first.restore(&a,&ids,&ka,&cancel,|_|Ok(())).unwrap().unwrap();
        assert_eq!(restored["action"],"restored");assert_eq!(restored["tokens"],4096);
        assert_eq!(first.gen(&a,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,4096);
        drop(first);drop(second);
        assert!(ca.directory.join(format!("{ka}.bin")).is_file());
        println!("synthetic native domain: two owners, two child processes, foreign operations denied, same-owner save/restore, copied snapshot rejected");
    }
    #[test]
    fn aggregate_budget_counts_revoked_scopes_and_pending_files(){
        let root=TempRoot::new();let base=root.config();let(a,b)=identities();
        let ca=config(&base,&a,true).unwrap();
        let cb=config(&base,&b,true).unwrap();
        let key="a".repeat(64);
        let budget=DiskBudget::new(&base,2*1048576,2).unwrap();
        assert!(budget.admit(&base,&a,&key).unwrap());
        fs::write(ca.directory.join(format!("{key}.bin")),vec![0u8;1048576]).unwrap();
        fs::write(ca.directory.join(format!("{key}.json")),vec![0u8;100]).unwrap();
        // A's old disk data counts even if only B is now registered.
        assert!(!budget.admit(&base,&b,&key).unwrap());
        fs::remove_file(ca.directory.join(format!("{key}.bin"))).unwrap();
        assert!(budget.admit(&base,&b,&key).unwrap());
        fs::write(ca.directory.join(format!("{key}.pending")),b"pending").unwrap();
        fs::write(cb.directory.join(format!("{key}.bin")),b"published").unwrap();
        assert_eq!(DiskBudget::usage(&base,None).unwrap().entries,2);
        assert!(!budget.admit(&base,&b,&key).unwrap());
        fs::write(cb.directory.join("foreign-file"),b"unrelated").unwrap();
        assert!(budget.check(&base).is_err());
        assert_eq!(fs::read(cb.directory.join("foreign-file")).unwrap(),b"unrelated");
    }
    #[test]
    fn writer_lease_never_steals_or_expires(){
        let root=TempRoot::new();
        let marker=root.0.join(".tenant-v1.writer");
        let mut lease=RootLease::acquire(&root.0).unwrap();
        assert!(RootLease::acquire(&root.0).is_err());
        lease.retain=true;drop(lease);
        assert!(marker.is_file());
        assert!(RootLease::acquire(&root.0).is_err());
        // This is our temporary test root, not an operational lease.
        fs::remove_file(&marker).unwrap();
        let lease=RootLease::acquire(&root.0).unwrap();drop(lease);
        assert!(!marker.exists());
        let lease=RootLease::acquire(&root.0).unwrap();
        fs::write(&marker,b"replacement").unwrap();drop(lease);
        assert_eq!(fs::read(&marker).unwrap(),b"replacement");
    }
    #[test]
    #[ignore = "requires the explicitly built synthetic native protocol fixture"]
    fn domain_runtime_switch_cancel_revoke_and_quota(){
        let root=TempRoot::new();let base=root.config();let(a,b)=identities();
        let ha=headers(&"1".repeat(64));let hb=headers(&"2".repeat(64));let wrong=headers(&"3".repeat(64));
        let conf=root.engine_config();let cancel=||false;
        let ids=vec![7u32;4097];let ka="a".repeat(64);let kb="b".repeat(64);
        let mut rt=DomainRuntime::new(credentials(),base.clone(),8192,conf.clone(),3*1048576,1).unwrap();
        assert!(DomainRuntime::new(credentials(),base.clone(),8192,conf,3*1048576,1).is_err());
        assert!(rt.gen(&wrong,&ids,1,"",None,&cancel,|_|Ok(())).is_err());
        assert!(rt.active.is_none());assert!(!root.0.join("native.log").exists());
        assert_eq!(rt.gen(&ha,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,0);
        let first_pid=rt.active.as_ref().unwrap().engine.pid();
        assert_eq!(rt.gen(&ha,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,4096);
        assert_eq!(rt.active.as_ref().unwrap().engine.pid(),first_pid);
        assert!(rt.save(&ha,&ids,&ka,&cancel,|_|Ok(())).unwrap().is_some());
        assert_eq!(rt.gen(&hb,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,0);
        let second_pid=rt.active.as_ref().unwrap().engine.pid();
        assert_ne!(first_pid,second_pid);assert!(rt.active.as_ref().unwrap().owner==b);
        assert!(rt.restore(&hb,&ids,&ka,&cancel,|_|Ok(())).unwrap().is_none());
        assert!(rt.save(&ha,&ids,&kb,&cancel,|_|Ok(())).unwrap().is_none());
        assert_eq!(rt.active.as_ref().unwrap().engine.pid(),second_pid);
        assert_eq!(rt.gen(&hb,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,4096);
        // An admission-time cancellation must not evict a warm owner.
        assert!(rt.gen(&ha,&ids,1,"",None,&||true,|_|Ok(())).is_err());
        assert_eq!(rt.active.as_ref().unwrap().engine.pid(),second_pid);
        // An in-flight cancellation retires uncertain wire/model state.
        let flag=std::cell::Cell::new(false);
        assert!(rt.gen(&hb,&ids,1,"",None,&||flag.get(),|_|{flag.set(true);Ok(())}).is_err());
        assert!(rt.active.is_none());assert!(!rt.faulted);
        assert_eq!(rt.gen(&hb,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,0);
        // An explicit event consumer failure also discards the process.
        assert!(rt.gen(&hb,&ids,1,"",None,&cancel,|_|Err(io::Error::other("synthetic callback failure").into())).is_err());
        assert!(rt.active.is_none());
        assert_eq!(rt.gen(&hb,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,0);
        let panic=std::panic::catch_unwind(std::panic::AssertUnwindSafe(||{
            let _=rt.gen(&hb,&ids,1,"",None,&cancel,|_|panic!("synthetic consumer panic"));
        }));
        assert!(panic.is_err());assert!(!rt.active.as_ref().unwrap().usable);
        let after_panic=serde_json::json!({"model":"m","messages":[{"role":"user","content":"x".repeat(10000)}]});
        assert!(rt.plan(&hb,&after_panic,"synthetic").unwrap().is_none());
        assert!(rt.active.is_none());
        assert_eq!(rt.gen(&hb,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,0);
        // Same-owner restore remains possible after switching and failures.
        assert!(rt.restore(&ha,&ids,&ka,&cancel,|_|Ok(())).unwrap().is_some());
        assert!(rt.active.as_ref().unwrap().owner==a);
        assert_eq!(rt.gen(&ha,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,4096);
        let prompt=serde_json::json!({"model":"m","messages":[{"role":"user","content":"x".repeat(10000)}]});
        // Aggregate quota is full: planning cannot grant a new save.
        assert!(rt.plan(&hb,&prompt,"synthetic").unwrap().is_none());
        assert!(rt.plan(&wrong,&prompt,"synthetic").is_err());
        // Atomic replacement drains A; its old capability cannot activate.
        let replacement=Credentials::new(&[("00000000-0000-4000-8000-000000000002".into(),sha("2".repeat(64).as_bytes()))]).unwrap();
        rt.replace_credentials(replacement).unwrap();
        assert!(rt.active.is_none());
        assert!(rt.gen(&ha,&ids,1,"",None,&cancel,|_|Ok(())).is_err());
        assert!(rt.active.is_none());
        assert_eq!(rt.gen(&hb,&ids,1,"",None,&cancel,|_|Ok(())).unwrap().reused,0);
        rt.replace_credentials(Credentials::deny_all()).unwrap();
        assert!(rt.active.is_none());assert!(rt.gen(&hb,&ids,1,"",None,&cancel,|_|Ok(())).is_err());
        drop(rt);
        assert!(!root.0.join(".tenant-v1.writer").exists());
        assert!(config(&base,&a,false).unwrap().directory.join(format!("{ka}.bin")).is_file());
        println!("synthetic domain runtime: serial owner switch, warm/cold separation, quota refusal, cancel and callback recovery, revoked credentials, writer lease");
    }
    #[test]
    #[ignore = "requires the explicitly built synthetic native protocol fixture"]
    fn confirmed_retirement_and_fault_latch(){
        let root=TempRoot::new();let base=root.config();let(a,_)=identities();
        let mut native=NativeDomain::start(&base,8192,a,&root.engine_config()).unwrap();
        assert!(!native.engine.exited().unwrap());
        native.retire().unwrap();assert!(native.engine.exited().unwrap());
        native.retire().unwrap();assert!(native.engine.exited().unwrap());
        assert!(native.gen(&a,&[7],1,"",None,&||false,|_|Ok(())).is_err());
        drop(native);
        let mut conf=root.engine_config();
        conf["exe"]=serde_json::json!(root.0.join("nonexistent-engine.exe"));
        let mut rt=DomainRuntime::new(credentials(),base,8192,conf,3*1048576,2).unwrap();
        let ha=headers(&"1".repeat(64));let hb=headers(&"2".repeat(64));
        assert!(rt.gen(&ha,&[7],1,"",None,&||false,|_|Ok(())).is_err());
        assert!(rt.faulted);assert!(rt.active.is_none());
        assert!(rt.gen(&hb,&[7],1,"",None,&||false,|_|Ok(())).is_err());
        assert!(rt.replace_credentials(credentials()).is_err());
        drop(rt);assert!(root.0.join(".tenant-v1.writer").is_file());
        assert!(RootLease::acquire(&root.0).is_err());
        println!("synthetic retirement: actual child exit confirmed twice; startup failure latched and retained writer marker");
    }
}
