//! Durable, bounded local workflow journal. A stage is committed only on stop + nonempty answer.
//! External tool-bearing requests are not admitted. Local Skills rounds are journaled atomically.
use crate::progress::{Err,invalid};
use serde::{Deserialize,Serialize};
use serde_json::{Value,json};
use sha2::{Digest,Sha256};
use std::{fs,io::{Read,Write},path::{Path,PathBuf},sync::{Arc,Mutex,atomic::{AtomicBool,AtomicU64,Ordering}},time::{SystemTime,UNIX_EPOCH}};
use uuid::Uuid;

// Each attempt has a separate nonce. Delayed stop requests cannot affect a resumed attempt.
struct Active{job_id:String,attempt:String,stopped:AtomicBool}
#[derive(Clone,Default)]
pub struct ActiveRuns(Arc<Mutex<Option<Arc<Active>>>>);
pub struct Ticket{owner:ActiveRuns,run:Arc<Active>}
impl Drop for Ticket{
    fn drop(&mut self){
        if let Ok(mut slot)=self.owner.0.lock(){if slot.as_ref().is_some_and(|x|Arc::ptr_eq(x,&self.run)){*slot=None;}}
    }
}
impl ActiveRuns{
    pub fn begin(&self,id:&str)->Result<Ticket,Err>{
        let mut slot=self.0.lock().map_err(|_|invalid("active workflow lock unavailable"))?;
        if slot.is_some()||!id_ok(id){return Err(invalid("another workflow owns the active attempt"));}
        let run=Arc::new(Active{job_id:id.into(),attempt:Uuid::new_v4().simple().to_string(),stopped:AtomicBool::new(false)});
        *slot=Some(run.clone());Ok(Ticket{owner:self.clone(),run})
    }
    pub fn snapshot(&self)->Value{
        let slot=self.0.lock().unwrap();
        slot.as_ref().map(|x|json!({"id":x.job_id,"attempt":x.attempt,"stop_requested":x.stopped.load(Ordering::Acquire)})).unwrap_or(Value::Null)
    }
    pub fn stopped(&self)->bool{
        self.0.lock().unwrap().as_ref().is_some_and(|x|x.stopped.load(Ordering::Acquire))
    }
    pub fn stop(&self,id:&str,attempt:&str,on_accept:impl FnOnce())->bool{
        let slot=self.0.lock().unwrap();
        let Some(x)=slot.as_ref().filter(|x|x.job_id==id&&x.attempt==attempt)else{return false};
        on_accept();x.stopped.store(true,Ordering::Release);true
    }
}
const VERSION:u32=1;
const MAX_BYTES:u64=32*1024*1024;
const MAX_JOBS:usize=8;
const TTL:u64=7*86400;
fn now()->u64{SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()}
fn hash(b:&[u8])->String{format!("{:x}",Sha256::digest(b))}
fn id_ok(s:&str)->bool{s.len()==32&&s.bytes().all(|b|b.is_ascii_digit()||(b'a'..=b'f').contains(&b))}
fn canonical(v:&Value)->Value{
    match v{
        Value::Object(m)=>{let mut ks:Vec<_>=m.keys().collect();ks.sort_unstable();Value::Object(ks.into_iter().map(|k|(k.clone(),canonical(&m[k]))).collect())},
        Value::Array(a)=>Value::Array(a.iter().map(canonical).collect()),_=>v.clone()
    }
}
fn request_key(v:&Value,agents:bool)->Result<String,Err>{
    let mut b=v.clone();
    let o=b.as_object_mut().ok_or_else(||invalid("invalid checkpoint request"))?;
    // Transport-only options are not part of the inference identity.
    o.remove("stream");o.remove("stream_options");
    Ok(hash(&serde_json::to_vec(&canonical(&json!({"agents":agents,"request":b})))?))
}
#[derive(Clone,Serialize,Deserialize,Debug)]
pub struct Final{
    pub content:String,pub usage:Value,pub timings:Value,pub elapsed_s:f64,pub ssd_cache:Value,
}
impl Final{
    pub fn record(&self,agents:bool)->Value{json!({"role":if agents{"adjudicator"}else{"single"},"status":"complete","elapsed_s":self.elapsed_s,"usage":self.usage,"ssd_cache":self.ssd_cache,"resumed_from_checkpoint":true})}
}
#[derive(Clone,Serialize,Deserialize,Debug)]
pub struct Job{
    version:u32,fingerprint:String,pub id:String,key:String,pub body:Value,pub agents:bool,
    created:u64,updated:u64,pub reports:Vec<Value>,pub final_result:Option<Final>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub skill:Option<crate::skill_router::Saved>,
}
impl Job{
    pub fn complete(&self)->bool{self.final_result.is_some()||self.skill.as_ref().is_some_and(|s|s.answer.is_some())}
    fn valid_structure(&self)->bool{
        self.version==VERSION&&id_ok(&self.id)&&self.created<=self.updated
        && self.updated<=now().saturating_add(300)
        && request_key(&self.body,self.agents).is_ok_and(|k|k==self.key)
        && self.reports.len()<=if self.agents{2}else{0}
        && self.reports.iter().enumerate().all(|(i,r)|r["role"]==["solver","verifier"][i]&&r["status"]=="complete"&&r["candidate"].as_str().is_some_and(|s|!s.trim().is_empty()))
        && self.final_result.as_ref().is_none_or(|f|!f.content.trim().is_empty()&&f.elapsed_s.is_finite()&&(!self.agents||self.reports.len()==2))
        && match &self.skill{
            Some(s)=>self.body["model"]==crate::skills::MODEL&&!self.agents&&self.reports.is_empty()&&self.final_result.is_none()&&crate::skill_router::validate_saved(&self.body,s).is_ok(),
            None=>self.body["model"]!=crate::skills::MODEL,
        }
    }
    fn valid(&self,fp:&str)->bool{self.valid_structure()&&self.fingerprint==fp&&now().saturating_sub(self.updated)<=TTL}
    pub fn metadata(&self)->Value{
        if let Some(s)=&self.skill{
            let n=s.rounds.len()+usize::from(s.answer.is_some());
            return json!({"id":self.id,"agents":false,"kind":"skills","completed_stages":n,"total_stages":if self.complete(){n}else{crate::skills::MAX_ROUNDS},"status":if self.complete(){"complete"}else{"pending"},"updated":self.updated,"created":self.created});
        }
        let n=self.reports.len()+usize::from(self.final_result.is_some());
        json!({"id":self.id,"agents":self.agents,"completed_stages":n,"total_stages":if self.agents{3}else{1},
        "status":if self.final_result.is_some(){"complete"}else{"pending"},"updated":self.updated,"created":self.created})
    }
}
#[derive(Serialize,Deserialize)]
struct Envelope{sha256:String,job:Job}
struct Index{meta:Value,key:String,id:String,updated:u64,created:u64,complete:bool,blocked:bool}
pub struct Store{dir:PathBuf,fp:String,lock:Mutex<()>,revision:AtomicU64,_writer:fs::File}
impl Store{
    pub fn open(root:&Path,identity:&str)->Result<Self,Err>{
        let base=fs::canonicalize(root)?;
        let p=base.join("workflow-checkpoints");
        fs::create_dir_all(&p)?;
        if fs::symlink_metadata(&p)?.file_type().is_symlink(){return Err(invalid("checkpoint directory is a symlink"));}
        let dir=fs::canonicalize(p)?;
        if !dir.starts_with(&base){return Err(invalid("checkpoint directory escapes private cache"));}
        let lock_path=dir.join("writer.lock");
        if lock_path.exists()&&fs::symlink_metadata(&lock_path)?.file_type().is_symlink(){return Err(invalid("invalid checkpoint writer lock"));}
        let writer=fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(lock_path)?;
        writer.try_lock()?;
        let s=Self{dir,fp:hash(identity.as_bytes()),lock:Mutex::new(()),revision:AtomicU64::new(1),_writer:writer};
        // Exclusive writer lock: only this process can recover abandoned temporary writes.
        for e in fs::read_dir(&s.dir)?{
            let e=e?;let name=e.file_name();let name=name.to_string_lossy();
            if name.strip_suffix(".pending").is_some_and(id_ok)&&e.file_type()?.is_file(){let _=fs::remove_file(e.path());}
        }
        s.scan(true)?;
        Ok(s)
    }
    fn path(&self,id:&str)->Result<PathBuf,Err>{
        if !id_ok(id){return Err(invalid("invalid checkpoint identifier"));}
        Ok(self.dir.join(format!("{id}.json")))
    }
    fn read_job(&self,id:&str)->Result<Job,Err>{
        let p=self.path(id)?;
        let st=fs::symlink_metadata(&p)?;
        if !st.is_file()||st.file_type().is_symlink()||st.len()>MAX_BYTES{return Err(invalid("invalid checkpoint file"));}
        let mut b=Vec::with_capacity(st.len() as usize);
        fs::File::open(&p)?.take(MAX_BYTES+1).read_to_end(&mut b)?;
        if b.len() as u64>MAX_BYTES{return Err(invalid("checkpoint too large"));}
        let e:Envelope=serde_json::from_slice(&b)?;
        if e.sha256!=hash(&serde_json::to_vec(&e.job)?)||e.job.id!=id||!e.job.valid_structure(){return Err(invalid("checkpoint integrity, identity or expiry failure"));}
        Ok(e.job)
    }
    fn load_file(&self,id:&str)->Result<Job,Err>{
        let j=self.read_job(id)?;
        if !j.valid(&self.fp){return Err(invalid("checkpoint incompatible or expired"));}
        Ok(j)
    }
    fn scan(&self,prune:bool)->Result<Vec<Index>,Err>{
        let mut jobs=Vec::new();
        for e in fs::read_dir(&self.dir)?{
            let e=e?;let name=e.file_name();let name=name.to_string_lossy();
            let Some(id)=name.strip_suffix(".json").filter(|s|id_ok(s))else{continue};
            if !e.file_type()?.is_file(){continue}
            match self.read_job(id){
                Ok(j)=>{
                    let incompatible=j.fingerprint!=self.fp;
                    let expired=now().saturating_sub(j.updated)>TTL;
                    if !incompatible&&expired&&prune{fs::remove_file(e.path())?;self.changed();continue}
                    let blocked=incompatible||expired;let mut meta=j.metadata();
                    if blocked{meta["status"]=json!(if incompatible{"incompatible"}else{"expired"});}
                    jobs.push(Index{meta,key:j.key.clone(),id:j.id.clone(),updated:j.updated,created:j.created,complete:!blocked&&j.complete(),blocked});
                },
                Err(_)=>{
                    // Unreadable, corrupt and future-version jobs are never silently erased.
                    let updated=e.metadata().ok().and_then(|m|m.modified().ok()).and_then(|t|t.duration_since(UNIX_EPOCH).ok()).map(|t|t.as_secs()).unwrap_or(0);
                    jobs.push(Index{meta:json!({"id":id,"status":"invalid","updated":updated,"created":updated,"completed_stages":null,"total_stages":null}),key:String::new(),id:id.to_owned(),updated,created:updated,complete:false,blocked:true});
                }
            }
        }
        jobs.sort_by(|a,b|b.updated.cmp(&a.updated).then_with(||b.created.cmp(&a.created)).then_with(||b.id.cmp(&a.id)));
        Ok(jobs)
    }
    fn changed(&self){self.revision.fetch_add(1,Ordering::Relaxed);}
    pub fn revision(&self)->u64{self.revision.load(Ordering::Relaxed)}
    fn write(&self,j:&mut Job)->Result<(),Err>{
        j.updated=now();
        if !j.valid(&self.fp){return Err(invalid("invalid workflow stage transition"));}
        let envelope=Envelope{sha256:hash(&serde_json::to_vec(j)?),job:j.clone()};
        let b=serde_json::to_vec(&envelope)?;
        if b.len() as u64>MAX_BYTES{return Err(invalid("workflow checkpoint exceeds 32 MiB"));}
        let p=self.path(&j.id)?;let tmp=self.dir.join(format!("{}.pending",j.id));
        // Never follow an existing temporary symlink or overwrite another writer's pending file.
        let mut f=fs::OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        let result=(||->Result<(),Err>{f.write_all(&b)?;f.sync_all()?;drop(f);fs::rename(&tmp,&p)?;Ok(())})();
        if result.is_err(){let _=fs::remove_file(&tmp);}
        result?;self.changed();Ok(())
    }
    pub fn begin(&self,body:Value,agents:bool)->Result<Job,Err>{
        let _g=self.lock.lock().map_err(|_|invalid("checkpoint lock unavailable"))?;
        let key=request_key(&body,agents)?;
        let mut jobs=self.scan(true)?;
        if let Some(entry)=jobs.iter().find(|j|j.key==key&&!j.complete&&!j.blocked){
            let mut j=self.load_file(&entry.id)?;
            // Resume only an exact unfinished request. A completed request is a new job on ordinary retry.
            j.body=body;self.write(&mut j)?;return Ok(j)
        }
        while jobs.len()>=MAX_JOBS{
            // Never evict a recoverable unfinished request merely to admit another.
            let i=jobs.iter().rposition(|j|j.complete).ok_or_else(||invalid("8 protected jobs stored; resume or explicitly discard a saved job first"))?;
            let old=jobs.remove(i);fs::remove_file(self.path(&old.id)?)?;self.changed();
        }
        let skill=if body["model"]==crate::skills::MODEL{Some(crate::skill_router::Saved::default())}else{None};
        let mut j=Job{version:VERSION,fingerprint:self.fp.clone(),id:Uuid::new_v4().simple().to_string(),key,body,agents,created:now(),updated:now(),reports:vec![],final_result:None,skill};
        self.write(&mut j)?;Ok(j)
    }
    pub fn load(&self,id:&str)->Result<Job,Err>{
        let _g=self.lock.lock().map_err(|_|invalid("checkpoint lock unavailable"))?;
        self.load_file(id)
    }
    pub fn list(&self)->Result<Vec<Value>,Err>{
        let _g=self.lock.lock().map_err(|_|invalid("checkpoint lock unavailable"))?;
        Ok(self.scan(false)?.into_iter().map(|j|j.meta).collect())
    }
    pub fn discard(&self,id:&str)->Result<(),Err>{
        let _g=self.lock.lock().map_err(|_|invalid("checkpoint lock unavailable"))?;
        let p=self.path(id)?;
        let st=fs::symlink_metadata(&p)?;
        if !st.is_file()||st.file_type().is_symlink(){return Err(invalid("invalid checkpoint discard target"));}
        fs::remove_file(p)?;self.changed();Ok(())
    }
    pub fn commit_report(&self,j:&mut Job,r:Value)->Result<(),Err>{
        let _g=self.lock.lock().map_err(|_|invalid("checkpoint lock unavailable"))?;
        let current=self.load_file(&j.id)?;
        if current.complete()||current.skill.is_some()||current.reports!=j.reports||current.key!=j.key||!j.agents||j.reports.len()>=2||r["role"]!=["solver","verifier"][j.reports.len()]||r["status"]!="complete"{return Err(invalid("invalid or stale workflow report"));}
        j.reports.push(r);
        if let Err(e)=self.write(j){j.reports.pop();return Err(e)}
        Ok(())
    }
    pub fn commit_final(&self,j:&mut Job,f:Final)->Result<(),Err>{
        let _g=self.lock.lock().map_err(|_|invalid("checkpoint lock unavailable"))?;
        let current=self.load_file(&j.id)?;
        if current.complete()||current.skill.is_some()||current.reports!=j.reports||current.key!=j.key{return Err(invalid("stale final workflow commit"));}
        j.final_result=Some(f);
        if let Err(e)=self.write(j){j.final_result=None;return Err(e)}
        Ok(())
    }
    pub fn commit_skill(&self,j:&mut Job,next:crate::skill_router::Saved)->Result<(),Err>{
        let _g=self.lock.lock().map_err(|_|invalid("checkpoint lock unavailable"))?;
        let current=self.load_file(&j.id)?;
        let old=j.skill.as_ref().ok_or_else(||invalid("not a Skills job"))?;
        if current.complete()||current.key!=j.key||current.skill.as_ref()!=Some(old)||old.answer.is_some()||!next.rounds.starts_with(&old.rounds){return Err(invalid("stale Skills commit"));}
        let advance=next.rounds.len()==old.rounds.len()+1&&next.answer.is_none();
        let finish=next.rounds.len()==old.rounds.len()&&next.answer.is_some();
        if !advance&&!finish{return Err(invalid("invalid Skills transition"));}
        let previous=j.skill.replace(next);
        if let Err(e)=self.write(j){j.skill=previous;return Err(e)}
        Ok(())
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    fn dir()->PathBuf{let p=std::env::temp_dir().join(format!("qwen-checkpoint-test-{}",Uuid::new_v4().simple()));fs::create_dir_all(&p).unwrap();p}
    fn body(n:u32)->Value{json!({"model":"m","messages":[{"role":"user","content":format!("test {n}")}],"stream":true})}
    fn report(role:&str)->Value{json!({"role":role,"status":"complete","candidate":"verified fixture","usage":{}})}
    fn answer()->Final{Final{content:"42".into(),usage:json!({}),timings:json!({}),elapsed_s:1.,ssd_cache:Value::Null}}
    #[test]fn stale_stop_never_cancels_a_new_attempt(){
        let a=ActiveRuns::default();let id=Uuid::new_v4().simple().to_string();
        let first=a.begin(&id).unwrap();let key=a.snapshot()["attempt"].as_str().unwrap().to_owned();
        assert!(a.begin(&id).is_err());assert!(!a.stop(&id,"wrong",||panic!("unexpected callback")));
        assert!(a.stop(&id,&key,||{}));assert!(a.stopped());drop(first);
        let second=a.begin(&id).unwrap();assert!(!a.stopped());assert!(!a.stop(&id,&key,||panic!("stale stop")));
        drop(second);assert!(a.snapshot().is_null());
    }
    #[test]fn restart_and_exact_retry(){
        let p=dir();let id;
        {let s=Store::open(&p,"model1").unwrap();let mut j=s.begin(body(1),true).unwrap();id=j.id.clone();
        assert!(s.commit_report(&mut j,report("verifier")).is_err());s.commit_report(&mut j,report("solver")).unwrap();
        assert!(s.commit_final(&mut j,answer()).is_err());}
        let s=Store::open(&p,"model1").unwrap();let mut b=body(1);b["stream"]=json!(false);
        let mut j=s.begin(b,true).unwrap();assert_eq!(j.id,id);assert_eq!(j.reports.len(),1);
        let other=s.begin(body(2),true).unwrap();assert_ne!(other.id,id);
        let mut stale=j.clone();s.commit_report(&mut j,report("verifier")).unwrap();assert!(s.commit_report(&mut stale,report("verifier")).is_err());
        s.commit_final(&mut j,answer()).unwrap();assert_eq!(s.load(&id).unwrap().final_result.unwrap().content,"42");
        assert_ne!(s.begin(body(1),true).unwrap().id,id);
        drop(s);fs::remove_dir_all(p).unwrap();
    }
    #[test]fn legacy_envelope_without_skill_is_byte_compatible(){
        let p=dir();let s=Store::open(&p,"model1").unwrap();
        let j=s.begin(body(1),false).unwrap();let raw=fs::read(s.path(&j.id).unwrap()).unwrap();
        let envelope:Value=serde_json::from_slice(&raw).unwrap();
        assert!(envelope["job"].get("skill").is_none());
        assert_eq!(envelope["sha256"],hash(&serde_json::to_vec(&envelope["job"]).unwrap()));
        assert_eq!(serde_json::to_vec(&serde_json::from_slice::<Envelope>(&raw).unwrap()).unwrap(),raw);
        drop(s);fs::remove_dir_all(p).unwrap();
    }
    #[test]fn integrity_and_model_scope(){
        let p=dir();let s=Store::open(&p,"model1").unwrap();let j=s.begin(body(1),false).unwrap();
        let path=s.path(&j.id).unwrap();let mut e:Value=serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        e["job"]["body"]["messages"][0]["content"]=json!("corrupt");fs::write(&path,e.to_string()).unwrap();
        assert!(s.load(&j.id).is_err());assert_eq!(s.list().unwrap()[0]["status"],"invalid");
        let j=s.begin(body(2),false).unwrap();assert!(Store::open(&p,"model2").is_err());
        assert!(s.load("../private").is_err());drop(s);
        let s=Store::open(&p,"model2").unwrap();assert!(s.load(&j.id).is_err());assert!(s.path(&j.id).unwrap().exists());
        assert!(s.list().unwrap().iter().any(|x|x["id"]==j.id&&x["status"]=="incompatible"));
        s.discard(&j.id).unwrap();assert!(!s.path(&j.id).unwrap().exists());
        drop(s);fs::remove_dir_all(p).unwrap();
    }
    #[test]fn bounded_pending_and_completed_eviction(){
        let p=dir();let s=Store::open(&p,"model1").unwrap();
        let mut first=s.begin(body(0),false).unwrap();let id=first.id.clone();
        for i in 1..MAX_JOBS{let _=s.begin(body(i as u32),false).unwrap();}
        assert!(s.begin(body(100),false).is_err());assert_eq!(s.list().unwrap().len(),MAX_JOBS);
        s.commit_final(&mut first,answer()).unwrap();let _=s.begin(body(100),false).unwrap();
        assert!(s.load(&id).is_err());assert_eq!(s.list().unwrap().len(),MAX_JOBS);
        drop(s);fs::remove_dir_all(p).unwrap();
    }
}
