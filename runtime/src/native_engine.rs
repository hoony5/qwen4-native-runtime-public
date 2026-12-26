//! Native line/binary IPC and validated SSD snapshots.
use crate::{cache,hash_file,progress::{Err,invalid}};
use serde_json::{json,Value};
use sha2::{Digest,Sha256};
use std::{fs,io::{BufRead,BufReader,Write},path::{Path,PathBuf},process::{Child,ChildStdin,Command,Stdio},sync::mpsc,time::{Duration,Instant,SystemTime}};
pub const SLACK:usize=crate::hardware_profile::SLACK;
pub struct Engine{child:Child,input:ChildStdin,lines:mpsc::Receiver<String>,pub advanced_sampling:bool,pub language_policy:bool,last_text_prompt:Vec<u32>,retiring:bool,context:usize}
// An earlier successful prompt is evidence of a possible warm prefix, not
// a promise of KV residency. The engine reports actual reuse in DONE.
fn common_prompt_prefix(previous:&[u32],next:&[u32])->usize{
 previous.iter().zip(next).take_while(|(a,b)|a==b).count().min(previous.len().saturating_sub(1))
}
fn dominates_disk_prefix(common:usize,snapshot_cap:usize)->bool{
 // Retain one checkpoint stride of headroom: do not destroy a substantially
 // longer warm prefix merely to create or restore a bounded disk snapshot.
 common.saturating_sub(2048)>snapshot_cap
}
pub enum Event{Token(u32),Prefill(u64,u64),Reuse(u64),Session(u64,u64)}
pub struct Done{pub generated:u64,pub prompt:u64,pub prompt_ms:f64,pub decode_ms:f64,pub finish:String,pub reused:u64,pub sampling_trace:Option<Value>}
impl Drop for Engine{
 fn drop(&mut self){
  if self.retiring{let _=self.retire();return}
  if self.child.try_wait().ok().flatten().is_some(){return}
  let _=self.input.write_all(b"STOP\nQUIT\n");let _=self.input.flush();
  let end=Instant::now()+Duration::from_secs(5);
  while Instant::now()<end{if self.child.try_wait().ok().flatten().is_some(){return}std::thread::sleep(Duration::from_millis(100));}
  let _=self.child.kill();let _=self.child.wait();
 }
}
impl Engine{
 /// Explicit retirement for the opt-in domain boundary. Never write to
 /// a potentially blocked stdin while retiring a failed/cancelled child.
 pub(crate) fn retire(&mut self)->Result<(),Err>{
  self.retiring=true;
  if self.child.try_wait()?.is_none(){
   if let Err(e)=self.child.kill(){if self.child.try_wait()?.is_none(){return Err(e.into())}}
   let end=Instant::now()+Duration::from_secs(5);
   while self.child.try_wait()?.is_none(){
    if Instant::now()>=end{return Err(invalid("native retirement unconfirmed"))}
    std::thread::sleep(Duration::from_millis(20));
   }
  }
  self.last_text_prompt.clear();
  Ok(())
 }
 #[cfg(test)]
 pub(crate) fn pid(&self)->u32{self.child.id()}
 #[cfg(test)]
 pub(crate) fn exited(&mut self)->Result<bool,Err>{Ok(self.child.try_wait()?.is_some())}
 pub fn start(c:&Value)->Result<Self,Err>{
  Self::start_inner(c,false)
 }
 pub(crate) fn start_scoped(c:&Value)->Result<Self,Err>{
  Self::start_inner(c,true)
 }
 fn start_inner(c:&Value,scoped:bool)->Result<Self,Err>{
  let context=crate::hardware_profile::context(c)?;
  let args:Vec<String>=serde_json::from_value(c["args"].clone())?;
  let get=|k:&str|c[k].as_str().ok_or_else(||invalid("missing engine configuration"));
  let mut cmd=Command::new(get("exe")?);
  cmd.arg("--serve").args(args).args(["--basinkv","--basinkv-resident","2048","--basinkv-cap","8","--basinkv-index","quest","--basinkv-kv-quant","int8"])
   .current_dir(get("cwd")?).stdin(Stdio::piped()).stdout(Stdio::piped())
   .stderr(fs::OpenOptions::new().append(true).create(true).open(get("log")?)?);
  if let Some(path)=c["runtime_dll_dir"].as_str(){
   let dir=fs::canonicalize(path)?;
   if !dir.is_dir(){return Err(invalid("invalid CUDA runtime DLL directory"))}
   let paths=std::iter::once(dir).chain(std::env::var_os("PATH").as_deref().map(std::env::split_paths).into_iter().flatten()).collect::<Vec<_>>();
   cmd.env("PATH",std::env::join_paths(paths)?);
  }
  cmd.env_remove("QWEN4_LANG_POLICY_TABLE");
  let language_table=crate::language_policy::table(c)?;
  if let Some(path)=&language_table{cmd.env("QWEN4_LANG_POLICY_TABLE",path);}
  let mut child=cmd.spawn()?;
  let (Some(input),Some(output))=(child.stdin.take(),child.stdout.take()) else{
   let _=child.kill();let _=child.wait();
   return Err(invalid("native child pipes unavailable"));
  };
  let(tx,lines)=mpsc::sync_channel(128);
  std::thread::spawn(move||{for l in BufReader::new(output).lines(){match l{Ok(s)=>if tx.send(s).is_err(){break},Err(_)=>break}}});
  let mut e=Self{child,input,lines,advanced_sampling:false,language_policy:false,last_text_prompt:vec![],retiring:scoped,context};let end=Instant::now()+Duration::from_secs(120);
  loop{
   let left=end.checked_duration_since(Instant::now()).ok_or_else(||invalid("native startup timeout"))?;let l=e.lines.recv_timeout(left)?;
   if l.starts_with("INFO "){e.advanced_sampling|=l.split_whitespace().any(|s|s=="advanced_sampling=1");e.language_policy|=l.split_whitespace().any(|s|s=="language_policy=1");}
   if l.starts_with("READY "){
    if c["advanced_sampling"]==true&&!e.advanced_sampling{return Err(invalid("configured engine did not declare advanced_sampling=1"))}
    if language_table.is_some()&&!e.language_policy{return Err(invalid("configured engine did not declare language_policy=1"))}
    return Ok(e)
   }
   if l.starts_with("FATAL")||l.starts_with("ERR"){return Err(invalid("native startup error"))}
  }
 }
 fn line(&self,cancel:&impl Fn()->bool,last:&mut Instant)->Result<String,Err>{
  loop{if cancel(){return Err(invalid("client cancelled"))}
   match self.lines.recv_timeout(Duration::from_millis(200)){Ok(s)=>{*last=Instant::now();return Ok(s)},Err(mpsc::RecvTimeoutError::Timeout)=>if last.elapsed()>Duration::from_secs(120){return Err(invalid("native engine timeout"))},Err(_)=>return Err(invalid("native engine disconnected"))}
  }
 }
 pub fn gen(&mut self,ids:&[u32],max:u32,keys:&str,turn:Option<usize>,cancel:&impl Fn()->bool,mut event:impl FnMut(Event)->Result<(),Err>)->Result<Done,Err>{
  let result=self.generate(ids,max,keys,turn,None,cancel,&mut event);
  self.last_text_prompt.clear();
  if result.as_ref().is_ok_and(|d|matches!(d.finish.as_str(),"stop"|"length")){self.last_text_prompt.extend_from_slice(ids);}
  result
 }
 pub fn gen_image(&mut self,ids:&[u32],max:u32,keys:&str,turn:Option<usize>,path:&Path,cancel:&impl Fn()->bool,mut event:impl FnMut(Event)->Result<(),Err>)->Result<Done,Err>{
  self.last_text_prompt.clear();
  self.generate(ids,max,keys,turn,Some(path),cancel,&mut event)
 }
 pub fn longer_warm_prefix(&self,ids:&[u32],snapshot_cap:usize)->Option<usize>{
  let common=common_prompt_prefix(&self.last_text_prompt,ids);
  dominates_disk_prefix(common,snapshot_cap).then_some(common)
 }
 fn generate(&mut self,ids:&[u32],max:u32,keys:&str,turn:Option<usize>,image:Option<&Path>,cancel:&impl Fn()->bool,event:&mut impl FnMut(Event)->Result<(),Err>)->Result<Done,Err>{
  if ids.is_empty()||ids.len().checked_add(max as usize).and_then(|n|n.checked_add(SLACK)).is_none_or(|n|n>self.context){return Err(invalid("context overflow"))}
  let extra=if max==0{" prefill=1".into()}else{turn.map(|n|format!(" turn_at={n}")).unwrap_or_default()};
  if let Some(path)=image{
   let p=path.to_str().ok_or_else(||invalid("invalid embedding path"))?;
   let p=p.strip_prefix(r"\\?\").unwrap_or(p);
   if p.chars().any(|c|c.is_whitespace()||c=='\0'){return Err(invalid("invalid embedding IPC path"))}
   writeln!(self.input,"GENI {max}{extra}{keys} {p} bin={}",ids.len())?;
  }else{writeln!(self.input,"GEN {max}{extra}{keys} bin={}",ids.len())?;}
  let mut bytes=Vec::with_capacity(ids.len()*4);for i in ids{bytes.extend_from_slice(&i.to_le_bytes());}self.input.write_all(&bytes)?;self.input.flush()?;
  let mut last=Instant::now();let mut count=0u64;let mut sampling_trace=None;
  loop{let line=self.line(cancel,&mut last)?;let f:Vec<_>=line.split_whitespace().collect();match f.first().copied(){
   Some("T") if f.len()==2=>{count+=1;if count>max as u64{return Err(invalid("generation cap violated"))}event(Event::Token(f[1].parse()?))?;},
   Some("PP") if f.len()>=3=>event(Event::Prefill(f[1].parse()?,f[2].parse()?))?,
   Some("RESUME") if f.len()>=2=>event(Event::Reuse(f[1].parse()?))?,
   Some("SAMPLE") if f.len()==5=>{
    let draws=f[1].parse::<u64>()?;let stages=f[2].parse::<u32>()?;let temperature=f[3].parse::<f64>()?;let candidates=f[4].parse::<u64>()?;
    if sampling_trace.is_some()||draws==0||stages>511||!temperature.is_finite()||temperature<0.||candidates==0||candidates>248320{return Err(invalid("invalid sampler trace"))}
    sampling_trace=Some(json!({"draws":draws,"stages":stages,"effective_temperature":temperature,"candidates":candidates}));
   },
   Some("DONE") if f.len()>=9=>{
    let d=Done{generated:f[1].parse()?,prompt:f[2].parse()?,prompt_ms:f[3].parse()?,decode_ms:f[4].parse()?,finish:f[5].into(),reused:f[8].parse()?,sampling_trace};
    if d.generated!=count||d.prompt!=ids.len() as u64||!d.prompt_ms.is_finite()||!d.decode_ms.is_finite(){return Err(invalid("native terminal mismatch"))}
    return Ok(d)
   },
   Some("FATAL"|"ERR"|"BAD")=>return Err(invalid("native generation failed")),_=>{}
  }}
 }
 pub fn session(&mut self,save:bool,path:&Path,cancel:&impl Fn()->bool,mut event:impl FnMut(Event)->Result<(),Err>)->Result<Value,Err>{
  if !save{self.last_text_prompt.clear();}
  let path=path.to_str().ok_or_else(||invalid("invalid snapshot path"))?;
  if path.contains(['\r','\n','\0']){return Err(invalid("invalid snapshot path"))}
  let path=path.strip_prefix(r"\\?\").unwrap_or(path);
  let (verb,want)=if save{("SAVE","SAVED")}else{("RESTORE","RESTORED")};
  writeln!(self.input,"{verb} {path}")?;self.input.flush()?;let mut last=Instant::now();
  loop{let line=self.line(cancel,&mut last)?;let f:Vec<_>=line.split_whitespace().collect();match f.first().copied(){
   Some(x) if x==want&&f.len()==4=>return Ok(json!({"tokens":f[1].parse::<u64>()?,"bytes":f[2].parse::<u64>()?,"native_ms":f[3].parse::<f64>()?})),
   Some("SESSION") if f.len()==3=>event(Event::Session(f[1].parse()?,f[2].parse()?))?,
   Some("SWAIT"|"INFO"|"WARN")=>continue,
   _=>return Err(invalid("native session refused"))
  }}
 }
}
#[cfg(test)]
mod prefix_tests{
 use super::*;
 #[test]fn preserve_longer_warm_prefix_without_claiming_residency(){
  let a=vec![7;130705];let mut b=a.clone();b[130702]=8;b.extend([3,4]);
  assert_eq!(common_prompt_prefix(&a,&b),130702);
  assert!(dominates_disk_prefix(common_prompt_prefix(&a,&b),32768));
  assert!(!dominates_disk_prefix(32768+2048,32768));
  assert!(!dominates_disk_prefix(common_prompt_prefix(&[],&b),32768));
  b[5]=9;assert_eq!(common_prompt_prefix(&a,&b),5);
  assert!(!dominates_disk_prefix(common_prompt_prefix(&a,&b),32768));
  assert_eq!(common_prompt_prefix(&[1,2],&[1,2,3]),1);
 }
}
fn hex(s:&str)->bool{s.len()==64&&s.bytes().all(|b|b.is_ascii_digit()||(b'a'..=b'f').contains(&b))}
fn token_hash(ids:&[u32])->String{let mut h=Sha256::new();for id in ids{h.update(id.to_le_bytes());}format!("{:x}",h.finalize())}
pub struct Snapshots{pub cfg:cache::Config,pub max_tokens:usize}
impl Snapshots{
 pub(crate) fn for_domain(base:&cache::Config,max_tokens:usize,owner:&cache::domain::Principal)->Result<Self,Err>{
  let cfg=cache::domain::config(base,owner,true)?;
  if !hex(&cfg.fingerprint)||cfg.secret.len()<32||cfg.min_tokens<4096||cfg.max_entry_bytes==0||cfg.max_entry_bytes>2*1024*1024*1024||(max_tokens.min(32768) as u64)<cfg.min_tokens{return Err(invalid("invalid scoped snapshot configuration"))}
  Ok(Self{cfg,max_tokens:max_tokens.min(32768)})
 }
 pub fn open(p:&Path)->Result<Self,Err>{
  let v:Value=serde_json::from_slice(&fs::read(p)?)?;let mut cfg:cache::Config=serde_json::from_value(v.clone())?;
  cfg.directory=fs::canonicalize(&cfg.directory)?;
  if !hex(&cfg.fingerprint)||cfg.secret.len()<32||cfg.min_tokens<4096||cfg.max_entry_bytes>2*1024*1024*1024{return Err(invalid("invalid snapshot configuration"))}
  Ok(Self{cfg,max_tokens:v["max_entry_tokens"].as_u64().unwrap_or(32768).min(32768) as usize})
 }
 fn file(&self,key:&str,ext:&str)->Result<PathBuf,Err>{
  if !hex(key){return Err(invalid("invalid snapshot key"))}
  let p=self.cfg.directory.join(format!("{key}{ext}"));
  if p.exists()&&(fs::symlink_metadata(&p)?.file_type().is_symlink()||!fs::canonicalize(&p)?.starts_with(&self.cfg.directory)){return Err(invalid("unsafe snapshot path"))}
  Ok(p)
 }
 fn room(&self)->bool{
  let p=self.cfg.directory.to_string_lossy();let p=p.strip_prefix(r"\\?\").unwrap_or(&p);
  let mut cmd=Command::new("powershell.exe");
  #[cfg(windows)]{use std::os::windows::process::CommandExt;cmd.creation_flags(0x08000000);}
  let out=cmd.args(["-NoProfile","-NonInteractive","-Command","$o=Get-CimInstance Win32_OperatingSystem; $drive=[IO.DriveInfo]::new([IO.Path]::GetPathRoot($env:QWEN_NATIVE_CACHE)); Write-Output ($o.FreePhysicalMemory.ToString()+','+$drive.AvailableFreeSpace.ToString())"]).env("QWEN_NATIVE_CACHE",p).output();
  out.ok().filter(|x|x.status.success()).and_then(|x|{let s=String::from_utf8_lossy(&x.stdout);let (ram,disk)=s.trim().split_once(',')?;Some(ram.parse::<u64>().ok()?>=4*1024*1024&&disk.parse::<u64>().ok()?>=self.cfg.disk_reserve_bytes+self.cfg.max_entry_bytes)}).unwrap_or(false)
 }
 pub fn restore(&self,e:&mut Engine,ids:&[u32],key:&str,cancel:&impl Fn()->bool,event:impl FnMut(Event)->Result<(),Err>)->Result<Option<Value>,Err>{
  let p=self.file(key,".bin")?;let m=self.file(key,".json")?;if !p.is_file()||!m.is_file(){return Ok(None)}
  let v:Value=serde_json::from_slice(&fs::read(&m)?)?;let n=v["tokens"].as_u64().unwrap_or(0) as usize;let size=v["size"].as_u64().unwrap_or(0);
  if v["fingerprint"]!=self.cfg.fingerprint||n<self.cfg.min_tokens as usize||n>=ids.len()||n>self.max_tokens||n.saturating_add(SLACK)>=e.context||v["token_digest"]!=token_hash(&ids[..n]){return Ok(None)}
  if size==0||size>self.cfg.max_entry_bytes||fs::metadata(&p)?.len()!=size||v["sha256"]!=hash_file(&p)?{let _=fs::remove_file(p);let _=fs::remove_file(m);return Ok(None)}
  let r=e.session(false,&p,cancel,event)?;if r["tokens"]!=n as u64{return Err(invalid("snapshot token count mismatch"))}
  fs::OpenOptions::new().write(true).open(m)?.set_modified(SystemTime::now())?;
  Ok(Some(json!({"action":"restored","tokens":n,"bytes":size,"native_ms":r["native_ms"]})))
 }
 pub fn save(&self,e:&mut Engine,ids:&[u32],key:&str,cancel:&impl Fn()->bool,mut event:impl FnMut(Event)->Result<(),Err>)->Result<Option<Value>,Err>{
  let n=ids.len().saturating_sub(1).min(self.max_tokens).min(e.context-SLACK-1);if n<self.cfg.min_tokens as usize||!self.room(){return Ok(None)}
  let p=self.file(key,".bin")?;let m=self.file(key,".json")?;let tmp=self.file(key,".pending")?;let meta=self.file(key,".json.tmp")?;
  if p.exists()&&m.exists(){return Ok(None)}
  let r=(||->Result<Option<Value>,Err>{
   e.gen(&ids[..n],0,"",None,cancel,&mut event)?;
   let r=e.session(true,&tmp,cancel,&mut event)?;let count=r["tokens"].as_u64().unwrap_or(0) as usize;let size=fs::metadata(&tmp)?.len();
   if count<self.cfg.min_tokens as usize||count>n||size==0||size>self.cfg.max_entry_bytes{return Ok(None)}
   let v=json!({"fingerprint":self.cfg.fingerprint,"tokens":count,"size":size,"token_digest":token_hash(&ids[..count]),"sha256":hash_file(&tmp)?});
   fs::rename(&tmp,&p)?;let mut f=fs::File::create(&meta)?;f.write_all(v.to_string().as_bytes())?;f.sync_all()?;drop(f);fs::rename(&meta,&m)?;
   Ok(Some(json!({"action":"saved","tokens":count,"bytes":size,"native_ms":r["native_ms"]})))
  })();let _=fs::remove_file(tmp);let _=fs::remove_file(meta);r
 }
}
