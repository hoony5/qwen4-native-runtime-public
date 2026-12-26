//! Isolated PolyStrata BGEN protocol experiment, not a production HTTP endpoint.
//! Build with rustc --edition 2021; no new dependencies or model process copies.
use std::{io::{self,BufRead,BufReader,Write},process::{Child,Command,Stdio},sync::mpsc,time::{Duration,Instant},thread};
#[path="../../runtime/src/native_batch_scheduler.rs"]
mod native_batch_scheduler;
use native_batch_scheduler::{Scheduler,Profile,Request,Kind,Sample,Health,Submit,Cancel,Lease};
#[path="batch_co_read_contract.rs"]
mod batch_co_read_contract;
type R<T>=Result<T,String>;
const MAX:usize=32;
const CONTEXT:usize=4096;
const PROMPTS:[[u32;8];8]=[[40,100,200,300,400,500,600,700],[41,101,201,301,401,501,601,701],[42,102,202,302,402,502,602,702],[43,103,203,303,403,503,603,703],[44,104,204,304,404,504,604,704],[45,105,205,305,405,505,605,705],[46,106,206,306,406,506,606,706],[47,107,207,307,407,507,607,707]];
fn agent_prompts(contract:bool)->&'static Vec<Vec<u32>>{
 static DATA:std::sync::OnceLock<Vec<Vec<u32>>>=std::sync::OnceLock::new();
 static CONTRACT:std::sync::OnceLock<Vec<Vec<u32>>>=std::sync::OnceLock::new();
 let (data,text)=if contract{(&CONTRACT,include_str!("agent_batch_contract_tokens.txt"))}else{(&DATA,include_str!("agent_batch_tokens.txt"))};
 data.get_or_init(||text.lines().map(|s|s.split(',').map(|t|t.parse().expect("committed corpus token")).collect()).collect())
}
#[derive(Clone,Copy)]
enum Workload{Short,Mixed,Focus,Long,Saturation,Paced,Agent,AgentContract,Soak,Scale,Adaptive,CoRead,CoReadBounded,ScaleMixed}
impl Workload{
 fn name(self)->&'static str{match self{Self::Short=>"short_raw_tokens",Self::Mixed=>"mixed_raw_tokens",Self::Focus=>"focus_raw_tokens",Self::Long=>"long_raw_tokens",Self::Saturation=>"saturation_raw_tokens",Self::Paced=>"paced_raw_tokens",Self::Agent=>"agent_raw_tokens",Self::AgentContract=>"agent-contract_raw_tokens",Self::Soak=>"soak_raw_tokens",Self::Scale=>"scale_raw_tokens",Self::Adaptive=>"adaptive_raw_tokens",Self::CoRead=>"co-read_raw_tokens",Self::CoReadBounded=>"co-read-bounded_raw_tokens",Self::ScaleMixed=>"scale-mixed_raw_tokens"}}
 fn co(self)->bool{matches!(self,Self::CoRead|Self::CoReadBounded)}
 fn agent(self)->bool{matches!(self,Self::Agent|Self::AgentContract)}
 fn cap(self)->usize{match self{Self::Short=>MAX,Self::Agent|Self::AgentContract|Self::Scale|Self::Adaptive|Self::ScaleMixed=>128,_=>64}}
 fn context(self)->usize{if matches!(self,Self::Scale|Self::ScaleMixed){2048}else{CONTEXT}}
 fn paced(self)->bool{self.co()||matches!(self,Self::Paced|Self::Agent|Self::AgentContract|Self::Soak|Self::Scale|Self::Adaptive|Self::ScaleMixed)}
 fn len(self,i:usize)->usize{match self{Self::Short=>PROMPTS[i].len(),Self::Mixed|Self::Soak=>[128,256,512,1024][i%4],Self::Scale|Self::Adaptive=>128,Self::Focus=>256,Self::Long|Self::CoRead=>[512,1024,2048,3072][i],Self::CoReadBounded=>[512,768,1024,1536][i],Self::ScaleMixed=>[128,256,512,768,1024,1280,1536,1920][i],Self::Saturation|Self::Paced=>CONTEXT-64,Self::Agent|Self::AgentContract=>agent_prompts(matches!(self,Self::AgentContract))[i].len()}}
 fn input_index(self,i:usize)->usize{if matches!(self,Self::Focus){1}else{i}}
 fn prompt(self,i:usize)->Vec<u32>{if self.agent(){return agent_prompts(matches!(self,Self::AgentContract))[i].clone()}let j=self.input_index(i);(0..self.len(i)).map(|k|PROMPTS[j][k%PROMPTS[j].len()]).collect()}
}
fn bad(s:&str)->String{s.into()}
fn number<T:std::str::FromStr>(s:Option<&&str>)->R<T>{s.ok_or_else(||bad("missing field"))?.parse().map_err(|_|bad("invalid numeric field"))}

#[derive(Clone,Copy,PartialEq,Eq,Debug)]
enum Phase{Pending,Admit,Active,Done}
#[derive(Debug)]
struct Slot{phase:Phase,tokens:Vec<u32>,finish:Option<String>,first_ms:Option<u128>,end_ms:Option<u128>,initial_finish:Option<String>,cancel_requested:bool}
impl Slot{fn new()->Self{Self{phase:Phase::Pending,tokens:vec![],finish:None,first_ms:None,end_ms:None,initial_finish:None,cancel_requested:false}}}
struct Transcript{slots:Vec<Slot>,pending:std::collections::VecDeque<usize>,wire:Vec<usize>,prompt_lens:Vec<usize>,cap:usize,overlap_tokens:usize,peak_active:usize}
impl Transcript{
 #[cfg(test)]
 fn new(cap:usize,parallel:bool)->Self{Self::with_width(cap,2,if parallel{2}else{1})}
 fn with_width(cap:usize,requests:usize,width:usize)->Self{Self{slots:(0..requests).map(|_|Slot::new()).collect(),pending:Default::default(),wire:(0..requests).map(|i|i%width).collect(),prompt_lens:vec![PROMPTS[0].len();requests],cap,overlap_tokens:0,peak_active:0}}
 fn for_workload(workload:Workload,requests:usize,width:usize)->Self{
  let mut trace=Self::with_width(workload.cap(),requests,width);
  trace.prompt_lens=(0..requests).map(|i|workload.len(i)).collect();
  trace
 }
 fn enqueue(&mut self,i:usize)->R<()>{if i>=self.slots.len()||self.slots[i].phase!=Phase::Pending||self.pending.iter().any(|&j|self.wire[j]==self.wire[i])||self.slots.iter().enumerate().any(|(j,s)|self.wire[j]==self.wire[i]&&matches!(s.phase,Phase::Admit|Phase::Active)){return Err(bad("invalid admission"))}self.pending.push_back(i);Ok(())}
 fn token(&mut self,i:usize,t:u32,ms:u128)->R<()>{let s=&mut self.slots[i];if t>=248320||s.tokens.len()>=self.cap{return Err(bad("invalid token or generation cap"))}s.first_ms.get_or_insert(ms);s.tokens.push(t);Ok(())}
 fn finish(&mut self,i:usize,why:&str,ms:u128)->R<()>{let s=&mut self.slots[i];if !matches!(why,"stop"|"length")&&!(why=="cancel"&&s.cancel_requested){return Err(bad("generation interrupted"))}if why=="length"&&s.tokens.len()!=self.cap{return Err(bad("premature context or KV capacity limit"))}s.finish=Some(why.into());s.end_ms=Some(ms);s.phase=Phase::Done;Ok(())}
 fn active_slot(&self,wire:usize)->R<usize>{let mut it=(0..self.slots.len()).filter(|&i|self.wire[i]==wire&&self.slots[i].phase==Phase::Active);let i=it.next().ok_or_else(||bad("unknown or inactive wire slot"))?;if it.next().is_some(){return Err(bad("ambiguous wire slot"))}Ok(i)}
 fn pending(&self)->R<usize>{self.pending.front().copied().ok_or_else(||bad("unowned prefill event"))}
 fn line(&mut self,line:&str,ms:u128)->R<()>{
  let f:Vec<_>=line.split_whitespace().collect();
  match f.first().copied(){
   Some("T") if f.len()==2=>{let i=self.pending()?;if self.slots[i].phase!=Phase::Pending||!self.slots[i].tokens.is_empty(){return Err(bad("duplicate first token"))}self.token(i,number(f.get(1))?,ms)?;}
   Some("DONE") if f.len()>=9=>{let i=self.pending()?;let count:usize=number(f.get(1))?;let prompt:usize=number(f.get(2))?;if self.slots[i].phase!=Phase::Pending||count!=1||self.slots[i].tokens.len()!=count||prompt!=self.prompt_lens[i]||!matches!(f[5],"stop"|"length"){return Err(bad("invalid BGEN initial terminal"))}self.slots[i].initial_finish=Some(f[5].into());self.slots[i].phase=Phase::Admit;}
   Some("BADM") if f.len()==3=>{let i=self.pending()?;let wire:usize=number(f.get(1))?;if wire!=self.wire[i]||self.slots[i].phase!=Phase::Admit{return Err(bad("admission order mismatch"))}self.pending.pop_front();let why=self.slots[i].initial_finish.clone().ok_or_else(||bad("missing initial terminal"))?;match f[2]{"1" if why=="length"&&self.cap>1=>self.slots[i].phase=Phase::Active,"0" if why=="stop"||self.cap==1=>self.finish(i,&why,ms)?,_=>return Err(bad("unexpected admission state"))}}
   Some("BT") if f.len()==3=>{let i=self.active_slot(number(f.get(1))?)?;let active=self.slots.iter().filter(|s|s.phase==Phase::Active).count();self.peak_active=self.peak_active.max(active);if active>1{self.overlap_tokens+=1;}self.token(i,number(f.get(2))?,ms)?;}
   Some("BDONE") if f.len()==5=>{let i=self.active_slot(number(f.get(1))?)?;let n:usize=number(f.get(2))?;let elapsed:f64=number(f.get(4))?;if self.slots[i].tokens.len()!=n||!elapsed.is_finite()||elapsed<0.{return Err(bad("invalid batch terminal"))}self.finish(i,f[3],ms)?;}
   Some("PP"|"RESUME"|"SAMPLE"|"INFO")=>{},
   Some("ERR"|"FATAL"|"BAD")=>return Err(bad("engine rejected or failed")),
   _=>return Err(bad("unrecognized engine event")),
  }
  Ok(())
 }
 fn complete(&self)->bool{self.pending.is_empty()&&self.slots.iter().all(|s|s.phase==Phase::Done)}
}
pub(crate) struct OwnedChild(pub(crate) Child);
impl Drop for OwnedChild{fn drop(&mut self){if self.0.try_wait().ok().flatten().is_none(){let _=self.0.kill();let _=self.0.wait();}}}
#[cfg(windows)]
#[repr(C)]
struct MemoryStatus{length:u32,load:u32,total_phys:u64,avail_phys:u64,total_page:u64,avail_page:u64,total_virtual:u64,avail_virtual:u64,extended:u64}
#[cfg(windows)]
#[link(name="kernel32")]
extern "system"{fn GlobalMemoryStatusEx(p:*mut MemoryStatus)->i32;}
#[cfg(windows)]
fn memory_mib()->R<(u64,u64)>{let mut m:MemoryStatus=unsafe{std::mem::zeroed()};m.length=std::mem::size_of::<MemoryStatus>() as u32;if unsafe{GlobalMemoryStatusEx(&mut m)}==0{return Err(bad("memory sensor unavailable"))}Ok((m.avail_phys/1048576,m.avail_page/1048576))}
#[cfg(not(windows))]
fn memory_mib()->R<(u64,u64)>{Err(bad("real probe supports the approved Windows host only"))}
pub(crate) struct Safety{real:bool,pub(crate) last:Instant,pub(crate) min_ram:u64,pub(crate) peak_vram:u64,pub(crate) peak_temp:u64,pub(crate) stage_peak_temp:u64,pub(crate) current_temp:u64,pub(crate) current_ram:u64,pub(crate) current_vram:u64,pub(crate) min_commit_headroom_mib:u64,pub(crate) current_commit_headroom_mib:u64,commit_floor_mib:u64}
pub(crate) fn verify_reservation()->R<()>{
 let base=std::env::var_os("LOCALAPPDATA").ok_or_else(||bad("missing local app data"))?;
 let path=std::path::PathBuf::from(base).join("Qwen4-LAN").join("harness-lab").join("harness-live.lock");
 let owner=std::env::var("QWEN_BATCH_PROBE_LEASE_OWNER").map_err(|_|bad("run real probe through the guarded runner"))?;
 let (pid,nonce)=owner.split_once('-').ok_or_else(||bad("invalid owner"))?;
 if pid.parse::<u32>().ok().filter(|p|*p>0).is_none()||nonce.len()!=32||!nonce.bytes().all(|b|b.is_ascii_hexdigit()){return Err(bad("invalid owner"))}
 if std::fs::read_to_string(path).map_err(|_|bad("reservation unavailable"))?!=owner{return Err(bad("reservation ownership changed"))}
 Ok(())
}
impl Safety{
 pub(crate) fn new(real:bool)->Self{Self{real,last:Instant::now()-Duration::from_secs(2),min_ram:u64::MAX,peak_vram:0,peak_temp:0,stage_peak_temp:0,current_temp:0,current_ram:0,current_vram:0,min_commit_headroom_mib:u64::MAX,current_commit_headroom_mib:0,commit_floor_mib:0}}
 pub(crate) fn require_commit_headroom(&mut self,minimum_mib:u64){self.commit_floor_mib=minimum_mib;}
 pub(crate) fn sample(&mut self,cold:bool)->R<()>{
  if !self.real{return Ok(())}
  if !cold&&self.last.elapsed()<Duration::from_millis(750){return Ok(())}
  self.last=Instant::now();verify_reservation()?;let (ram,commit)=memory_mib()?;self.current_ram=ram;self.min_ram=self.min_ram.min(ram);
  self.current_commit_headroom_mib=commit;self.min_commit_headroom_mib=self.min_commit_headroom_mib.min(commit);
  if commit<self.commit_floor_mib{return Err(format!("host commit headroom protection threshold: {commit} MiB < {} MiB",self.commit_floor_mib))}
  if ram<if cold{14336}else{native_batch_scheduler::HARD_RAM_MIB}{return Err(bad("host memory protection threshold"))}
  let mut c=OwnedChild(Command::new("nvidia-smi").args(["--query-gpu=temperature.gpu,memory.used","--format=csv,noheader,nounits"]).stdout(Stdio::piped()).stderr(Stdio::null()).spawn().map_err(|e|e.to_string())?);
  let end=Instant::now()+Duration::from_secs(3);
  loop{if let Some(s)=c.0.try_wait().map_err(|e|e.to_string())?{if !s.success(){return Err(bad("GPU sensor failed"))}break}if Instant::now()>=end{return Err(bad("GPU sensor timeout"))}thread::sleep(Duration::from_millis(20))}
  let mut text=String::new();std::io::Read::read_to_string(&mut c.0.stdout.take().ok_or_else(||bad("GPU sensor pipe"))?,&mut text).map_err(|e|e.to_string())?;
  let rows:Vec<_>=text.lines().collect();if rows.len()!=1{return Err(bad("unexpected GPU count"))}
  let values:Vec<u64>=rows[0].split(',').map(|s|s.trim().parse().map_err(|_|bad("invalid GPU sample"))).collect::<R<_>>()?;
  if values.len()!=2{return Err(bad("invalid GPU sample"))}self.current_temp=values[0];self.current_vram=values[1];self.peak_temp=self.peak_temp.max(values[0]);self.stage_peak_temp=self.stage_peak_temp.max(values[0]);self.peak_vram=self.peak_vram.max(values[1]);if values[0]>=if cold{70}else{native_batch_scheduler::HARD_GPU_C}{return Err(bad("GPU temperature protection threshold"))}if values[1]>=native_batch_scheduler::HARD_VRAM_MIB{return Err(bad("GPU memory protection threshold"))}Ok(())
 }
 fn cool_between_groups(&mut self)->R<u128>{
  if !self.real{return Ok(0)}
  self.last=Instant::now()-Duration::from_secs(2);self.sample(false)?;
  if self.current_temp<native_batch_scheduler::PAUSE_GPU_C{return Ok(0)}
  let start=Instant::now();
  while self.current_temp>native_batch_scheduler::RESUME_GPU_C{if start.elapsed()>Duration::from_secs(60){return Err(bad("cooldown deadline"))}thread::sleep(Duration::from_secs(1));self.sample(false)?;}
  Ok(start.elapsed().as_millis())
 }
}
fn recv(rx:&mpsc::Receiver<String>,end:Instant,safety:&mut Safety)->R<String>{
 loop{safety.sample(false)?;if Instant::now()>=end{return Err(bad("engine deadline"))}match rx.recv_timeout(Duration::from_millis(100)){Ok(s)=>return Ok(s),Err(mpsc::RecvTimeoutError::Timeout)=>{},Err(_)=>return Err(bad("engine disconnected"))}}
}
fn command(workload:Workload,i:usize,wire:usize)->String{format!("BGEN {wire} {} temperature=0 seed=42 {}\n",workload.cap(),workload.prompt(i).iter().map(u32::to_string).collect::<Vec<_>>().join(","))}
struct ResultRun{trace:Transcript,elapsed:u128,startup:u128,safety:Safety,cooldown_ms:u128,co_acks:usize}
const ABBA:[usize;4]=[1,2,2,1];
const ABCCBA:[usize;6]=[1,2,4,4,2,1];
const AABCCBA:[usize;7]=[1,1,2,4,4,2,1];
const ACCA:[usize;4]=[1,4,4,1];
const SOAK:[usize;12]=[1,4,4,4,4,4,4,4,4,4,4,1];
const CO_PLAN:[usize;6]=[1,4,4,4,4,1];
fn co_arm(workload:Workload,trial:usize)->bool{workload.co()&&matches!(trial,2|3)}
fn adaptive_trial(input:&mpsc::Sender<String>,rx:&mpsc::Receiver<String>,deadline:Instant,safety:&mut Safety,trace:&mut Transcript,start:Instant,cancel_one:bool)->R<u128>{
 let mut s=Scheduler::new(Profile::new(4,CONTEXT,8).ok_or_else(||bad("invalid scheduler profile"))?);
 let mut leases:Vec<Option<Lease>>=vec![None;trace.slots.len()];
 for i in 0..trace.slots.len(){if s.submit(Request{id:i as u64,kind:Kind::Text,prompt:trace.prompt_lens[i],output:trace.cap})!=Submit::Queued{return Err(bad("scheduler refused valid request"))}}
 let mut cooldown=0;let mut cancel_sent=false;let mut observed=None;let mut health=Health::Paused;
 while !trace.complete(){
  safety.sample(false)?;let now=start.elapsed().as_millis() as u64;
  if Instant::now()>=deadline{return Err(bad("adaptive experiment deadline"))}
  let sample=if safety.real{Sample{observed_ms:safety.last.saturating_duration_since(start).as_millis() as u64,gpu_c:safety.current_temp,vram_mib:safety.current_vram,ram_mib:safety.current_ram,lease_valid:true}}else{Sample{observed_ms:now,gpu_c:50,vram_mib:6900,ram_mib:9500,lease_valid:true}};
  // Feed each sensor observation once, not once per token. Dispatch still checks freshness.
  if observed!=Some(sample.observed_ms){health=s.observe(now,sample);observed=Some(sample.observed_ms);}
  if s.drain_required(){return Err(bad("adaptive scheduler tripped"))}
  for (lease,r) in s.dispatch(now){
   let i=r.id as usize;trace.wire[i]=lease.slot;trace.enqueue(i)?;leases[i]=Some(lease);
   input.send(command(Workload::Adaptive,i,lease.slot)).map_err(|_|bad("adaptive input disconnected"))?;
  }
  if cancel_one&&!cancel_sent&&trace.peak_active==4&&trace.slots[1].phase==Phase::Active{
   let Cancel::Stop(l)=s.cancel(1) else{return Err(bad("cancel ownership missing"))};
   trace.slots[1].cancel_requested=true;cancel_sent=true;
   input.send(format!("BSTOP {}\n",l.slot)).map_err(|_|bad("cancel input disconnected"))?;
  }
  if s.active_count()==0{
   if health!=Health::Paused{return Err(bad("adaptive scheduler stalled"))}
   let t=Instant::now();thread::sleep(Duration::from_millis(250));cooldown+=t.elapsed().as_millis();if cooldown>60000{return Err(bad("adaptive cooldown deadline"))}continue
  }
  let line=recv(rx,deadline,safety)?;trace.line(&line,start.elapsed().as_millis())?;
  for (i,entry) in leases.iter_mut().enumerate(){if trace.slots[i].phase==Phase::Done{if let Some(l)=entry.take(){if !s.terminal(l){return Err(bad("terminal ownership mismatch"))}}}}
 }
 if s.active_count()!=0||leases.iter().any(Option::is_some)||cancel_one&&!cancel_sent{return Err(bad("adaptive trial failed to drain or cancel"))}
 Ok(cooldown)
}
fn run_trials(mut cmd:Command,allocated:usize,requests:usize,trials:&[usize],workload:Workload,real:bool)->R<Vec<ResultRun>>{
 if requests==0||requests>PROMPTS.len()||trials.is_empty()||trials.iter().any(|&w|w==0||w>allocated||requests%w!=0){return Err(bad("invalid trial plan"))}
 let mut safety=Safety::new(real);safety.sample(true)?;
 let start=Instant::now();
 let mut child=OwnedChild(cmd.env_remove("QWEN_BATCH_PROBE_LEASE_OWNER").stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().map_err(|e|e.to_string())?);
 let mut pipe=child.0.stdin.take().ok_or_else(||bad("stdin unavailable"))?;
 // A full input pipe must not stop the reader or its resource/lease checks.
 // Only one group is queued; each is drained before submitting the next.
 // Outstanding input is bounded by the group size or the scheduler's active
 // leases; do not block the resource-monitoring reader behind the writer.
 let (stdin,input)=mpsc::channel::<String>();
 thread::spawn(move||{while let Ok(text)=input.recv(){if pipe.write_all(text.as_bytes()).and_then(|_|pipe.flush()).is_err(){break}}});
 let stdout=child.0.stdout.take().ok_or_else(||bad("stdout unavailable"))?;
 let (tx,rx)=mpsc::sync_channel(128);
 thread::spawn(move||{for line in BufReader::new(stdout).lines(){match line{Ok(s) if s.len()<=16384=>if tx.send(s).is_err(){break},_=>break}}});
 let end=Instant::now()+Duration::from_secs(150);let mut slots=None;let mut co_info=None;
 loop{let line=recv(&rx,end,&mut safety)?;if line.starts_with("INFO "){for f in line.split_whitespace(){if let Some(n)=f.strip_prefix("batch_slots="){slots=Some(n.parse::<usize>().map_err(|_|bad("invalid slot count"))?);}}if batch_co_read_contract::supports(&line,allocated){co_info=Some(line);}}
 else if line.starts_with("READY "){let n:usize=line.split_whitespace().nth(1).ok_or_else(||bad("missing context"))?.parse().map_err(|_|bad("invalid context"))?;if n!=workload.context()||(0..requests).any(|i|workload.len(i)+workload.cap()>n)||slots!=Some(allocated){return Err(bad("engine did not negotiate requested bounded batch profile"))}break}
 else if line.starts_with("ERR")||line.starts_with("FATAL"){return Err(bad("engine startup failed"))}}
 if workload.co()&&co_info.is_none(){return Err(bad("engine did not negotiate co_read=1"))}
 if workload.co()&&real{eprintln!("CO_READ_NEGOTIATED slots={allocated}")}
 let startup=start.elapsed().as_millis();
 let deadline=Instant::now()+Duration::from_secs(if workload.paced(){480}else{180});
 let mut results=Vec::with_capacity(trials.len());
 for (trial_index,&width) in trials.iter().enumerate(){
 let mut safety=Safety::new(real);safety.sample(false)?;
 let start=Instant::now();let mut trace=Transcript::for_workload(workload,requests,width);let mut cooldown_ms=0;let mut co_acks=0;
 if matches!(workload,Workload::Adaptive)&&width==4{
 cooldown_ms=adaptive_trial(&stdin,&rx,deadline,&mut safety,&mut trace,start,trial_index==2)?;
 }else{for first in (0..requests).step_by(width){
 if workload.paced(){cooldown_ms+=safety.cool_between_groups()?;if Instant::now()>=deadline{return Err(bad("experiment deadline"))}}
 let last=first+width;let mut text=String::new();
 for i in first..last{trace.enqueue(i)?;}
 let mut co_group=if co_arm(workload,trial_index){
  let ids:Vec<_>=(first..last).map(|i|workload.prompt(i)).collect();
  let prompts:Vec<_>=ids.iter().enumerate().map(|(i,ids)|batch_co_read_contract::Prompt{slot:trace.wire[first+i],ids,max_new:workload.cap()}).collect();
  let info=co_info.as_deref().ok_or_else(||bad("missing co negotiation"))?;
  let mut g=if matches!(workload,Workload::CoReadBounded){batch_co_read_contract::Group::bounded_candidate(info,allocated,workload.context(),&prompts)}else{batch_co_read_contract::Group::new(info,allocated,workload.context(),&prompts)}.map_err(bad)?;
  text=g.take_commands().ok_or_else(||bad("co group already issued"))?;Some(g)
 }else{for i in first..last{text.push_str(&command(workload,i,trace.wire[i]));}None};
  stdin.send(text).map_err(|_|bad("engine input disconnected"))?;
 while trace.slots[first..last].iter().any(|s|s.phase!=Phase::Done){
  let line=recv(&rx,deadline,&mut safety)?;
  if let Some(g)=co_group.as_mut(){if g.observe(&line).map_err(|e|format!("{e}: {line}"))?{co_acks+=1;if real{eprintln!("CO_READ_ACK {line}")}continue}}
  trace.line(&line,start.elapsed().as_millis())?;
 }
 if co_group.as_ref().is_some_and(|g|!g.fully_acknowledged()){return Err(format!("co group completed with {co_acks}/{} BCOK acknowledgements",width-1))}
 }
 }
 if !trace.complete(){return Err(bad("undrained trial"))}
 let elapsed=start.elapsed().as_millis();
 safety.last=Instant::now()-Duration::from_secs(2);safety.sample(false)?;
 if real{eprintln!("PROBE_TRIAL mode={width} requests={requests} elapsed_ms={elapsed} cooldown_ms={cooldown_ms} free_ram={} vram={} gpu_c={}",safety.current_ram,safety.current_vram,safety.current_temp);}
 results.push(ResultRun{trace,elapsed,startup:if results.is_empty(){startup}else{0},safety,cooldown_ms,co_acks});
 }
 stdin.send("QUIT\n".into()).map_err(|_|bad("engine input disconnected"))?;drop(stdin);
 let end=Instant::now()+Duration::from_secs(10);loop{if let Some(s)=child.0.try_wait().map_err(|e|e.to_string())?{if !s.success(){return Err(bad("engine exit failed"))}break}if Instant::now()>=end{return Err(bad("engine shutdown timeout"))}thread::sleep(Duration::from_millis(50))}
 Ok(results)
}
fn run(cmd:Command,parallel:bool,real:bool)->R<ResultRun>{
 let width=if parallel{2}else{1};
 run_trials(cmd,width,2,&[width],Workload::Short,real)?.pop().ok_or_else(||bad("missing trial"))
}
fn fixture(allocated:usize,requests:usize,trials:&[usize],workload:Workload)->R<()>{
 let stdin=io::stdin();let mut lines=stdin.lock().lines();println!("INFO batch_slots={allocated} co_read=1");println!("READY {} stop",workload.context());io::stdout().flush().map_err(|e|e.to_string())?;
 let first=|i:usize,slot:usize|{println!("T {}",1000+workload.input_index(i)*100);println!("DONE 1 {} 1 1 length 0 0 0",workload.len(i));println!("BADM {slot} 1");};
 let step=|i:usize,slot:usize,t:usize|println!("BT {slot} {}",1000+workload.input_index(i)*100+t);
 let output_count=if workload.agent(){16}else{workload.cap()};
 let finish=if workload.agent(){"stop"}else{"length"};
 let done=|slot|println!("BDONE {slot} {output_count} {finish} 10");
 for (trial,&width) in trials.iter().enumerate(){
 for start in (0..requests).step_by(width){
 if co_arm(workload,trial){
  for wire in 1..width{
   let l=lines.next().ok_or_else(||bad("missing fixture BCO"))?.map_err(|e|e.to_string())?;
   let ids=workload.prompt(start+wire).iter().map(u32::to_string).collect::<Vec<_>>().join(",");
   if l!=format!("BCO {wire} {ids}"){return Err(bad("wrong fixture BCO"))}
  }
 }
 for wire in 0..width{
  let l=lines.next().ok_or_else(||bad("missing command"))?.map_err(|e|e.to_string())?;
  if l!=command(workload,start+wire,wire).trim_end(){return Err(bad("unexpected fixture request"))}
  if wire==0&&co_arm(workload,trial){for s in 1..width{println!("BCOK {s} {}",workload.len(start+s));}}
  first(start+wire,wire);
 }
 for t in 1..output_count{for wire in 0..width{step(start+wire,wire,t);}}
 for wire in 0..width{done(wire);}
 io::stdout().flush().map_err(|e|e.to_string())?;
 }
 }
 if lines.next().transpose().map_err(|e|e.to_string())?.as_deref()!=Some("QUIT"){return Err(bad("fixture missing quit"))}Ok(())
}
fn common_prefix(a:&[u32],b:&[u32])->usize{a.iter().zip(b).take_while(|(x,y)|x==y).count()}
fn matches(a:&ResultRun,b:&ResultRun)->bool{a.trace.slots.len()==b.trace.slots.len()&&a.trace.slots.iter().zip(&b.trace.slots).all(|(x,y)|x.tokens==y.tokens&&x.finish==y.finish)}
fn adaptive_fixture()->R<()>{
 let w=Workload::Adaptive;let input=io::stdin();let mut lines=input.lock().lines();
 println!("INFO batch_slots=4");println!("READY 4096 stop");io::stdout().flush().map_err(|e|e.to_string())?;
 for (trial,&width) in ACCA.iter().enumerate(){for first in (0..8).step_by(width){
  let mut wires=vec![];
  for i in first..first+width{
   let l=lines.next().ok_or_else(||bad("missing adaptive command"))?.map_err(|e|e.to_string())?;
   let wire:usize=l.split_whitespace().nth(1).ok_or_else(||bad("missing wire"))?.parse().map_err(|_|bad("invalid wire"))?;
   if wire>=4||wires.contains(&wire)||l!=command(w,i,wire).trim_end(){return Err(bad("invalid adaptive fixture command"))}
   wires.push(wire);println!("T {}",1000+i*100);println!("DONE 1 {} 1 1 length 0 0 0",w.len(i));println!("BADM {wire} 1");
  }
  for (i,&wire) in wires.iter().enumerate(){println!("BT {wire} {}",1000+(first+i)*100+1)}
  io::stdout().flush().map_err(|e|e.to_string())?;
  let cancel=trial==2&&first==0;
  if cancel{
   let l=lines.next().ok_or_else(||bad("missing cancel command"))?.map_err(|e|e.to_string())?;
   if l!=format!("BSTOP {}",wires[1]){return Err(bad("wrong cancellation target"))}
   println!("BT {} 1102",wires[1]);println!("BDONE {} 3 cancel 10",wires[1]);
  }
  for t in 2..w.cap(){for (i,&wire) in wires.iter().enumerate(){if !cancel||i!=1{println!("BT {wire} {}",1000+(first+i)*100+t)}}}
  for (i,&wire) in wires.iter().enumerate(){if !cancel||i!=1{println!("BDONE {wire} {} length 10",w.cap())}}
  io::stdout().flush().map_err(|e|e.to_string())?;
 }}
 if lines.next().transpose().map_err(|e|e.to_string())?.as_deref()!=Some("QUIT"){return Err(bad("adaptive fixture missing quit"))}Ok(())
}
fn cancellation_isolated(r:&[ResultRun])->bool{
 if r.len()!=4||r.iter().any(|t|t.trace.slots.len()!=8){return false}
 let a=&r[0].trace.slots;let b=&r[2].trace.slots;
 a.iter().zip(b).enumerate().all(|(i,(x,y))|if i==1{
  y.cancel_requested&&y.finish.as_deref()==Some("cancel")&&!y.tokens.is_empty()&&y.tokens.len()<x.tokens.len()&&x.tokens.starts_with(&y.tokens)
 }else{x.tokens==y.tokens&&x.finish==y.finish&&!y.cancel_requested})
}
fn adaptive_ok(r:&[ResultRun])->bool{
 r.len()==4&&r.iter().all(|t|t.trace.complete()&&t.trace.slots.len()==8&&t.trace.wire.iter().all(|&w|w<4))&&
 r[0].trace.slots.iter().all(|s|s.tokens.len()==128)&&matches(&r[0],&r[1])&&matches(&r[0],&r[3])&&
 r[0].trace.peak_active==1&&r[3].trace.peak_active==1&&r[1].trace.peak_active==4&&r[2].trace.peak_active==4&&cancellation_isolated(r)
}
fn controlled_ok(r:&[ResultRun],plan:&[usize],requests:usize,workload:Workload)->bool{
 if matches!(workload,Workload::Adaptive){return plan==ACCA&&requests==8&&adaptive_ok(r)}
 if workload.co(){
  return requests==4&&plan==CO_PLAN&&r.len()==6&&r.iter().zip(plan).enumerate().all(|(i,(t,&width))|
   matches(&r[0],t)&&t.trace.complete()&&t.trace.slots.len()==requests&&t.trace.slots.iter().all(|s|s.tokens.len()==workload.cap())&&
   (if co_arm(workload,i){t.co_acks==3&&t.trace.peak_active==4&&t.trace.overlap_tokens>0}
    else{t.co_acks==0&&if width==1{t.trace.peak_active==1&&t.trace.overlap_tokens==0}else{(1..=width).contains(&t.trace.peak_active)}}))
 }
 !r.is_empty()&&r.len()==plan.len()&&r.iter().zip(plan).all(|(t,&width)|
  matches(&r[0],t)&&t.trace.slots.iter().all(|s|if workload.agent(){!s.tokens.is_empty()&&s.tokens.len()<=workload.cap()&&s.finish.as_deref()==Some("stop")}else{s.tokens.len()==workload.cap()})&&
  t.trace.slots.len()==requests&&(if workload.agent(){t.trace.peak_active<=width&&(width==1||t.trace.overlap_tokens>0)}else{t.trace.peak_active==width&&(t.trace.overlap_tokens>0)==(width>1)})&&same_input_ok(t,workload))
}
fn same_input_ok(r:&ResultRun,workload:Workload)->bool{
 !matches!(workload,Workload::Focus)||r.trace.slots.first().is_some_and(|first|
 r.trace.slots.iter().all(|s|s.tokens==first.tokens&&s.finish==first.finish))
}
fn controlled_report(r:&[ResultRun],plan:&[usize],requests:usize,workload:Workload,real:bool)->R<()>{
 let ok=controlled_ok(r,plan,requests,workload);
 let mut rows=Vec::new();
 for (trial_index,(t,&width)) in r.iter().zip(plan).enumerate(){
  let tokens=t.trace.slots.iter().map(|s|s.tokens.len()).sum::<usize>();
  let prefix:Vec<_>=r[0].trace.slots.iter().zip(&t.trace.slots).map(|(a,b)|common_prefix(&a.tokens,&b.tokens)).collect();
  let first:Vec<_>=t.trace.slots.iter().map(|s|s.first_ms.unwrap()).collect();
  let completion:Vec<_>=t.trace.slots.iter().map(|s|s.end_ms.unwrap()).collect();
  let metrics=if real{format!(",\"total_tps\":{:.3},\"sampled_min_free_ram_mib\":{},\"sampled_peak_vram_mib\":{},\"sampled_peak_gpu_c\":{},\"end_free_ram_mib\":{},\"end_vram_mib\":{},\"end_gpu_c\":{},\"cooldown_ms\":{}",tokens as f64*1000./t.elapsed.max(1) as f64,t.safety.min_ram,t.safety.peak_vram,t.safety.peak_temp,t.safety.current_ram,t.safety.current_vram,t.safety.current_temp,t.cooldown_ms)}else{String::new()};
  let mode=if width==1{"serial".into()}else if co_arm(workload,trial_index){"co-read4".into()}else if matches!(workload,Workload::Adaptive){if trial_index==2{"adaptive4-cancel".into()}else{"adaptive4".into()}}else{format!("batch{width}")};
  let mut outputs=if workload.agent()||workload.co()||matches!(workload,Workload::ScaleMixed){format!(",\"output_ids\":{:?},\"finish_reasons\":{:?}",t.trace.slots.iter().map(|s|&s.tokens).collect::<Vec<_>>(),t.trace.slots.iter().map(|s|s.finish.as_deref().unwrap_or("missing")).collect::<Vec<_>>())}else if matches!(workload,Workload::Adaptive){format!(",\"wire_slots\":{:?},\"finish_reasons\":{:?},\"output_counts\":{:?}",t.trace.wire,t.trace.slots.iter().map(|s|s.finish.as_deref().unwrap_or("missing")).collect::<Vec<_>>(),t.trace.slots.iter().map(|s|s.tokens.len()).collect::<Vec<_>>())}else{String::new()};
  if workload.co(){outputs.push_str(&format!(",\"co_read_acknowledgements\":{}",t.co_acks));}
  rows.push(format!("{{\"mode\":\"{}\",\"startup_ms\":{},\"elapsed_ms\":{},\"tokens\":{},\"common_prefix_tokens\":{:?},\"token_equivalence\":{},\"overlap_tokens\":{},\"peak_active_slots\":{},\"first_token_ms\":{:?},\"completion_ms\":{:?}{}{} }}",mode,t.startup,t.elapsed,tokens,prefix,matches(&r[0],t),t.trace.overlap_tokens,t.trace.peak_active,first,completion,metrics,outputs));
 }
 let prompt_lens:Vec<_>=(0..requests).map(|i|workload.len(i)).collect();
 // Pairwise comparisons are diagnostics, not an exemption from the
 // original full-run token/finish equivalence criterion.
 let mut comparisons=Vec::new();
 for i in 0..r.len(){for j in i+1..r.len(){
  let prefix:Vec<_>=r[i].trace.slots.iter().zip(&r[j].trace.slots).map(|(a,b)|common_prefix(&a.tokens,&b.tokens)).collect();
  comparisons.push(format!("{{\"a\":{},\"b\":{},\"common_prefix_tokens\":{:?},\"equal\":{}}}",i+1,j+1,prefix,matches(&r[i],&r[j])));
 }}
 let warm_equal=r.len()>1&&r[1..].iter().all(|t|matches(&r[1],t));
 let same_input=if matches!(workload,Workload::Focus){r.iter().all(|t|same_input_ok(t,workload)).to_string()}else{"null".into()};
 let same_input_prefix:Vec<Vec<usize>>=if matches!(workload,Workload::Focus){r.iter().map(|t|t.trace.slots.iter().map(|s|common_prefix(&t.trace.slots[0].tokens,&s.tokens)).collect()).collect()}else{Vec::new()};
 let adaptive=matches!(workload,Workload::Adaptive);
 let order=if adaptive{"ACCA"}else{match (requests,plan.len()){(2|6|8,4)=>"ABBA",(4,4)=>"ACCA",(4,6)=>"ABCCBA",(4,7)=>"AABCCBA",(4,12)=>"ACCCCCCCCCCA",_=>return Err(bad("invalid controlled report plan"))}};
 let extra=if adaptive{format!(",\"cancellation_isolated\":{},\"uncancelled_trials_equal\":{}",cancellation_isolated(r),r.len()==4&&matches(&r[0],&r[1])&&matches(&r[0],&r[3]))}else{String::new()};
 println!("{{\"scope\":\"{}\",\"workload\":\"{}\",\"prompt_tokens\":{:?},\"max_new_per_request\":{},\"allocated_slots\":{},\"trial_order\":\"{}\",\"expert_freeze_requested\":{},\"trials\":[{}],\"pairwise\":[{}],\"warm_equivalence\":{},\"same_input_equivalence\":{},\"same_input_prefix_by_trial\":{:?},\"ok\":{}{} }}",if real{"same engine process; fixed raw prompts; serving BGEN"}else{"synthetic IPC child; no model performance measurement"},workload.name(),prompt_lens,workload.cap(),if adaptive{4}else{requests},order,real,rows.join(","),comparisons.join(","),warm_equal,same_input,same_input_prefix,ok,extra);
 if !ok{return Err(bad("controlled repeatability, token count, or overlap criterion failed"))}Ok(())
}
fn report(a:&ResultRun,b:&ResultRun,control:Option<&ResultRun>,real:bool)->R<()>{
 let equal=matches(a,b);
 let overlap=b.trace.overlap_tokens>0;
 let tokens=|r:&ResultRun|r.trace.slots.iter().map(|s|s.tokens.len()).sum::<usize>();
 let tps=|r:&ResultRun|tokens(r) as f64*1000./(r.elapsed.max(1) as f64);
 let sample=|r:&ResultRun|if real{format!(",\"sampled_min_free_ram_mib\":{},\"sampled_peak_vram_mib\":{},\"sampled_peak_gpu_c\":{}",r.safety.min_ram,r.safety.peak_vram,r.safety.peak_temp)}else{String::new()};
 let row=|r:&ResultRun|format!("{{\"startup_ms\":{},\"elapsed_ms\":{},\"tokens\":{},\"ttft_ms\":[{},{}],\"completion_ms\":[{},{}]{}{} }}",r.startup,r.elapsed,tokens(r),r.trace.slots[0].first_ms.unwrap(),r.trace.slots[1].first_ms.unwrap(),r.trace.slots[0].end_ms.unwrap(),r.trace.slots[1].end_ms.unwrap(),if real{format!(",\"total_tps\":{:.3}",tps(r))}else{String::new()},sample(r));
 let compare=|x:&ResultRun,y:&ResultRun|format!("[{},{}]",common_prefix(&x.trace.slots[0].tokens,&y.trace.slots[0].tokens),common_prefix(&x.trace.slots[1].tokens,&y.trace.slots[1].tokens));
 let stable=control.is_none_or(|c|matches(a,c));
 let control_json=control.map(|c|format!(",\"serial_repeat\":{},\"serial_repeat_equivalence\":{},\"serial_repeat_common_prefix\":{}",row(c),stable,compare(a,c))).unwrap_or_default();
 println!("{{\"scope\":\"{}\",\"serial\":{},\"batch2\":{},\"token_equivalence\":{},\"common_prefix_tokens\":{},\"overlap_tokens\":{},\"ok\":{}{} }}",if real{"actual engine; two fixed raw-token prompts; sequential launches"}else{"synthetic IPC child; no model or GPU performance measurement"},row(a),row(b),equal,compare(a,b),b.trace.overlap_tokens,equal&&overlap&&stable,control_json);
 if !equal||!overlap||!stable{return Err(bad("token equivalence, repeatability or actual overlap criterion failed"))}Ok(())
}
fn main()->R<()>{
 let args:Vec<_>=std::env::args().skip(1).collect();
 if args.first().map(String::as_str)==Some("--fixture-engine"){
  return match args.get(1).map(String::as_str){Some("1")=>fixture(1,2,&[1],Workload::Short),Some("2")=>fixture(2,2,&[2],Workload::Short),Some("abba")=>fixture(2,2,&ABBA,Workload::Short),Some("abccba")=>fixture(4,4,&ABCCBA,Workload::Short),Some("mixed")=>fixture(4,4,&AABCCBA,Workload::Mixed),Some("focus")=>fixture(4,4,&AABCCBA,Workload::Focus),Some("long")=>fixture(4,4,&AABCCBA,Workload::Long),Some("saturation")=>fixture(4,4,&AABCCBA,Workload::Saturation),Some("paced")=>fixture(4,4,&ACCA,Workload::Paced),Some("agent")=>fixture(4,4,&ACCA,Workload::Agent),Some("agent-contract")=>fixture(4,4,&ACCA,Workload::AgentContract),Some("soak")=>fixture(4,4,&SOAK,Workload::Soak),Some("scale6")=>fixture(6,6,&[1,6,6,1],Workload::Scale),Some("scale8")=>fixture(8,8,&[1,8,8,1],Workload::Scale),Some("adaptive")=>adaptive_fixture(),Some("co-read")=>fixture(4,4,&CO_PLAN,Workload::CoRead),Some("co-read-bounded")=>fixture(4,4,&CO_PLAN,Workload::CoReadBounded),Some("scale-mixed")=>fixture(8,8,&[1,8,8,1],Workload::ScaleMixed),_=>Err(bad("invalid fixture mode"))}
 }
 if args==["--self-test"]{
  let exe=std::env::current_exe().map_err(|e|e.to_string())?;let launch=|n:&str|{let mut c=Command::new(&exe);c.args(["--fixture-engine",n]).stderr(Stdio::null());c};
  let a=run(launch("1"),false,false)?;let b=run(launch("2"),true,false)?;report(&a,&b,None,false)?;
  let mut controlled=run_trials(launch("abba"),2,2,&ABBA,Workload::Short,false)?;
  controlled_report(&controlled,&ABBA,2,Workload::Short,false)?;
  controlled[2].trace.slots[1].tokens[0]+=1;
  if controlled_ok(&controlled,&ABBA,2,Workload::Short){return Err(bad("controlled mutation escaped verifier"))}
  let mut matrix=run_trials(launch("abccba"),4,4,&ABCCBA,Workload::Short,false)?;
  controlled_report(&matrix,&ABCCBA,4,Workload::Short,false)?;
  matrix[2].trace.peak_active=3;
  if controlled_ok(&matrix,&ABCCBA,4,Workload::Short){return Err(bad("missing fourth slot escaped verifier"))}
  controlled_report(&run_trials(launch("mixed"),4,4,&AABCCBA,Workload::Mixed,false)?,&AABCCBA,4,Workload::Mixed,false)?;
  controlled_report(&run_trials(launch("long"),4,4,&AABCCBA,Workload::Long,false)?,&AABCCBA,4,Workload::Long,false)?;
  controlled_report(&run_trials(launch("saturation"),4,4,&AABCCBA,Workload::Saturation,false)?,&AABCCBA,4,Workload::Saturation,false)?;
  controlled_report(&run_trials(launch("paced"),4,4,&ACCA,Workload::Paced,false)?,&ACCA,4,Workload::Paced,false)?;
  controlled_report(&run_trials(launch("agent"),4,4,&ACCA,Workload::Agent,false)?,&ACCA,4,Workload::Agent,false)?;
  controlled_report(&run_trials(launch("agent-contract"),4,4,&ACCA,Workload::AgentContract,false)?,&ACCA,4,Workload::AgentContract,false)?;
  controlled_report(&run_trials(launch("soak"),4,4,&SOAK,Workload::Soak,false)?,&SOAK,4,Workload::Soak,false)?;
  for (n,label) in [(6,"scale6"),(8,"scale8")]{let p=[1,n,n,1];controlled_report(&run_trials(launch(label),n,n,&p,Workload::Scale,false)?,&p,n,Workload::Scale,false)?;}
  let mut co=run_trials(launch("co-read"),4,4,&CO_PLAN,Workload::CoRead,false)?;
  controlled_report(&co,&CO_PLAN,4,Workload::CoRead,false)?;
  co[2].co_acks=2;if controlled_ok(&co,&CO_PLAN,4,Workload::CoRead){return Err(bad("missing BCOK escaped verifier"))}
  controlled_report(&run_trials(launch("co-read-bounded"),4,4,&CO_PLAN,Workload::CoReadBounded,false)?,&CO_PLAN,4,Workload::CoReadBounded,false)?;
  let mixed8=[1,8,8,1];controlled_report(&run_trials(launch("scale-mixed"),8,8,&mixed8,Workload::ScaleMixed,false)?,&mixed8,8,Workload::ScaleMixed,false)?;
  let mut adaptive=run_trials(launch("adaptive"),4,8,&ACCA,Workload::Adaptive,false)?;
  controlled_report(&adaptive,&ACCA,8,Workload::Adaptive,false)?;
  adaptive[2].trace.slots[2].tokens[0]+=1;
  if adaptive_ok(&adaptive){return Err(bad("cross-slot mutation escaped cancellation verifier"))}
  let mut focus=run_trials(launch("focus"),4,4,&AABCCBA,Workload::Focus,false)?;
  controlled_report(&focus,&AABCCBA,4,Workload::Focus,false)?;
  // Every trial can agree with its own baseline while identical requests
  // differ by slot. This must still fail.
  for trial in &mut focus{trial.trace.slots[1].tokens[0]+=1;}
  if controlled_ok(&focus,&AABCCBA,4,Workload::Focus){return Err(bad("same-input mutation escaped verifier"))}
  return Ok(())
 }
 if args.len()<5||args[0]!="--real"||args[3]!="--"{return Err(bad("usage: --self-test | --real ENGINE CWD -- APPROVED_ENGINE_ARGS"))}
 let extra=&args[4..];
 let scale=matches!(std::env::var("QWEN_BATCH_PROBE_WORKLOAD").as_deref(),Ok("scale"|"scale-mixed"));
 let context=if scale{"2048"}else{"4096"};
 if extra.iter().any(|a|a=="--batch"||a=="--slots"||a.starts_with("--batch=")||a.starts_with("--slots="))||extra.iter().filter(|a|a.as_str()=="--max-context").count()!=1||!extra.windows(2).any(|w|w[0]=="--max-context"&&w[1]==context){return Err(bad("unapproved batch/context profile"))}
 let launch=|n:&str,tag:&str|{let mut c=Command::new(&args[1]);c.current_dir(&args[2]).arg("--serve");let mut profile=false;for a in extra{if profile{c.arg(format!("{a}-{tag}"));profile=false;}else{c.arg(a);profile=a=="--expert-profile";}}c.args(["--batch",n]).stderr(Stdio::inherit());c};
 if let Ok(mode)=std::env::var("QWEN_BATCH_PROBE_CONTROLLED"){
  if extra.iter().any(|a|a.starts_with("--basinkv")){return Err(bad("controlled batch requires general KV"))}
  let wide6=[1,6,6,1];let wide8=[1,8,8,1];
  let (slots,plan)=match mode.as_str(){"1"|"2" if !scale=>(2,ABBA.as_slice()),"4" if !scale=>(4,ABCCBA.as_slice()),"6" if scale=>(6,wide6.as_slice()),"8" if scale=>(8,wide8.as_slice()),_=>return Err(bad("unsupported controlled slot count"))};
  let mut c=launch(&slots.to_string(),"controlled");c.env("STRATA_FREEZE_EXPERTS","1").env_remove("STRATA_BATCH_MTP");
  let cpu_fixed=extra.windows(2).any(|w|w[0]=="--cpu-share"&&w[1]=="0");
  let workload=match std::env::var("QWEN_BATCH_PROBE_WORKLOAD").as_deref(){Ok("mixed") if slots==4=>Workload::Mixed,Ok("focus") if slots==4=>Workload::Focus,Ok("long") if slots==4&&cpu_fixed=>Workload::Long,Ok("saturation") if slots==4&&cpu_fixed=>Workload::Saturation,Ok("paced") if slots==4&&cpu_fixed=>Workload::Paced,Ok("agent") if slots==4&&cpu_fixed=>Workload::Agent,Ok("agent-contract") if slots==4&&cpu_fixed=>Workload::AgentContract,Ok("soak") if slots==4&&cpu_fixed=>Workload::Soak,Ok("scale") if slots>=6&&cpu_fixed=>Workload::Scale,Ok("adaptive") if slots==4&&cpu_fixed=>Workload::Adaptive,Ok("co-read") if slots==4&&cpu_fixed=>Workload::CoRead,Ok("co-read-bounded") if slots==4&&cpu_fixed=>Workload::CoReadBounded,Ok("scale-mixed") if slots==8&&cpu_fixed=>Workload::ScaleMixed,Ok("short")|Err(std::env::VarError::NotPresent)=>Workload::Short,_=>return Err(bad("unsupported workload"))};
  let plan=match workload{Workload::Mixed|Workload::Focus|Workload::Long|Workload::Saturation=>AABCCBA.as_slice(),Workload::Paced|Workload::Agent|Workload::AgentContract|Workload::Adaptive=>ACCA.as_slice(),Workload::Soak=>SOAK.as_slice(),Workload::CoRead|Workload::CoReadBounded=>CO_PLAN.as_slice(),_=>plan};
  let requests=if matches!(workload,Workload::Adaptive){8}else{slots};
  return controlled_report(&run_trials(c,slots,requests,plan,workload,true)?,plan,requests,workload,true)
 }
 let a=run(launch("1","1"),false,true)?;let b=run(launch("2","2"),true,true)?;
 let control=if std::env::var_os("QWEN_BATCH_PROBE_REPEAT_SERIAL").is_some(){Some(run(launch("1","repeat"),false,true)?)}else{None};
 report(&a,&b,control.as_ref(),true)
}
#[cfg(test)]
mod tests{
 use super::*;
 fn first(t:&mut Transcript,i:usize){t.enqueue(i).unwrap();t.line("T 100",1).unwrap();t.line("DONE 1 8 0 0 length 0 0 0",2).unwrap();t.line(&format!("BADM {} 1",t.wire[i]),3).unwrap();}
 #[test]fn accepts_interleaving_and_checks_slot_terminal(){let mut t=Transcript::new(3,true);first(&mut t,0);t.enqueue(1).unwrap();t.line("BT 0 101",4).unwrap();t.line("T 200",5).unwrap();t.line("DONE 1 8 0 0 length 0 0 0",6).unwrap();t.line("BADM 1 1",7).unwrap();t.line("BT 1 201",8).unwrap();t.line("BT 0 102",9).unwrap();t.line("BDONE 0 3 length 1",10).unwrap();t.line("BT 1 202",11).unwrap();t.line("BDONE 1 3 length 2",12).unwrap();assert!(t.complete());assert_eq!(t.slots[0].tokens,[100,101,102]);assert_eq!(t.slots[1].tokens,[200,201,202]);assert_eq!(t.overlap_tokens,2);}
 #[test]fn rejects_unknown_duplicate_and_excess(){let mut t=Transcript::new(2,true);assert!(t.line("BT 1 1",0).is_err());first(&mut t,0);assert!(t.line("BADM 0 1",0).is_err());t.line("BT 0 101",4).unwrap();assert!(t.line("BT 0 102",5).is_err());assert!(t.line("BDONE 0 1 length 3",6).is_err());t.line("BDONE 0 2 length 3",6).unwrap();assert!(t.line("BT 0 5",7).is_err());}
 #[test]fn rejects_wrong_admission_and_fault(){let mut t=Transcript::new(3,true);t.enqueue(0).unwrap();t.line("T 100",1).unwrap();assert!(t.line("T 101",2).is_err());assert!(t.line("DONE 1 9 0 0 length 0 0 0",2).is_err());t.line("DONE 1 8 0 0 length 0 0 0",2).unwrap();assert!(t.line("BADM 1 1",3).is_err());assert!(t.line("ERR out of memory",4).is_err());}
 #[test]fn terminal_eos_never_allocates_active_slot(){let mut t=Transcript::new(3,false);t.enqueue(0).unwrap();t.line("T 100",1).unwrap();t.line("DONE 1 8 0 0 stop 0 0 0",2).unwrap();t.line("BADM 0 0",3).unwrap();assert_eq!(t.slots[0].phase,Phase::Done);first(&mut t,1);assert_eq!(t.active_slot(0).unwrap(),1);}
 #[test]fn rejects_premature_length(){let mut t=Transcript::new(3,true);first(&mut t,0);assert!(t.line("BDONE 0 1 length 2",4).is_err());}
 #[test]fn rejects_pending_wire_reuse(){let mut t=Transcript::with_width(3,4,2);t.enqueue(0).unwrap();assert!(t.enqueue(2).is_err());t.enqueue(1).unwrap();assert!(t.enqueue(3).is_err());}
 #[test]fn mixed_prompt_length_is_enforced(){let mut t=Transcript::for_workload(Workload::Mixed,4,4);t.enqueue(0).unwrap();t.line("T 100",1).unwrap();assert!(t.line("DONE 1 8 0 0 length 0 0 0",2).is_err());t.line("DONE 1 128 0 0 length 0 0 0",2).unwrap();assert!(t.line("BADM 0 1",3).is_ok());assert_eq!(Workload::Mixed.prompt(3).len(),1024);}
 #[test]fn focus_reuses_exact_counterexample(){for i in 0..4{assert_eq!(Workload::Focus.prompt(i),Workload::Mixed.prompt(1));}}
 #[test]fn long_workload_respects_per_sequence_context(){let w=Workload::Long;let sizes=[512,1024,2048,3072];for (i,n) in sizes.into_iter().enumerate(){assert_eq!(w.prompt(i).len(),n);assert!(n+w.cap()<=CONTEXT);}assert_eq!((0..4).map(|i|w.len(i)+w.cap()).sum::<usize>(),6912);}
 #[test]fn saturation_has_exact_aggregate_context(){let w=Workload::Saturation;for i in 0..4{assert_eq!(w.prompt(i).len()+w.cap(),CONTEXT)}assert_eq!((0..4).map(|i|w.len(i)+w.cap()).sum::<usize>(),16384);}
 #[test]fn scale_does_not_raise_aggregate_configured_context(){let w=Workload::Scale;assert_eq!(w.context()*8,16384);for i in 0..8{assert!(w.len(i)+w.cap()<=w.context())}}
 #[test]fn scale_mixed_has_distinct_lengths_and_bounded_context(){let w=Workload::ScaleMixed;let mut sizes=vec![];for i in 0..8{sizes.push(w.len(i));assert!(w.len(i)+w.cap()<=w.context())}assert!(sizes.windows(2).all(|p|p[0]<p[1]));assert_eq!(sizes.iter().sum::<usize>()+8*w.cap(),8448);}
 #[test]fn actual_agent_corpus_is_bounded_and_nonempty(){for contract in [false,true]{assert_eq!(agent_prompts(contract).len(),4);for p in agent_prompts(contract){assert!(!p.is_empty()&&p.len()+Workload::Agent.cap()<=CONTEXT&&p.iter().all(|&id|id<248320));}}}
 #[test]fn identifies_first_divergent_token(){assert_eq!(common_prefix(&[1,2,3],&[1,2,4]),2);assert_eq!(common_prefix(&[1,2],&[1,2,3]),2);assert_eq!(common_prefix(&[1],&[2]),0);}
}
