//! Experimental native batch wire actor. One caller owns the engine and
//! executes every returned command in order. No socket I/O or blocking sink
//! writes inside this state machine. An ambiguous wire fault poisons the
//! entire engine generation; the owner must terminate/drain it, never replay.
use crate::native_batch_scheduler::{Cancel, Health, Kind, Lease, Profile, Request, Sample, Scheduler, Submit};
use std::collections::BTreeMap;

const VOCAB: u32 = 248_320;
const SLACK: usize = 8;
const MAX_LINE: usize = 16_384;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure { Cancelled, SlowConsumer, Disconnected, EngineFault }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery { Full, Closed }
#[derive(Clone,Copy,Debug,Default,PartialEq,Eq)]
pub struct DraftStats { pub reports:usize, pub offered:usize, pub accepted:usize }
fn terminal_extensions(fields:&[&str])->Result<DraftStats,&'static str>{
    let mut stats=DraftStats::default();let mut read=false;
    for field in fields{
        if let Some(s)=field.strip_prefix("drafts="){
            if stats.reports!=0{return Err("duplicate draft counters")}
            let (a,b)=s.split_once(':').ok_or("invalid draft counters")?;
            let offered=a.parse::<usize>().map_err(|_|"invalid offered drafts")?;
            let accepted=b.parse::<usize>().map_err(|_|"invalid accepted drafts")?;
            if accepted>offered{return Err("accepted drafts exceed offered")}
            stats=DraftStats{reports:1,offered,accepted};
        }else if let Some(s)=field.strip_prefix("read="){
            if read||!s.parse::<f64>().ok().is_some_and(|x|x.is_finite()&&x>=0.){return Err("invalid read timing")}
            read=true;
        }else{return Err("unknown batch terminal extension")}
    }
    Ok(stats)
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Completed { generated:usize, prompt:usize, reused:usize, length:bool },
    Failed(Failure),
}
/// Terminal notification has independent capacity (e.g. oneshot).
pub trait Sink {
    fn closed(&self)->bool;
    fn token(&mut self,id:u32)->Result<(),Delivery>;
    fn finish(self,end:End);
}

#[derive(Debug, PartialEq, Eq)]
pub enum Command { Begin { lease:Lease, ids:Vec<u32>, max:usize }, Stop(Lease) }
impl Command {
    pub fn wire(&self)->String {
        match self {
            Self::Begin{lease,ids,max}=>format!("BGEN {} {} temperature=0 seed=42 {}\n",lease.slot,max,ids.iter().map(u32::to_string).collect::<Vec<_>>().join(",")),
            Self::Stop(l)=>format!("BSTOP {}\n",l.slot),
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase { Queued, Reading, Admitted }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Initial { count:usize, length:bool, reused:usize }
struct Client<S> {
    sink:S, ids:Vec<u32>, prompt:usize, max:usize, lease:Option<Lease>,
    phase:Phase, count:usize, initial:Option<Initial>,
    cancel:Option<Failure>, stop_sent:bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject { Invalid, Duplicate, Full, Unsupported, Unavailable }
pub struct Actor<S> {
    scheduler:Scheduler,
    clients:BTreeMap<u64,Client<S>>,
    reading:Option<Lease>,
    poisoned:bool,
    draft_stats:DraftStats,
}

impl<S:Sink> Actor<S> {
    pub fn new(profile:Profile)->Self {
        Self{scheduler:Scheduler::new(profile),clients:BTreeMap::new(),reading:None,poisoned:false,draft_stats:DraftStats::default()}
    }
    pub fn count(&self)->usize { self.clients.len() }
    pub fn active(&self)->usize { self.scheduler.active_count() }
    pub fn decoding(&self)->usize { self.clients.values().filter(|c|c.phase==Phase::Admitted).count() }
    pub fn draft_stats(&self)->DraftStats{self.draft_stats}
    pub fn poisoned(&self)->bool { self.poisoned }
    pub fn submit(&mut self,id:u64,ids:Vec<u32>,max:usize,sink:S)->Result<(),Reject> {
        if self.poisoned {return Err(Reject::Unavailable)}
        let prompt=ids.len();
        if id==0||prompt==0||max==0||ids.iter().any(|&x|x>=VOCAB) {
            return Err(Reject::Invalid)
        }
        let output=max.checked_add(SLACK).ok_or(Reject::Invalid)?;
        let r=Request{id,kind:Kind::Text,prompt,output};
        match self.scheduler.submit(r) {
            Submit::Queued=>{},
            Submit::Duplicate=>return Err(Reject::Duplicate),
            Submit::Invalid=>return Err(Reject::Invalid),
            Submit::Full=>return Err(Reject::Full),
            Submit::SingleSlot=>return Err(Reject::Unsupported),
            Submit::Tripped=>return Err(Reject::Unavailable),
        }
        self.clients.insert(id,Client{sink,ids,prompt,max,lease:None,phase:Phase::Queued,count:0,initial:None,cancel:None,stop_sent:false});
        Ok(())
    }
    pub fn observe(&mut self,now:u64,sample:Sample)->Result<Health,&'static str> {
        if self.poisoned{return Err("actor poisoned")}
        let health=self.scheduler.observe(now,sample);
        if health==Health::Tripped {return self.fault("resource or lease hard trip")}
        Ok(health)
    }
    fn fault<T>(&mut self,why:&'static str)->Result<T,&'static str> {
        self.abort_all();Err(why)
    }
    pub fn abort_all(&mut self) {
        self.poisoned=true;
        self.reading=None;
        for (_,c) in std::mem::take(&mut self.clients) {c.sink.finish(End::Failed(c.cancel.unwrap_or(Failure::EngineFault)));}
        // Scheduler ownership is deliberately not recycled after an ambiguous
        // failure. The driver must kill/drain the child before creating a new actor.
    }
    pub fn cancel(&mut self,id:u64,why:Failure)->bool {
        let Some(c)=self.clients.get_mut(&id) else{return false};
        if c.cancel.is_some(){return true}
        c.cancel=Some(why);
        if c.phase==Phase::Queued {
            if self.scheduler.cancel(id)!=Cancel::Queued {self.abort_all();return false}
            self.clients.remove(&id).unwrap().sink.finish(End::Failed(why));
        } else if !matches!(self.scheduler.cancel(id),Cancel::Stop(_)|Cancel::Pending(_)) {
            self.abort_all();return false
        }
        true
    }
    /// Nonblocking bounded delivery. Only the affected request is cancelled
    /// on a full/closed stream; other active slots are not stalled.
    fn token(&mut self,id:u64,t:u32)->Result<(),&'static str> {
        let Some(c)=self.clients.get_mut(&id) else{return self.fault("token owner missing")};
        if t>=VOCAB||c.count>=c.max{return self.fault("token vocabulary or output cap")}
        c.count+=1;
        if c.cancel.is_none(){
            let why=match c.sink.token(t){Ok(())=>None,Err(Delivery::Full)=>Some(Failure::SlowConsumer),Err(Delivery::Closed)=>Some(Failure::Disconnected)};
            if let Some(why)=why {if !self.cancel(id,why){return self.fault("cancel owner missing")}}
        }
        Ok(())
    }
    pub fn tick(&mut self,now:u64)->Result<Vec<Command>,&'static str> {
        if self.poisoned{return Err("actor poisoned")}
        let closed:Vec<_>=self.clients.iter().filter(|(_,c)|c.cancel.is_none()&&c.sink.closed()).map(|(&id,_)|id).collect();
        for id in closed{self.cancel(id,Failure::Disconnected);}
        if self.poisoned{return Err("cancel owner missing")}
        let mut out=Vec::new();
        for c in self.clients.values_mut(){
            // Never BSTOP a slot until BADM says that its generation is active.
            if c.phase==Phase::Admitted&&c.cancel.is_some()&&!c.stop_sent{
                c.stop_sent=true;out.push(Command::Stop(c.lease.expect("active lease")));
            }
        }
        if self.reading.is_none(){
            let mut admitted=self.scheduler.dispatch_up_to(now,1);
            if self.scheduler.drain_required(){return self.fault("scheduler hard trip")}
            if let Some((lease,r))=admitted.pop(){
                let Some(c)=self.clients.get_mut(&r.id) else{return self.fault("admission owner missing")};
                if c.phase!=Phase::Queued||c.cancel.is_some(){return self.fault("invalid admission phase")}
                c.phase=Phase::Reading;c.lease=Some(lease);self.reading=Some(lease);
                out.push(Command::Begin{lease,ids:std::mem::take(&mut c.ids),max:c.max});
            }
        }
        Ok(out)
    }
    fn owner(&self,slot:usize)->Option<Lease> {
        self.scheduler.owner(slot).filter(|l|self.clients.get(&l.request).is_some_and(|c|c.lease==Some(*l)&&c.phase==Phase::Admitted))
    }
    fn finish(&mut self,lease:Lease,length:bool,cancelled:bool)->Result<(),&'static str> {
        let Some(c)=self.clients.get(&lease.request) else{return self.fault("terminal owner missing")};
        if c.lease!=Some(lease)||c.initial.is_none()||length&&c.count!=c.max||cancelled&&!c.stop_sent {
            return self.fault("terminal contract mismatch")
        }
        if !self.scheduler.terminal(lease){return self.fault("terminal lease mismatch")}
        let c=self.clients.remove(&lease.request).unwrap();
        let end=if let Some(why)=c.cancel {End::Failed(why)} else {
            End::Completed{generated:c.count,prompt:c.prompt,reused:c.initial.unwrap().reused,length}
        };
        c.sink.finish(end);Ok(())
    }
    pub fn line(&mut self,line:&str)->Result<(),&'static str> {
        if self.poisoned{return Err("actor poisoned")}
        if line.len()>MAX_LINE{return self.fault("oversized engine line")}
        let f:Vec<_>=line.split_whitespace().collect();
        let n=|i:usize|f.get(i).and_then(|s|s.parse::<usize>().ok());
        let tok=|i:usize|f.get(i).and_then(|s|s.parse::<u32>().ok());
        let time=|i:usize|f.get(i).and_then(|s|s.parse::<f64>().ok()).is_some_and(|x|x.is_finite()&&x>=0.);
        match f.first().copied(){
            Some("T") if f.len()==2=>{
                let (Some(l),Some(t))=(self.reading,tok(1)) else{return self.fault("unowned initial token")};
                if self.clients.get(&l.request).is_none_or(|c|c.count!=0||c.initial.is_some()){return self.fault("duplicate initial token")}
                self.token(l.request,t)
            }
            Some("DONE") if f.len()>=9=>{
                let (Some(l),Some(count),Some(prompt),Some(reused))=(self.reading,n(1),n(2),n(8)) else{return self.fault("unowned initial terminal")};
                let Some(c)=self.clients.get_mut(&l.request) else{return self.fault("initial owner missing")};
                if c.initial.is_some()||c.count!=count||count>1||prompt!=c.prompt||reused>prompt||!time(3)||!time(4)||
                   !matches!(f[5],"stop"|"length")||(f[5]=="length"&&count!=1){
                    return self.fault("invalid initial terminal")
                }
                c.initial=Some(Initial{count,length:f[5]=="length",reused});Ok(())
            }
            Some("BADM") if f.len()==3=>{
                let (Some(l),Some(slot))=(self.reading,n(1)) else{return self.fault("unowned admission acknowledgement")};
                let Some(c)=self.clients.get_mut(&l.request) else{return self.fault("admission owner missing")};
                let Some(initial)=c.initial else{return self.fault("admission before initial terminal")};
                if slot!=l.slot{return self.fault("admission slot mismatch")}
                self.reading=None;
                match f[2]{
                    "1" if initial.length&&initial.count==1&&c.max>1=>{c.phase=Phase::Admitted;Ok(())},
                    "0" if !initial.length||initial.count==c.max=>self.finish(l,initial.length,false),
                    _=>self.fault("invalid admission disposition")
                }
            }
            Some("BT") if f.len()==3=>{
                let (Some(l),Some(t))=(n(1).and_then(|s|self.owner(s)),tok(2)) else{return self.fault("unowned batch token")};
                self.token(l.request,t)
            }
            Some("BDONE") if f.len()>=5=>{
                let (Some(l),Some(count))=(n(1).and_then(|s|self.owner(s)),n(2)) else{return self.fault("unowned batch terminal")};
                if self.clients[&l.request].count!=count||!time(4)||!matches!(f[3],"stop"|"length"|"cancel"){
                    return self.fault("invalid batch terminal")
                }
                let stats=match terminal_extensions(&f[5..]){Ok(s)=>s,Err(e)=>return self.fault(e)};
                let Some(reports)=self.draft_stats.reports.checked_add(stats.reports)else{return self.fault("draft report overflow")};
                let Some(offered)=self.draft_stats.offered.checked_add(stats.offered)else{return self.fault("draft count overflow")};
                let Some(accepted)=self.draft_stats.accepted.checked_add(stats.accepted)else{return self.fault("draft count overflow")};
                self.finish(l,f[3]=="length",f[3]=="cancel")?;
                self.draft_stats=DraftStats{reports,offered,accepted};Ok(())
            }
            // Progress may be interleaved with decode; it cannot transfer ownership.
            Some("PP"|"RESUME") if self.reading.is_some()=>Ok(()),
            _=>self.fault("unexpected engine event")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]fn terminal_extension_contract(){
        assert_eq!(terminal_extensions(&[]),Ok(DraftStats::default()));
        assert_eq!(terminal_extensions(&["drafts=9:7","read=1.5"]),Ok(DraftStats{reports:1,offered:9,accepted:7}));
        for bad in [vec!["drafts=1:2"],vec!["drafts=3"],vec!["drafts=3:1:0"],vec!["drafts=1:0","drafts=2:1"],vec!["read=NaN"],vec!["read=-1"],vec!["read=0","read=0"],vec!["unknown=1"]]{assert!(terminal_extensions(&bad).is_err(),"{bad:?}")}
    }
    use std::sync::{Arc,Mutex};
    #[derive(Default,Debug)]struct Trace{tokens:Vec<u32>,end:Option<End>,closed:bool,capacity:usize}
    struct TestSink(Arc<Mutex<Trace>>);
    impl Sink for TestSink {
        fn closed(&self)->bool{self.0.lock().unwrap().closed}
        fn token(&mut self,id:u32)->Result<(),Delivery>{let mut t=self.0.lock().unwrap();if t.closed{return Err(Delivery::Closed)}if t.tokens.len()>=t.capacity{return Err(Delivery::Full)}t.tokens.push(id);Ok(())}
        fn finish(self,end:End){self.0.lock().unwrap().end=Some(end)}
    }
    fn sink(capacity:usize)->(TestSink,Arc<Mutex<Trace>>){let t=Arc::new(Mutex::new(Trace{capacity,..Default::default()}));(TestSink(t.clone()),t)}
    fn sample(t:u64)->Sample{Sample{observed_ms:t,gpu_c:50,vram_mib:6900,ram_mib:9500,lease_valid:true}}
    fn actor()->Actor<TestSink>{let mut a=Actor::new(Profile::new(4,4096,8).unwrap());a.observe(0,sample(0)).unwrap();a}
    fn submit(a:&mut Actor<TestSink>,id:u64,max:usize,capacity:usize)->Arc<Mutex<Trace>>{let(s,t)=sink(capacity);a.submit(id,vec![42;8],max,s).unwrap();t}
    fn begin(a:&mut Actor<TestSink>,now:u64)->Lease{let v=a.tick(now).unwrap();assert_eq!(v.len(),1);let Command::Begin{lease,..}=v[0]else{panic!("not begin")};lease}
    fn admit(a:&mut Actor<TestSink>,l:Lease,t:u32){a.line(&format!("T {t}")).unwrap();a.line("DONE 1 8 0 0 length 0 0 0").unwrap();a.line(&format!("BADM {} 1",l.slot)).unwrap()}
    #[test]fn single_admission_lane_interleaved_tokens_and_refill(){
        let mut a=actor();let x=submit(&mut a,1,3,8);let y=submit(&mut a,2,3,8);let z=submit(&mut a,3,2,8);
        let l=begin(&mut a,0);assert!(a.tick(0).unwrap().is_empty());admit(&mut a,l,100);
        let m=begin(&mut a,0);a.line("BT 0 101").unwrap();admit(&mut a,m,200);
        a.line("BT 0 102").unwrap();a.line("BDONE 0 3 length 1").unwrap();
        let n=begin(&mut a,0);assert_eq!(n.slot,l.slot);assert_ne!(n.generation,l.generation);
        admit(&mut a,n,300);a.line("BT 1 201").unwrap();a.line("BT 0 301").unwrap();a.line("BDONE 0 2 length 1").unwrap();
        a.line("BT 1 202").unwrap();a.line("BDONE 1 3 length 1").unwrap();
        assert_eq!(x.lock().unwrap().tokens,[100,101,102]);assert_eq!(y.lock().unwrap().tokens,[200,201,202]);assert_eq!(z.lock().unwrap().tokens,[300,301]);assert_eq!(a.count(),0);assert_eq!(a.active(),0);
    }
    #[test]fn slow_client_never_blocks_other_slot_and_terminal_is_separate(){
        let mut a=actor();let x=submit(&mut a,1,4,1);let y=submit(&mut a,2,3,8);
        let l=begin(&mut a,0);admit(&mut a,l,100);let m=begin(&mut a,0);admit(&mut a,m,200);
        a.line("BT 0 101").unwrap();assert_eq!(a.tick(0).unwrap(),[Command::Stop(l)]);assert!(a.tick(0).unwrap().is_empty());assert_eq!(a.active(),2);
        a.line("BT 1 201").unwrap();a.line("BDONE 0 2 cancel 1").unwrap();a.line("BT 1 202").unwrap();a.line("BDONE 1 3 length 1").unwrap();
        assert_eq!(x.lock().unwrap().end,Some(End::Failed(Failure::SlowConsumer)));assert_eq!(y.lock().unwrap().tokens,[200,201,202]);assert!(matches!(y.lock().unwrap().end,Some(End::Completed{generated:3,..})));
    }
    #[test]fn cancellation_during_prefill_waits_for_admission_ack(){
        let mut a=actor();let x=submit(&mut a,1,4,8);let l=begin(&mut a,0);assert!(a.cancel(1,Failure::Cancelled));assert!(a.tick(0).unwrap().is_empty());assert_eq!(a.active(),1);
        admit(&mut a,l,100);assert_eq!(a.tick(0).unwrap(),[Command::Stop(l)]);a.line("BDONE 0 1 cancel 1").unwrap();
        assert!(x.lock().unwrap().tokens.is_empty());assert_eq!(x.lock().unwrap().end,Some(End::Failed(Failure::Cancelled)));
    }
    #[test]fn queued_disconnect_never_touches_wire(){
        let mut a=actor();let x=submit(&mut a,1,4,8);x.lock().unwrap().closed=true;assert!(a.tick(0).unwrap().is_empty());assert_eq!(x.lock().unwrap().end,Some(End::Failed(Failure::Disconnected)));assert_eq!(a.count(),0);
    }
    #[test]fn ambiguous_wire_fault_latches_and_fails_every_client(){
        let mut a=actor();let x=submit(&mut a,1,4,8);let y=submit(&mut a,2,4,8);let _=begin(&mut a,0);
        assert!(a.line("BT 3 42").is_err());assert!(a.poisoned());assert!(a.tick(0).is_err());
        for t in [x,y]{assert_eq!(t.lock().unwrap().end,Some(End::Failed(Failure::EngineFault)))}
        let(s,_)=sink(8);assert_eq!(a.submit(3,vec![42;8],4,s),Err(Reject::Unavailable));
    }
    #[test]fn no_token_eos_and_exact_cap_end_without_active_slot(){
        let mut a=actor();let x=submit(&mut a,1,4,8);let _=begin(&mut a,0);a.line("DONE 0 8 0 0 stop 0 0 3").unwrap();a.line("BADM 0 0").unwrap();
        assert_eq!(x.lock().unwrap().end,Some(End::Completed{generated:0,prompt:8,reused:3,length:false}));
        let y=submit(&mut a,2,1,8);let _=begin(&mut a,0);a.line("T 42").unwrap();a.line("DONE 1 8 0 0 length 0 0 0").unwrap();a.line("BADM 0 0").unwrap();
        assert_eq!(y.lock().unwrap().end,Some(End::Completed{generated:1,prompt:8,reused:0,length:true}));
    }
    #[test]fn hard_trip_and_stale_sample_never_start_another_admission(){
        let mut a=actor();let x=submit(&mut a,1,4,8);assert!(a.tick(2001).unwrap().is_empty());let mut s=sample(2002);s.lease_valid=false;assert!(a.observe(2002,s).is_err());assert_eq!(x.lock().unwrap().end,Some(End::Failed(Failure::EngineFault)));
    }
    #[test]fn bounded_queue_and_slack_reject_at_boundary(){
        let mut a=actor();let(s,_)=sink(1);assert_eq!(a.submit(1,vec![42;4096-64],64,s),Err(Reject::Unsupported));
        for id in 1..=8{submit(&mut a,id,4,8);}
        let(s,_)=sink(8);assert_eq!(a.submit(9,vec![42;8],4,s),Err(Reject::Full));assert_eq!(a.count(),8);
        let(s,_)=sink(8);assert_eq!(a.submit(1,vec![42;8],4,s),Err(Reject::Duplicate));
    }
}
