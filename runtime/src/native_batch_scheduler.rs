//! Experimental admission policy only; no production profile switch or HTTP handler.
//! One owner, bounded FIFO, generation-tagged slot leases and fail-closed resource gates.
use std::collections::VecDeque;

pub const MAX_AGGREGATE: usize = 16_384;
pub const HARD_GPU_C: u64 = 78;
pub const HARD_VRAM_MIB: u64 = 7800;
pub const HARD_RAM_MIB: u64 = 4096;
pub const PAUSE_GPU_C: u64 = 68;
pub const RESUME_GPU_C: u64 = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Profile { slots: usize, context: usize, queue: usize }
impl Profile {
    pub fn new(slots: usize, context: usize, queue: usize) -> Option<Self> {
        if !matches!((slots,context),(2|4,4096)|(2|6|8,2048)) ||
            slots.checked_mul(context)? > MAX_AGGREGATE || !(1..=16).contains(&queue) { return None }
        Some(Self{slots,context,queue})
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind { Text, Function, Vision, Checkpoint, Snapshot, Unsupported }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request { pub id:u64, pub kind:Kind, pub prompt:usize, pub output:usize }
impl Request { fn cost(self)->Option<usize>{if self.prompt==0||self.output==0{return None}self.prompt.checked_add(self.output)} }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Submit { Queued, SingleSlot, Invalid, Duplicate, Full, Tripped }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health { Ready, Throttled, Paused, Tripped }
#[derive(Clone, Copy, Debug)]
pub struct Sample { pub observed_ms:u64, pub gpu_c:u64, pub vram_mib:u64, pub ram_mib:u64, pub lease_valid:bool }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lease { pub slot:usize, pub generation:u64, pub request:u64 }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Active { lease:Lease, cost:usize, cancelling:bool }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cancel { Queued, Stop(Lease), Pending(Lease), Missing }

pub struct Scheduler {
    profile:Profile, queue:VecDeque<Request>, active:Vec<Option<Active>>,
    next_generation:u64, health:Health, last_sample:Option<u64>,
}
impl Scheduler {
    pub fn new(profile:Profile)->Self{
        Self{profile,queue:VecDeque::new(),active:vec![None;profile.slots],next_generation:1,health:Health::Paused,last_sample:None}
    }
    pub fn submit(&mut self,r:Request)->Submit{
        if self.health==Health::Tripped{return Submit::Tripped}
        if self.queue.iter().any(|x|x.id==r.id)||self.active.iter().flatten().any(|x|x.lease.request==r.id){return Submit::Duplicate}
        let Some(cost)=r.cost() else{return Submit::Invalid};
        if !matches!(r.kind,Kind::Text|Kind::Function)||cost>self.profile.context{return Submit::SingleSlot}
        if self.queue.len()>=self.profile.queue{return Submit::Full}
        self.queue.push_back(r);Submit::Queued
    }
    pub fn observe(&mut self,now:u64,s:Sample)->Health{
        if self.health==Health::Tripped{return self.health}
        if !s.lease_valid || s.gpu_c>=HARD_GPU_C || s.vram_mib>=HARD_VRAM_MIB || s.ram_mib<HARD_RAM_MIB {
            self.health=Health::Tripped;return self.health
        }
        // An invalid sample must not erase the accepted timestamp high-water
        // mark; otherwise a repeated older sample can reopen admission.
        // Equal timestamps do not establish a new observation either.
        if s.observed_ms>now || now-s.observed_ms>2000 || self.last_sample.is_some_and(|last|s.observed_ms<=last) {
            self.health=Health::Paused;return self.health
        }
        self.last_sample=Some(s.observed_ms);
        let warm=self.health==Health::Paused&&s.gpu_c>RESUME_GPU_C;
        self.health=if warm||s.gpu_c>=PAUSE_GPU_C{Health::Paused}
            else if s.vram_mib>=7400||s.ram_mib<8192{Health::Throttled}
            else{Health::Ready};
        self.health
    }
    pub fn active_count(&self)->usize{self.active.iter().flatten().count()}
    pub fn used_context(&self)->usize{self.active.iter().flatten().map(|x|x.cost).sum()}
    pub fn dispatch(&mut self,now:u64)->Vec<(Lease,Request)>{
        self.dispatch_up_to(now,usize::MAX)
    }
    // The wire's untagged T/DONE admission lane may have only one owner.
    // Reserve no more than the adapter can immediately issue.
    pub fn dispatch_up_to(&mut self,now:u64,max_new:usize)->Vec<(Lease,Request)>{
        let Some(last)=self.last_sample else{return vec![]};
        if now<last||now-last>2000{return vec![]}
        let limit=match self.health{Health::Ready=>self.profile.slots,Health::Throttled=>1,_=>0};
        let mut out=vec![];
        while self.active_count()<limit && out.len()<max_new {
            let Some(r)=self.queue.front().copied() else{break};
            let cost=r.cost().expect("validated queue");
            if self.used_context()+cost>self.profile.slots*self.profile.context{break}
            let Some(slot)=self.active.iter().position(Option::is_none) else{break};
            let generation=self.next_generation;
            let Some(next)=generation.checked_add(1) else{self.health=Health::Tripped;break};
            self.next_generation=next;self.queue.pop_front();
            let lease=Lease{slot,generation,request:r.id};
            self.active[slot]=Some(Active{lease,cost,cancelling:false});
            out.push((lease,r));
        }
        out
    }
    pub fn cancel(&mut self,id:u64)->Cancel{
        if let Some(i)=self.queue.iter().position(|x|x.id==id){self.queue.remove(i);return Cancel::Queued}
        if let Some(a)=self.active.iter_mut().flatten().find(|x|x.lease.request==id){
            if a.cancelling{return Cancel::Pending(a.lease)}
            a.cancelling=true;return Cancel::Stop(a.lease)
        }
        Cancel::Missing
    }
    // Release only on an acknowledged terminal for the same generation. Never on cancel send.
    pub fn terminal(&mut self,lease:Lease)->bool{
        let Some(slot)=self.active.get_mut(lease.slot) else{return false};
        if slot.as_ref().is_none_or(|a|a.lease!=lease){return false}
        *slot=None;true
    }
    pub fn owner(&self,slot:usize)->Option<Lease>{self.active.get(slot).and_then(|a|a.as_ref().map(|a|a.lease))}
    pub fn drain_required(&self)->bool{self.health==Health::Tripped}
}

#[cfg(test)]
mod tests{
    use super::*;
    fn req(id:u64,prompt:usize)->Request{Request{id,kind:Kind::Text,prompt,output:64}}
    fn sample(t:u64,gpu_c:u64)->Sample{Sample{observed_ms:t,gpu_c,vram_mib:6900,ram_mib:9500,lease_valid:true}}
    fn scheduler()->Scheduler{let mut s=Scheduler::new(Profile::new(4,4096,8).unwrap());assert_eq!(s.observe(0,sample(0,50)),Health::Ready);s}
    #[test] fn profile_bound(){assert!(Profile::new(8,4096,8).is_none());assert!(Profile::new(6,2048,8).is_some());assert!(Profile::new(8,2048,8).is_some());assert!(Profile::new(4,4096,0).is_none());}
    #[test] fn fifo_ownership_and_aggregate(){let mut s=scheduler();for id in 1..=6{assert_eq!(s.submit(req(id,4032)),Submit::Queued)}let out=s.dispatch(0);assert_eq!(out.iter().map(|(l,_)|l.request).collect::<Vec<_>>(),[1,2,3,4]);assert_eq!(s.used_context(),16384);assert_eq!(s.owner(0),Some(out[0].0));assert!(s.dispatch(1).is_empty());assert!(s.terminal(out[0].0));let b=s.dispatch(1);assert_eq!(b[0].0.request,5);assert_ne!(b[0].0.generation,out[0].0.generation);assert!(!s.terminal(out[0].0));assert_eq!(s.owner(0),Some(b[0].0));}
    #[test] fn cancellation_is_acknowledged_not_optimistic(){let mut s=scheduler();for id in 1..=5{s.submit(req(id,100));}let out=s.dispatch(0);assert_eq!(s.cancel(2),Cancel::Stop(out[1].0));assert_eq!(s.cancel(2),Cancel::Pending(out[1].0));assert_eq!(s.active_count(),4);assert_eq!(s.cancel(5),Cancel::Queued);assert!(s.terminal(out[1].0));assert_eq!(s.active_count(),3);assert!(s.dispatch(1).is_empty());}
    #[test] fn temperature_hysteresis_and_freshness(){let mut s=scheduler();s.submit(req(1,100));assert_eq!(s.observe(1,sample(1,68)),Health::Paused);assert!(s.dispatch(1).is_empty());assert_eq!(s.observe(2,sample(2,65)),Health::Paused);assert_eq!(s.observe(3,sample(3,64)),Health::Ready);assert!(s.dispatch(2004).is_empty());assert_eq!(s.dispatch(2003).len(),1);}
    #[test] fn out_of_order_sensor_sample_cannot_reopen_admission(){let mut s=scheduler();s.submit(req(1,100));assert_eq!(s.observe(1000,sample(1000,50)),Health::Ready);assert_eq!(s.observe(1001,sample(999,50)),Health::Paused);assert_eq!(s.observe(1002,sample(999,50)),Health::Paused);assert!(s.dispatch(1002).is_empty());assert_eq!(s.observe(1003,sample(1003,64)),Health::Ready);assert_eq!(s.dispatch(1003).len(),1);}
    #[test] fn duplicate_timestamp_cannot_clear_thermal_pause(){let mut s=scheduler();s.submit(req(1,100));assert_eq!(s.observe(1000,sample(1000,68)),Health::Paused);assert_eq!(s.observe(1001,sample(1000,50)),Health::Paused);assert!(s.dispatch(1001).is_empty());assert_eq!(s.observe(1002,sample(1002,64)),Health::Ready);assert_eq!(s.dispatch(1002).len(),1);}
    #[test] fn pressure_throttles_without_evicting_owners(){let mut s=scheduler();for id in 1..=4{s.submit(req(id,100));}let mut p=sample(1,50);p.vram_mib=7400;assert_eq!(s.observe(1,p),Health::Throttled);let a=s.dispatch(1);assert_eq!(a.len(),1);assert!(s.dispatch(2).is_empty());assert!(s.terminal(a[0].0));assert_eq!(s.dispatch(2).len(),1);}
    #[test] fn hard_trip_is_latched(){let mut s=scheduler();s.submit(req(1,100));let a=s.dispatch(0);assert_eq!(s.observe(1,sample(1,78)),Health::Tripped);assert!(s.drain_required());assert_eq!(s.observe(2,sample(2,40)),Health::Tripped);assert_eq!(s.submit(req(2,100)),Submit::Tripped);assert!(s.dispatch(2).is_empty());assert!(s.terminal(a[0].0));}
    #[test] fn invalid_stale_duplicate_and_unsupported(){let mut s=scheduler();assert_eq!(s.submit(req(1,usize::MAX)),Submit::Invalid);assert_eq!(s.submit(req(1,0)),Submit::Invalid);assert_eq!(s.submit(req(1,4096)),Submit::SingleSlot);for kind in [Kind::Vision,Kind::Checkpoint,Kind::Snapshot,Kind::Unsupported]{assert_eq!(s.submit(Request{kind,..req(1,1)}),Submit::SingleSlot)}assert_eq!(s.submit(Request{kind:Kind::Function,..req(1,1)}),Submit::Queued);assert_eq!(s.submit(req(1,1)),Submit::Duplicate);assert_eq!(s.observe(3000,sample(1,50)),Health::Paused);assert!(s.dispatch(3000).is_empty());}
    #[test] fn bounded_state_machine_over_deterministic_random_events(){
        let mut s=scheduler();let mut rng=123456789u64;let mut id=1;let mut stale=vec![];
        for t in 1..=10000u64{
            rng=rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            let x=(rng>>32) as usize;
            let _=s.observe(t,sample(t,if x%13==0{68}else{60}));
            match x%5{0|1=>{let _=s.submit(req(id,1+x%4032));id+=1;},2=>{if id>1{let _=s.cancel(1+(x as u64%(id-1)));}},3=>{if let Some(l)=s.owner(x%4){assert!(s.terminal(l));stale.push(l);}},_=>{if !stale.is_empty(){assert!(!s.terminal(stale[x%stale.len()]));}}}
            let _=s.dispatch(t);assert!(s.active_count()<=4);assert!(s.used_context()<=16384);assert!(s.queue.len()<=8);
            let mut ids=std::collections::HashSet::new();for l in s.active.iter().flatten(){assert!(ids.insert(l.lease.request))}for r in &s.queue{assert!(ids.insert(r.id))}
        }
    }
}
