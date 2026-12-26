//! Experimental profile selection and drained single-owner transition.
//! Deliberately not registered in the production HTTP/gateway paths.
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Profile { BasinSingle, GeneralBatch4 }
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum RequestKind { GreedyText, RequiresBasin }
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct Demand { pub kind:RequestKind, pub prompt:usize, pub output:usize }

/// All lengths are rendered/tokenized, never estimated from characters.
/// Eligibility only, not a throughput decision. A small conservative
/// candidate envelope based on the previous 4-slot mixed-context probe.
pub fn choose(experimental_opt_in:bool, demand:&[Demand])->Profile {
    if !experimental_opt_in||!(2..=4).contains(&demand.len()){
        return Profile::BasinSingle
    }
    let mut total=0usize;
    for d in demand{
        if d.kind!=RequestKind::GreedyText||!(1..=3072).contains(&d.prompt)||!(1..=128).contains(&d.output){
            return Profile::BasinSingle
        }
        let Some(cost)=d.prompt.checked_add(d.output).and_then(|n|n.checked_add(8)) else{return Profile::BasinSingle};
        if cost>4096{return Profile::BasinSingle}
        let Some(next)=total.checked_add(cost)else{return Profile::BasinSingle};
        total=next;
    }
    if total<=6912{Profile::GeneralBatch4}else{Profile::BasinSingle}
}

/// A logical live-prefix increment, not a temperature prediction or a
/// guarantee about engine rereads. Only the terminal cut may be partial.
/// Each call can use a different externally approved budget.
pub fn next_aligned_prefix(total:usize,previous:usize,budget:usize)->Option<usize>{
    const BLOCK:usize=16;
    if total==0||total>131072-136||previous>=total||previous%BLOCK!=0||budget==0{return None}
    let remaining=total-previous;
    if remaining<=budget{return Some(total)}
    let increment=budget/BLOCK*BLOCK;
    if increment==0{return None}
    previous.checked_add(increment)
}

/// Times are measured wall-clock durations of the SAME complete workload
/// (including observed cooling), not estimates from output TPS or token caps.
/// The caller must verify workload/profile identity and semantic qualification.
/// The horizon is an explicitly available count of comparable cohorts, not
/// speculative future arrivals. This is advisory and does not start an engine.
pub struct CostEvidence<'a>{
    pub basin_ms:&'a [u64],
    pub batch_ms:&'a [u64],
    pub enter_ms:u64,
    pub return_ms:u64,
    pub same_workload:bool,
    pub quality_passed:bool,
    pub eligible:bool,
    pub horizon:u64,
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum CostDecision{Ineligible,Unverified,QualityFailed,NoMargin,InsufficientSamples,InsufficientHorizon,Candidate}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct CostReport{
    pub decision:CostDecision,
    pub basin_fast_ms:u64,
    pub batch_slow_ms:u64,
    pub roundtrip_ms:u128,
    pub break_even_cohorts:Option<u128>,
    pub stay_ms:u128,
    pub switch_ms:u128,
}
/// Use the fastest observed baseline and slowest observed candidate.
/// Require at least 10% net savings *after both reloads*, and at least
/// two separately measured complete cohorts per profile before recommending
/// even an experimental candidate. Observed extrema are not confidence bounds.
pub fn evaluate_cost(e:CostEvidence<'_>)->Option<CostReport>{
    if e.horizon==0||e.enter_ms==0||e.return_ms==0||
        e.basin_ms.is_empty()||e.batch_ms.is_empty()||
        e.basin_ms.contains(&0)||e.batch_ms.contains(&0){return None}
    let basin=*e.basin_ms.iter().min()?;
    let batch=*e.batch_ms.iter().max()?;
    let roundtrip=e.enter_ms as u128+e.return_ms as u128;
    let stay=(basin as u128).checked_mul(e.horizon as u128)?;
    let switch=(batch as u128).checked_mul(e.horizon as u128)?.checked_add(roundtrip)?;
    let target=(basin as u128)*9;
    let per=(batch as u128)*10;
    let break_even=target.checked_sub(per).filter(|x|*x>0).map(|saving|{
        let cost=roundtrip*10;
        cost/saving+u128::from(cost%saving!=0)
    });
    let decision=if !e.eligible{CostDecision::Ineligible}
        else if !e.same_workload{CostDecision::Unverified}
        else if !e.quality_passed{CostDecision::QualityFailed}
        else if break_even.is_none(){CostDecision::NoMargin}
        else if e.basin_ms.len()<2||e.batch_ms.len()<2{CostDecision::InsufficientSamples}
        else if (e.horizon as u128)<break_even.unwrap(){CostDecision::InsufficientHorizon}
        else{CostDecision::Candidate};
    Some(CostReport{decision,basin_fast_ms:basin,batch_slow_ms:batch,roundtrip_ms:roundtrip,break_even_cohorts:break_even,stay_ms:stay,switch_ms:switch})
}

#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct Owner { pub pid:u32, pub generation:u64 }
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct StartTicket { pub profile:Profile, pub generation:u64 }
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum State {
    Cold(Profile),
    Running{profile:Profile,owner:Owner},
    Draining{profile:Profile,owner:Owner,target:Profile},
    Stopping{owner:Owner,target:Profile},
    Starting(StartTicket),
    Faulted,
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Action { None, Stop(Owner), Start(StartTicket) }
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct Observation{
    pub active:usize, pub queued:usize, pub children:usize,
    pub reservation_valid:bool, pub resources_ready:bool,
}
pub struct Transition{state:State,next_generation:u64}
impl Transition{
    pub fn new()->Self{Self{state:State::Cold(Profile::BasinSingle),next_generation:1}}
    pub fn state(&self)->State{self.state}
    pub fn admission_profile(&self)->Option<Profile>{
        if let State::Running{profile,..}=self.state{Some(profile)}else{None}
    }
    /// The caller obtains target from choose(), and must serialize this
    /// transition with the existing exclusive engine reservation.
    pub fn request(&mut self,target:Profile)->bool{
        match self.state{
            State::Cold(_)=>{self.state=State::Cold(target);true},
            State::Running{profile,owner}=>{
                if profile!=target{self.state=State::Draining{profile,owner,target}}
                true
            },
            _=>false
        }
    }
    /// Explicit unload drains the current profile without selecting another.
    /// Once Cold, do not advance again until a new demand is admitted.
    pub fn request_unload(&mut self)->bool{
        match self.state{
            State::Cold(_)=>true,
            State::Running{profile,owner}=>{self.state=State::Draining{profile,owner,target:profile};true},
            _=>false
        }
    }
    pub fn advance(&mut self,o:Observation)->Action{
        match self.state{
            State::Cold(target)=>{
                if o.children!=0||o.active!=0||o.queued!=0||!o.reservation_valid||!o.resources_ready{return Action::None}
                let generation=self.next_generation;
                let Some(next)=generation.checked_add(1)else{self.state=State::Faulted;return Action::None};
                self.next_generation=next;
                let ticket=StartTicket{profile:target,generation};
                self.state=State::Starting(ticket);Action::Start(ticket)
            },
            State::Draining{owner,target,..}=>{
                // Never discard queued work or stop an active request just
                // because the preferred profile changes.
                if o.active!=0||o.queued!=0||o.children!=1||!o.reservation_valid{return Action::None}
                self.state=State::Stopping{owner,target};Action::Stop(owner)
            },
            _=>Action::None,
        }
    }
    /// Match both process identity and generation. Only confirmed process
    /// exit plus zero remaining children releases the single-owner barrier.
    pub fn exited(&mut self,owner:Owner,children:usize)->bool{
        if let State::Stopping{owner:expected,target}=self.state{
            if expected==owner&&children==0{self.state=State::Cold(target);return true}
        }
        false
    }
    pub fn started(&mut self,ticket:StartTicket,pid:u32,o:Observation)->bool{
        if self.state!=State::Starting(ticket){return false}
        if pid==0||o.children!=1||o.active!=0||o.queued!=0||!o.reservation_valid||!o.resources_ready{
            self.state=State::Faulted;return false
        }
        self.state=State::Running{profile:ticket.profile,owner:Owner{pid,generation:ticket.generation}};true
    }
    /// Ambiguous launch/termination or lease loss is latched. Recovery is an
    /// external verified process/lease reconciliation, not implicit retry.
    pub fn fail(&mut self){self.state=State::Faulted;}
}
#[cfg(test)]
mod tests{
    use super::*;
    fn d(prompt:usize,output:usize)->Demand{Demand{kind:RequestKind::GreedyText,prompt,output}}
    fn ready(children:usize)->Observation{Observation{active:0,queued:0,children,reservation_valid:true,resources_ready:true}}
    fn running()->(Transition,Owner){
        let mut t=Transition::new();
        let Action::Start(ticket)=t.advance(ready(0))else{panic!()};
        assert!(t.started(ticket,10,ready(1)));
        (t,Owner{pid:10,generation:ticket.generation})
    }
    #[test]fn opt_in_and_small_bounded_demands(){
        assert_eq!(choose(false,&[d(128,64);2]),Profile::BasinSingle);
        assert_eq!(choose(true,&[d(128,64)]),Profile::BasinSingle);
        assert_eq!(choose(true,&[d(128,64);2]),Profile::GeneralBatch4);
        assert_eq!(choose(true,&[d(3072,128);4]),Profile::BasinSingle);
        assert_eq!(choose(true,&[d(128,129);2]),Profile::BasinSingle);
        assert_eq!(choose(true,&[d(usize::MAX,1);2]),Profile::BasinSingle);
        assert_eq!(choose(true,&[d(0,64);2]),Profile::BasinSingle);
        assert_eq!(choose(true,&[d(128,64),Demand{kind:RequestKind::RequiresBasin,prompt:128,output:64}]),Profile::BasinSingle);
        assert_eq!(choose(true,&[d(128,64);5]),Profile::BasinSingle);
    }
    #[test]fn dynamic_prefix_partitions_preserve_boundaries(){
        for total in [2049,25549,25551,25552,25665,102321,130936]{
            let budgets=[8192,4095,1025,513,2048,8191,16,16384];
            let mut at=0;let mut i=0;
            while at<total{
                let budget=budgets[i%budgets.len()];
                let end=next_aligned_prefix(total,at,budget).unwrap();
                assert!(at<end&&end<=total&&end-at<=budget);
                assert!(end==total||end%16==0);
                at=end;i+=1;
            }
        }
        assert_eq!(next_aligned_prefix(17,0,15),None);
        assert_eq!(next_aligned_prefix(17,16,1),Some(17));
        assert_eq!(next_aligned_prefix(100,1,32),None);
        assert_eq!(next_aligned_prefix(131072,0,8192),None);
        assert_eq!(next_aligned_prefix(100,0,0),None);
    }
    #[test]fn cold_start_requires_no_children_and_healthy_reservation(){
        let mut t=Transition::new();
        for o in [ready(1),Observation{reservation_valid:false,..ready(0)},Observation{resources_ready:false,..ready(0)},Observation{queued:1,..ready(0)}]{assert_eq!(t.advance(o),Action::None);}
        assert!(matches!(t.advance(ready(0)),Action::Start(_)));
        assert_eq!(t.advance(ready(0)),Action::None);
    }
    #[test]fn drained_switch_cannot_overlap_models(){
        let(mut t,owner)=running();
        assert!(t.request(Profile::GeneralBatch4));assert_eq!(t.admission_profile(),None);
        assert_eq!(t.advance(Observation{active:1,..ready(1)}),Action::None);
        assert_eq!(t.advance(Observation{queued:1,..ready(1)}),Action::None);
        assert_eq!(t.advance(ready(1)),Action::Stop(owner));
        assert!(!t.request(Profile::BasinSingle));assert_eq!(t.advance(ready(0)),Action::None);
        assert!(!t.exited(Owner{pid:10,generation:owner.generation+1},0));
        assert!(!t.exited(owner,1));assert!(t.exited(owner,0));
        assert_eq!(t.advance(ready(1)),Action::None);
        let Action::Start(ticket)=t.advance(ready(0))else{panic!()};
        assert_eq!(ticket.profile,Profile::GeneralBatch4);assert_ne!(ticket.generation,owner.generation);
        assert!(t.started(ticket,11,ready(1)));assert_eq!(t.admission_profile(),Some(Profile::GeneralBatch4));
    }
    #[test]fn uncertain_start_latches_and_never_retries(){
        let mut t=Transition::new();let Action::Start(ticket)=t.advance(ready(0))else{panic!()};
        assert!(!t.started(ticket,10,ready(2)));assert_eq!(t.state(),State::Faulted);
        assert_eq!(t.advance(ready(0)),Action::None);assert!(!t.request(Profile::BasinSingle));
    }
    #[test]fn stale_start_ack_cannot_open_admission(){
        let mut t=Transition::new();let Action::Start(ticket)=t.advance(ready(0))else{panic!()};
        assert!(!t.started(StartTicket{generation:ticket.generation+1,..ticket},10,ready(1)));
        assert_eq!(t.admission_profile(),None);t.fail();assert!(!t.started(ticket,10,ready(1)));
    }
    #[test]fn same_profile_does_not_trigger_reload(){
        let(mut t,_)=running();assert!(t.request(Profile::BasinSingle));
        assert_eq!(t.admission_profile(),Some(Profile::BasinSingle));assert_eq!(t.advance(ready(1)),Action::None);
    }
    #[test]fn unload_closes_admission_until_confirmed_exit(){
        let(mut t,owner)=running();assert!(t.request_unload());assert_eq!(t.admission_profile(),None);
        assert_eq!(t.advance(Observation{active:1,..ready(1)}),Action::None);
        assert_eq!(t.advance(ready(1)),Action::Stop(owner));assert!(!t.exited(owner,1));
        assert!(t.exited(owner,0));assert_eq!(t.state(),State::Cold(Profile::BasinSingle));assert_eq!(t.admission_profile(),None);
    }
    fn costs<'a>(basin:&'a [u64],batch:&'a [u64],horizon:u64)->CostEvidence<'a>{
        CostEvidence{basin_ms:basin,batch_ms:batch,enter_ms:4500,return_ms:4800,same_workload:true,quality_passed:true,eligible:true,horizon}
    }
    #[test]fn faster_tps_is_not_enough_to_cover_roundtrip(){
        let r=evaluate_cost(costs(&[10000,11000],&[8000,8200],1)).unwrap();
        assert_eq!(r.roundtrip_ms,9300);assert_eq!(r.break_even_cohorts,Some(12));
        assert_eq!(r.decision,CostDecision::InsufficientHorizon);
        assert_eq!(evaluate_cost(costs(&[10000,11000],&[8000,8200],12)).unwrap().decision,CostDecision::Candidate);
    }
    #[test]fn no_savings_or_too_small_margin_has_no_finite_threshold(){
        for b in [9000,10000,11000]{let r=evaluate_cost(costs(&[10000,11000],&[b,b],100)).unwrap();assert_eq!(r.break_even_cohorts,None);assert_eq!(r.decision,CostDecision::NoMargin);}
    }
    #[test]fn quality_scope_and_eligibility_precede_speed(){
        let mut e=costs(&[10000,11000],&[1000,1000],100);e.quality_passed=false;
        assert_eq!(evaluate_cost(e).unwrap().decision,CostDecision::QualityFailed);
        let mut e=costs(&[10000,11000],&[1000,1000],100);e.same_workload=false;
        assert_eq!(evaluate_cost(e).unwrap().decision,CostDecision::Unverified);
        let mut e=costs(&[10000,11000],&[1000,1000],100);e.eligible=false;
        assert_eq!(evaluate_cost(e).unwrap().decision,CostDecision::Ineligible);
    }
    #[test]fn one_observation_is_not_promotion_evidence(){
        let r=evaluate_cost(costs(&[10000,11000],&[1000],100)).unwrap();
        assert_eq!(r.decision,CostDecision::InsufficientSamples);
    }
    #[test]fn arithmetic_and_measurement_boundaries(){
        assert!(evaluate_cost(costs(&[],&[1],1)).is_none());
        assert!(evaluate_cost(costs(&[1],&[0],1)).is_none());
        assert!(evaluate_cost(costs(&[1],&[1],0)).is_none());
        let e=CostEvidence{enter_ms:u64::MAX,return_ms:u64::MAX,..costs(&[u64::MAX],&[u64::MAX],u64::MAX)};
        assert!(evaluate_cost(e).is_some());
        // Compare threshold via exact integer arithmetic at the 10% boundary.
        let e=CostEvidence{enter_ms:1,return_ms:1,..costs(&[10,10],&[8,8],2)};
        assert_eq!(evaluate_cost(e).unwrap().decision,CostDecision::Candidate);
    }
}
