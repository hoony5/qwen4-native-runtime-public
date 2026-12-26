//! Server-owned, read-only GPU telemetry and thermal admission policy.
use serde_json::{json,Value};
use std::{sync::{Arc,Mutex},time::{Duration,Instant},process::Stdio};
use tokio::{io::{AsyncBufReadExt,BufReader},process::Command};
use crate::progress::{Err,invalid};
pub const WARN:f64=78.;
pub const HOLD:f64=80.;
pub const TRIP:f64=85.;
pub const RESUME:f64=70.;
const MAX_AGE:Duration=Duration::from_secs(6);

#[derive(Clone,Debug)]
struct Reading{temp:f64,fan:Option<f64>,power:Option<f64>,cap:Option<f64>,util:Option<f64>,clock:Option<f64>,at:Instant}
impl Reading{
 fn parse(line:&str,at:Instant)->Result<Self,Err>{
  let a:Vec<_>=line.trim().split(',').collect();
  if a.len()!=6{return Err(invalid("invalid GPU telemetry column count"))}
  let field=|i:usize,min:f64,max:f64|a[i].trim().parse::<f64>().ok().filter(|n|n.is_finite()&&*n>=min&&*n<=max);
  // Temperature is the safety sensor. A temporarily unavailable fan, power
  // or clock field must not invalidate a measured temperature.
  let temp=field(0,0.,120.).ok_or_else(||invalid("GPU temperature unavailable"))?;
  Ok(Self{temp,fan:field(1,0.,100.),power:field(2,0.,f64::MAX),cap:field(3,f64::MIN_POSITIVE,f64::MAX),util:field(4,0.,100.),clock:field(5,0.,f64::MAX),at})
 }
}
#[derive(Default)]
struct State{reading:Option<Reading>,manual:bool,memory:bool,hot:bool,tripped:bool,seq:u64,trip_reason:Option<&'static str>,sensor_error:Option<String>}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Permission{Ready,ManualHold,MemoryHold,ThermalHold,SensorUnavailable,Tripped}
impl Permission{
 pub fn message(self)->&'static str{match self{
  Self::Ready=>"추론 가능",Self::ManualHold=>"사용자 유휴 요청 · 이어가기 대기",
  Self::MemoryHold=>"호스트 메모리 보호 · 가용 메모리 회복 대기",
  Self::ThermalHold=>"자동 냉각 대기 · 70℃ 이하에서 재개",
  Self::SensorUnavailable=>"GPU 센서 확인 불가 · 추론 보류",
  Self::Tripped=>"고온 또는 센서 보호 중단 · 냉각 후 수동 이어가기",
 }}
}
impl State{
 fn reading(&self,now:Instant)->Option<&Reading>{self.reading.as_ref().filter(|r|now.saturating_duration_since(r.at)<=MAX_AGE)}
 fn update(&mut self,r:Reading){
  if r.temp>=TRIP{self.tripped=true;self.hot=true;self.trip_reason=Some("temperature_limit");}
  else if r.temp>=HOLD{self.hot=true;}
  else if r.temp<=RESUME{self.hot=false;}
  self.reading=Some(r);self.seq=self.seq.saturating_add(1);self.sensor_error=None;
 }
 fn permission(&self,now:Instant)->Permission{
  if self.tripped{return Permission::Tripped}
  if self.reading(now).is_none(){return Permission::SensorUnavailable}
  if self.hot{return Permission::ThermalHold}
  if self.memory{return Permission::MemoryHold}
  if self.manual{return Permission::ManualHold}
  Permission::Ready
 }
 fn interrupt(&self,now:Instant)->bool{self.tripped||self.reading(now).is_none()}
 fn resume(&mut self,now:Instant)->Result<(),Err>{
  let r=self.reading(now).ok_or_else(||invalid("GPU telemetry unavailable"))?;
  if self.tripped&&r.temp>RESUME{return Err(invalid("cool to 70 C before resetting thermal protection"))}
  if r.temp<=RESUME{self.hot=false;}
  self.tripped=false;self.manual=false;self.trip_reason=None;Ok(())
 }
}
#[derive(Clone,Default)]
pub struct Governor(Arc<Mutex<State>>);
impl Governor{
 #[cfg(test)]
 pub(crate) fn test_ready(&self){
  self.0.lock().unwrap().update(Reading{temp:45.,fan:None,power:None,cap:None,util:None,clock:None,at:Instant::now()});
 }
 pub fn permission(&self)->Permission{self.0.lock().unwrap().permission(Instant::now())}
 pub fn interrupt(&self)->bool{self.0.lock().unwrap().interrupt(Instant::now())}
 pub fn latch_if_interrupt(&self)->bool{
  let mut s=self.0.lock().unwrap();
  if !s.interrupt(Instant::now()){return false;}
  s.tripped=true;s.hot=true;
  if s.trip_reason.is_none(){s.trip_reason=Some("sensor_stale");}
  true
 }
 pub fn pause(&self){self.0.lock().unwrap().manual=true}
 pub fn resume(&self)->Result<(),Err>{self.0.lock().unwrap().resume(Instant::now())}
 // The guard owns only the memory bit. Clearing it never clears a user
 // pause, a thermal hysteresis hold or a latched safety trip.
 pub fn memory_pause(&self){self.0.lock().unwrap().memory=true}
 pub fn memory_resume(&self){self.0.lock().unwrap().memory=false}
 pub fn snapshot(&self)->Value{
  let s=self.0.lock().unwrap();let now=Instant::now();let r=s.reading(now);
  json!({"sample_sequence":s.seq,"available":r.is_some(),"temperature_c":r.map(|x|x.temp),"fan_pct":r.and_then(|x|x.fan),"power_w":r.and_then(|x|x.power),"power_limit_w":r.and_then(|x|x.cap),"utilization_pct":r.and_then(|x|x.util),"clock_mhz":r.and_then(|x|x.clock),"sample_age_ms":s.reading.as_ref().map(|x|now.saturating_duration_since(x.at).as_millis() as u64),"sensor_error":s.sensor_error,"trip_reason":s.trip_reason,"warning":r.is_some_and(|x|x.temp>=WARN),"manual_hold":s.manual,"memory_hold":s.memory,"thermal_hold":s.hot,"tripped":s.tripped,"ready":s.permission(now)==Permission::Ready,"message":s.permission(now).message(),"limits":{"warning_c":WARN,"hold_c":HOLD,"stop_c":TRIP,"resume_c":RESUME}})
 }
 pub async fn monitor(&self){
  // Exactly one persistent sensor reader for all clients; no process per SSE event.
  loop{
   if let Err(e)=self.read_sensor().await{eprintln!("[qwen thermal] telemetry unavailable: {e}");self.0.lock().unwrap().sensor_error=Some(e.to_string());}
   // Do not discard a fresh temperature or renew its timestamp. The original
   // six-second stale-temperature limit still applies during reconnection.
   tokio::time::sleep(Duration::from_millis(250)).await;
  }
 }
 async fn read_sensor(&self)->Result<(),Err>{
  let mut c=Command::new("nvidia-smi");
  #[cfg(windows)]{use std::os::windows::process::CommandExt;c.as_std_mut().creation_flags(0x08000000);}
  let mut p=c.args(["--query-gpu=temperature.gpu,fan.speed,power.draw,power.limit,utilization.gpu,clocks.gr","--format=csv,noheader,nounits","-lms","1000"]).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true).spawn()?;
  let result=async{
   let out=p.stdout.take().ok_or_else(||invalid("sensor pipe unavailable"))?;
   let mut lines=BufReader::new(out).lines();
   loop{
    let line=tokio::time::timeout(Duration::from_secs(3),lines.next_line()).await??.ok_or_else(||invalid("sensor exited"))?;
    match Reading::parse(&line,Instant::now()){
     Ok(r)=>self.0.lock().unwrap().update(r),
     Err(e)=>self.0.lock().unwrap().sensor_error=Some(e.to_string()),
    }
   }
  }.await;
  let _=p.kill().await;
  result
 }
}
#[cfg(test)]mod tests{
 use super::*;
 fn r(temp:f64,t:Instant)->Reading{Reading{temp,fan:Some(40.),power:Some(150.),cap:Some(220.),util:Some(90.),clock:Some(1700.),at:t}}
 #[test]fn hysteresis_and_manual_hold(){
  let now=Instant::now();let mut s=State::default();
  assert_eq!(s.permission(now),Permission::SensorUnavailable);
  s.update(r(79.,now));assert_eq!(s.permission(now),Permission::Ready);
  s.update(r(80.,now));assert_eq!(s.permission(now),Permission::ThermalHold);
  s.update(r(75.,now));assert_eq!(s.permission(now),Permission::ThermalHold);
  s.manual=true;s.update(r(70.,now));assert_eq!(s.permission(now),Permission::ManualHold);
  s.resume(now).unwrap();assert_eq!(s.permission(now),Permission::Ready);
 }
 #[test]fn hard_trip_latched_and_stale(){
  let now=Instant::now();let mut s=State::default();s.update(r(85.,now));assert!(s.interrupt(now));
  assert!(s.resume(now).is_err());s.update(r(69.,now));assert_eq!(s.permission(now),Permission::Tripped);
  s.resume(now).unwrap();assert!(!s.interrupt(now));assert!(s.interrupt(now+MAX_AGE+Duration::from_millis(1)));
 }
 #[test]fn independent_hold_ownership_all_combinations(){
  let now=Instant::now();
  for mask in 0..8 {
   let mut s=State::default();s.update(r(65.,now));
   s.manual=mask&1!=0;s.memory=mask&2!=0;s.tripped=mask&4!=0;
   let g=Governor(Arc::new(Mutex::new(s)));
   g.memory_resume();
   {let s=g.0.lock().unwrap();assert_eq!(s.manual,mask&1!=0);assert_eq!(s.tripped,mask&4!=0);assert!(!s.memory);}
   g.memory_pause();g.resume().unwrap();
   assert_eq!(g.permission(),Permission::MemoryHold);
   g.memory_resume();assert_eq!(g.permission(),Permission::Ready);
  }
 }
 #[test]fn memory_release_cannot_clear_hot_or_stale_sensor(){
  let g=Governor::default();g.memory_pause();
  g.0.lock().unwrap().update(r(82.,Instant::now()));g.memory_resume();
  assert_eq!(g.permission(),Permission::ThermalHold);
  g.0.lock().unwrap().update(r(60.,Instant::now()-MAX_AGE-Duration::from_millis(1)));
  g.memory_pause();g.memory_resume();assert_eq!(g.permission(),Permission::SensorUnavailable);
 }
 #[test]fn malformed_sensor_rejected(){
  let n=Instant::now();assert!(Reading::parse("45, 33, 18.2, 220, 0, 210",n).is_ok());
  for v in ["NaN,33,18,220,0,210","N/A,33,18,220,0,210","45,33,18,220,0,210\n45,33,18,220,0,210"]{assert!(Reading::parse(v,n).is_err())}
  let partial=Reading::parse("45,N/A,N/A,220,0,210",n).unwrap();assert_eq!(partial.temp,45.);assert!(partial.fan.is_none()&&partial.power.is_none());
 }
 #[test]fn transient_sensor_error_does_not_renew_or_discard_temperature(){
  let n=Instant::now();let mut s=State::default();s.update(r(45.,n));s.sensor_error=Some("temporary read failure".into());
  assert!(!s.interrupt(n+Duration::from_secs(5)));assert!(s.interrupt(n+MAX_AGE+Duration::from_millis(1)));
  s.update(r(85.,n+MAX_AGE));assert_eq!(s.trip_reason,Some("temperature_limit"));assert!(s.interrupt(n+MAX_AGE));
 }
 #[test]fn stale_observation_cannot_latch_a_fresh_sensor(){
  let g=Governor::default();
  assert!(g.interrupt());
  g.0.lock().unwrap().update(r(44.,Instant::now()));
  assert!(!g.latch_if_interrupt());
  assert_eq!(g.permission(),Permission::Ready);
  g.0.lock().unwrap().update(r(85.,Instant::now()));
  assert!(g.latch_if_interrupt());
  assert_eq!(g.permission(),Permission::Tripped);
 }
}
