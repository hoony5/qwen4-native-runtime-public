//! Bounded FIFO admission for cooperating Gateway callers. The mutex owns
//! execution, the semaphore bounds retained waiting request bodies.
use axum::http::StatusCode;
use serde::Deserialize;
use std::{sync::Arc,time::Duration};
use tokio::sync::{Mutex,OwnedMutexGuard,Semaphore};

pub type Rejection=(StatusCode,&'static str);
#[derive(Clone,Copy,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config { pub capacity:usize,pub wait_ms:u64 }
impl Config{
 pub fn valid(self)->bool{(1..=8).contains(&self.capacity)&&(100..=60_000).contains(&self.wait_ms)}
}
pub struct Queue{config:Config,waiting:Arc<Semaphore>}
impl Queue{
 pub fn new(config:Config)->Self{Self{config,waiting:Arc::new(Semaphore::new(config.capacity))}}
 pub fn capacity(&self)->usize{self.config.capacity}
 pub fn depth(&self)->usize{self.capacity()-self.waiting.available_permits()}
 pub fn wait_ms(&self)->u64{self.config.wait_ms}
 pub async fn acquire(&self,gate:Arc<Mutex<()>>,check:impl Fn()->Result<(),Rejection>)->Result<OwnedMutexGuard<()>,Rejection>{
  check()?;
  // Tokio's mutex is FIFO; try_lock does not bypass an existing waiter.
  if let Ok(guard)=gate.clone().try_lock_owned(){return Ok(guard)}
  let _waiter=self.waiting.clone().try_acquire_owned().map_err(|_|(StatusCode::TOO_MANY_REQUESTS,"GPU admission queue full"))?;
  let lock=gate.lock_owned();tokio::pin!(lock);
  let deadline=tokio::time::sleep(Duration::from_millis(self.config.wait_ms));tokio::pin!(deadline);
  let mut poll=tokio::time::interval(Duration::from_millis(250));
  poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop{
   tokio::select!{
    biased;
    _=&mut deadline=>return Err((StatusCode::TOO_MANY_REQUESTS,"GPU admission wait expired")),
    _=poll.tick()=>check()?,
    guard=&mut lock=>{check()?;return Ok(guard)}
   }
  }
 }
}
#[cfg(test)]
mod tests{
 use super::*;
 use std::sync::atomic::{AtomicBool,Ordering};
 #[tokio::test]
 async fn fifo_capacity_and_cancellation(){
  let q=Arc::new(Queue::new(Config{capacity:2,wait_ms:5000}));
  let g=Arc::new(Mutex::new(()));let held=g.clone().lock_owned().await;
  let (tx,mut rx)=tokio::sync::mpsc::channel(3);
  let spawn=|i|{let(q,g,tx)=(q.clone(),g.clone(),tx.clone());tokio::spawn(async move{let _guard=q.acquire(g,||Ok(())).await.unwrap();tx.send(i).await.unwrap();})};
  let first=spawn(1);while q.depth()!=1{tokio::task::yield_now().await;}
  let second=spawn(2);while q.depth()!=2{tokio::task::yield_now().await;}
  assert_eq!(q.acquire(g.clone(),||Ok(())).await.unwrap_err().1,"GPU admission queue full");
  first.abort();let _=first.await;assert_eq!(q.depth(),1);
  let third=spawn(3);while q.depth()!=2{tokio::task::yield_now().await;}
  drop(held);assert_eq!(rx.recv().await,Some(2));assert_eq!(rx.recv().await,Some(3));
  second.await.unwrap();third.await.unwrap();assert_eq!(q.depth(),0);
 }
 #[tokio::test]
 async fn hold_or_timeout_removes_waiter(){
  let q=Queue::new(Config{capacity:1,wait_ms:100});
  let g=Arc::new(Mutex::new(()));let _held=g.clone().lock_owned().await;
  assert_eq!(q.acquire(g.clone(),||Ok(())).await.unwrap_err().1,"GPU admission wait expired");
  assert_eq!(q.depth(),0);
  let q=Queue::new(Config{capacity:1,wait_ms:3000});let hold=AtomicBool::new(false);
  let (r,_)=tokio::join!(q.acquire(g.clone(),||if hold.load(Ordering::Relaxed){Err((StatusCode::SERVICE_UNAVAILABLE,"hold"))}else{Ok(())}),async{tokio::time::sleep(Duration::from_millis(40)).await;hold.store(true,Ordering::Relaxed)});
  assert_eq!(r.unwrap_err().1,"hold");assert_eq!(q.depth(),0);
 }
}
