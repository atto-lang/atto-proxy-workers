use crate::host::{ActorRef,Host,Error,Message,ReceivedMessage};
use std::{collections::BTreeMap,sync::{Arc,atomic::{AtomicU8,Ordering}}};
#[derive(Clone,Default)] pub struct Cancellation(Arc<AtomicU8>);
impl Cancellation {pub fn cancel(&self){let _=self.0.compare_exchange(0,1,Ordering::AcqRel,Ordering::Acquire);} pub fn is_cancelled(&self)->bool{self.0.load(Ordering::Acquire)==1} fn finish(&self)->bool{self.0.compare_exchange(0,2,Ordering::AcqRel,Ordering::Acquire).is_ok()}}
#[derive(Clone,Copy,Debug,PartialEq,Eq)] pub struct ScopedRef {pub session:[u8;16],pub actor:ActorRef}
pub type Handler=Box<dyn FnMut(&[u8],&Cancellation)->Result<Vec<u8>,Error>+Send>;
/// Process-local shutdown status, observed between synchronous handler calls.
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum DrainStatus { Accepting, Draining, Drained, TimedOut }
/// Private execution lease: the handler and input are exclusively owned
/// outside the worker mutex. Only the executor may use this split API.
pub(crate) struct PreparedDispatch {
    actor:ActorRef,
    message:ReceivedMessage,
    handler:Handler,
    token:Cancellation,
}
impl PreparedDispatch {
    pub(crate) fn run(&mut self)->(bool,Result<Vec<u8>,Error>){
        if self.token.is_cancelled(){return (false,Err(Error::Cancelled))}
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(||(self.handler)(self.message.bytes(),&self.token))){
            Ok(result)=>(false,result),
            Err(_)=>(true,Err(Error::HandlerPanicked)),
        }
    }
}
pub struct Worker {session:[u8;16],host:Host,handlers:BTreeMap<ActorRef,Handler>,tokens:BTreeMap<u64,(ActorRef,Cancellation)>,draining:bool,drain_deadline:Option<std::time::Instant>,drain_status:Option<DrainStatus>}
impl Worker {
/// Session must be supplied by a trusted authenticated session manager.
pub fn new(session:[u8;16],actors:usize,queue:usize,pending:usize)->Result<Self,Error>{if session==[0;16]{return Err(Error::Stale)}Ok(Self{session,host:Host::new(actors,queue,pending),handlers:BTreeMap::new(),tokens:BTreeMap::new(),draining:false,drain_deadline:None,drain_status:None})}
/// Irreversibly close admission for this worker instance. Existing work can
/// still be dispatched, explicitly cancelled, or stopped.
pub fn begin_drain(&mut self){self.draining=true;}
/// Close admission and set an absolute monotonic deadline. Subsequent
/// calls may shorten, but cannot extend, the deadline.
pub fn begin_drain_until(&mut self,deadline:std::time::Instant){
    self.begin_drain();
    self.drain_deadline=Some(self.drain_deadline.map_or(deadline,|old|old.min(deadline)));
}
/// Poll at a dispatch boundary. No handler is preempted by this method.
/// If already quiescent when observed, report graceful completion.
/// Otherwise, at or beyond the deadline, cancel queued requests and
/// discard queued messages. Handler objects remain registered until stop/drop.
pub fn poll_drain(&mut self)->DrainStatus{
    if let Some(status)=self.drain_status{return status}
    if !self.draining{return DrainStatus::Accepting}
    let status=if !self.host.has_outstanding_work(){
        DrainStatus::Drained
    }else if self.drain_deadline.is_some_and(|d|std::time::Instant::now()>=d){
        for (_,token) in self.tokens.values(){token.cancel();}
        self.tokens.clear();
        self.host.discard_queued_work();
        DrainStatus::TimedOut
    }else{return DrainStatus::Draining};
    self.drain_status=Some(status);
    status
}
/// Fail-closed token finalization after an unexpected dispatch unwind.
pub(crate) fn cancel_outstanding_tokens(&mut self){
    for (_,token) in self.tokens.values(){token.cancel();}
}
pub(crate) fn next_ready_actor(&mut self,after:u64)->Option<ScopedRef>{
    if self.poll_drain()==DrainStatus::TimedOut{return None}
    self.host.next_ready_actor(after).map(|actor|ScopedRef{session:self.session,actor})
}
/// Reserve one dispatch under exclusive worker ownership. Caller must
/// prevent stop, retirement and additional dispatches until finish.
pub(crate) fn prepare_dispatch(&mut self,r:ScopedRef,fallback:&Cancellation)->Result<Option<PreparedDispatch>,Error>{
    let actor=self.check(r)?;
    if self.poll_drain()==DrainStatus::TimedOut{return Err(Error::NotRunning)}
    if !self.handlers.contains_key(&actor){return Err(Error::Stale)}
    let Some(message)=self.host.receive_leased(actor)? else{return Ok(None)};
    let token=match message.request(){
        Some(id)=>self.tokens.get(&id).filter(|v|v.0==actor).map(|v|v.1.clone()).expect("admitted request token"),
        None=>fallback.clone(),
    };
    let handler=self.handlers.remove(&actor).expect("registered handler");
    Ok(Some(PreparedDispatch{actor,message,handler,token}))
}
/// Reinstall the handler or retire its actor before returning the result.
/// The input lease remains charged through this finalization.
pub(crate) fn finish_prepared(&mut self,prepared:PreparedDispatch,panicked:bool,result:Result<Vec<u8>,Error>)->Result<Option<Vec<u8>>,Error>{
    let PreparedDispatch{actor,message,handler,token}=prepared;
    if panicked{
        token.cancel();
        self.host.stop(actor)?;
        self.tokens.retain(|_,v|{if v.0==actor{v.1.cancel();false}else{true}});
        drop(handler);
        return Err(Error::HandlerPanicked)
    }
    let completed=if message.request().is_some(){token.finish()}else{!token.is_cancelled()};
    self.handlers.insert(actor,handler);
    if let Some(id)=message.request(){
        if completed{self.host.complete(actor,id)?;}else{self.host.cancel(actor,id)?;}
        self.tokens.remove(&id);
    }
    if !completed{return Err(Error::Cancelled)}
    let bytes=result?;
    if bytes.len()>crate::MAX{return Err(Error::Limit)}
    Ok(Some(bytes))
}
pub(crate) fn set_byte_budget(&mut self,bytes:usize)->Result<(),Error>{self.host.set_byte_budget(bytes)}
pub fn is_draining(&self)->bool{self.draining}
/// Dispatch is synchronous and exclusively borrows the worker, so this can
/// only observe quiescence between handler calls. Includes one-way messages.
pub fn is_drained(&self)->bool{self.draining && !self.host.has_outstanding_work()}
fn check(&self,r:ScopedRef)->Result<ActorRef,Error>{if r.session!=self.session{return Err(Error::Stale)}Ok(r.actor)}
pub fn register(&mut self,h:Handler)->Result<ScopedRef,Error>{if self.draining{return Err(Error::NotRunning)}let actor=self.host.spawn()?;self.handlers.insert(actor,h);Ok(ScopedRef{session:self.session,actor})}
pub fn send(&mut self,r:ScopedRef,m:Message)->Result<(),Error>{let a=self.check(r)?;if self.draining{return Err(Error::NotRunning)}let id=m.request;self.host.send(a,m)?;if let Some(id)=id{self.tokens.insert(id,(a,Cancellation::default()));}Ok(())}
pub fn cancellation(&self,r:ScopedRef,id:u64)->Result<Cancellation,Error>{let a=self.check(r)?;self.tokens.get(&id).filter(|v|v.0==a).map(|v|v.1.clone()).ok_or(Error::Missing)}
pub fn dispatch_one(&mut self,r:ScopedRef,c:&Cancellation)->Result<Option<Vec<u8>>,Error>{let a=self.check(r)?;if self.poll_drain()==DrainStatus::TimedOut{return Err(Error::NotRunning)}let Some(m)=self.host.receive_leased(a)? else{return Ok(None)};let token=m.request().and_then(|id|self.tokens.remove(&id).map(|v|v.1));let c=token.as_ref().unwrap_or(c);let result=if c.is_cancelled(){Err(Error::Cancelled)}else{match std::panic::catch_unwind(std::panic::AssertUnwindSafe(||self.handlers.get_mut(&a).ok_or(Error::Stale).and_then(|h|h(m.bytes(),c)))){Ok(result)=>result,Err(_)=>{c.cancel();self.host.stop(a)?;self.handlers.remove(&a);self.tokens.retain(|_,v|{if v.0==a{v.1.cancel();false}else{true}});return Err(Error::HandlerPanicked)}}};let completed=if token.is_some(){c.finish()}else{!c.is_cancelled()};if let Some(id)=m.request(){if !completed{self.host.cancel(a,id)?;}else{self.host.complete(a,id)?;}}if !completed{return Err(Error::Cancelled)}let b=result?;if b.len()>crate::MAX{return Err(Error::Limit)}Ok(Some(b))}
/// Cancel a queued request and release its mailbox and pending charges immediately.
/// A running handler must use its cooperative Cancellation token.
pub fn cancel_request(&mut self,r:ScopedRef,id:u64)->Result<(),Error>{
    let a=self.check(r)?;
    let token=self.tokens.get(&id).filter(|v|v.0==a).map(|v|v.1.clone()).ok_or(Error::Missing)?;
    self.host.cancel(a,id)?;
    token.cancel();
    self.tokens.remove(&id);
    Ok(())
}
pub fn stop(&mut self,r:ScopedRef)->Result<(),Error>{let a=self.check(r)?;self.host.stop(a)?;self.handlers.remove(&a);self.tokens.retain(|_,v|{if v.0==a{v.1.cancel();false}else{true}});Ok(())}
}

/// Dropping a worker abandons outstanding work; externally held request tokens
/// must become terminal before the handler and mailbox fields are destroyed.
impl Drop for Worker {
    fn drop(&mut self) {
        for (_,token) in self.tokens.values() { token.cancel(); }
    }
}
