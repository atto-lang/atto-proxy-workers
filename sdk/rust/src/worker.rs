use crate::host::{ActorRef,Host,Error,Message,ReceivedMessage};
use std::{collections::BTreeMap,sync::{Arc,Mutex,atomic::{AtomicU8,Ordering}},time::Instant};
#[derive(Clone,Default)]
pub struct Cancellation{
    state:Arc<AtomicU8>,
    deadline:Option<Arc<Mutex<Option<Instant>>>>,
    parent:Option<Arc<Cancellation>>,
}
impl Cancellation{
    fn scoped(deadline:Arc<Mutex<Option<Instant>>>,parent:Option<Cancellation>)->Self{
        Self{state:Arc::new(AtomicU8::new(0)),deadline:Some(deadline),parent:parent.map(Arc::new)}
    }
    pub fn cancel(&self){
        let _=self.state.compare_exchange(0,1,Ordering::AcqRel,Ordering::Acquire);
    }
    /// Cooperative deadline observation; no timer thread or forced interruption.
    pub fn is_cancelled(&self)->bool{
        if self.state.load(Ordering::Acquire)==0{
            let expired=self.deadline.as_ref().is_some_and(|d|
                d.lock().unwrap_or_else(|e|e.into_inner()).is_some_and(|d|Instant::now()>=d));
            if expired||self.parent.as_ref().is_some_and(|p|p.is_cancelled()){self.cancel();}
        }
        self.state.load(Ordering::Acquire)==1
    }
    fn finish(&self)->bool{
        !self.is_cancelled()&&self.state.compare_exchange(0,2,Ordering::AcqRel,Ordering::Acquire).is_ok()
    }
}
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
    pub(crate) fn request(&self)->Option<u64>{self.message.request()}
    pub(crate) fn run(&mut self)->(bool,Result<Vec<u8>,Error>){
        if self.token.is_cancelled(){return (false,Err(Error::Cancelled))}
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(||(self.handler)(self.message.bytes(),&self.token))){
            Ok(result)=>(false,result),
            Err(_)=>(true,Err(Error::HandlerPanicked)),
        }
    }
}
/// Timeout-only recovery metadata. Running work is indeterminate: external
/// effects may already have occurred. One-way messages have no replay ID.
#[derive(Clone,Debug,PartialEq,Eq)]
pub struct DrainRecovery{
    pub queued_requests:Vec<(ActorRef,u64)>,
    pub queued_one_way:usize,
    pub active:Option<(ActorRef,Option<u64>)>,
}
pub struct Worker {session:[u8;16],host:Host,handlers:BTreeMap<ActorRef,Handler>,tokens:BTreeMap<u64,(ActorRef,Cancellation)>,draining:bool,drain_deadline:Option<std::time::Instant>,drain_status:Option<DrainStatus>,deadline_signal:Arc<Mutex<Option<Instant>>>,recovery:Option<DrainRecovery>}
impl Worker {
/// Session must be supplied by a trusted authenticated session manager.
pub fn new(session:[u8;16],actors:usize,queue:usize,pending:usize)->Result<Self,Error>{if session==[0;16]{return Err(Error::Stale)}Ok(Self{session,host:Host::new(actors,queue,pending),handlers:BTreeMap::new(),tokens:BTreeMap::new(),draining:false,drain_deadline:None,drain_status:None,deadline_signal:Arc::new(Mutex::new(None)),recovery:None})}
/// Irreversibly close admission for this worker instance. Existing work can
/// still be dispatched, explicitly cancelled, or stopped.
pub fn begin_drain(&mut self){self.draining=true;}
/// Close admission and set an absolute monotonic deadline. Subsequent
/// calls may shorten, but cannot extend, the deadline.
pub fn begin_drain_until(&mut self,deadline:std::time::Instant){
    self.begin_drain();
    self.drain_deadline=Some(self.drain_deadline.map_or(deadline,|old|old.min(deadline)));
    *self.deadline_signal.lock().unwrap_or_else(|e|e.into_inner())=self.drain_deadline;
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
        self.record_timeout(None);
        DrainStatus::TimedOut
    }else{return DrainStatus::Draining};
    self.drain_status=Some(status);
    status
}
fn record_timeout(&mut self,active:Option<(ActorRef,Option<u64>)>){
    if self.recovery.is_none(){
        let (queued_requests,queued_one_way)=self.host.queued_recovery();
        self.recovery=Some(DrainRecovery{queued_requests,queued_one_way,active});
    }
    self.cancel_outstanding_tokens();
    self.tokens.clear();
    self.host.discard_queued_work();
    self.drain_status=Some(DrainStatus::TimedOut);
}
pub fn drain_recovery(&self)->Option<&DrainRecovery>{self.recovery.as_ref()}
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
        None=>Cancellation::scoped(Arc::clone(&self.deadline_signal),Some(fallback.clone())),
    };
    let handler=self.handlers.remove(&actor).expect("registered handler");
    Ok(Some(PreparedDispatch{actor,message,handler,token}))
}
/// Reinstall the handler or retire its actor before returning the result.
/// The input lease remains charged through this finalization.
pub(crate) fn finish_prepared(&mut self,prepared:PreparedDispatch,panicked:bool,result:Result<Vec<u8>,Error>)->Result<Option<Vec<u8>>,Error>{
    let PreparedDispatch{actor,message,handler,token}=prepared;
    let expired=self.drain_deadline.is_some_and(|d|Instant::now()>=d);
    if expired{
        token.cancel();
        self.record_timeout(Some((actor,message.request())));
    }
    if panicked{
        token.cancel();
        self.host.stop(actor)?;
        self.tokens.retain(|_,v|{if v.0==actor{v.1.cancel();false}else{true}});
        drop(handler);
        return Err(Error::HandlerPanicked)
    }
    let completed=!expired&&token.finish();
    self.handlers.insert(actor,handler);
    if expired{return Err(Error::Cancelled)}
    // If a deadline raced terminalization and cancellation won, preserve
    // the uncertain active request and all queued work before discarding.
    if !completed&&self.drain_deadline.is_some_and(|d|Instant::now()>=d){
        self.record_timeout(Some((actor,message.request())));
        return Err(Error::Cancelled)
    }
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
pub fn send(&mut self,r:ScopedRef,m:Message)->Result<(),Error>{let a=self.check(r)?;if self.draining{return Err(Error::NotRunning)}let id=m.request;self.host.send(a,m)?;if let Some(id)=id{self.tokens.insert(id,(a,Cancellation::scoped(Arc::clone(&self.deadline_signal),None)));}Ok(())}
pub fn cancellation(&self,r:ScopedRef,id:u64)->Result<Cancellation,Error>{let a=self.check(r)?;self.tokens.get(&id).filter(|v|v.0==a).map(|v|v.1.clone()).ok_or(Error::Missing)}
pub fn dispatch_one(&mut self,r:ScopedRef,c:&Cancellation)->Result<Option<Vec<u8>>,Error>{
    let Some(mut prepared)=self.prepare_dispatch(r,c)? else{return Ok(None)};
    let (panicked,result)=prepared.run();
    self.finish_prepared(prepared,panicked,result)
}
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
