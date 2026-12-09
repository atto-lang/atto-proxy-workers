use crate::host::{ActorRef,Host,Error,Message};
use std::{collections::BTreeMap,sync::{Arc,atomic::{AtomicU8,Ordering}}};
#[derive(Clone,Default)] pub struct Cancellation(Arc<AtomicU8>);
impl Cancellation {pub fn cancel(&self){let _=self.0.compare_exchange(0,1,Ordering::AcqRel,Ordering::Acquire);} pub fn is_cancelled(&self)->bool{self.0.load(Ordering::Acquire)==1} fn finish(&self)->bool{self.0.compare_exchange(0,2,Ordering::AcqRel,Ordering::Acquire).is_ok()}}
#[derive(Clone,Copy,Debug,PartialEq,Eq)] pub struct ScopedRef {pub session:[u8;16],pub actor:ActorRef}
pub type Handler=Box<dyn FnMut(&[u8],&Cancellation)->Result<Vec<u8>,Error>+Send>;
pub struct Worker {session:[u8;16],host:Host,handlers:BTreeMap<ActorRef,Handler>,tokens:BTreeMap<u64,(ActorRef,Cancellation)>,draining:bool}
impl Worker {
/// Session must be supplied by a trusted authenticated session manager.
pub fn new(session:[u8;16],actors:usize,queue:usize,pending:usize)->Result<Self,Error>{if session==[0;16]{return Err(Error::Stale)}Ok(Self{session,host:Host::new(actors,queue,pending),handlers:BTreeMap::new(),tokens:BTreeMap::new(),draining:false})}
/// Irreversibly close admission for this worker instance. Existing work can
/// still be dispatched, explicitly cancelled, or stopped.
pub fn begin_drain(&mut self){self.draining=true;}
pub fn is_draining(&self)->bool{self.draining}
/// Dispatch is synchronous and exclusively borrows the worker, so this can
/// only observe quiescence between handler calls. Includes one-way messages.
pub fn is_drained(&self)->bool{self.draining && !self.host.has_outstanding_work()}
fn check(&self,r:ScopedRef)->Result<ActorRef,Error>{if r.session!=self.session{return Err(Error::Stale)}Ok(r.actor)}
pub fn register(&mut self,h:Handler)->Result<ScopedRef,Error>{if self.draining{return Err(Error::NotRunning)}let actor=self.host.spawn()?;self.handlers.insert(actor,h);Ok(ScopedRef{session:self.session,actor})}
pub fn send(&mut self,r:ScopedRef,m:Message)->Result<(),Error>{let a=self.check(r)?;if self.draining{return Err(Error::NotRunning)}let id=m.request;self.host.send(a,m)?;if let Some(id)=id{self.tokens.insert(id,(a,Cancellation::default()));}Ok(())}
pub fn cancellation(&self,r:ScopedRef,id:u64)->Result<Cancellation,Error>{let a=self.check(r)?;self.tokens.get(&id).filter(|v|v.0==a).map(|v|v.1.clone()).ok_or(Error::Missing)}
pub fn dispatch_one(&mut self,r:ScopedRef,c:&Cancellation)->Result<Option<Vec<u8>>,Error>{let a=self.check(r)?;let Some(m)=self.host.receive_leased(a)? else{return Ok(None)};let token=m.request().and_then(|id|self.tokens.remove(&id).map(|v|v.1));let c=token.as_ref().unwrap_or(c);let result=if c.is_cancelled(){Err(Error::Cancelled)}else{match std::panic::catch_unwind(std::panic::AssertUnwindSafe(||self.handlers.get_mut(&a).ok_or(Error::Stale).and_then(|h|h(m.bytes(),c)))){Ok(result)=>result,Err(_)=>{c.cancel();self.host.stop(a)?;self.handlers.remove(&a);self.tokens.retain(|_,v|{if v.0==a{v.1.cancel();false}else{true}});return Err(Error::HandlerPanicked)}}};let completed=if token.is_some(){c.finish()}else{!c.is_cancelled()};if let Some(id)=m.request(){if !completed{self.host.cancel(a,id)?;}else{self.host.complete(a,id)?;}}if !completed{return Err(Error::Cancelled)}let b=result?;if b.len()>crate::MAX{return Err(Error::Limit)}Ok(Some(b))}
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
