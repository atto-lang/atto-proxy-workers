use crate::host::{ActorRef,Host,Error,Message};
use std::{collections::BTreeMap,sync::{Arc,atomic::{AtomicBool,Ordering}}};
#[derive(Clone,Default)] pub struct Cancellation(Arc<AtomicBool>);
impl Cancellation {pub fn cancel(&self){self.0.store(true,Ordering::Release)} pub fn is_cancelled(&self)->bool{self.0.load(Ordering::Acquire)}}
#[derive(Clone,Copy,Debug,PartialEq,Eq)] pub struct ScopedRef {pub session:[u8;16],pub actor:ActorRef}
pub type Handler=Box<dyn FnMut(&[u8],&Cancellation)->Result<Vec<u8>,Error>+Send>;
pub struct Worker {session:[u8;16],host:Host,handlers:BTreeMap<ActorRef,Handler>,tokens:BTreeMap<u64,(ActorRef,Cancellation)>}
impl Worker {
/// Session must be supplied by a trusted authenticated session manager.
pub fn new(session:[u8;16],actors:usize,queue:usize,pending:usize)->Result<Self,Error>{if session==[0;16]{return Err(Error::Stale)}Ok(Self{session,host:Host::new(actors,queue,pending),handlers:BTreeMap::new(),tokens:BTreeMap::new()})}
fn check(&self,r:ScopedRef)->Result<ActorRef,Error>{if r.session!=self.session{return Err(Error::Stale)}Ok(r.actor)}
pub fn register(&mut self,h:Handler)->Result<ScopedRef,Error>{let actor=self.host.spawn()?;self.handlers.insert(actor,h);Ok(ScopedRef{session:self.session,actor})}
pub fn send(&mut self,r:ScopedRef,m:Message)->Result<(),Error>{let a=self.check(r)?;let id=m.request;self.host.send(a,m)?;if let Some(id)=id{self.tokens.insert(id,(a,Cancellation::default()));}Ok(())}
pub fn cancellation(&self,r:ScopedRef,id:u64)->Result<Cancellation,Error>{let a=self.check(r)?;self.tokens.get(&id).filter(|v|v.0==a).map(|v|v.1.clone()).ok_or(Error::Missing)}
pub fn dispatch_one(&mut self,r:ScopedRef,c:&Cancellation)->Result<Option<Vec<u8>>,Error>{let a=self.check(r)?;let Some(m)=self.host.receive(a)? else{return Ok(None)};let token=m.request.and_then(|id|self.tokens.remove(&id).map(|v|v.1));let c=token.as_ref().unwrap_or(c);let result=if c.is_cancelled(){Err(Error::Cancelled)}else{match std::panic::catch_unwind(std::panic::AssertUnwindSafe(||self.handlers.get_mut(&a).ok_or(Error::Stale).and_then(|h|h(&m.bytes,c)))){Ok(result)=>result,Err(_)=>{self.host.stop(a)?;self.handlers.remove(&a);self.tokens.retain(|_,v|{if v.0==a{v.1.cancel();false}else{true}});return Err(Error::HandlerPanicked)}}};if let Some(id)=m.request{if c.is_cancelled(){self.host.cancel(a,id)?;}else{self.host.complete(a,id)?;}}if c.is_cancelled(){return Err(Error::Cancelled)}let b=result?;if b.len()>crate::MAX{return Err(Error::Limit)}Ok(Some(b))}
pub fn stop(&mut self,r:ScopedRef)->Result<(),Error>{let a=self.check(r)?;self.host.stop(a)?;self.handlers.remove(&a);Ok(())}
}
