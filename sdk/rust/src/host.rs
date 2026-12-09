use std::{collections::{BTreeMap,VecDeque},sync::{Arc,atomic::{AtomicUsize,Ordering}}};
#[derive(Clone,Copy,Debug,PartialEq,Eq,PartialOrd,Ord)]
pub struct ActorRef { pub id:u64,pub generation:u64 }
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Error { Limit, Stale, Full, Duplicate, Missing, Exhausted, NotRunning, HandlerPanicked, Cancelled }
#[derive(Debug,PartialEq,Eq)]
pub struct Message { pub request:Option<u64>, pub bytes:Vec<u8> }
/// Holds the payload charge until the owned message is actually dropped.
pub struct ReceivedMessage { message:Option<Message>, charge:Arc<AtomicUsize>, capacity:usize }
impl ReceivedMessage {
 pub fn request(&self)->Option<u64>{self.message.as_ref().unwrap().request}
 pub fn bytes(&self)->&[u8]{&self.message.as_ref().unwrap().bytes}
}
impl Drop for ReceivedMessage {fn drop(&mut self){drop(self.message.take());self.charge.fetch_sub(self.capacity,Ordering::AcqRel);}}
#[derive(Clone,Copy,PartialEq,Eq)]
enum State { Queued, Running }
struct Actor { generation:u64, queue:VecDeque<Message> }
pub struct Host { actors:BTreeMap<u64,Actor>, pending:BTreeMap<u64,(ActorRef,State)>, last_request:u64, next:u64, max_actors:usize, max_queue:usize, max_pending:usize, max_bytes:usize, queued_bytes:usize, queued_capacity:usize, in_flight:Arc<AtomicUsize> }
impl Host {
pub fn new(max_actors:usize,max_queue:usize,max_pending:usize)->Self{Self{actors:BTreeMap::new(),pending:BTreeMap::new(),last_request:0,next:1,max_actors,max_queue,max_pending,max_bytes:crate::MAX.saturating_mul(16),queued_bytes:0,queued_capacity:0,in_flight:Arc::new(AtomicUsize::new(0))}}
pub fn with_byte_budget(mut self,max_bytes:usize)->Self{self.max_bytes=max_bytes.max(self.retained_capacity());self}
pub fn set_byte_budget(&mut self,max_bytes:usize)->Result<(),Error>{if max_bytes<self.retained_capacity(){return Err(Error::Limit)}self.max_bytes=max_bytes;Ok(())}
pub fn byte_budget(&self)->usize{self.max_bytes}
pub fn queued_bytes(&self)->usize{self.queued_bytes}
/// Retained Vec capacity, excluding allocator and collection overhead.
pub fn queued_capacity(&self)->usize{self.queued_capacity}
pub fn in_flight_capacity(&self)->usize{self.in_flight.load(Ordering::Acquire)}
pub fn retained_capacity(&self)->usize{self.queued_capacity+self.in_flight_capacity()}
pub fn spawn(&mut self)->Result<ActorRef,Error>{if self.actors.len()>=self.max_actors{return Err(Error::Limit)}let id=self.next;self.next=id.checked_add(1).ok_or(Error::Exhausted)?;let a=ActorRef{id,generation:id};self.actors.insert(id,Actor{generation:id,queue:VecDeque::new()});Ok(a)}
fn actor(&mut self,a:ActorRef)->Result<&mut Actor,Error>{self.actors.get_mut(&a.id).filter(|x|x.generation==a.generation).ok_or(Error::Stale)}
pub fn send(&mut self,a:ActorRef,m:Message)->Result<(),Error>{self.actor(a)?;if m.bytes.len()>crate::MAX{return Err(Error::Limit)}if let Some(r)=m.request{if r<=self.last_request{return Err(Error::Duplicate)}if self.pending.len()>=self.max_pending{return Err(Error::Limit)}}let bytes=m.bytes.len();let capacity=m.bytes.capacity();let allocated=self.queued_capacity.checked_add(capacity).filter(|n|n.checked_add(self.in_flight_capacity()).is_some_and(|v|v<=self.max_bytes)).ok_or(Error::Limit)?;let total=self.queued_bytes.checked_add(bytes).ok_or(Error::Limit)?;let cap=self.max_queue;let q=&mut self.actor(a)?.queue;if q.len()>=cap{return Err(Error::Full)}let r=m.request;q.push_back(m);self.queued_bytes=total;self.queued_capacity=allocated;if let Some(r)=r{self.pending.insert(r,(a,State::Queued));self.last_request=r;}Ok(())}
/// Transfers ownership outside this host's budget. Prefer receive_leased for retained payloads.
pub fn receive(&mut self,a:ActorRef)->Result<Option<Message>,Error>{let m=self.actor(a)?.queue.pop_front();if let Some(ref m)=m{self.queued_bytes-=m.bytes.len();self.queued_capacity-=m.bytes.capacity();}if let Some(r)=m.as_ref().and_then(|m|m.request){if let Some(v)=self.pending.get_mut(&r){v.1=State::Running;}}Ok(m)}
/// Transfers queued capacity to a drop-based lease; cancellation and stop cannot release it early.
pub fn receive_leased(&mut self,a:ActorRef)->Result<Option<ReceivedMessage>,Error>{let Some(m)=self.receive(a)? else{return Ok(None)};let capacity=m.bytes.capacity();self.in_flight.fetch_add(capacity,Ordering::AcqRel);Ok(Some(ReceivedMessage{message:Some(m),charge:self.in_flight.clone(),capacity}))}
pub fn complete(&mut self,a:ActorRef,r:u64)->Result<(),Error>{self.actor(a)?;match self.pending.get(&r){Some((owner,State::Running)) if *owner==a=>{},Some((owner,State::Queued)) if *owner==a=>return Err(Error::NotRunning),_=>return Err(Error::Missing)}self.pending.remove(&r);Ok(())}
pub fn cancel(&mut self,a:ActorRef,r:u64)->Result<(),Error>{self.actor(a)?;if self.pending.get(&r).map(|v|v.0)!=Some(a){return Err(Error::Missing)}self.pending.remove(&r);let q=&mut self.actor(a)?.queue;let bytes=q.iter().filter(|m|m.request==Some(r)).map(|m|m.bytes.len()).sum::<usize>();let capacity=q.iter().filter(|m|m.request==Some(r)).map(|m|m.bytes.capacity()).sum::<usize>();q.retain(|m|m.request!=Some(r));self.queued_bytes-=bytes;self.queued_capacity-=capacity;Ok(())}
pub fn stop(&mut self,a:ActorRef)->Result<(),Error>{self.actor(a)?;if let Some(actor)=self.actors.remove(&a.id){self.queued_bytes-=actor.queue.iter().map(|m|m.bytes.len()).sum::<usize>();self.queued_capacity-=actor.queue.iter().map(|m|m.bytes.capacity()).sum::<usize>();}self.pending.retain(|_,v|v.0!=a);Ok(())}
/// Worker-only boundary operation: no handler can be executing while the
/// worker holds exclusive access. Preserve actor identities and request watermark.
pub(crate) fn queued_recovery(&self)->(Vec<(ActorRef,u64)>,usize){
    let requests=self.pending.iter().filter_map(|(&id,&(actor,state))|
        (state==State::Queued).then_some((actor,id))).collect();
    let one_way=self.actors.values().flat_map(|a|a.queue.iter())
        .filter(|m|m.request.is_none()).count();
    (requests,one_way)
}
pub(crate) fn discard_queued_work(&mut self){
    for actor in self.actors.values_mut(){actor.queue.clear();}
    self.pending.clear();
    self.queued_bytes=0;
    self.queued_capacity=0;
}
/// Round-robin candidate among actors with at least one queued message.
pub(crate) fn next_ready_actor(&self,after:u64)->Option<ActorRef>{
    let ready=|(&id,actor):(&u64,&Actor)| (!actor.queue.is_empty()).then_some(ActorRef{id,generation:actor.generation});
    self.actors.range((std::ops::Bound::Excluded(after),std::ops::Bound::Unbounded)).find_map(ready)
        .or_else(||self.actors.range(..=after).find_map(ready))
}
pub(crate) fn has_outstanding_work(&self)->bool{
    !self.pending.is_empty() || self.actors.values().any(|actor|!actor.queue.is_empty())
}
pub fn counts(&self)->(usize,usize){(self.actors.len(),self.pending.len())}
}
