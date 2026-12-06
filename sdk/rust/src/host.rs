use std::collections::{BTreeMap,VecDeque};
#[derive(Clone,Copy,Debug,PartialEq,Eq,PartialOrd,Ord)]
pub struct ActorRef { pub id:u64,pub generation:u64 }
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum Error { Limit, Stale, Full, Duplicate, Missing, Exhausted }
#[derive(Debug,PartialEq,Eq)]
pub struct Message { pub request:Option<u64>, pub bytes:Vec<u8> }
struct Actor { generation:u64, queue:VecDeque<Message> }
pub struct Host { actors:BTreeMap<u64,Actor>, pending:BTreeMap<u64,ActorRef>, next:u64, max_actors:usize, max_queue:usize, max_pending:usize }
impl Host {
pub fn new(max_actors:usize,max_queue:usize,max_pending:usize)->Self{Self{actors:BTreeMap::new(),pending:BTreeMap::new(),next:1,max_actors,max_queue,max_pending}}
pub fn spawn(&mut self)->Result<ActorRef,Error>{if self.actors.len()>=self.max_actors{return Err(Error::Limit)}let id=self.next;self.next=id.checked_add(1).ok_or(Error::Exhausted)?;let a=ActorRef{id,generation:id};self.actors.insert(id,Actor{generation:id,queue:VecDeque::new()});Ok(a)}
fn actor(&mut self,a:ActorRef)->Result<&mut Actor,Error>{self.actors.get_mut(&a.id).filter(|x|x.generation==a.generation).ok_or(Error::Stale)}
pub fn send(&mut self,a:ActorRef,m:Message)->Result<(),Error>{if m.bytes.len()>crate::MAX{return Err(Error::Limit)}if let Some(r)=m.request{if self.pending.contains_key(&r){return Err(Error::Duplicate)}if self.pending.len()>=self.max_pending{return Err(Error::Limit)}}let cap=self.max_queue;let q=&mut self.actor(a)?.queue;if q.len()>=cap{return Err(Error::Full)}let r=m.request;q.push_back(m);if let Some(r)=r{self.pending.insert(r,a);}Ok(())}
pub fn receive(&mut self,a:ActorRef)->Result<Option<Message>,Error>{Ok(self.actor(a)?.queue.pop_front())}
pub fn complete(&mut self,a:ActorRef,r:u64)->Result<(),Error>{self.actor(a)?;if self.pending.get(&r)!=Some(&a){return Err(Error::Missing)}self.pending.remove(&r);Ok(())}
pub fn cancel(&mut self,a:ActorRef,r:u64)->Result<(),Error>{self.complete(a,r)?;self.actor(a)?.queue.retain(|m|m.request!=Some(r));Ok(())}
pub fn stop(&mut self,a:ActorRef)->Result<(),Error>{self.actor(a)?;self.actors.remove(&a.id);self.pending.retain(|_,v|*v!=a);Ok(())}
pub fn counts(&self)->(usize,usize){(self.actors.len(),self.pending.len())}
}
