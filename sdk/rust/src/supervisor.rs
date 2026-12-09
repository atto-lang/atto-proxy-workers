//! Process-local, single-slot supervisor. All operations serialize through
//! exclusive ownership. References are opaque local capabilities, not wire IDs.
use crate::{host::{Error,Message},worker::{Worker,ScopedRef,Handler,Cancellation,DrainStatus,PreparedDispatch,DrainRecovery}};
use std::{sync::Arc,time::Instant};

#[derive(Clone,Debug)]
pub struct SupervisedRef {
    owner: Arc<()>,
    generation: u64,
    actor: ScopedRef,
}
impl SupervisedRef {
    pub(crate) fn same_actor(&self,other:&Self)->bool{
        Arc::ptr_eq(&self.owner,&other.owner)&&self.generation==other.generation&&self.actor==other.actor
    }
    pub(crate) fn durable_parts(&self)->([u8;16],u64,u64,u64){
        (self.actor.session,self.actor.actor.id,self.actor.actor.generation,self.generation)
    }
    pub fn generation(&self)->u64 { self.generation }
}

#[derive(Clone,Copy,Debug)]
pub struct WorkerLimits { pub actors:usize, pub queue:usize, pub pending:usize }

pub struct Supervisor {
    owner: Arc<()>,
    generation: u64,
    session: [u8;16],
    worker: Worker,
    dispatch_cursor:u64,
}
impl Supervisor {
    pub fn new(session:[u8;16],limits:WorkerLimits)->Result<Self,Error>{
        Ok(Self{owner:Arc::new(()),generation:1,session,
            worker:Worker::new(session,limits.actors,limits.queue,limits.pending)?,dispatch_cursor:0})
    }
    pub(crate) fn cancel_outstanding_tokens(&mut self){self.worker.cancel_outstanding_tokens();}
    pub(crate) fn next_ready_actor(&mut self)->Option<SupervisedRef>{
        let actor=self.worker.next_ready_actor(self.dispatch_cursor)?;
        Some(SupervisedRef{owner:Arc::clone(&self.owner),generation:self.generation,actor})
    }
    pub(crate) fn prepare_selected(&mut self,r:&SupervisedRef,c:&Cancellation)->Result<Option<PreparedDispatch>,Error>{
        let a=self.check(r)?;
        self.dispatch_cursor=a.actor.id;
        self.worker.prepare_dispatch(a,c)
    }
    pub(crate) fn finish_selected(&mut self,prepared:PreparedDispatch,panicked:bool,result:Result<Vec<u8>,Error>)->Result<Option<Vec<u8>>,Error>{
        self.worker.finish_prepared(prepared,panicked,result)
    }
    pub(crate) fn dispatch_selected(&mut self,r:&SupervisedRef,c:&Cancellation)->Result<Option<Vec<u8>>,Error>{
        let a=self.check(r)?;
        self.dispatch_cursor=a.actor.id;
        self.worker.dispatch_one(a,c)
    }
    pub(crate) fn set_byte_budget(&mut self,bytes:usize)->Result<(),Error>{self.worker.set_byte_budget(bytes)}
    pub fn generation(&self)->u64{self.generation}
    fn check(&self,r:&SupervisedRef)->Result<ScopedRef,Error>{
        if !Arc::ptr_eq(&self.owner,&r.owner)||r.generation!=self.generation{
            return Err(Error::Stale)
        }
        Ok(r.actor)
    }
    pub fn register(&mut self,h:Handler)->Result<SupervisedRef,Error>{
        let actor=self.worker.register(h)?;
        Ok(SupervisedRef{owner:Arc::clone(&self.owner),generation:self.generation,actor})
    }
    pub fn send(&mut self,r:&SupervisedRef,m:Message)->Result<(),Error>{
        let a=self.check(r)?;self.worker.send(a,m)
    }
    pub fn dispatch_one(&mut self,r:&SupervisedRef,c:&Cancellation)->Result<Option<Vec<u8>>,Error>{
        let a=self.check(r)?;self.worker.dispatch_one(a,c)
    }
    pub fn cancellation(&self,r:&SupervisedRef,id:u64)->Result<Cancellation,Error>{
        self.worker.cancellation(self.check(r)?,id)
    }
    pub fn cancel_request(&mut self,r:&SupervisedRef,id:u64)->Result<(),Error>{
        let a=self.check(r)?;self.worker.cancel_request(a,id)
    }
    pub fn stop(&mut self,r:&SupervisedRef)->Result<(),Error>{
        let a=self.check(r)?;self.worker.stop(a)
    }
    pub fn begin_drain_until(&mut self,deadline:Instant){self.worker.begin_drain_until(deadline);}
    pub fn drain_recovery(&self)->Option<&DrainRecovery>{self.worker.drain_recovery()}
    pub fn poll_drain(&mut self)->DrainStatus{self.worker.poll_drain()}
    /// Replace only after a terminal boundary, with checked monotonic generation.
    /// The caller must separately arrange durable delivery and destination fencing.
    /// An arbitrary handler destructor may panic; old references are fenced before
    /// destroying the retired worker.
    pub fn replace(&mut self,limits:WorkerLimits)->Result<DrainStatus,Error>{
        let next=self.generation.checked_add(1).ok_or(Error::Exhausted)?;
        let status=self.worker.poll_drain();
        if !matches!(status,DrainStatus::Drained|DrainStatus::TimedOut){
            return Err(Error::NotRunning)
        }
        let replacement=Worker::new(self.session,limits.actors,limits.queue,limits.pending)?;
        let retired=std::mem::replace(&mut self.worker,replacement);
        self.generation=next;
        self.dispatch_cursor=0;
        drop(retired);
        Ok(status)
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn generation_exhaustion_leaves_worker_intact(){
        let limits=WorkerLimits{actors:1,queue:1,pending:1};
        let mut s=Supervisor::new([1;16],limits).unwrap();
        s.generation=u64::MAX;
        let a=s.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
        assert_eq!(s.replace(limits),Err(Error::Exhausted));
        s.send(&a,Message{request:Some(1),bytes:vec![7]}).unwrap();
        assert_eq!(s.dispatch_one(&a,&Cancellation::default()),Ok(Some(vec![7])));
        assert_eq!(s.generation(),u64::MAX);
    }
}
