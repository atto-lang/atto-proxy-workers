//! Bounded, synchronous, process-local worker pool. Capacity reservations
//! cover retained input Vec capacities, not total process memory or output.
use crate::{host::{Error,Message},worker::{Cancellation,DrainStatus,Handler},supervisor::{Supervisor,SupervisedRef,WorkerLimits}};
use std::{collections::BTreeMap,sync::Arc,time::Instant};

#[derive(Clone,Copy,Debug)]
pub struct PoolLimits {
    pub max_workers:usize,
    pub worker:WorkerLimits,
    pub bytes_per_worker:usize,
    pub max_reserved_bytes:usize,
}

#[derive(Clone,Debug)]
pub struct PoolWorkerRef {owner:Arc<()>,id:u64}
impl PoolWorkerRef {pub fn id(&self)->u64{self.id}}

#[derive(Clone,Debug)]
pub struct PoolActorRef {worker:PoolWorkerRef,actor:SupervisedRef}
impl PoolActorRef {pub fn worker_id(&self)->u64{self.worker.id}}

#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct PoolSnapshot {pub workers:usize,pub reserved_bytes:usize}

pub struct WorkerPool {
    owner:Arc<()>,
    session:[u8;16],
    limits:PoolLimits,
    next:u64,
    workers:BTreeMap<u64,Supervisor>,
}
impl WorkerPool {
    pub fn new(session:[u8;16],limits:PoolLimits)->Result<Self,Error>{
        if session==[0;16]{return Err(Error::Stale)}
        if limits.max_workers==0||limits.bytes_per_worker>limits.max_reserved_bytes{
            return Err(Error::Limit)
        }
        // Ensure aggregate count ceilings are representable even for zero-byte work.
        let actors=limits.max_workers.checked_mul(limits.worker.actors).ok_or(Error::Limit)?;
        actors.checked_mul(limits.worker.queue).ok_or(Error::Limit)?;
        limits.max_workers.checked_mul(limits.worker.pending).ok_or(Error::Limit)?;
        Ok(Self{owner:Arc::new(()),session,limits,next:1,workers:BTreeMap::new()})
    }
    pub fn snapshot(&self)->PoolSnapshot{
        PoolSnapshot{workers:self.workers.len(),reserved_bytes:self.workers.len()*self.limits.bytes_per_worker}
    }
    fn id(&self,r:&PoolWorkerRef)->Result<u64,Error>{
        if !Arc::ptr_eq(&self.owner,&r.owner)||!self.workers.contains_key(&r.id){return Err(Error::Stale)}
        Ok(r.id)
    }
    pub fn scale_up(&mut self)->Result<PoolWorkerRef,Error>{
        let count=self.workers.len().checked_add(1).ok_or(Error::Limit)?;
        if count>self.limits.max_workers||count.checked_mul(self.limits.bytes_per_worker)
            .filter(|n|*n<=self.limits.max_reserved_bytes).is_none(){return Err(Error::Limit)}
        let id=self.next;
        let next=id.checked_add(1).ok_or(Error::Exhausted)?;
        let mut supervisor=Supervisor::new(self.session,self.limits.worker)?;
        supervisor.set_byte_budget(self.limits.bytes_per_worker)?;
        self.workers.insert(id,supervisor);
        self.next=next;
        Ok(PoolWorkerRef{owner:Arc::clone(&self.owner),id})
    }
    pub fn register(&mut self,r:&PoolWorkerRef,h:Handler)->Result<PoolActorRef,Error>{
        let id=self.id(r)?;
        let actor=self.workers.get_mut(&id).ok_or(Error::Stale)?.register(h)?;
        Ok(PoolActorRef{worker:r.clone(),actor})
    }
    pub fn send(&mut self,r:&PoolActorRef,m:Message)->Result<(),Error>{
        let id=self.id(&r.worker)?;self.workers.get_mut(&id).ok_or(Error::Stale)?.send(&r.actor,m)
    }
    pub fn dispatch_one(&mut self,r:&PoolActorRef,c:&Cancellation)->Result<Option<Vec<u8>>,Error>{
        let id=self.id(&r.worker)?;self.workers.get_mut(&id).ok_or(Error::Stale)?.dispatch_one(&r.actor,c)
    }
    pub fn cancellation(&self,r:&PoolActorRef,request:u64)->Result<Cancellation,Error>{
        let id=self.id(&r.worker)?;self.workers.get(&id).ok_or(Error::Stale)?.cancellation(&r.actor,request)
    }
    pub fn cancel_request(&mut self,r:&PoolActorRef,request:u64)->Result<(),Error>{
        let id=self.id(&r.worker)?;self.workers.get_mut(&id).ok_or(Error::Stale)?.cancel_request(&r.actor,request)
    }
    pub fn stop(&mut self,r:&PoolActorRef)->Result<(),Error>{
        let id=self.id(&r.worker)?;self.workers.get_mut(&id).ok_or(Error::Stale)?.stop(&r.actor)
    }
    pub fn begin_scale_down(&mut self,r:&PoolWorkerRef,deadline:Instant)->Result<(),Error>{
        let id=self.id(r)?;self.workers.get_mut(&id).ok_or(Error::Stale)?.begin_drain_until(deadline);Ok(())
    }
    pub fn poll_scale_down(&mut self,r:&PoolWorkerRef)->Result<DrainStatus,Error>{
        let id=self.id(r)?;Ok(self.workers.get_mut(&id).ok_or(Error::Stale)?.poll_drain())
    }
    /// Release reservation only after terminal drain. IDs are never reused.
    /// Handler destruction may panic: removal fences the old ID first.
    pub fn finish_scale_down(&mut self,r:&PoolWorkerRef)->Result<DrainStatus,Error>{
        let id=self.id(r)?;
        let status=self.workers.get_mut(&id).ok_or(Error::Stale)?.poll_drain();
        if !matches!(status,DrainStatus::Drained|DrainStatus::TimedOut){return Err(Error::NotRunning)}
        let retired=self.workers.remove(&id);
        drop(retired);
        Ok(status)
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn exhausted_id_preserves_reservations(){
        let mut p=WorkerPool::new([1;16],PoolLimits{max_workers:2,worker:WorkerLimits{actors:1,queue:1,pending:1},bytes_per_worker:1,max_reserved_bytes:2}).unwrap();
        p.next=u64::MAX;
        assert!(matches!(p.scale_up(),Err(Error::Exhausted)));
        assert_eq!(p.snapshot(),PoolSnapshot{workers:0,reserved_bytes:0});
    }
}
