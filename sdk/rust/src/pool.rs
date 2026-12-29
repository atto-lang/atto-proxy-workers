//! Bounded, process-local worker pool with opt-in scoped parallel batches. Capacity reservations
//! cover retained input Vec capacities, not total process memory or output.
use crate::{host::{Error,Message},worker::{Cancellation,DrainStatus,Handler},supervisor::{Supervisor,SupervisedRef,WorkerLimits}};
use std::{collections::{BTreeMap,BTreeSet},sync::Arc,time::Instant,thread};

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

#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum DispatchFailure { Worker(Error), SpawnFailed, WorkerPanicked }
#[derive(Debug)]
pub struct DispatchReport {pub actor:PoolActorRef,pub result:Result<Option<Vec<u8>>,DispatchFailure>}

pub struct WorkerPool {
    owner:Arc<()>,
    session:[u8;16],
    limits:PoolLimits,
    next:u64,
    workers:BTreeMap<u64,Supervisor>,
    dispatch_cursor:u64,
    quarantined:BTreeSet<u64>,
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
        Ok(Self{owner:Arc::new(()),session,limits,next:1,workers:BTreeMap::new(),dispatch_cursor:0,quarantined:BTreeSet::new()})
    }
    pub fn snapshot(&self)->PoolSnapshot{
        PoolSnapshot{workers:self.workers.len(),reserved_bytes:self.workers.len()*self.limits.bytes_per_worker}
    }
    fn id(&self,r:&PoolWorkerRef)->Result<u64,Error>{
        if !Arc::ptr_eq(&self.owner,&r.owner)||!self.workers.contains_key(&r.id)||self.quarantined.contains(&r.id){return Err(Error::Stale)}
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
    /// At most one ready actor per worker, and at most max_parallel workers.
    /// Both worker and actor cursors rotate, skipping idle workers. No new
    /// work queue is created; all inputs stay charged to their existing host.
    /// Joins before return; caller-held request tokens can cancel concurrently.
    /// The shared fallback is for one-way messages only. A non-cooperative
    /// handler can delay the entire batch and retirement indefinitely.
    pub fn dispatch_ready_batch(&mut self,max_parallel:usize,fallback:&Cancellation)->Vec<DispatchReport>{
        if max_parallel==0{return Vec::new()}
        let quarantined=&self.quarantined;
        let mut ordered:Vec<_>=self.workers.iter_mut().filter(|(id,_)|!quarantined.contains(*id)).collect();
        let pivot=ordered.partition_point(|(id,_)|**id<=self.dispatch_cursor);
        ordered.rotate_left(pivot);
        let mut selected=Vec::new();
        for (&id,worker) in ordered{
            if selected.len()>=max_parallel{break}
            if let Some(actor)=worker.next_ready_actor(){
                self.dispatch_cursor=id;
                let r=PoolActorRef{worker:PoolWorkerRef{owner:Arc::clone(&self.owner),id},actor};
                selected.push((r,worker));
            }
        }
        let reports=thread::scope(|scope|{
            let mut jobs=Vec::new();
            for (actor,worker) in selected{
                let inner=actor.actor.clone();
                let job=thread::Builder::new().spawn_scoped(scope,move||worker.dispatch_selected(&inner,fallback));
                jobs.push((actor,job));
            }
            jobs.into_iter().map(|(actor,job)|{
                let result=match job{
                    Ok(handle)=>match handle.join(){
                        Ok(result)=>result.map_err(DispatchFailure::Worker),
                        Err(_)=>Err(DispatchFailure::WorkerPanicked),
                    },
                    Err(_)=>Err(DispatchFailure::SpawnFailed),
                };
                DispatchReport{actor,result}
            }).collect::<Vec<_>>()
        });
        // Unexpected unwinds (e.g. a panicking handler destructor) may leave
        // a worker inconsistent. Fence its handles and retain its reservation.
        for report in &reports{
            if report.result==Err(DispatchFailure::WorkerPanicked){
                let id=report.actor.worker_id();
                self.quarantined.insert(id);
                if let Some(worker)=self.workers.get_mut(&id){worker.cancel_outstanding_tokens();}
            }
        }
        reports
    }
    pub fn quarantined_workers(&self)->usize{self.quarantined.len()}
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
