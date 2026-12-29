//! Persistent, process-local execution threads with one outstanding dispatch
//! (including uncollected completion) per worker. The coordinator is exclusive;
//! mailbox admission and token lookup remain possible during execution.
use crate::{host::{Error,Message},pool::PoolLimits,supervisor::{Supervisor,SupervisedRef},
    worker::{Cancellation,DrainStatus,Handler}};
use std::{collections::BTreeMap,panic::{catch_unwind,AssertUnwindSafe},
    sync::{Arc,Mutex,mpsc::{self,Receiver,SyncSender,TryRecvError,TrySendError,RecvTimeoutError}},thread::{self,JoinHandle},time::Instant};

#[derive(Clone,Debug)]
pub struct ExecutorWorkerRef{owner:Arc<()>,id:u64}
impl ExecutorWorkerRef{pub fn id(&self)->u64{self.id}}
#[derive(Clone,Debug)]
pub struct ExecutorActorRef{worker:ExecutorWorkerRef,actor:SupervisedRef}
impl ExecutorActorRef{pub fn worker_id(&self)->u64{self.worker.id}}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub enum ExecutorError{Host(Error),Busy,Quarantined,SpawnFailed,Disconnected,WorkerPanicked}
impl From<Error> for ExecutorError{fn from(e:Error)->Self{Self::Host(e)}}
type EResult<T>=Result<T,ExecutorError>;
#[derive(Debug)]
pub struct Completion{pub actor:ExecutorActorRef,pub result:EResult<Option<Vec<u8>>>}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub struct ExecutorSnapshot{pub workers:usize,pub outstanding:usize,pub quarantined:usize,pub reserved_bytes:usize}
#[derive(Clone,Copy,PartialEq,Eq)]
enum State{Idle,Outstanding,Quarantined}
struct Command{actor:ExecutorActorRef,fallback:Cancellation}
/// Publish result before signalling. A full wake channel already contains
/// a notification. On thread exit close the result channel before signalling.
struct Publisher{
    results:Option<SyncSender<Completion>>,
    wake:SyncSender<()>,
}
impl Publisher{
    fn notify(&self){let _=self.wake.try_send(());}
    fn publish(&self,result:Completion)->bool{
        let sent=self.results.as_ref().expect("live publisher").send(result).is_ok();
        self.notify();
        sent
    }
}
impl Drop for Publisher{
    fn drop(&mut self){drop(self.results.take());self.notify();}
}
#[derive(Debug)]
pub enum ExecutorEvent{
    Completion(Completion),
    WorkerError{worker:ExecutorWorkerRef,error:ExecutorError},
    SubmissionErrors(Vec<(ExecutorWorkerRef,ExecutorError)>),
}
struct Slot{
    supervisor:Arc<Mutex<Supervisor>>,
    tx:Option<SyncSender<Command>>,rx:Receiver<Completion>,
    thread:Option<JoinHandle<()>>,state:State,
}
impl Slot{
    fn new(supervisor:Supervisor,wake:SyncSender<()>)->EResult<Self>{
        let supervisor=Arc::new(Mutex::new(supervisor));
        let shared=Arc::clone(&supervisor);
        let (tx,commands)=mpsc::sync_channel::<Command>(1);
        let (results,rx)=mpsc::sync_channel::<Completion>(1);
        let thread=thread::Builder::new().spawn(move||{
            let publisher=Publisher{results:Some(results),wake};
            while let Ok(command)=commands.recv(){
                let result=catch_unwind(AssertUnwindSafe(||{
                    let prepared={
                        let mut worker=shared.lock().map_err(|_|ExecutorError::Quarantined)?;
                        worker.prepare_selected(&command.actor.actor,&command.fallback)?
                    };
                    let Some(mut prepared)=prepared else{return Ok(None)};
                    // No supervisor mutex is held while user code executes.
                    let (panicked,result)=prepared.run();
                    let mut worker=shared.lock().map_err(|_|ExecutorError::Quarantined)?;
                    worker.finish_selected(prepared,panicked,result).map_err(ExecutorError::from)
                }));
                let result=match result{
                    Ok(r)=>r,
                    Err(_)=>{
                        // Poisoned state is never reused; only finalize remaining tokens.
                        match shared.lock(){
                            Ok(mut w)=>w.cancel_outstanding_tokens(),
                            Err(e)=>e.into_inner().cancel_outstanding_tokens(),
                        }
                        Err(ExecutorError::WorkerPanicked)
                    }
                };
                let fatal=matches!(result,Err(ExecutorError::WorkerPanicked|ExecutorError::Quarantined));
                if !publisher.publish(Completion{actor:command.actor,result})||fatal{break}
            }
        }).map_err(|_|ExecutorError::SpawnFailed)?;
        Ok(Self{supervisor,tx:Some(tx),rx,thread:Some(thread),state:State::Idle})
    }
    fn mailbox(&self)->EResult<std::sync::MutexGuard<'_,Supervisor>>{
        if self.state==State::Quarantined{return Err(ExecutorError::Quarantined)}
        self.supervisor.lock().map_err(|_|ExecutorError::Quarantined)
    }
    fn idle(&self)->EResult<std::sync::MutexGuard<'_,Supervisor>>{
        match self.state{
            State::Outstanding=>Err(ExecutorError::Busy),
            State::Quarantined=>Err(ExecutorError::Quarantined),
            State::Idle=>self.supervisor.lock().map_err(|_|ExecutorError::Quarantined)
        }
    }
    fn quarantine(&mut self){
        self.state=State::Quarantined;
        // Called only when no worker command can still hold the lock (completed
        // fatal result or disconnected channel).
        match self.supervisor.lock(){
            Ok(mut w)=>w.cancel_outstanding_tokens(),
            Err(e)=>e.into_inner().cancel_outstanding_tokens(),
        }
    }
}
impl Drop for Slot{
    fn drop(&mut self){
        // At most one completion may be produced; the channel remains alive
        // and has capacity one. No join waits for a consumer to read a result.
        drop(self.tx.take());
        if let Some(thread)=self.thread.take(){let _=thread.join();}
    }
}
pub struct PersistentExecutor{
    owner:Arc<()>,session:[u8;16],limits:PoolLimits,
    next:u64,cursor:u64,completion_cursor:u64,slots:BTreeMap<u64,Slot>,
    wake_tx:SyncSender<()>,wake_rx:Receiver<()>,
}
impl PersistentExecutor{
    pub fn new(session:[u8;16],limits:PoolLimits)->EResult<Self>{
        // Reuse existing count/budget configuration validation.
        crate::pool::WorkerPool::new(session,limits)?;
        let (wake_tx,wake_rx)=mpsc::sync_channel(1);
        Ok(Self{owner:Arc::new(()),session,limits,next:1,cursor:0,completion_cursor:0,slots:BTreeMap::new(),wake_tx,wake_rx})
    }
    pub fn snapshot(&self)->ExecutorSnapshot{
        ExecutorSnapshot{workers:self.slots.len(),
            outstanding:self.slots.values().filter(|s|s.state==State::Outstanding).count(),
            quarantined:self.slots.values().filter(|s|s.state==State::Quarantined).count(),
            reserved_bytes:self.slots.len()*self.limits.bytes_per_worker}
    }
    fn id(&self,r:&ExecutorWorkerRef)->EResult<u64>{
        if !Arc::ptr_eq(&self.owner,&r.owner)||!self.slots.contains_key(&r.id){return Err(Error::Stale.into())}
        Ok(r.id)
    }
    fn slot(&self,r:&ExecutorWorkerRef)->EResult<&Slot>{Ok(self.slots.get(&self.id(r)?).ok_or(Error::Stale)?)}
    pub fn scale_up(&mut self)->EResult<ExecutorWorkerRef>{
        let count=self.slots.len().checked_add(1).ok_or(Error::Limit)?;
        if count>self.limits.max_workers||count.checked_mul(self.limits.bytes_per_worker)
            .filter(|n|*n<=self.limits.max_reserved_bytes).is_none(){return Err(Error::Limit.into())}
        let id=self.next;let next=id.checked_add(1).ok_or(Error::Exhausted)?;
        let mut worker=Supervisor::new(self.session,self.limits.worker)?;
        worker.set_byte_budget(self.limits.bytes_per_worker)?;
        let slot=Slot::new(worker,self.wake_tx.clone())?;
        self.slots.insert(id,slot);self.next=next;
        Ok(ExecutorWorkerRef{owner:Arc::clone(&self.owner),id})
    }
    pub fn register(&mut self,r:&ExecutorWorkerRef,h:Handler)->EResult<ExecutorActorRef>{
        let actor=self.slot(r)?.idle()?.register(h)?;
        Ok(ExecutorActorRef{worker:r.clone(),actor})
    }
    pub fn send(&mut self,r:&ExecutorActorRef,m:Message)->EResult<()>{
        self.slot(&r.worker)?.mailbox()?.send(&r.actor,m)?;Ok(())
    }
    pub fn cancellation(&self,r:&ExecutorActorRef,request:u64)->EResult<Cancellation>{
        Ok(self.slot(&r.worker)?.mailbox()?.cancellation(&r.actor,request)?)
    }
    pub fn cancel_request(&mut self,r:&ExecutorActorRef,request:u64)->EResult<()>{
        self.slot(&r.worker)?.idle()?.cancel_request(&r.actor,request)?;Ok(())
    }
    pub fn stop(&mut self,r:&ExecutorActorRef)->EResult<()>{
        self.slot(&r.worker)?.idle()?.stop(&r.actor)?;Ok(())
    }
    /// Submit one ready actor without waiting for its handler or completion.
    /// A caller must collect the prior result before reusing this worker.
    pub fn try_start(&mut self,r:&ExecutorWorkerRef,fallback:&Cancellation)->EResult<bool>{
        let id=self.id(r)?;
        let slot=self.slots.get_mut(&id).ok_or(Error::Stale)?;
        let actor={let mut worker=slot.idle()?;worker.next_ready_actor()};
        let Some(actor)=actor else{return Ok(false)};
        let command=Command{actor:ExecutorActorRef{worker:r.clone(),actor},fallback:fallback.clone()};
        match slot.tx.as_ref().ok_or(ExecutorError::Disconnected)?.try_send(command){
            Ok(())=>{slot.state=State::Outstanding;self.cursor=id;Ok(true)},
            Err(TrySendError::Full(_))=>Err(ExecutorError::Busy),
            Err(TrySendError::Disconnected(_))=>{slot.quarantine();Err(ExecutorError::Disconnected)}
        }
    }
    /// Round-robin admission under a ceiling on outstanding dispatches,
    /// including completed results not yet collected. Returns per-worker
    /// submission errors without hiding earlier successful submissions.
    pub fn pump(&mut self,max_outstanding:usize,fallback:&Cancellation)->Vec<(ExecutorWorkerRef,EResult<bool>)>{
        let mut free=max_outstanding.saturating_sub(self.snapshot().outstanding);
        if free==0{return Vec::new()}
        let mut ids:Vec<_>=self.slots.iter().filter_map(|(&id,s)|(s.state==State::Idle).then_some(id)).collect();
        let pivot=ids.partition_point(|id|*id<=self.cursor);ids.rotate_left(pivot);
        let mut report=Vec::new();
        for id in ids{
            if free==0{break}
            let r=ExecutorWorkerRef{owner:Arc::clone(&self.owner),id};
            let result=self.try_start(&r,fallback);
            if result==Ok(true){free-=1}
            if result!=Ok(false){report.push((r,result))}
        }
        report
    }
    /// Poll only this worker; a slow peer never delays collection.
    pub fn poll(&mut self,r:&ExecutorWorkerRef)->EResult<Option<Completion>>{
        let id=self.id(r)?;let slot=self.slots.get_mut(&id).ok_or(Error::Stale)?;
        match slot.state{
            State::Idle=>return Ok(None),
            State::Quarantined=>return Err(ExecutorError::Quarantined),
            State::Outstanding=>{}
        }
        match slot.rx.try_recv(){
            Ok(result)=>{
                if matches!(result.result,Err(ExecutorError::WorkerPanicked|ExecutorError::Quarantined)){slot.quarantine();}
                else{slot.state=State::Idle;}
                Ok(Some(result))
            },
            Err(TryRecvError::Empty)=>Ok(None),
            Err(TryRecvError::Disconnected)=>{slot.quarantine();Err(ExecutorError::Disconnected)}
        }
    }
    /// Drive ready work and wait for the next independently collected result.
    /// The exclusive coordinator admits work before entering this call. No
    /// polling loop or unbounded notification queue is required. None means
    /// no outstanding dispatch after pumping, or the wait deadline elapsed.
    /// A deadline only limits waiting; it does not cancel a handler.
    /// max_outstanding is the pump ceiling, not a retroactive cancellation
    /// of dispatches started through the manual API.
    pub fn wait_next(&mut self,max_outstanding:usize,fallback:&Cancellation,deadline:Instant)->Option<ExecutorEvent>{
        loop{
            let errors:Vec<_>=self.pump(max_outstanding,fallback).into_iter()
                .filter_map(|(worker,result)|result.err().map(|error|(worker,error))).collect();
            if !errors.is_empty(){return Some(ExecutorEvent::SubmissionErrors(errors))}
            let mut ids:Vec<_>=self.slots.iter().filter_map(|(&id,s)|
                (s.state==State::Outstanding).then_some(id)).collect();
            if ids.is_empty(){return None}
            let pivot=ids.partition_point(|id|*id<=self.completion_cursor);
            ids.rotate_left(pivot);
            for id in ids{
                let worker=ExecutorWorkerRef{owner:Arc::clone(&self.owner),id};
                match self.poll(&worker){
                    Ok(Some(result))=>{self.completion_cursor=id;return Some(ExecutorEvent::Completion(result))},
                    Ok(None)=>{},
                    Err(error)=>{self.completion_cursor=id;return Some(ExecutorEvent::WorkerError{worker,error})},
                }
            }
            let remaining=deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero(){return None}
            // Scan before waiting. If a completion races the scan, either
            // its notification or a preexisting one remains in the channel.
            match self.wake_rx.recv_timeout(remaining){
                Ok(())=>{},
                Err(RecvTimeoutError::Timeout)=>return None,
                Err(RecvTimeoutError::Disconnected)=>return None, // self owns a sender
            }
        }
    }
    pub fn begin_scale_down(&mut self,r:&ExecutorWorkerRef,deadline:Instant)->EResult<()>{
        self.slot(r)?.idle()?.begin_drain_until(deadline);Ok(())
    }
    pub fn poll_scale_down(&mut self,r:&ExecutorWorkerRef)->EResult<DrainStatus>{
        Ok(self.slot(r)?.idle()?.poll_drain())
    }
    /// Retire only an idle, terminal worker. Joining the already idle thread
    /// completes before returning the reservation to the coordinator.
    pub fn finish_scale_down(&mut self,r:&ExecutorWorkerRef)->EResult<DrainStatus>{
        let id=self.id(r)?;
        let status=self.slot(r)?.idle()?.poll_drain();
        if !matches!(status,DrainStatus::Drained|DrainStatus::TimedOut){return Err(Error::NotRunning.into())}
        drop(self.slots.remove(&id));
        Ok(status)
    }
}
