//! Persistent, process-local execution threads with one outstanding dispatch
//! (including uncollected completion) per worker. The coordinator is exclusive;
//! mailbox admission and token lookup remain possible during execution.
use crate::{host::{Error,Message},pool::PoolLimits,supervisor::{Supervisor,SupervisedRef},
    worker::{Cancellation,DrainStatus,DrainRecovery,Handler}};
use std::{collections::BTreeMap,panic::{catch_unwind,AssertUnwindSafe},
    sync::{Arc,Weak,Mutex,atomic::{AtomicBool,Ordering},mpsc::{self,Receiver,SyncSender,TryRecvError,TrySendError,RecvTimeoutError}},thread::{self,JoinHandle},time::{Instant,Duration}};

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
pub struct Completion{pub actor:ExecutorActorRef,pub request:Option<u64>,pub result:EResult<Option<Vec<u8>>>}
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
/// Cloneable, actor-scoped producer. Weak ownership does not keep a retired
/// worker alive. Admission is serialized by the existing mailbox mutex.
#[derive(Clone)]
pub struct Producer{
    worker_id:u64,
    supervisor:Weak<Mutex<Supervisor>>,open:Arc<AtomicBool>,
    actor:SupervisedRef,wake:SyncSender<()>,
}
impl Producer{
    /// Correlation identity only, not an authorization credential. The
    /// trusted caller must never reuse an executor session across incarnations.
    /// Prefix (session, worker, request) identifies the worker-wide request.
    pub fn durable_binding(&self,request:u64)->[u8;56]{
        let (session,actor,actor_generation,supervisor_generation)=self.actor.durable_parts();
        let mut out=[0;56];
        out[..16].copy_from_slice(&session);
        for (i,value) in [self.worker_id,request,actor,actor_generation,supervisor_generation].iter().enumerate(){
            out[16+i*8..24+i*8].copy_from_slice(&value.to_be_bytes());
        }
        out
    }
    /// Correlate actual dequeued request and opaque actor identity. A result
    /// lacking a request ID cannot authorize settlement of a durable attempt.
    pub fn matches_completion(&self,request:u64,completion:&Completion)->bool{
        completion.request==Some(request)&&self.actor.same_actor(&completion.actor.actor)
    }
    pub fn send(&self,message:Message)->EResult<()>{
        let shared=self.supervisor.upgrade().ok_or(Error::Stale)?;
        {
            let mut worker=shared.lock().map_err(|_|ExecutorError::Quarantined)?;
            if !self.open.load(Ordering::Acquire){return Err(Error::Stale.into())}
            worker.send(&self.actor,message)?;
        }
        // Publish admission before notification; full means a wake is pending.
        let _=self.wake.try_send(());
        Ok(())
    }
    pub fn cancellation(&self,request:u64)->EResult<Cancellation>{
        let shared=self.supervisor.upgrade().ok_or(Error::Stale)?;
        let worker=shared.lock().map_err(|_|ExecutorError::Quarantined)?;
        if !self.open.load(Ordering::Acquire){return Err(Error::Stale.into())}
        Ok(worker.cancellation(&self.actor,request)?)
    }
}
struct Slot{
    supervisor:Arc<Mutex<Supervisor>>,open:Arc<AtomicBool>,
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
                let mut request=None;
                let result=catch_unwind(AssertUnwindSafe(||{
                    let prepared={
                        let mut worker=shared.lock().map_err(|_|ExecutorError::Quarantined)?;
                        worker.prepare_selected(&command.actor.actor,&command.fallback)?
                    };
                    let Some(mut prepared)=prepared else{return Ok(None)};
                    request=prepared.request();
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
                if !publisher.publish(Completion{actor:command.actor,request,result})||fatal{break}
            }
        }).map_err(|_|ExecutorError::SpawnFailed)?;
        Ok(Self{supervisor,open:Arc::new(AtomicBool::new(true)),tx:Some(tx),rx,thread:Some(thread),state:State::Idle})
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
        self.open.store(false,Ordering::Release);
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
        // Linearize admission closure with producer send before joining.
        {
            let _guard=self.supervisor.lock().unwrap_or_else(|e|e.into_inner());
            self.open.store(false,Ordering::Release);
        }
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
    pub fn producer(&self,r:&ExecutorActorRef)->EResult<Producer>{
        let slot=self.slot(&r.worker)?;
        if slot.state==State::Quarantined{return Err(ExecutorError::Quarantined)}
        Ok(Producer{worker_id:r.worker.id,supervisor:Arc::downgrade(&slot.supervisor),open:Arc::clone(&slot.open),
            actor:r.actor.clone(),wake:self.wake_tx.clone()})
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
        let actor={
            match slot.idle(){
                Ok(mut worker)=>Ok(worker.next_ready_actor()),
                Err(e)=>Err(e),
            }
        };
        let actor=match actor{
            Ok(a)=>a,
            Err(ExecutorError::Quarantined)=>{slot.quarantine();return Err(ExecutorError::Quarantined)},
            Err(e)=>return Err(e),
        };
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
    /// Transfer the coordinator to a dedicated thread. Producers must be
    /// obtained before starting. A fixed result channel plus at most one
    /// coordinator-held event bounds completion backlog; no pump while full.
    pub fn start_background(self,max_outstanding:usize,result_capacity:usize)->EResult<RunningExecutor>{
        if max_outstanding==0||result_capacity==0||max_outstanding>self.limits.max_workers||
            result_capacity>self.limits.max_workers{return Err(Error::Limit.into())}
        let wake=self.wake_tx.clone();
        let stop=Arc::new(AtomicBool::new(false));
        let stop_thread=Arc::clone(&stop);
        let (results,rx)=mpsc::sync_channel(result_capacity);
        let (control_tx,controls)=mpsc::sync_channel::<ControlRequest>(1);
        let thread=thread::Builder::new().spawn(move||{
            let mut executor=self;
            let fallback=Cancellation::default();
            let mut pending=None;
            loop{
                if stop_thread.load(Ordering::Acquire){break}
                // Service one management command even under output backpressure.
                // Recheck the queue before sleeping; coalesced wakes are hints.
                let handled=match controls.try_recv(){
                    Ok(request)=>{
                        let result=executor.apply_control(request.command);
                        let _=request.reply.send(result);
                        true
                    },
                    Err(_)=>false,
                };
                if pending.is_none(){
                    pending=executor.wait_next(max_outstanding,&fallback,Instant::now());
                }
                if let Some(event)=pending.take(){
                    match results.try_send(event){
                        Ok(())=>continue,
                        Err(TrySendError::Full(event))=>pending=Some(event),
                        Err(TrySendError::Disconnected(event))=>{pending=Some(event);break}
                    }
                }
                // A producer, completion, consumer credit, or stop request
                // publishes its state before sending a coalescing wake.
                if handled{continue}
                if executor.wake_rx.recv().is_err(){break}
            }
            (executor,pending)
        }).map_err(|_|ExecutorError::SpawnFailed)?;
        Ok(RunningExecutor{stop,wake,rx,control_tx,thread:Some(thread)})
    }
    fn apply_control(&mut self,command:ControlCommand)->EResult<ControlReply>{
        match command{
            ControlCommand::Snapshot=>Ok(ControlReply::Snapshot(self.snapshot())),
            ControlCommand::ScaleUp=>Ok(ControlReply::Worker(self.scale_up()?)),
            ControlCommand::Register{worker,handler}=>{
                let actor=self.register(&worker,handler)?;
                let producer=self.producer(&actor)?;
                Ok(ControlReply::Actor{actor,producer})
            },
            ControlCommand::BeginDrain{worker,deadline}=>{
                self.begin_scale_down(&worker,deadline)?;
                Ok(ControlReply::DrainStarted)
            },
            ControlCommand::PollDrain{worker}=>Ok(ControlReply::Drain(self.poll_scale_down(&worker)?)),
            ControlCommand::FinishDrain{worker}=>Ok(ControlReply::Drain(self.finish_scale_down(&worker)?)),
            ControlCommand::DrainRecovery{worker}=>Ok(ControlReply::Recovery(self.drain_recovery(&worker)?)),
            ControlCommand::FinishDrainWithRecovery{worker}=>Ok(ControlReply::Retired(self.finish_scale_down_with_recovery(&worker)?)),
        }
    }
    pub fn begin_scale_down(&mut self,r:&ExecutorWorkerRef,deadline:Instant)->EResult<()>{
        // Close admission even during execution; polling/retirement still require idle.
        self.slot(r)?.mailbox()?.begin_drain_until(deadline);Ok(())
    }
    /// Query timeout metadata before retiring the worker. This is a bounded
    /// in-memory snapshot, not a durable journal or replay authorization.
    pub fn drain_recovery(&self,r:&ExecutorWorkerRef)->EResult<Option<DrainRecovery>>{
        Ok(self.slot(r)?.idle()?.drain_recovery().cloned())
    }
    pub fn poll_scale_down(&mut self,r:&ExecutorWorkerRef)->EResult<DrainStatus>{
        Ok(self.slot(r)?.idle()?.poll_drain())
    }
    /// Retire only an idle, terminal worker. Joining the already idle thread
    /// completes before returning the reservation to the coordinator.
    pub fn finish_scale_down(&mut self,r:&ExecutorWorkerRef)->EResult<DrainStatus>{
        Ok(self.finish_scale_down_with_recovery(r)?.status)
    }
    /// Atomically capture the terminal recovery report before removing the
    /// slot. Use this API instead of status-only retirement when recovery
    /// metadata is required, including expiry discovered during retirement.
    pub fn finish_scale_down_with_recovery(&mut self,r:&ExecutorWorkerRef)->EResult<Retirement>{
        let id=self.id(r)?;
        let (status,recovery)={
            let mut worker=self.slot(r)?.idle()?;
            let status=worker.poll_drain();
            if !matches!(status,DrainStatus::Drained|DrainStatus::TimedOut){return Err(Error::NotRunning.into())}
            (status,worker.drain_recovery().cloned())
        };
        drop(self.slots.remove(&id));
        Ok(Retirement{status,recovery})
    }
}

/// The coordinator has stopped, but the executor, admitted work, and all
/// already-collected events are returned to the owner rather than discarded.
#[derive(Clone,Debug,PartialEq,Eq)]
pub struct Retirement{pub status:DrainStatus,pub recovery:Option<DrainRecovery>}
pub struct StoppedExecutor{
    pub executor:PersistentExecutor,
    pub buffered:Vec<ExecutorEvent>,
}
/// Trusted in-process control plane. No wire protocol or arbitrary callbacks.
pub enum ControlCommand{
    Snapshot,ScaleUp,
    Register{worker:ExecutorWorkerRef,handler:Handler},
    BeginDrain{worker:ExecutorWorkerRef,deadline:Instant},
    PollDrain{worker:ExecutorWorkerRef},
    FinishDrain{worker:ExecutorWorkerRef},
    FinishDrainWithRecovery{worker:ExecutorWorkerRef},
    DrainRecovery{worker:ExecutorWorkerRef},
}
pub enum ControlReply{
    Snapshot(ExecutorSnapshot),Worker(ExecutorWorkerRef),
    Actor{actor:ExecutorActorRef,producer:Producer},
    DrainStarted,Drain(DrainStatus),Recovery(Option<DrainRecovery>),Retired(Retirement),
}
struct ControlRequest{
    command:ControlCommand,reply:SyncSender<EResult<ControlReply>>,
}
#[derive(Clone)]
pub struct ControlHandle{
    tx:SyncSender<ControlRequest>,wake:SyncSender<()>,stop:Arc<AtomicBool>,
}
impl ControlHandle{
    /// Bounded nonblocking submission. Full means the operation was not
    /// accepted. On success keep the receipt: timing out while waiting is
    /// not cancellation. A disconnected receipt can mean shutdown or panic;
    /// reconcile state rather than blindly replaying a mutation.
    pub fn try_submit(&self,command:ControlCommand)->EResult<Receiver<EResult<ControlReply>>>{
        if self.stop.load(Ordering::Acquire){return Err(ExecutorError::Disconnected)}
        let (reply,receipt)=mpsc::sync_channel(1);
        match self.tx.try_send(ControlRequest{command,reply}){
            Ok(())=>{let _=self.wake.try_send(());Ok(receipt)},
            Err(TrySendError::Full(_))=>Err(ExecutorError::Busy),
            Err(TrySendError::Disconnected(_))=>Err(ExecutorError::Disconnected),
        }
    }
}
pub struct RunningExecutor{
    stop:Arc<AtomicBool>,wake:SyncSender<()>,rx:Receiver<ExecutorEvent>,
    control_tx:SyncSender<ControlRequest>,
    thread:Option<JoinHandle<(PersistentExecutor,Option<ExecutorEvent>)>>,
}
impl RunningExecutor{
    pub fn control(&self)->ControlHandle{
        ControlHandle{tx:self.control_tx.clone(),wake:self.wake.clone(),stop:Arc::clone(&self.stop)}
    }
    pub fn recv_timeout(&self,timeout:Duration)->Result<ExecutorEvent,RecvTimeoutError>{
        let event=self.rx.recv_timeout(timeout)?;
        let _=self.wake.try_send(());
        Ok(event)
    }
    pub fn request_stop(&self){
        self.stop.store(true,Ordering::Release);
        let _=self.wake.try_send(());
    }
    /// Stops scheduling, not worker execution or producer admission. The
    /// returned executor may be drained, restarted, or otherwise managed.
    pub fn stop(mut self)->EResult<StoppedExecutor>{
        self.request_stop();
        let (executor,pending)=self.thread.take().ok_or(ExecutorError::Disconnected)?
            .join().map_err(|_|ExecutorError::WorkerPanicked)?;
        let mut buffered:Vec<_>=self.rx.try_iter().collect();
        buffered.extend(pending);
        Ok(StoppedExecutor{executor,buffered})
    }
}
impl Drop for RunningExecutor{
    fn drop(&mut self){
        self.request_stop();
        // Dropping the returned executor joins worker threads. A
        // non-cooperative handler can delay this; explicit stop returns it.
        if let Some(thread)=self.thread.take(){let _=thread.join();}
    }
}
