use atto_proxy::{executor::{PersistentExecutor,ExecutorError,ExecutorWorkerRef,Completion},host::{Message,Error},pool::PoolLimits,supervisor::WorkerLimits,worker::{Cancellation,DrainStatus}};
use std::{sync::mpsc,thread,time::{Instant,Duration}};
fn executor()->PersistentExecutor{
    PersistentExecutor::new([1;16],PoolLimits{max_workers:2,worker:WorkerLimits{actors:2,queue:4,pending:4},bytes_per_worker:64,max_reserved_bytes:128}).unwrap()
}
fn msg(id:u64,v:u8)->Message{Message{request:Some(id),bytes:vec![v]}}
fn collect(e:&mut PersistentExecutor,r:&ExecutorWorkerRef)->Completion{
    let until=Instant::now()+Duration::from_secs(5);
    loop{if let Some(c)=e.poll(r).unwrap(){return c}assert!(Instant::now()<until,"completion timeout");thread::yield_now();}
}
#[test]
fn independent_progress_and_persistent_thread_identity(){
    let mut e=executor();let slow=e.scale_up().unwrap();let fast=e.scale_up().unwrap();
    let (started,seen)=mpsc::channel();let (release,wait)=mpsc::channel();
    let a=e.register(&slow,Box::new(move|_,c|{
        started.send(()).unwrap();wait.recv_timeout(Duration::from_secs(10)).unwrap();
        if c.is_cancelled(){Err(Error::Cancelled)}else{Ok(vec![1])}
    })).unwrap();
    let mut prior=None;
    let b=e.register(&fast,Box::new(move|v,_|{
        let id=thread::current().id();if let Some(old)=prior{assert_eq!(old,id)}prior=Some(id);Ok(v.to_vec())
    })).unwrap();
    e.send(&a,msg(1,1)).unwrap();e.send(&b,msg(1,2)).unwrap();
    let cancel=e.cancellation(&a,1).unwrap();
    let c=Cancellation::default();
    assert_eq!(e.pump(2,&c).len(),2);
    seen.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(e.try_start(&slow,&c),Err(ExecutorError::Busy));
    assert_eq!(e.finish_scale_down(&slow),Err(ExecutorError::Busy));
    assert_eq!(collect(&mut e,&fast).result,Ok(Some(vec![2])));
    e.send(&b,msg(2,3)).unwrap();assert_eq!(e.try_start(&fast,&c),Ok(true));
    assert_eq!(collect(&mut e,&fast).result,Ok(Some(vec![3])));
    assert!(e.poll(&slow).unwrap().is_none());
    cancel.cancel();release.send(()).unwrap();
    assert_eq!(collect(&mut e,&slow).result,Err(ExecutorError::Host(Error::Cancelled)));
}
#[test]
fn uncollected_completion_retains_dispatch_credit_and_reservation(){
    let mut e=executor();let w=e.scale_up().unwrap();let peer=e.scale_up().unwrap();
    let a=e.register(&w,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let b=e.register(&peer,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    e.send(&a,msg(1,1)).unwrap();e.send(&b,msg(1,2)).unwrap();
    let c=Cancellation::default();
    assert_eq!(e.pump(1,&c).len(),1);
    assert!(e.pump(1,&c).is_empty());
    assert_eq!(e.snapshot().outstanding,1);
    assert_eq!(e.snapshot().reserved_bytes,128);
    assert!(matches!(e.scale_up(),Err(ExecutorError::Host(Error::Limit))));
    assert_eq!(collect(&mut e,&w).result,Ok(Some(vec![1])));
    assert_eq!(e.pump(1,&c).len(),1);
    assert_eq!(collect(&mut e,&peer).result,Ok(Some(vec![2])));
    e.begin_scale_down(&w,Instant::now()).unwrap();
    assert_eq!(e.finish_scale_down(&w),Ok(DrainStatus::Drained));
    assert_eq!(e.snapshot().reserved_bytes,64);
    let new=e.scale_up().unwrap();assert_ne!(new.id(),w.id());
    assert_eq!(e.send(&a,msg(2,3)),Err(ExecutorError::Host(Error::Stale)));
}
#[test]
fn foreign_handles_cannot_access_equal_worker_ids(){
    let mut a=executor();let mut b=executor();let wa=a.scale_up().unwrap();let wb=b.scale_up().unwrap();
    assert_eq!(wa.id(),wb.id());
    let ar=a.register(&wa,Box::new(|p,_|Ok(p.to_vec()))).unwrap();
    assert_eq!(b.send(&ar,msg(1,1)),Err(ExecutorError::Host(Error::Stale)));
    assert_eq!(b.try_start(&wa,&Cancellation::default()),Err(ExecutorError::Host(Error::Stale)));
}
#[test]
fn unexpected_unwind_quarantines_and_keeps_reservation(){
    struct Bomb;impl Drop for Bomb{fn drop(&mut self){panic!("synthetic destructor panic")}}
    let mut e=executor();let w=e.scale_up().unwrap();let bomb=Bomb;
    let a=e.register(&w,Box::new(move|_,_|{let _=&bomb;panic!("synthetic handler panic")})).unwrap();
    e.send(&a,msg(1,1)).unwrap();e.send(&a,msg(2,2)).unwrap();
    let token=e.cancellation(&a,2).unwrap();
    assert_eq!(e.try_start(&w,&Cancellation::default()),Ok(true));
    assert_eq!(collect(&mut e,&w).result,Err(ExecutorError::WorkerPanicked));
    assert!(token.is_cancelled());
    assert_eq!(e.snapshot().quarantined,1);
    assert_eq!(e.snapshot().reserved_bytes,64);
    assert_eq!(e.try_start(&w,&Cancellation::default()),Err(ExecutorError::Quarantined));
}

#[test]
fn busy_mailbox_admission_preserves_lease_budget_and_fifo(){
    let mut e=executor();let w=e.scale_up().unwrap();
    let (started,seen)=mpsc::channel();let (release,wait)=mpsc::channel();
    let mut first=true;
    let a=e.register(&w,Box::new(move|v,_|{
        if first{first=false;started.send(()).unwrap();wait.recv_timeout(Duration::from_secs(10)).unwrap();}
        Ok(vec![v[0]])
    })).unwrap();
    let mut bytes=Vec::with_capacity(60);bytes.push(1);
    e.send(&a,Message{request:Some(1),bytes}).unwrap();
    let c=Cancellation::default();
    assert_eq!(e.try_start(&w,&c),Ok(true));
    seen.recv_timeout(Duration::from_secs(3)).unwrap();
    let mut too_large=Vec::with_capacity(5);too_large.push(9);
    assert_eq!(e.send(&a,Message{request:Some(2),bytes:too_large}),Err(ExecutorError::Host(Error::Limit)));
    e.send(&a,msg(2,2)).unwrap();
    e.send(&a,msg(3,3)).unwrap();
    assert_eq!(e.send(&a,msg(2,9)),Err(ExecutorError::Host(Error::Duplicate)));
    let active=e.cancellation(&a,1).unwrap();
    let queued=e.cancellation(&a,2).unwrap();
    queued.cancel();
    assert!(!active.is_cancelled());
    assert_eq!(e.try_start(&w,&c),Err(ExecutorError::Busy));
    assert_eq!(e.stop(&a),Err(ExecutorError::Busy));
    release.send(()).unwrap();
    assert_eq!(collect(&mut e,&w).result,Ok(Some(vec![1])));
    assert_eq!(e.try_start(&w,&c),Ok(true));
    assert_eq!(collect(&mut e,&w).result,Err(ExecutorError::Host(Error::Cancelled)));
    assert_eq!(e.try_start(&w,&c),Ok(true));
    assert_eq!(collect(&mut e,&w).result,Ok(Some(vec![3])));
    assert_eq!(e.try_start(&w,&c),Ok(false));
}
#[test]
fn active_request_remains_discoverable_during_handler_execution(){
    let mut e=executor();let w=e.scale_up().unwrap();
    let (started,seen)=mpsc::channel();let (release,wait)=mpsc::channel();
    let a=e.register(&w,Box::new(move|_,c|{
        started.send(()).unwrap();wait.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(c.is_cancelled());Ok(vec![1])
    })).unwrap();
    e.send(&a,msg(1,1)).unwrap();
    assert_eq!(e.try_start(&w,&Cancellation::default()),Ok(true));
    seen.recv_timeout(Duration::from_secs(3)).unwrap();
    e.cancellation(&a,1).unwrap().cancel();
    release.send(()).unwrap();
    assert_eq!(collect(&mut e,&w).result,Err(ExecutorError::Host(Error::Cancelled)));
    assert!(matches!(e.cancellation(&a,1),Err(ExecutorError::Host(Error::Missing))));
}
#[test]
fn actor_panic_discards_work_admitted_during_execution(){
    let mut e=executor();let w=e.scale_up().unwrap();
    let (started,seen)=mpsc::channel();let (release,wait)=mpsc::channel();
    let a=e.register(&w,Box::new(move|_,_|{
        started.send(()).unwrap();wait.recv_timeout(Duration::from_secs(10)).unwrap();panic!("synthetic handler panic")
    })).unwrap();
    let b=e.register(&w,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    e.send(&a,msg(1,1)).unwrap();
    assert_eq!(e.try_start(&w,&Cancellation::default()),Ok(true));
    seen.recv_timeout(Duration::from_secs(3)).unwrap();
    e.send(&a,msg(2,2)).unwrap();e.send(&b,msg(3,3)).unwrap();
    let at=e.cancellation(&a,2).unwrap();let bt=e.cancellation(&b,3).unwrap();
    release.send(()).unwrap();
    assert_eq!(collect(&mut e,&w).result,Err(ExecutorError::Host(Error::HandlerPanicked)));
    assert!(at.is_cancelled());assert!(!bt.is_cancelled());
    assert_eq!(e.send(&a,msg(4,4)),Err(ExecutorError::Host(Error::Stale)));
    assert_eq!(e.try_start(&w,&Cancellation::default()),Ok(true));
    assert_eq!(collect(&mut e,&w).result,Ok(Some(vec![3])));
}

fn next_event(e:&mut PersistentExecutor,max:usize)->Completion{
    use atto_proxy::executor::ExecutorEvent;
    match e.wait_next(max,&Cancellation::default(),Instant::now()+Duration::from_secs(5)){
        Some(ExecutorEvent::Completion(c))=>c,
        other=>panic!("expected completion, got {other:?}"),
    }
}
#[test]
fn event_driver_dispatches_without_manual_pump_and_preserves_fifo(){
    let mut e=executor();let w=e.scale_up().unwrap();
    let a=e.register(&w,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    for i in 1..=4{e.send(&a,msg(i,i as u8)).unwrap();}
    for i in 1..=4{assert_eq!(next_event(&mut e,1).result,Ok(Some(vec![i])));}
    assert!(e.wait_next(1,&Cancellation::default(),Instant::now()+Duration::from_secs(1)).is_none());
}
#[test]
fn event_driver_collects_fast_peer_and_handles_coalesced_notifications(){
    let mut e=executor();let slow=e.scale_up().unwrap();let fast=e.scale_up().unwrap();
    let (release,wait)=mpsc::channel();
    let a=e.register(&slow,Box::new(move|_,_|{wait.recv_timeout(Duration::from_secs(10)).unwrap();Ok(vec![1])})).unwrap();
    let b=e.register(&fast,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    e.send(&a,msg(1,1)).unwrap();e.send(&b,msg(1,2)).unwrap();e.send(&b,msg(2,3)).unwrap();
    assert_eq!(next_event(&mut e,2).result,Ok(Some(vec![2])));
    assert_eq!(next_event(&mut e,2).result,Ok(Some(vec![3])));
    assert_eq!(e.snapshot().outstanding,1);
    assert!(e.wait_next(2,&Cancellation::default(),Instant::now()+Duration::from_millis(5)).is_none());
    assert_eq!(e.snapshot().outstanding,1);
    release.send(()).unwrap();
    assert_eq!(next_event(&mut e,2).result,Ok(Some(vec![1])));
}
#[test]
fn event_driver_collects_all_ready_results_even_with_one_wake_slot(){
    let mut e=executor();let a=e.scale_up().unwrap();let b=e.scale_up().unwrap();
    let ar=e.register(&a,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    let br=e.register(&b,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    let c=Cancellation::default();
    for round in 1..=32{
        e.send(&ar,msg(round,1)).unwrap();e.send(&br,msg(round,2)).unwrap();
        assert_eq!(e.pump(2,&c).len(),2);
        let mut values=vec![next_event(&mut e,2).result.unwrap().unwrap()[0],next_event(&mut e,2).result.unwrap().unwrap()[0]];
        values.sort();assert_eq!(values,vec![1,2]);
    }
    assert_eq!(e.snapshot().outstanding,0);
}

#[test]
fn background_scheduler_wakes_for_concurrent_producers(){
    use atto_proxy::executor::ExecutorEvent;
    let mut e=executor();let w=e.scale_up().unwrap();let peer=e.scale_up().unwrap();
    let a=e.register(&w,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let b=e.register(&peer,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let pa=e.producer(&a).unwrap();let pb=e.producer(&b).unwrap();
    let driver=e.start_background(2,1).unwrap();
    let x=thread::spawn(move||pa.send(msg(1,1)).unwrap());
    let z=thread::spawn(move||pb.send(msg(1,2)).unwrap());
    x.join().unwrap();z.join().unwrap();
    let mut values=Vec::new();
    for _ in 0..2{
        match driver.recv_timeout(Duration::from_secs(5)).unwrap(){
            ExecutorEvent::Completion(c)=>values.push(c.result.unwrap().unwrap()[0]),
            other=>panic!("unexpected {other:?}"),
        }
    }
    values.sort();assert_eq!(values,vec![1,2]);
    let stopped=driver.stop().unwrap();assert!(stopped.buffered.is_empty());
}
#[test]
fn background_stop_preserves_backpressured_completions(){
    use atto_proxy::executor::ExecutorEvent;
    let mut e=executor();let w=e.scale_up().unwrap();
    let a=e.register(&w,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let producer=e.producer(&a).unwrap();
    for i in 1..=4{producer.send(msg(i,i as u8)).unwrap();}
    let driver=e.start_background(1,1).unwrap();
    let first=match driver.recv_timeout(Duration::from_secs(5)).unwrap(){
        ExecutorEvent::Completion(c)=>c.result.unwrap().unwrap()[0],
        other=>panic!("unexpected {other:?}"),
    };
    let mut stopped=driver.stop().unwrap();
    let mut values=vec![first];
    for event in stopped.buffered{
        match event{ExecutorEvent::Completion(c)=>values.push(c.result.unwrap().unwrap()[0]),other=>panic!("unexpected {other:?}")}
    }
    while values.len()<4{values.push(next_event(&mut stopped.executor,1).result.unwrap().unwrap()[0]);}
    assert_eq!(values,vec![1,2,3,4]);
}
#[test]
fn retired_worker_producer_is_fenced(){
    let mut e=executor();let w=e.scale_up().unwrap();
    let a=e.register(&w,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let producer=e.producer(&a).unwrap();
    e.begin_scale_down(&w,Instant::now()).unwrap();
    assert_eq!(producer.send(msg(1,1)),Err(ExecutorError::Host(Error::NotRunning)));
    assert_eq!(e.finish_scale_down(&w),Ok(DrainStatus::Drained));
    let new=e.scale_up().unwrap();assert_ne!(new.id(),w.id());
    assert_eq!(producer.send(msg(1,1)),Err(ExecutorError::Host(Error::Stale)));
}

fn control_reply(control:&atto_proxy::executor::ControlHandle,command:atto_proxy::executor::ControlCommand)->atto_proxy::executor::ControlReply{
    control.try_submit(command).unwrap().recv_timeout(Duration::from_secs(5)).unwrap().unwrap()
}
#[test]
fn live_scale_up_register_dispatch_and_retire(){
    use atto_proxy::executor::{ControlCommand as C,ControlReply as R,ExecutorEvent};
    let e=executor();
    let driver=e.start_background(2,1).unwrap();let control=driver.control();
    let w=match control_reply(&control,C::ScaleUp){R::Worker(w)=>w,_=>panic!("worker reply")};
    let producer=match control_reply(&control,C::Register{worker:w.clone(),handler:Box::new(|v,_|Ok(v.to_vec()))}){
        R::Actor{producer,..}=>producer,_=>panic!("actor reply")
    };
    producer.send(msg(1,7)).unwrap();
    match driver.recv_timeout(Duration::from_secs(5)).unwrap(){
        ExecutorEvent::Completion(c)=>assert_eq!(c.result,Ok(Some(vec![7]))),_=>panic!("completion")
    }
    assert!(matches!(control_reply(&control,C::BeginDrain{worker:w.clone(),deadline:Instant::now()}),R::DrainStarted));
    assert!(matches!(control_reply(&control,C::FinishDrain{worker:w.clone()}),R::Drain(DrainStatus::Drained)));
    assert_eq!(producer.send(msg(2,8)),Err(ExecutorError::Host(Error::Stale)));
    assert!(matches!(control_reply(&control,C::Snapshot),R::Snapshot(s) if s.workers==0&&s.reserved_bytes==0));
    let stopped=driver.stop().unwrap();
    assert_eq!(stopped.executor.snapshot().workers,0);
    assert!(matches!(control.try_submit(C::ScaleUp),Err(ExecutorError::Disconnected)));
}
#[test]
fn live_control_progresses_under_completion_backpressure(){
    use atto_proxy::executor::{ControlCommand as C,ControlReply as R};
    let mut e=executor();let w=e.scale_up().unwrap();
    let (done,seen)=mpsc::channel();
    let a=e.register(&w,Box::new(move|v,_|{done.send(()).unwrap();Ok(v.to_vec())})).unwrap();
    for i in 1..=4{e.send(&a,msg(i,i as u8)).unwrap();}
    let driver=e.start_background(1,1).unwrap();let control=driver.control();
    // Two completed handlers without consuming output: one channel event,
    // one pending event. Control must not wait for consumer credit.
    seen.recv_timeout(Duration::from_secs(5)).unwrap();seen.recv_timeout(Duration::from_secs(5)).unwrap();
    let new=match control_reply(&control,C::ScaleUp){R::Worker(w)=>w,_=>panic!("worker reply")};
    assert_ne!(new.id(),w.id());
    assert!(matches!(control_reply(&control,C::Snapshot),R::Snapshot(s) if s.workers==2&&s.reserved_bytes==128));
    let stopped=driver.stop().unwrap();assert_eq!(stopped.executor.snapshot().workers,2);
}
#[test]
fn live_drain_closes_admission_while_handler_is_active(){
    use atto_proxy::executor::{ControlCommand as C,ControlReply as R,ExecutorEvent};
    let mut e=executor();let w=e.scale_up().unwrap();
    let (started,seen)=mpsc::channel();let (release,wait)=mpsc::channel();
    let a=e.register(&w,Box::new(move|v,_|{started.send(()).unwrap();wait.recv_timeout(Duration::from_secs(10)).unwrap();Ok(v.to_vec())})).unwrap();
    let p=e.producer(&a).unwrap();p.send(msg(1,1)).unwrap();
    let driver=e.start_background(1,1).unwrap();let control=driver.control();
    seen.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(matches!(control_reply(&control,C::BeginDrain{worker:w.clone(),deadline:Instant::now()+Duration::from_secs(60)}),R::DrainStarted));
    assert_eq!(p.send(msg(2,2)),Err(ExecutorError::Host(Error::NotRunning)));
    let receipt=control.try_submit(C::FinishDrain{worker:w.clone()}).unwrap();
    assert!(matches!(receipt.recv_timeout(Duration::from_secs(5)).unwrap(),Err(ExecutorError::Busy)));
    release.send(()).unwrap();
    assert!(matches!(driver.recv_timeout(Duration::from_secs(5)).unwrap(),ExecutorEvent::Completion(_)));
    assert!(matches!(control_reply(&control,C::FinishDrain{worker:w}),R::Drain(DrainStatus::Drained)));
    driver.stop().unwrap();
}

#[test]
fn active_deadline_cancels_and_reports_abandoned_requests(){
    use atto_proxy::executor::{ControlCommand as C,ControlReply as R,ExecutorEvent};
    let mut e=executor();let w=e.scale_up().unwrap();
    let (started,seen)=mpsc::channel();
    let a=e.register(&w,Box::new(move|_,c|{
        started.send(()).unwrap();
        let limit=Instant::now()+Duration::from_secs(5);
        while !c.is_cancelled(){assert!(Instant::now()<limit);thread::yield_now();}
        Ok(vec![9])
    })).unwrap();
    let p=e.producer(&a).unwrap();
    p.send(msg(1,1)).unwrap();p.send(msg(2,2)).unwrap();
    p.send(Message{request:None,bytes:vec![]}).unwrap();
    let queued=p.cancellation(2).unwrap();
    let driver=e.start_background(1,1).unwrap();let control=driver.control();
    seen.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(matches!(control_reply(&control,C::BeginDrain{worker:w.clone(),deadline:Instant::now()}),R::DrainStarted));
    match driver.recv_timeout(Duration::from_secs(5)).unwrap(){
        ExecutorEvent::Completion(c)=>assert_eq!(c.result,Err(ExecutorError::Host(Error::Cancelled))),
        _=>panic!("completion")
    }
    assert!(queued.is_cancelled());
    match control_reply(&control,C::DrainRecovery{worker:w.clone()}){
        R::Recovery(Some(r))=>{
            assert_eq!(r.queued_requests.len(),1);
            assert_eq!(r.queued_requests[0].1,2);
            assert_eq!(r.queued_one_way,1);
            assert_eq!(r.active.unwrap().1,Some(1));
        },_=>panic!("missing recovery report")
    }
    assert!(matches!(control_reply(&control,C::FinishDrain{worker:w}),R::Drain(DrainStatus::TimedOut)));
    driver.stop().unwrap();
}
#[test]
fn one_way_deadline_does_not_cancel_shared_fallback(){
    let mut e=executor();let w=e.scale_up().unwrap();
    let (started,seen)=mpsc::channel();
    let a=e.register(&w,Box::new(move|_,c|{
        started.send(()).unwrap();
        let limit=Instant::now()+Duration::from_secs(5);
        while !c.is_cancelled(){assert!(Instant::now()<limit);thread::yield_now();}
        Ok(vec![])
    })).unwrap();
    e.send(&a,Message{request:None,bytes:vec![]}).unwrap();
    let fallback=Cancellation::default();
    assert_eq!(e.try_start(&w,&fallback),Ok(true));
    seen.recv_timeout(Duration::from_secs(3)).unwrap();
    e.begin_scale_down(&w,Instant::now()).unwrap();
    assert_eq!(collect(&mut e,&w).result,Err(ExecutorError::Host(Error::Cancelled)));
    assert!(!fallback.is_cancelled());
    let report=e.drain_recovery(&w).unwrap().unwrap();
    assert_eq!(report.active.unwrap().1,None);
    assert_eq!(e.finish_scale_down(&w),Ok(DrainStatus::TimedOut));
}
#[test]
fn timeout_report_survives_repeated_poll_and_completed_token_stays_terminal(){
    let mut e=executor();let w=e.scale_up().unwrap();
    let a=e.register(&w,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    e.send(&a,msg(1,1)).unwrap();
    let finished=e.cancellation(&a,1).unwrap();
    assert_eq!(next_event(&mut e,1).result,Ok(Some(vec![1])));
    e.send(&a,msg(2,2)).unwrap();
    e.begin_scale_down(&w,Instant::now()).unwrap();
    assert_eq!(e.poll_scale_down(&w),Ok(DrainStatus::TimedOut));
    let r=e.drain_recovery(&w).unwrap().unwrap();
    assert_eq!(r.queued_requests[0].1,2);assert!(r.active.is_none());
    assert_eq!(e.poll_scale_down(&w),Ok(DrainStatus::TimedOut));
    assert_eq!(e.drain_recovery(&w).unwrap(),Some(r));
    assert!(!finished.is_cancelled());
}

#[test]
fn retirement_returns_recovery_even_when_it_discovers_expiry(){
    let mut e=executor();let w=e.scale_up().unwrap();
    let a=e.register(&w,Box::new(|_,_|panic!("must not execute"))).unwrap();
    e.send(&a,msg(1,1)).unwrap();
    e.begin_scale_down(&w,Instant::now()).unwrap();
    let retired=e.finish_scale_down_with_recovery(&w).unwrap();
    assert_eq!(retired.status,DrainStatus::TimedOut);
    assert_eq!(retired.recovery.unwrap().queued_requests[0].1,1);
    assert_eq!(e.snapshot().reserved_bytes,0);
    assert_eq!(e.send(&a,msg(2,2)),Err(ExecutorError::Host(Error::Stale)));
}
