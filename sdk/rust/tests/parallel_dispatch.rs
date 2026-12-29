use atto_proxy::{host::{Error,Message},worker::Cancellation,supervisor::WorkerLimits,pool::{WorkerPool,PoolLimits,DispatchFailure}};
use std::{sync::mpsc,thread,time::Duration};
fn pool()->WorkerPool{WorkerPool::new([1;16],PoolLimits{max_workers:3,worker:WorkerLimits{actors:3,queue:3,pending:6},bytes_per_worker:64,max_reserved_bytes:192}).unwrap()}
fn msg(id:u64,n:u8)->Message{Message{request:Some(id),bytes:vec![n]}}
#[test]
fn parallel_workers_overlap_and_running_request_can_be_cancelled(){
    let mut p=pool();let a=p.scale_up().unwrap();let b=p.scale_up().unwrap();
    let (started,seen)=mpsc::channel();
    let (release_a,wait_a)=mpsc::channel();
    let (release_b,wait_b)=mpsc::channel();
    let sa=started.clone();
    let ar=p.register(&a,Box::new(move|_,c|{
        sa.send(1).unwrap();wait_a.recv_timeout(Duration::from_secs(5)).unwrap();
        if c.is_cancelled(){Err(Error::Cancelled)}else{Ok(vec![1])}
    })).unwrap();
    let br=p.register(&b,Box::new(move|_,_|{
        started.send(2).unwrap();wait_b.recv_timeout(Duration::from_secs(5)).unwrap();Ok(vec![2])
    })).unwrap();
    p.send(&ar,msg(1,1)).unwrap();p.send(&br,msg(1,2)).unwrap();
    let cancel=p.cancellation(&ar,1).unwrap();
    let other=p.cancellation(&br,1).unwrap();
    let control=thread::spawn(move||{
        let mut both=vec![seen.recv_timeout(Duration::from_secs(3)).unwrap(),seen.recv_timeout(Duration::from_secs(3)).unwrap()];
        both.sort();assert_eq!(both,vec![1,2]);cancel.cancel();
        release_a.send(()).unwrap();release_b.send(()).unwrap();
    });
    let reports=p.dispatch_ready_batch(2,&Cancellation::default());control.join().unwrap();
    assert_eq!(reports.len(),2);
    assert_eq!(reports[0].actor.worker_id(),a.id());
    assert_eq!(reports[0].result,Err(DispatchFailure::Worker(Error::Cancelled)));
    assert_eq!(reports[1].result,Ok(Some(vec![2])));
    assert!(!other.is_cancelled());
}
#[test]
fn worker_and_actor_round_robin_skip_idle_and_respect_batch_bound(){
    let mut p=pool();let w1=p.scale_up().unwrap();let idle=p.scale_up().unwrap();let w3=p.scale_up().unwrap();
    let a=p.register(&w1,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let b=p.register(&w1,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let c=p.register(&w3,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    p.send(&a,msg(1,1)).unwrap();p.send(&a,msg(2,2)).unwrap();p.send(&b,msg(3,3)).unwrap();
    p.send(&c,msg(1,4)).unwrap();p.send(&c,msg(2,5)).unwrap();
    assert!(p.dispatch_ready_batch(0,&Cancellation::default()).is_empty());
    let mut values=Vec::new();
    for _ in 0..5{let reports=p.dispatch_ready_batch(1,&Cancellation::default());
        assert_eq!(reports.len(),1);assert_ne!(reports[0].actor.worker_id(),idle.id());
        values.push(reports.into_iter().next().unwrap().result.unwrap().unwrap()[0]);}
    assert_eq!(values,vec![1,4,3,5,2]);
    assert!(p.dispatch_ready_batch(3,&Cancellation::default()).is_empty());
}
#[test]
fn unexpected_unwind_fences_worker_and_preserves_reservation(){
    struct Bomb;
    impl Drop for Bomb{fn drop(&mut self){panic!("synthetic destructor panic")}}
    let mut p=pool();let w=p.scale_up().unwrap();let other=p.scale_up().unwrap();
    let bomb=Bomb;
    let a=p.register(&w,Box::new(move|_,_|{let _=&bomb;panic!("handler panic")})).unwrap();
    let b=p.register(&other,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    p.send(&a,msg(1,1)).unwrap();p.send(&a,msg(2,3)).unwrap();p.send(&b,msg(1,2)).unwrap();
    let queued=p.cancellation(&a,2).unwrap();
    let reports=p.dispatch_ready_batch(2,&Cancellation::default());
    assert_eq!(reports[0].result,Err(DispatchFailure::WorkerPanicked));
    assert_eq!(reports[1].result,Ok(Some(vec![2])));
    assert_eq!(p.quarantined_workers(),1);
    assert!(queued.is_cancelled());
    assert_eq!(p.snapshot().reserved_bytes,128);
    assert_eq!(p.send(&a,msg(2,3)),Err(Error::Stale));
    assert_eq!(p.finish_scale_down(&w),Err(Error::Stale));
    assert!(p.dispatch_ready_batch(2,&Cancellation::default()).is_empty());
}
