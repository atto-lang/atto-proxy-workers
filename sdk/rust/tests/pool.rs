use atto_proxy::{host::{Error,Message},worker::{Cancellation,DrainStatus},supervisor::WorkerLimits,pool::{PoolLimits,PoolSnapshot,WorkerPool}};
use std::time::{Instant,Duration};
fn limits()->PoolLimits{PoolLimits{max_workers:3,worker:WorkerLimits{actors:2,queue:2,pending:2},bytes_per_worker:8,max_reserved_bytes:16}}
fn msg(id:u64,v:u8)->Message{Message{request:Some(id),bytes:vec![v]}}
#[test]
fn aggregate_reservation_held_until_retirement(){
    let mut p=WorkerPool::new([1;16],limits()).unwrap();
    let w=p.scale_up().unwrap();let other=p.scale_up().unwrap();
    let a=p.register(&w,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    p.send(&a,msg(1,9)).unwrap();
    assert!(matches!(p.scale_up(),Err(Error::Limit)));
    assert_eq!(p.finish_scale_down(&w),Err(Error::NotRunning));
    p.begin_scale_down(&w,Instant::now()+Duration::from_secs(60)).unwrap();
    assert_eq!(p.finish_scale_down(&w),Err(Error::NotRunning));
    assert!(matches!(p.scale_up(),Err(Error::Limit)));
    assert_eq!(p.dispatch_one(&a,&Cancellation::default()),Ok(Some(vec![9])));
    assert_eq!(p.poll_scale_down(&w),Ok(DrainStatus::Drained));
    assert_eq!(p.snapshot(),PoolSnapshot{workers:2,reserved_bytes:16});
    assert_eq!(p.finish_scale_down(&w),Ok(DrainStatus::Drained));
    assert_eq!(p.snapshot(),PoolSnapshot{workers:1,reserved_bytes:8});
    let new=p.scale_up().unwrap();assert_ne!(new.id(),w.id());assert_ne!(new.id(),other.id());
    assert_eq!(p.send(&a,msg(2,3)),Err(Error::Stale));
}
#[test]
fn per_worker_capacity_and_independent_request_ids(){
    let mut p=WorkerPool::new([1;16],limits()).unwrap();
    let a=p.scale_up().unwrap();let b=p.scale_up().unwrap();
    let a=p.register(&a,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let b=p.register(&b,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let mut bytes=Vec::with_capacity(9);bytes.push(1);
    assert_eq!(p.send(&a,Message{request:Some(1),bytes}),Err(Error::Limit));
    p.send(&a,msg(1,3)).unwrap();p.send(&b,msg(1,4)).unwrap();
    let t=p.cancellation(&b,1).unwrap();
    p.cancel_request(&a,1).unwrap();
    assert!(!t.is_cancelled());
    assert_eq!(p.dispatch_one(&b,&Cancellation::default()),Ok(Some(vec![4])));
}
#[test]
fn expired_worker_removal_cancels_only_its_tokens(){
    let mut p=WorkerPool::new([1;16],limits()).unwrap();
    let a=p.scale_up().unwrap();let b=p.scale_up().unwrap();
    let ar=p.register(&a,Box::new(|_,_|panic!("expired work"))).unwrap();
    let br=p.register(&b,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    p.send(&ar,msg(1,1)).unwrap();p.send(&br,msg(1,2)).unwrap();
    let at=p.cancellation(&ar,1).unwrap();let bt=p.cancellation(&br,1).unwrap();
    p.begin_scale_down(&a,Instant::now()).unwrap();
    assert_eq!(p.finish_scale_down(&a),Ok(DrainStatus::TimedOut));
    assert!(at.is_cancelled());assert!(!bt.is_cancelled());
    assert_eq!(p.finish_scale_down(&a),Err(Error::Stale));
    assert_eq!(p.dispatch_one(&br,&Cancellation::default()),Ok(Some(vec![2])));
}
#[test]
fn foreign_pool_and_worker_count_are_fenced(){
    let mut l=limits();l.max_workers=1;
    let mut a=WorkerPool::new([1;16],l).unwrap();let mut b=WorkerPool::new([1;16],l).unwrap();
    let aw=a.scale_up().unwrap();let bw=b.scale_up().unwrap();
    assert_eq!(aw.id(),bw.id());
    assert!(matches!(a.scale_up(),Err(Error::Limit)));
    assert_eq!(b.poll_scale_down(&aw),Err(Error::Stale));
    let ar=a.register(&aw,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    assert_eq!(b.send(&ar,msg(1,1)),Err(Error::Stale));
}
#[test]
fn configuration_arithmetic_and_zero_byte_reservations(){
    let mut l=limits();l.max_workers=usize::MAX;
    assert!(matches!(WorkerPool::new([1;16],l),Err(Error::Limit)));
    l=limits();l.bytes_per_worker=0;l.max_reserved_bytes=0;
    let mut p=WorkerPool::new([1;16],l).unwrap();
    let w=p.scale_up().unwrap();
    let a=p.register(&w,Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    assert_eq!(p.send(&a,msg(1,1)),Err(Error::Limit));
    p.send(&a,Message{request:Some(1),bytes:vec![]}).unwrap();
    assert_eq!(p.dispatch_one(&a,&Cancellation::default()),Ok(Some(vec![])));
}
