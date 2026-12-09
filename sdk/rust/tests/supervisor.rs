use atto_proxy::{host::{Error,Message},worker::{Cancellation,DrainStatus},supervisor::{Supervisor,WorkerLimits}};
use std::time::{Instant,Duration};
fn limits()->WorkerLimits{WorkerLimits{actors:1,queue:2,pending:2}}
fn msg(id:u64,v:u8)->Message{Message{request:Some(id),bytes:vec![v]}}
#[test]
fn graceful_replacement_fences_every_old_actor_operation(){
    let mut s=Supervisor::new([1;16],limits()).unwrap();
    let old=s.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    s.send(&old,msg(1,1)).unwrap();
    let token=s.cancellation(&old,1).unwrap();
    assert_eq!(s.replace(limits()),Err(Error::NotRunning));
    s.begin_drain_until(Instant::now()+Duration::from_secs(60));
    assert_eq!(s.replace(limits()),Err(Error::NotRunning));
    assert_eq!(s.dispatch_one(&old,&Cancellation::default()),Ok(Some(vec![1])));
    assert_eq!(s.replace(limits()),Ok(DrainStatus::Drained));
    let new=s.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    assert_eq!(old.generation(),1);
    assert_eq!(new.generation(),2);
    s.send(&new,msg(1,2)).unwrap();
    assert_eq!(s.send(&old,msg(2,3)),Err(Error::Stale));
    assert_eq!(s.dispatch_one(&old,&Cancellation::default()),Err(Error::Stale));
    assert!(matches!(s.cancellation(&old,1),Err(Error::Stale)));
    assert_eq!(s.cancel_request(&old,1),Err(Error::Stale));
    assert_eq!(s.stop(&old),Err(Error::Stale));
    token.cancel();
    assert!(!token.is_cancelled());
    assert_eq!(s.dispatch_one(&new,&Cancellation::default()),Ok(Some(vec![2])));
}
#[test]
fn timeout_replacement_cancels_old_work_and_does_not_cancel_new_work(){
    let mut s=Supervisor::new([1;16],limits()).unwrap();
    let a=s.register(Box::new(|_,_|panic!("retired work dispatched"))).unwrap();
    s.send(&a,msg(1,1)).unwrap();
    let old=s.cancellation(&a,1).unwrap();
    s.begin_drain_until(Instant::now());
    assert_eq!(s.replace(limits()),Ok(DrainStatus::TimedOut));
    assert!(old.is_cancelled());
    let b=s.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    s.send(&b,msg(1,2)).unwrap();
    let new=s.cancellation(&b,1).unwrap();
    old.cancel();
    assert!(!new.is_cancelled());
    assert_eq!(s.dispatch_one(&b,&Cancellation::default()),Ok(Some(vec![2])));
}
#[test]
fn foreign_supervisor_with_equal_session_and_generation_is_rejected(){
    let mut a=Supervisor::new([1;16],limits()).unwrap();
    let mut b=Supervisor::new([1;16],limits()).unwrap();
    let r=a.register(Box::new(|p,_|Ok(p.to_vec()))).unwrap();
    let local=b.register(Box::new(|p,_|Ok(p.to_vec()))).unwrap();
    assert_eq!(r.generation(),local.generation());
    assert_eq!(b.send(&r,msg(1,1)),Err(Error::Stale));
    b.send(&local,msg(1,2)).unwrap();
    assert_eq!(b.dispatch_one(&local,&Cancellation::default()),Ok(Some(vec![2])));
}
#[test]
fn replacement_fences_old_refs_across_multiple_generations(){
    let mut s=Supervisor::new([1;16],limits()).unwrap();
    let first=s.register(Box::new(|p,_|Ok(p.to_vec()))).unwrap();
    for g in 2..=8{
        s.begin_drain_until(Instant::now());
        assert_eq!(s.replace(limits()),Ok(DrainStatus::Drained));
        assert_eq!(s.generation(),g);
        let local=s.register(Box::new(|p,_|Ok(p.to_vec()))).unwrap();
        assert_eq!(s.send(&first,msg(1,1)),Err(Error::Stale));
        s.send(&local,msg(1,2)).unwrap();
        assert_eq!(s.dispatch_one(&local,&Cancellation::default()),Ok(Some(vec![2])));
    }
}
