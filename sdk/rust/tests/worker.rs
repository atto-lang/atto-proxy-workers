use atto_proxy::{worker::*,host::{Message,Error}};
#[test] fn dispatch_and_scope(){let mut w=Worker::new([1;16],1,1,1).unwrap();let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();let wrong=ScopedRef{session:[2;16],actor:a.actor};assert_eq!(w.send(wrong,Message{request:Some(1),bytes:vec![1]}),Err(Error::Stale));w.send(a,Message{request:Some(1),bytes:vec![1]}).unwrap();assert_eq!(w.dispatch_one(a,&Cancellation::default()).unwrap(),Some(vec![1]));w.stop(a).unwrap();}
#[test] fn cancellation(){let mut w=Worker::new([1;16],1,1,1).unwrap();let a=w.register(Box::new(|_,_|panic!("cancelled handler invoked"))).unwrap();w.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();let c=w.cancellation(a,1).unwrap();c.cancel();assert_eq!(w.dispatch_one(a,&c),Err(Error::Cancelled));assert_eq!(w.dispatch_one(a,&c),Ok(None));}

#[test] fn panic_isolation(){let mut w=Worker::new([1;16],2,2,2).unwrap();let a=w.register(Box::new(|_,_|panic!("handler failure"))).unwrap();let b=w.register(Box::new(|p,_|Ok(p.to_vec()))).unwrap();w.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();w.send(a,Message{request:Some(2),bytes:vec![]}).unwrap();assert_eq!(w.dispatch_one(a,&Cancellation::default()),Err(Error::HandlerPanicked));assert_eq!(w.dispatch_one(a,&Cancellation::default()),Err(Error::Stale));w.send(b,Message{request:Some(3),bytes:vec![7]}).unwrap();assert_eq!(w.dispatch_one(b,&Cancellation::default()),Ok(Some(vec![7])));}

#[test] fn request_token_isolation(){let mut w=Worker::new([1;16],2,2,2).unwrap();let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();let b=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();w.send(a,Message{request:Some(1),bytes:vec![1]}).unwrap();w.send(b,Message{request:Some(2),bytes:vec![2]}).unwrap();assert!(matches!(w.cancellation(b,1),Err(Error::Missing)));let c=w.cancellation(a,1).unwrap();c.cancel();assert_eq!(w.dispatch_one(a,&Cancellation::default()),Err(Error::Cancelled));assert_eq!(w.dispatch_one(b,&Cancellation::default()),Ok(Some(vec![2])));assert!(matches!(w.cancellation(a,1),Err(Error::Missing)));}

#[test] fn late_cancel_does_not_rewrite_completion(){let mut w=Worker::new([1;16],1,1,1).unwrap();let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();w.send(a,Message{request:Some(1),bytes:vec![1]}).unwrap();let c=w.cancellation(a,1).unwrap();assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(Some(vec![1])));c.cancel();assert!(!c.is_cancelled());}
#[test] fn cancel_during_handler(){let mut w=Worker::new([1;16],1,1,1).unwrap();let a=w.register(Box::new(|_,c|{c.cancel();Ok(vec![1])})).unwrap();w.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();assert_eq!(w.dispatch_one(a,&Cancellation::default()),Err(Error::Cancelled));}

#[test] fn stop_finalizes_tokens(){let mut w=Worker::new([1;16],1,2,2).unwrap();let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();w.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();let c=w.cancellation(a,1).unwrap();w.stop(a).unwrap();assert!(c.is_cancelled());assert!(matches!(w.cancellation(a,1),Err(Error::Missing)));}
#[test] fn panic_finalizes_active_token(){let mut w=Worker::new([1;16],1,1,1).unwrap();let a=w.register(Box::new(|_,_|panic!("failure"))).unwrap();w.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();let c=w.cancellation(a,1).unwrap();assert_eq!(w.dispatch_one(a,&Cancellation::default()),Err(Error::HandlerPanicked));assert!(c.is_cancelled());}

#[test] fn stop_cancels_queued_tokens(){let mut w=Worker::new([1;16],2,2,2).unwrap();let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();let b=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();w.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();w.send(b,Message{request:Some(2),bytes:vec![]}).unwrap();let ca=w.cancellation(a,1).unwrap();let cb=w.cancellation(b,2).unwrap();w.stop(a).unwrap();assert!(ca.is_cancelled());assert!(!cb.is_cancelled());assert!(w.cancellation(a,1).is_err());}
#[test] fn panic_cancels_active_token(){let mut w=Worker::new([1;16],1,2,2).unwrap();let a=w.register(Box::new(|_,_|panic!("control"))).unwrap();w.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();let c=w.cancellation(a,1).unwrap();assert_eq!(w.dispatch_one(a,&Cancellation::default()),Err(Error::HandlerPanicked));assert!(c.is_cancelled());}

#[test]
fn dropping_worker_finalizes_outstanding_tokens() {
    let (completed, queued_a, queued_b) = {
        let mut w=Worker::new([1;16],2,2,3).unwrap();
        let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
        let b=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
        w.send(a,Message{request:Some(1),bytes:vec![1]}).unwrap();
        let completed=w.cancellation(a,1).unwrap();
        assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(Some(vec![1])));
        w.send(a,Message{request:Some(2),bytes:vec![2]}).unwrap();
        w.send(b,Message{request:Some(3),bytes:vec![3]}).unwrap();
        (completed,w.cancellation(a,2).unwrap(),w.cancellation(b,3).unwrap())
    };
    assert!(queued_a.is_cancelled());
    assert!(queued_b.is_cancelled());
    completed.cancel();
    assert!(!completed.is_cancelled());
}
#[test]
fn explicit_queued_cancellation_releases_capacity_and_preserves_fifo() {
    let mut w=Worker::new([1;16],1,2,2).unwrap();
    let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    w.send(a,Message{request:Some(1),bytes:vec![1]}).unwrap();
    w.send(a,Message{request:Some(2),bytes:vec![2]}).unwrap();
    let cancelled=w.cancellation(a,1).unwrap();
    w.cancel_request(a,1).unwrap();
    assert!(cancelled.is_cancelled());
    assert_eq!(w.cancel_request(a,1),Err(Error::Missing));
    w.send(a,Message{request:Some(3),bytes:vec![3]}).unwrap();
    assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(Some(vec![2])));
    assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(Some(vec![3])));
    assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(None));
}
#[test]
fn explicit_cancel_preserves_other_actor_requests() {
    let mut w=Worker::new([1;16],2,1,2).unwrap();
    let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let b=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    w.send(a,Message{request:Some(1),bytes:vec![1]}).unwrap();
    w.send(b,Message{request:Some(2),bytes:vec![2]}).unwrap();
    let second=w.cancellation(b,2).unwrap();
    w.cancel_request(a,1).unwrap();
    assert!(!second.is_cancelled());
    assert_eq!(w.dispatch_one(b,&Cancellation::default()),Ok(Some(vec![2])));
}

#[test]
fn draining_closes_admission_but_preserves_accepted_work(){
    let mut w=Worker::new([1;16],2,3,2).unwrap();
    let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    w.send(a,Message{request:Some(1),bytes:vec![1]}).unwrap();
    w.send(a,Message{request:None,bytes:vec![2]}).unwrap();
    assert!(!w.is_draining());
    assert!(!w.is_drained());
    w.begin_drain();
    w.begin_drain();
    assert!(w.is_draining());
    assert!(!w.is_drained());
    assert_eq!(w.register(Box::new(|_,_|Ok(vec![]))),Err(Error::NotRunning));
    assert_eq!(w.send(a,Message{request:Some(2),bytes:vec![]}),Err(Error::NotRunning));
    assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(Some(vec![1])));
    assert!(!w.is_drained());
    assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(Some(vec![2])));
    assert!(w.is_drained());
    assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(None));
}
#[test]
fn draining_empty_payload_and_explicit_cancellation(){
    let mut w=Worker::new([1;16],2,2,2).unwrap();
    let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    let b=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    w.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();
    w.send(b,Message{request:None,bytes:vec![]}).unwrap();
    let token=w.cancellation(a,1).unwrap();
    w.begin_drain();
    w.cancel_request(a,1).unwrap();
    assert!(token.is_cancelled());
    assert!(!w.is_drained());
    w.stop(b).unwrap();
    assert!(w.is_drained());
    assert_eq!(w.send(a,Message{request:None,bytes:vec![]}),Err(Error::NotRunning));
}
#[test]
fn empty_worker_drains_without_registration(){
    let mut w=Worker::new([1;16],1,1,1).unwrap();
    assert!(!w.is_drained());
    w.begin_drain();
    assert!(w.is_drained());
    assert_eq!(w.register(Box::new(|_,_|Ok(vec![]))),Err(Error::NotRunning));
}

#[test]
fn expired_drain_discards_queued_work_and_finalizes_tokens(){
    use std::time::Instant;
    let mut w=Worker::new([1;16],2,2,2).unwrap();
    let a=w.register(Box::new(|_,_|panic!("must not dispatch after deadline"))).unwrap();
    let b=w.register(Box::new(|_,_|panic!("must not dispatch after deadline"))).unwrap();
    w.send(a,Message{request:Some(1),bytes:vec![1]}).unwrap();
    w.send(b,Message{request:None,bytes:vec![]}).unwrap();
    let token=w.cancellation(a,1).unwrap();
    w.begin_drain_until(Instant::now());
    assert_eq!(w.dispatch_one(a,&Cancellation::default()),Err(Error::NotRunning));
    assert!(token.is_cancelled());
    assert!(w.is_drained());
    assert_eq!(w.poll_drain(),DrainStatus::TimedOut);
    assert_eq!(w.poll_drain(),DrainStatus::TimedOut);
    assert_eq!(w.dispatch_one(b,&Cancellation::default()),Err(Error::NotRunning));
    assert_eq!(w.cancel_request(a,1),Err(Error::Missing));
    w.stop(a).unwrap();
    w.stop(b).unwrap();
}
#[test]
fn drain_deadline_cannot_be_extended(){
    use std::time::{Duration,Instant};
    let mut w=Worker::new([1;16],1,1,1).unwrap();
    let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    w.send(a,Message{request:None,bytes:vec![]}).unwrap();
    let now=Instant::now();
    w.begin_drain_until(now);
    w.begin_drain_until(now+Duration::from_secs(60));
    assert_eq!(w.poll_drain(),DrainStatus::TimedOut);
}
#[test]
fn graceful_completion_is_sticky(){
    use std::time::Instant;
    let mut w=Worker::new([1;16],1,1,1).unwrap();
    assert_eq!(w.poll_drain(),DrainStatus::Accepting);
    let a=w.register(Box::new(|b,_|Ok(b.to_vec()))).unwrap();
    w.send(a,Message{request:Some(1),bytes:vec![1]}).unwrap();
    let token=w.cancellation(a,1).unwrap();
    w.begin_drain();
    assert_eq!(w.poll_drain(),DrainStatus::Draining);
    assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(Some(vec![1])));
    assert_eq!(w.poll_drain(),DrainStatus::Drained);
    w.begin_drain_until(Instant::now());
    assert_eq!(w.poll_drain(),DrainStatus::Drained);
    token.cancel();
    assert!(!token.is_cancelled());
}
#[test]
fn empty_worker_at_deadline_is_graceful(){
    let mut w=Worker::new([1;16],1,1,1).unwrap();
    w.begin_drain_until(std::time::Instant::now());
    assert_eq!(w.poll_drain(),DrainStatus::Drained);
}
