use atto_proxy::host::*;
fn msg(r:u64)->Message{Message{request:Some(r),bytes:vec![1]}}
#[test] fn bounded(){let mut h=Host::new(1,1,2);let a=h.spawn().unwrap();assert_eq!(h.spawn(),Err(Error::Limit));h.send(a,msg(1)).unwrap();assert_eq!(h.send(a,msg(2)),Err(Error::Full));assert_eq!(h.counts(),(1,1));assert_eq!(h.send(a,msg(1)),Err(Error::Duplicate));h.cancel(a,1).unwrap();assert_eq!(h.receive(a).unwrap(),None);assert_eq!(h.complete(a,1),Err(Error::Missing));}
#[test] fn isolation(){let mut h=Host::new(2,2,2);let a=h.spawn().unwrap();let b=h.spawn().unwrap();h.send(a,msg(1)).unwrap();assert_eq!(h.complete(b,1),Err(Error::Missing));h.stop(a).unwrap();assert_eq!(h.counts(),(1,0));assert_eq!(h.send(a,msg(2)),Err(Error::Stale));let c=h.spawn().unwrap();assert_ne!(a,c);}
