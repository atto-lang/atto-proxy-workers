use atto_proxy::host::{Host,ActorRef,Message,Error};
#[test]
fn stale_identity_precedes_admission_checks(){
 let mut h=Host::new(2,1,1);
 let a=h.spawn().unwrap();
 h.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();
 let stale=ActorRef{id:a.id,generation:0};
 for id in [0,1,2,u64::MAX] {
 assert_eq!(h.send(stale,Message{request:Some(id),bytes:vec![]}),Err(Error::Stale));
 }
 assert_eq!(h.send(stale,Message{request:None,bytes:vec![0;atto_proxy::MAX+1]}),Err(Error::Stale));
 assert_eq!(h.counts(),(1,1));
 assert_eq!(h.receive(a).unwrap().unwrap().request,Some(1));
 h.complete(a,1).unwrap();
 assert!(h.send(a,Message{request:Some(2),bytes:vec![]}).is_ok());
}
