use atto_proxy::host::{Host,Message,Error};
fn msg(id:u64,n:usize)->Message{Message{request:Some(id),bytes:vec![0;n]}}
#[test] fn aggregate_budget_reclaims_on_all_paths(){
let mut h=Host::new(2,4,4).with_byte_budget(8);
let a=h.spawn().unwrap();let b=h.spawn().unwrap();
h.send(a,msg(1,5)).unwrap();assert_eq!(h.send(b,msg(2,4)),Err(Error::Limit));assert_eq!(h.queued_bytes(),5);
h.send(b,msg(2,3)).unwrap();assert_eq!(h.queued_bytes(),8);
h.cancel(a,1).unwrap();assert_eq!(h.queued_bytes(),3);
h.send(a,msg(3,5)).unwrap();h.receive(b).unwrap();assert_eq!(h.queued_bytes(),5);
h.complete(b,2).unwrap();h.stop(a).unwrap();assert_eq!(h.queued_bytes(),0);
}
