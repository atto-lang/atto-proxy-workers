use atto_proxy::host::{Host,Message,Error};
#[test] fn budget_reconfiguration_is_atomic(){
let mut h=Host::new(1,4,4).with_byte_budget(8);
let a=h.spawn().unwrap();
h.send(a,Message{request:Some(1),bytes:vec![0;6]}).unwrap();
assert_eq!(h.set_byte_budget(5),Err(Error::Limit));
assert_eq!((h.byte_budget(),h.queued_bytes()),(8,6));
let mut h=h.with_byte_budget(2);
assert_eq!((h.byte_budget(),h.queued_bytes()),(6,6));
assert_eq!(h.send(a,Message{request:Some(2),bytes:vec![0;1]}),Err(Error::Limit));
h.cancel(a,1).unwrap();h.set_byte_budget(0).unwrap();
assert_eq!((h.byte_budget(),h.queued_bytes()),(0,0));
}
