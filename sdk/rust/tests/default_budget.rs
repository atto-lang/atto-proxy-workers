use atto_proxy::{MAX,host::{Host,Message,Error}};
#[test] fn default_budget_is_finite(){
let mut h=Host::new(2,32,32);let a=h.spawn().unwrap();
for _ in 0..16{h.send(a,Message{request:None,bytes:vec![0;MAX]}).unwrap();}
assert_eq!(h.queued_bytes(),16*MAX);
assert_eq!(h.send(a,Message{request:None,bytes:vec![0;1]}),Err(Error::Limit));
h.stop(a).unwrap();assert_eq!(h.queued_bytes(),0);
}
