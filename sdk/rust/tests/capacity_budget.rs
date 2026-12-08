use atto_proxy::host::{Host,Message,Error};
fn msg(id:u64,n:usize)->Message{let mut b=Vec::with_capacity(n);b.push(1);Message{request:Some(id),bytes:b}}
#[test] fn retained_capacity_budget(){
let mut h=Host::new(2,4,4).with_byte_budget(16);
let a=h.spawn().unwrap();let b=h.spawn().unwrap();
let m=msg(1,8);let cap=m.bytes.capacity();
h.set_byte_budget(cap).unwrap();
h.send(a,m).unwrap();
assert_eq!((h.queued_bytes(),h.queued_capacity()),(1,cap));
assert_eq!(h.send(b,msg(2,8)),Err(Error::Limit));
assert_eq!(h.set_byte_budget(cap-1),Err(Error::Limit));
h.cancel(a,1).unwrap();assert_eq!(h.queued_capacity(),0);
h.send(b,msg(2,8)).unwrap();h.receive(b).unwrap();assert_eq!(h.queued_capacity(),0);
h.complete(b,2).unwrap();h.send(a,msg(3,8)).unwrap();h.stop(a).unwrap();assert_eq!(h.queued_capacity(),0);
}
