use atto_proxy::host::{Host,Message,Error};
fn msg(id:u64)->Message{Message{request:Some(id),bytes:vec![0;4]}}
#[test] fn leased_payload_remains_charged_after_cancel_and_stop(){
 let m=msg(1);let cap=m.bytes.capacity();
 let mut h=Host::new(2,2,4).with_byte_budget(cap);
 let a=h.spawn().unwrap();let b=h.spawn().unwrap();
 h.send(a,m).unwrap();
 let lease=h.receive_leased(a).unwrap().unwrap();
 assert_eq!((h.queued_capacity(),h.in_flight_capacity(),h.retained_capacity()),(0,cap,cap));
 assert_eq!(lease.bytes(), &[0;4]);assert_eq!(lease.request(),Some(1));
 h.cancel(a,1).unwrap();h.stop(a).unwrap();
 assert_eq!(h.send(b,msg(2)),Err(Error::Limit));
 assert_eq!(h.set_byte_budget(0),Err(Error::Limit));
 std::thread::spawn(move ||drop(lease)).join().unwrap();
 assert_eq!(h.retained_capacity(),0);
 h.send(b,msg(2)).unwrap();
 let lease=h.receive_leased(b).unwrap().unwrap();
 h.complete(b,2).unwrap();assert_eq!(h.in_flight_capacity(),cap);
 drop(lease);assert_eq!(h.retained_capacity(),0);
}
