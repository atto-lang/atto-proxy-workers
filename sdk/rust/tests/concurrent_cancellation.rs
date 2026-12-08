use atto_proxy::{worker::{Worker,Cancellation},host::{Message,Error}};
use std::sync::{Arc,Barrier};
#[test]
fn external_thread_cancel_during_handler(){
 let entered=Arc::new(Barrier::new(2));let cancelled=Arc::new(Barrier::new(2));
 let e=entered.clone();let c=cancelled.clone();
 let mut w=Worker::new([1;16],1,1,1).unwrap();
 let a=w.register(Box::new(move |_,token|{e.wait();c.wait();assert!(token.is_cancelled());Ok(vec![1])})).unwrap();
 w.send(a,Message{request:Some(1),bytes:vec![]}).unwrap();
 let token=w.cancellation(a,1).unwrap();
 let thread=std::thread::spawn(move ||{entered.wait();token.cancel();cancelled.wait();});
 let result=w.dispatch_one(a,&Cancellation::default());
 thread.join().unwrap();
 assert_eq!(result,Err(Error::Cancelled));
 assert_eq!(w.dispatch_one(a,&Cancellation::default()),Ok(None));
}
