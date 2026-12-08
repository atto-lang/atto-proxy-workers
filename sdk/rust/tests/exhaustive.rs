use atto_proxy::host::*;
#[derive(Clone,Copy,Debug,PartialEq,Eq)] enum State { Fresh, Queued, Running, Terminal }
#[test] fn exhaustive_lifecycle(){
 const DEPTH:u32=6;
 for mut trace in 0..7u32.pow(DEPTH) {
  let mut h=Host::new(1,1,1); let a=h.spawn().unwrap(); let mut live=true; let mut state=State::Fresh;
  for _ in 0..DEPTH {
   let op=trace%7; trace/=7;
   match op {
    0=>{let got=h.send(a,Message{request:Some(1),bytes:vec![1]});let expected=if !live{Err(Error::Stale)}else if state!=State::Fresh{Err(Error::Duplicate)}else{state=State::Queued;Ok(())};assert_eq!(got,expected);}
    1=>{let got=h.receive(a);if !live{assert_eq!(got,Err(Error::Stale));}else if state==State::Queued{assert_eq!(got.unwrap().unwrap().request,Some(1));state=State::Running;}else{assert_eq!(got.unwrap(),None);}}
    2=>{let expected=if !live{Err(Error::Stale)}else if state==State::Running{state=State::Terminal;Ok(())}else if state==State::Queued{Err(Error::NotRunning)}else{Err(Error::Missing)};assert_eq!(h.complete(a,1),expected);}
    3=>{let expected=if !live{Err(Error::Stale)}else if matches!(state,State::Queued|State::Running){state=State::Terminal;Ok(())}else{Err(Error::Missing)};assert_eq!(h.cancel(a,1),expected);}
    4=>{let expected=if live{live=false;if matches!(state,State::Queued|State::Running){state=State::Terminal;}Ok(())}else{Err(Error::Stale)};assert_eq!(h.stop(a),expected);}
    5=>{let forged=ActorRef{id:a.id,generation:a.generation+1};assert_eq!(h.receive(forged),Err(Error::Stale));}
    _=>{assert_eq!(h.counts(),(usize::from(live),usize::from(matches!(state,State::Queued|State::Running))));}
   }
   assert_eq!(h.counts(),(usize::from(live),usize::from(matches!(state,State::Queued|State::Running))));
  }
 }
}
