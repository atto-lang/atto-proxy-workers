use atto_proxy::host::{Host,Message};
#[test]
fn bounded_accounting_model(){
for cap in 0..=4 {
 for history in 0..8usize.pow(5) {
 let mut h=Host::new(2,2,4).with_byte_budget(cap);
 let actors=[h.spawn().unwrap(),h.spawn().unwrap()];
 let mut q=[Vec::<(u64,usize)>::new(),Vec::new()];
 let mut live=[true,true];let mut pending=Vec::<(usize,u64)>::new();
 let mut n=history;
 for step in 0..5 {
 let op=n%8;n/=8;let a=op%2;let id=step as u64+1;
 let before=q.iter().flatten().map(|x|x.1).sum::<usize>();
 match op/2 {
 0=>{let size=step%3+1;let expected=live[a]&&q[a].len()<2&&pending.len()<4&&before+size<=cap;
 assert_eq!(h.send(actors[a],Message{request:Some(id),bytes:vec![0;size]}).is_ok(),expected);
 if expected{q[a].push((id,size));pending.push((a,id));}},
 1=>{let result=h.receive(actors[a]);if live[a]{let m=result.unwrap();if q[a].is_empty(){assert!(m.is_none())}else{let (id,size)=q[a].remove(0);let m=m.unwrap();assert_eq!((m.request,m.bytes.len()),(Some(id),size));}}else{assert!(result.is_err());}},
 2=>{let target=pending.iter().find(|x|x.0==a).map(|x|x.1).unwrap_or(0);let expected=live[a]&&target!=0;assert_eq!(h.cancel(actors[a],target).is_ok(),expected);if expected{pending.retain(|x|x.1!=target);q[a].retain(|x|x.0!=target);}},
 _=>{assert_eq!(h.stop(actors[a]).is_ok(),live[a]);live[a]=false;q[a].clear();pending.retain(|x|x.0!=a);}
 }
 let expected=q.iter().flatten().map(|x|x.1).sum::<usize>();
 assert_eq!(h.queued_bytes(),expected);assert!(expected<=cap);
 assert_eq!(h.counts(),(live.iter().filter(|x|**x).count(),pending.len()));
 }
 }
}
}
