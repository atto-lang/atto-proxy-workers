use atto_proxy::transport::Connection;
use std::{net::TcpListener,time::Duration,thread};
#[test] fn echo(){let l=TcpListener::bind("127.0.0.1:0").unwrap();let a=l.local_addr().unwrap();let t=thread::spawn(move||{let(s,_)=l.accept().unwrap();s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();let mut c=Connection::from_stream(s);let b=c.receive().unwrap();c.send(&b).unwrap();});let mut c=Connection::connect_loopback(a,Duration::from_secs(2)).unwrap();c.send(b"{}").unwrap();assert_eq!(c.receive().unwrap(),b"{}");t.join().unwrap();}
#[test] fn reject_remote(){assert!(Connection::connect_loopback("192.0.2.1:1234".parse().unwrap(),Duration::from_secs(1)).is_err());}
