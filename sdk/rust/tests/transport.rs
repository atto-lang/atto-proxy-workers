use atto_proxy::transport::Connection;
use std::{net::TcpListener,time::Duration,thread};
#[test] fn echo(){let l=TcpListener::bind("127.0.0.1:0").unwrap();let a=l.local_addr().unwrap();let t=thread::spawn(move||{let(s,_)=l.accept().unwrap();s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();let mut c=Connection::from_stream(s);let b=c.receive().unwrap();c.send(&b).unwrap();});let mut c=Connection::connect_loopback(a,Duration::from_secs(2)).unwrap();c.send(b"{}").unwrap();assert_eq!(c.receive().unwrap(),b"{}");t.join().unwrap();}
#[test] fn reject_remote(){assert!(Connection::connect_loopback("192.0.2.1:1234".parse().unwrap(),Duration::from_secs(1)).is_err());}

#[test]
fn malformed_header_is_terminal(){
    let mut c=Connection::from_stream(std::io::Cursor::new(vec![0,0,0,0,0,0,0,1,42]));
    assert_eq!(c.receive().unwrap_err().kind(),std::io::ErrorKind::InvalidData);
    assert!(c.is_poisoned());
    assert_eq!(c.receive().unwrap_err().kind(),std::io::ErrorKind::BrokenPipe);
    assert_eq!(c.send(b"x").unwrap_err().kind(),std::io::ErrorKind::BrokenPipe);
}
#[test]
fn invalid_local_send_does_not_poison(){
    let mut c=Connection::from_stream(std::io::Cursor::new(vec![0,0,0,1,42]));
    assert_eq!(c.send(b"").unwrap_err().kind(),std::io::ErrorKind::InvalidInput);
    assert!(!c.is_poisoned());
    assert_eq!(c.receive().unwrap(),vec![42]);
}
struct PartialWrite{written:usize}
impl std::io::Read for PartialWrite{
    fn read(&mut self,_:&mut[u8])->std::io::Result<usize>{panic!("poisoned stream must not read")}
}
impl std::io::Write for PartialWrite{
    fn write(&mut self,b:&[u8])->std::io::Result<usize>{
        if self.written!=0{return Err(std::io::ErrorKind::TimedOut.into());}
        let n=b.len().min(2);self.written+=n;Ok(n)
    }
    fn flush(&mut self)->std::io::Result<()>{Ok(())}
}
#[test]
fn partial_write_is_terminal(){
    let mut c=Connection::from_stream(PartialWrite{written:0});
    assert_eq!(c.send(b"x").unwrap_err().kind(),std::io::ErrorKind::TimedOut);
    assert!(c.is_poisoned());
    assert_eq!(c.send(b"x").unwrap_err().kind(),std::io::ErrorKind::BrokenPipe);
    assert_eq!(c.receive().unwrap_err().kind(),std::io::ErrorKind::BrokenPipe);
}
