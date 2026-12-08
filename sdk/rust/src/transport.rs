use std::io;
use std::net::{TcpStream,SocketAddr};
use std::time::Duration;
use crate::{read_frame,write_frame};
pub struct Connection<S>{stream:S, poisoned:bool}
impl<S:io::Read+io::Write> Connection<S>{
    pub fn from_stream(stream:S)->Self{Self{stream,poisoned:false}}
    pub fn is_poisoned(&self)->bool{self.poisoned}
    fn ensure_usable(&self)->io::Result<()> {
        if self.poisoned {Err(io::ErrorKind::BrokenPipe.into())} else {Ok(())}
    }
    pub fn send(&mut self,p:&[u8])->io::Result<()> {
        self.ensure_usable()?;
        // Local argument rejection performs no I/O and does not poison the stream.
        if p.is_empty() || p.len()>crate::MAX {return Err(io::ErrorKind::InvalidInput.into());}
        let result=write_frame(&mut self.stream,p);
        if result.is_err(){self.poisoned=true;}
        result
    }
    pub fn receive(&mut self)->io::Result<Vec<u8>> {
        self.ensure_usable()?;
        let result=read_frame(&mut self.stream);
        if result.is_err(){self.poisoned=true;}
        result
    }
}
impl Connection<TcpStream>{pub fn connect_loopback(addr:SocketAddr,timeout:Duration)->io::Result<Self>{if !addr.ip().is_loopback()||timeout.is_zero(){return Err(io::ErrorKind::InvalidInput.into())}let s=TcpStream::connect_timeout(&addr,timeout)?;s.set_read_timeout(Some(timeout))?;s.set_write_timeout(Some(timeout))?;Ok(Self::from_stream(s))}}
#[cfg(unix)] impl Connection<std::os::unix::net::UnixStream>{pub fn connect_unix(path:&std::path::Path,timeout:Duration)->io::Result<Self>{if timeout.is_zero(){return Err(io::ErrorKind::InvalidInput.into())}let s=std::os::unix::net::UnixStream::connect(path)?;s.set_read_timeout(Some(timeout))?;s.set_write_timeout(Some(timeout))?;Ok(Self::from_stream(s))}}
