use std::io;
use std::net::{TcpStream,SocketAddr};
use std::time::Duration;
use crate::{read_frame,write_frame};
pub struct Connection<S>{stream:S}
impl<S:io::Read+io::Write> Connection<S>{pub fn from_stream(stream:S)->Self{Self{stream}} pub fn send(&mut self,p:&[u8])->io::Result<()>{write_frame(&mut self.stream,p)} pub fn receive(&mut self)->io::Result<Vec<u8>>{read_frame(&mut self.stream)}}
impl Connection<TcpStream>{pub fn connect_loopback(addr:SocketAddr,timeout:Duration)->io::Result<Self>{if !addr.ip().is_loopback()||timeout.is_zero(){return Err(io::ErrorKind::InvalidInput.into())}let s=TcpStream::connect_timeout(&addr,timeout)?;s.set_read_timeout(Some(timeout))?;s.set_write_timeout(Some(timeout))?;Ok(Self::from_stream(s))}}
#[cfg(unix)] impl Connection<std::os::unix::net::UnixStream>{pub fn connect_unix(path:&std::path::Path,timeout:Duration)->io::Result<Self>{if timeout.is_zero(){return Err(io::ErrorKind::InvalidInput.into())}let s=std::os::unix::net::UnixStream::connect(path)?;s.set_read_timeout(Some(timeout))?;s.set_write_timeout(Some(timeout))?;Ok(Self::from_stream(s))}}
