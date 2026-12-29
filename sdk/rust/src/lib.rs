use std::io::{self, Read, Write};
pub const MAX: usize = 1 << 20;
pub fn read_frame(r: &mut impl Read) -> io::Result<Vec<u8>> { let mut h=[0;4]; r.read_exact(&mut h)?; let n=u32::from_be_bytes(h) as usize; if n==0 || n>MAX { return Err(io::ErrorKind::InvalidData.into()); } let mut b=vec![0;n]; r.read_exact(&mut b)?; Ok(b) }
pub fn write_frame(w: &mut impl Write,b:&[u8])->io::Result<()> { if b.is_empty() || b.len()>MAX {return Err(io::ErrorKind::InvalidInput.into());} w.write_all(&(b.len() as u32).to_be_bytes())?; w.write_all(b) }
#[cfg(test)] mod tests { use super::*; #[test] fn roundtrip(){let mut b=Vec::new();write_frame(&mut b,b"{}").unwrap();assert_eq!(read_frame(&mut &b[..]).unwrap(),b"{}");} #[test] fn reject(){assert!(read_frame(&mut &[0,16,0,1][..]).is_err());assert!(read_frame(&mut &[0,0,0,0][..]).is_err());assert!(read_frame(&mut &[0,0,0,2,1][..]).is_err());} }

pub mod transport;

pub mod host;

pub mod worker;

pub mod epoch_gate;

pub mod supervisor;

pub mod pool;

pub mod executor;
