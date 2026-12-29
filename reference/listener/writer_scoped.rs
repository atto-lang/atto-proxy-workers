//! Role-separated generation-bound queue operations. Offline V3 adoption only.
//! Trusted local DB and signer; the effect is a receipt row, not external work.
use hmac::{Hmac,Mac};
use sha2::Sha256;
use rusqlite::{params,Connection,OpenFlags,OptionalExtension,Result,Transaction,TransactionBehavior};
use std::{path::Path,time::Duration};
const ROSTER:&str="SELECT name,type FROM sqlite_master ORDER BY name";
const RENAME:&str="ALTER TABLE writer_policy_v3 RENAME TO writer_policy_v4";
const ROLE_SCHEMA:&str="CREATE TABLE writer_roles(id INTEGER PRIMARY KEY CHECK(id=1),identity BLOB NOT NULL CHECK(typeof(identity)='blob' AND length(identity)=32),worker BLOB NOT NULL CHECK(typeof(worker)='blob' AND length(worker)=32),supervisor BLOB NOT NULL CHECK(typeof(supervisor)='blob' AND length(supervisor)=32));";
const ROLE_INSERT:&str="INSERT INTO writer_roles VALUES(1,?,?,?)";
const ROLE_READ:&str="SELECT identity,worker,supervisor FROM writer_roles WHERE id=1 AND (SELECT count(*) FROM writer_roles)=1";
const DROP_OLD:&str="DROP TABLE writer_auth";
const BIND:&str="SELECT identity,commitment FROM writer_auth WHERE id=1 AND (SELECT count(*) FROM writer_auth)=1";
const GEN:&str="SELECT generation FROM writer_generation WHERE id=1 AND typeof(generation)='integer' AND generation>0 AND (SELECT count(*) FROM writer_generation)=1";
const READ:&str="SELECT high,capacity FROM writer_policy_v4 WHERE id=1 AND (SELECT count(*) FROM writer_policy_v4)=1";
const COUNT:&str="SELECT (SELECT count(*) FROM writer_pending)+(SELECT count(*) FROM writer_effect)";
const FLOOR:&str="SELECT floor FROM writer_retirement WHERE id=1 AND (SELECT count(*) FROM writer_retirement)=1";
const ADVANCE:&str="UPDATE writer_policy_v4 SET high=high+1 WHERE id=1 AND high=? AND high<9223372036854775807";
const ENQUEUE:&str="INSERT INTO writer_pending VALUES(?,?)";
const HEAD:&str="SELECT ticket,owner FROM writer_pending ORDER BY ticket LIMIT 1";
const LOOKUP:&str="SELECT owner FROM writer_effect WHERE ticket=?";
const EFFECT:&str="INSERT INTO writer_effect VALUES(?,?)";
const CANCEL:&str="DELETE FROM writer_pending WHERE ticket=? AND owner=?";
const ROTATE:&str="UPDATE writer_generation SET generation=generation+1 WHERE id=1 AND generation=? AND generation<9223372036854775807";
const BLOCK:&str="SELECT EXISTS(SELECT 1 FROM writer_pending WHERE ticket<=?)";
const RETAINED:&str="SELECT count(*) FROM writer_effect WHERE ticket<=?";
const PRUNE:&str="DELETE FROM writer_effect WHERE ticket<=?";
const RETIRE:&str="UPDATE writer_retirement SET floor=? WHERE id=1 AND floor=?";
use crate::{WriterGrant,WriterOp};
fn mac(key:&[u8;32],domain:&[u8],id:&[u8;32])->Hmac<Sha256>{let mut m=Hmac::<Sha256>::new_from_slice(key).expect("fixed key");m.update(domain);m.update(id);m}
fn transcript(key:&[u8;32],id:&[u8;32],g:&WriterGrant)->Hmac<Sha256>{let mut m=mac(key,b"atto.listener.writer.scoped.grant.v1\0",id);m.update(&g.generation.to_be_bytes());m.update(&[g.op as u8]);m.update(&g.ticket.to_be_bytes());m.update(&g.owner.to_be_bytes());m}
/// Trusted issuer only. For Retire, ticket=expected floor and owner=through.
pub fn sign_scoped_writer_grant(key:&[u8;32],id:&[u8;32],generation:i64,op:WriterOp,ticket:i64,owner:i64)->WriterGrant{let mut g=WriterGrant{generation,op,ticket,owner,tag:[0;32]};g.tag=transcript(key,id,&g).finalize().into_bytes().into();g}
fn roster(tx:&Transaction<'_>,v4:bool)->Result<()> {let mut q=tx.prepare(ROSTER)?;let rows=q.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?.collect::<Result<Vec<_>>>()?;let mut names=vec![if v4{"writer_roles"}else{"writer_auth"},"writer_effect","writer_pending",if v4{"writer_policy_v4"}else{"writer_policy_v3"},"writer_retirement","writer_generation"];names.sort();if rows.len()!=names.len()||rows.iter().zip(names).any(|((n,t),want)|n.as_str()!=want||t!="table"){return Err(rusqlite::Error::InvalidQuery);}Ok(())}
fn binding(tx:&Transaction<'_>,id:&[u8;32],key:&[u8;32])->Result<bool>{let (i,c):(Vec<u8>,Vec<u8>)=tx.query_row(BIND,[],|r|Ok((r.get(0)?,r.get(1)?)))?;Ok(*id!=[0;32]&&i.as_slice()==&id[..]&&mac(key,b"atto.listener.writer.key.v1\0",id).verify_slice(&c).is_ok())}
fn role_domain(op:WriterOp)->&'static [u8]{if op==WriterOp::Complete{b"atto.listener.writer.worker.key.v1\0"}else{b"atto.listener.writer.supervisor.key.v1\0"}}
fn role_binding(tx:&Transaction<'_>,id:&[u8;32],key:&[u8;32],op:WriterOp)->Result<bool>{let (i,w,s):(Vec<u8>,Vec<u8>,Vec<u8>)=tx.query_row(ROLE_READ,[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;if *id==[0;32]||i.as_slice()!=&id[..]||w.len()!=32||s.len()!=32{return Ok(false);}let c=if op==WriterOp::Complete{w}else{s};Ok(mac(key,role_domain(op),id).verify_slice(&c).is_ok())}
fn state(tx:&Transaction<'_>)->Result<(i64,i64,i64,i64)>{let (h,c):(i64,i64)=tx.query_row(READ,[],|r|Ok((r.get(0)?,r.get(1)?)))?;let f:i64=tx.query_row(FLOOR,[],|r|r.get(0))?;let n:i64=tx.query_row(COUNT,[],|r|r.get(0))?;let g:i64=tx.query_row(GEN,[],|r|r.get(0))?;if f<0||h<f||c<=0||n<0||n>c||n>h-f{return Err(rusqlite::Error::InvalidQuery);}Ok((h,c,f,g))}
pub struct ScopedWriterAuthority{db:Connection,id:[u8;32]}
impl ScopedWriterAuthority{
    /// Idempotent offline adoption. Old clients must be quiescent first.
    pub fn activate(path:impl AsRef<Path>,id:[u8;32],old:&[u8;32],worker:&[u8;32],supervisor:&[u8;32])->Result<Self>{if id==[0;32]||*worker==[0;32]||*supervisor==[0;32]||worker==supervisor||old==worker||old==supervisor{return Err(rusqlite::Error::InvalidQuery);}let mut db=Connection::open_with_flags(path,OpenFlags::SQLITE_OPEN_READ_WRITE)?;db.busy_timeout(Duration::from_secs(5))?;db.execute_batch("PRAGMA synchronous=FULL;")?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if roster(&tx,true).is_err(){roster(&tx,false)?;if !binding(&tx,&id,old)?{return Err(rusqlite::Error::InvalidQuery);}tx.execute_batch(RENAME)?;tx.execute_batch(ROLE_SCHEMA)?;let w=mac(worker,role_domain(WriterOp::Complete),&id).finalize().into_bytes();let s=mac(supervisor,role_domain(WriterOp::Rotate),&id).finalize().into_bytes();tx.execute(ROLE_INSERT,params![&id[..],&w[..],&s[..]])?;tx.execute_batch(DROP_OLD)?;}
        if !role_binding(&tx,&id,worker,WriterOp::Complete)?||!role_binding(&tx,&id,supervisor,WriterOp::Rotate)?{return Err(rusqlite::Error::InvalidQuery);}
        roster(&tx,true)?;let(h,_,f,_)=state(&tx)?;
        let bad:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM writer_pending WHERE ticket<=? OR ticket>? OR owner<=0) OR EXISTS(SELECT 1 FROM writer_effect WHERE ticket<=? OR ticket>? OR owner<=0) OR EXISTS(SELECT 1 FROM writer_pending JOIN writer_effect USING(ticket))",params![f,h,f,h],|r|r.get(0))?;if bad{return Err(rusqlite::Error::InvalidQuery);}tx.commit()?;Ok(Self{db,id})}
    pub fn apply(&mut self,key:&[u8;32],grant:&WriterGrant)->Result<bool>{let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;roster(&tx,true)?;let(h,c,f,g)=state(&tx)?;if grant.generation!=g||!role_binding(&tx,&self.id,key,grant.op)?||transcript(key,&self.id,grant).verify_slice(&grant.tag).is_err(){return Ok(false);}let t=grant.ticket;let o=grant.owner;
        let ok=match grant.op{
            WriterOp::Enqueue if o>0&&t==h&&h<i64::MAX=>{let n:i64=tx.query_row(COUNT,[],|r|r.get(0))?;if n>=c{return Ok(false);}if tx.execute(ADVANCE,[h])?!=1{return Err(rusqlite::Error::InvalidQuery);}tx.execute(ENQUEUE,params![h+1,o])?;true},
            WriterOp::Complete if t>f&&o>0=>{let prior:Option<i64>=tx.query_row(LOOKUP,[t],|r|r.get(0)).optional()?;if let Some(p)=prior{p==o}else{let head:Option<(i64,i64)>=tx.query_row(HEAD,[],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;if head!=Some((t,o)){return Ok(false);}tx.execute(EFFECT,params![t,o])?;if tx.execute(CANCEL,params![t,o])?!=1{return Err(rusqlite::Error::InvalidQuery);}true}},
            WriterOp::Cancel if t>f&&o>0=>tx.execute(CANCEL,params![t,o])?==1,
            WriterOp::Rotate if t==0&&o==0=>tx.execute(ROTATE,[g])?==1,
            WriterOp::Retire if t==f&&o>=f&&o<=h=>{if tx.query_row(BLOCK,[o],|r|r.get::<_,bool>(0))?{return Ok(false);}let n:i64=tx.query_row(RETAINED,[o],|r|r.get(0))?;if n>256{return Ok(false);}if tx.execute(PRUNE,[o])?!=usize::try_from(n).map_err(|_|rusqlite::Error::InvalidQuery)?||tx.execute(RETIRE,params![o,f])?!=1{return Err(rusqlite::Error::InvalidQuery);}true},
            _=>false};if ok{tx.commit()?;}Ok(ok)}
}
#[cfg(test)]
mod tests{use super::*;use crate::{WriterCompletion,WriterAuthority,sign_writer_grant};
#[test]fn roles_and_legacy_are_excluded()->Result<()>{let dir=tempfile::tempdir().unwrap();let p=dir.path().join("queue");let id=[83;32];let old=[7;32];let worker=[8;32];let supervisor=[9;32];let mut legacy=WriterCompletion::provision(&p,2,&id,&old)?;assert_eq!(legacy.enqueue(0,1)?,Some(1));let mut v3=WriterAuthority::activate(&p,id,&old)?;assert!(ScopedWriterAuthority::activate(&p,id,&old,&worker,&worker).is_err());let mut a=ScopedWriterAuthority::activate(&p,id,&old,&worker,&supervisor)?;assert!(v3.apply(&old,&sign_writer_grant(&old,&id,1,WriterOp::Complete,1,1)).is_err());assert!(!a.apply(&worker,&sign_scoped_writer_grant(&worker,&id,1,WriterOp::Rotate,0,0))?);assert!(!a.apply(&supervisor,&sign_scoped_writer_grant(&supervisor,&id,1,WriterOp::Complete,1,1))?);let grant=sign_scoped_writer_grant(&worker,&id,1,WriterOp::Complete,1,1);assert!(a.apply(&worker,&grant)?);assert!(a.apply(&worker,&grant)?);assert!(a.apply(&supervisor,&sign_scoped_writer_grant(&supervisor,&id,1,WriterOp::Rotate,0,0))?);assert!(!a.apply(&worker,&grant)?);assert!(a.apply(&supervisor,&sign_scoped_writer_grant(&supervisor,&id,2,WriterOp::Retire,0,1))?);assert!(ScopedWriterAuthority::activate(&p,id,&old,&worker,&supervisor).is_ok());Ok(())}}
const REKEY:&str="UPDATE writer_roles SET worker=? WHERE id=1 AND worker=?";
fn rekey_mac(key:&[u8;32],id:&[u8;32],expected:i64,next:&[u8])->Hmac<Sha256>{let mut m=mac(key,b"atto.listener.writer.rekey.v1\0",id);m.update(&expected.to_be_bytes());m.update(next);m}
/// Supervisor authorizes exactly one new worker key and current generation.
pub fn sign_worker_rekey(supervisor:&[u8;32],id:&[u8;32],expected:i64,new_worker:&[u8;32])->[u8;32]{let c=mac(new_worker,role_domain(WriterOp::Complete),id).finalize().into_bytes();rekey_mac(supervisor,id,expected,&c).finalize().into_bytes().into()}
impl ScopedWriterAuthority{
    /// Atomically revoke the current worker key and all previous-generation grants.
    /// Trusted host must supply a fresh independent key, never a previously exposed key.
    pub fn rekey_worker(&mut self,supervisor:&[u8;32],expected:i64,new_worker:&[u8;32],tag:&[u8;32])->Result<bool>{
        if expected<=0||expected==i64::MAX||*new_worker==[0;32]||new_worker==supervisor{return Ok(false);}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        roster(&tx,true)?;let(_,_,_,g)=state(&tx)?;
        if expected!=g||!role_binding(&tx,&self.id,supervisor,WriterOp::Rotate)?{return Ok(false);}
        let (_,old,_):(Vec<u8>,Vec<u8>,Vec<u8>)=tx.query_row(ROLE_READ,[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        let next=mac(new_worker,role_domain(WriterOp::Complete),&self.id).finalize().into_bytes();
        if old.as_slice()==&next[..]||rekey_mac(supervisor,&self.id,expected,&next).verify_slice(tag).is_err(){return Ok(false);}
        if tx.execute(REKEY,params![&next[..],&old[..]])?!=1||tx.execute(ROTATE,[g])?!=1{return Err(rusqlite::Error::InvalidQuery);}
        tx.commit()?;Ok(true)
    }
}
#[cfg(test)]
#[test]
fn rekey_excludes_compromised_worker()->Result<()> {
    use crate::{WriterCompletion,WriterAuthority};
    let dir=tempfile::tempdir().unwrap();let p=dir.path().join("queue");let id=[83;32];let old=[7;32];let worker=[8;32];let supervisor=[9;32];let next=[10;32];
    let mut legacy=WriterCompletion::provision(&p,2,&id,&old)?;assert_eq!(legacy.enqueue(0,1)?,Some(1));drop(legacy);
    drop(WriterAuthority::activate(&p,id,&old)?);let mut a=ScopedWriterAuthority::activate(&p,id,&old,&worker,&supervisor)?;
    let tag=sign_worker_rekey(&supervisor,&id,1,&next);assert!(!a.rekey_worker(&worker,1,&next,&tag)?);assert!(!a.rekey_worker(&supervisor,1,&[11;32],&tag)?);
    assert!(a.rekey_worker(&supervisor,1,&next,&tag)?);assert!(!a.rekey_worker(&supervisor,1,&next,&tag)?);
    assert!(!a.apply(&worker,&sign_scoped_writer_grant(&worker,&id,2,WriterOp::Complete,1,1))?);
    assert!(!a.apply(&next,&sign_scoped_writer_grant(&next,&id,1,WriterOp::Complete,1,1))?);
    assert!(a.apply(&next,&sign_scoped_writer_grant(&next,&id,2,WriterOp::Complete,1,1))?);Ok(())
}
