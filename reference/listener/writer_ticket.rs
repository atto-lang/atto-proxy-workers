//! Ticket-derived worker credentials. Offline V4 adoption only.
//! Trusted local DB and signer; the effect is a receipt row, not external work.
use hmac::{Hmac,Mac};
use sha2::Sha256;
use rusqlite::{params,Connection,OpenFlags,OptionalExtension,Result,Transaction,TransactionBehavior};
use std::{path::Path,time::Duration};
const ROSTER:&str="SELECT name,type FROM sqlite_master ORDER BY name";
const RENAME:&str="ALTER TABLE writer_policy_v4 RENAME TO writer_policy_v5";
const ROLE_READ:&str="SELECT identity,worker,supervisor FROM writer_roles WHERE id=1 AND (SELECT count(*) FROM writer_roles)=1";
const GEN:&str="SELECT generation FROM writer_generation WHERE id=1 AND typeof(generation)='integer' AND generation>0 AND (SELECT count(*) FROM writer_generation)=1";
const READ:&str="SELECT high,capacity FROM writer_policy_v5 WHERE id=1 AND (SELECT count(*) FROM writer_policy_v5)=1";
const COUNT:&str="SELECT (SELECT count(*) FROM writer_pending)+(SELECT count(*) FROM writer_effect)";
const FLOOR:&str="SELECT floor FROM writer_retirement WHERE id=1 AND (SELECT count(*) FROM writer_retirement)=1";
const ADVANCE:&str="UPDATE writer_policy_v5 SET high=high+1 WHERE id=1 AND high=? AND high<9223372036854775807";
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
const REKEY:&str="UPDATE writer_roles SET worker=? WHERE id=1 AND worker=?";
use crate::{WriterGrant,WriterOp};
fn mac(key:&[u8;32],domain:&[u8],id:&[u8;32])->Hmac<Sha256>{let mut m=Hmac::<Sha256>::new_from_slice(key).expect("fixed key");m.update(domain);m.update(id);m}
fn transcript(key:&[u8;32],id:&[u8;32],g:&WriterGrant)->Hmac<Sha256>{let mut m=mac(key,b"atto.listener.writer.ticket.grant.v1\0",id);m.update(&g.generation.to_be_bytes());m.update(&[g.op as u8]);m.update(&g.ticket.to_be_bytes());m.update(&g.owner.to_be_bytes());m}
/// Host-only root derives one secret for a queue/generation/ticket/owner tuple.
/// Never distribute the root to workers. Use only fresh independent roots.
pub fn derive_ticket_key(root:&[u8;32],id:&[u8;32],generation:i64,ticket:i64,owner:i64)->Option<[u8;32]>{
    if *root==[0;32]||*id==[0;32]||generation<=0||ticket<=0||owner<=0{return None;}
    let mut m=mac(root,b"atto.listener.writer.ticket.key.v1\0",id);m.update(&generation.to_be_bytes());m.update(&ticket.to_be_bytes());m.update(&owner.to_be_bytes());Some(m.finalize().into_bytes().into())
}
/// Complete uses the derived ticket key; administrative operations use supervisor.
/// For Retire, ticket=expected floor and owner=through.
pub fn sign_ticket_writer_grant(key:&[u8;32],id:&[u8;32],generation:i64,op:WriterOp,ticket:i64,owner:i64)->WriterGrant{let mut g=WriterGrant{generation,op,ticket,owner,tag:[0;32]};g.tag=transcript(key,id,&g).finalize().into_bytes().into();g}
fn roster(tx:&Transaction<'_>,v4:bool)->Result<()> {let mut q=tx.prepare(ROSTER)?;let rows=q.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?.collect::<Result<Vec<_>>>()?;let mut names=vec!["writer_roles","writer_effect","writer_pending",if v4{"writer_policy_v5"}else{"writer_policy_v4"},"writer_retirement","writer_generation"];names.sort();if rows.len()!=names.len()||rows.iter().zip(names).any(|((n,t),want)|n.as_str()!=want||t!="table"){return Err(rusqlite::Error::InvalidQuery);}Ok(())}
fn role_domain(op:WriterOp)->&'static [u8]{if op==WriterOp::Complete{b"atto.listener.writer.worker.key.v1\0"}else{b"atto.listener.writer.supervisor.key.v1\0"}}
fn role_binding(tx:&Transaction<'_>,id:&[u8;32],key:&[u8;32],op:WriterOp)->Result<bool>{let (i,w,s):(Vec<u8>,Vec<u8>,Vec<u8>)=tx.query_row(ROLE_READ,[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;if *id==[0;32]||i.as_slice()!=&id[..]||w.len()!=32||s.len()!=32{return Ok(false);}let c=if op==WriterOp::Complete{w}else{s};Ok(mac(key,role_domain(op),id).verify_slice(&c).is_ok())}
fn state(tx:&Transaction<'_>)->Result<(i64,i64,i64,i64)>{let (h,c):(i64,i64)=tx.query_row(READ,[],|r|Ok((r.get(0)?,r.get(1)?)))?;let f:i64=tx.query_row(FLOOR,[],|r|r.get(0))?;let n:i64=tx.query_row(COUNT,[],|r|r.get(0))?;let g:i64=tx.query_row(GEN,[],|r|r.get(0))?;if f<0||h<f||c<=0||n<0||n>c||n>h-f{return Err(rusqlite::Error::InvalidQuery);}Ok((h,c,f,g))}
pub struct TicketWriterAuthority{db:Connection,id:[u8;32]}
impl TicketWriterAuthority{
    /// Offline V4 adoption. Replace the shared worker secret with a fresh host-only root.
    pub fn activate(path:impl AsRef<Path>,id:[u8;32],root:&[u8;32],supervisor:&[u8;32])->Result<Self>{
        if id==[0;32]||*root==[0;32]||root==supervisor{return Err(rusqlite::Error::InvalidQuery);}
        let mut db=Connection::open_with_flags(path,OpenFlags::SQLITE_OPEN_READ_WRITE)?;db.busy_timeout(Duration::from_secs(5))?;db.execute_batch("PRAGMA synchronous=FULL;")?;let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !role_binding(&tx,&id,supervisor,WriterOp::Rotate)?{return Err(rusqlite::Error::InvalidQuery);}
        if roster(&tx,true).is_err(){roster(&tx,false)?;
            if role_binding(&tx,&id,root,WriterOp::Complete)?{return Err(rusqlite::Error::InvalidQuery);}
            tx.execute_batch(RENAME)?;
            let (_,old,_):(Vec<u8>,Vec<u8>,Vec<u8>)=tx.query_row(ROLE_READ,[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
            let next=mac(root,role_domain(WriterOp::Complete),&id).finalize().into_bytes();
            if tx.execute(REKEY,params![&next[..],&old[..]])?!=1{return Err(rusqlite::Error::InvalidQuery);}
        }
        if !role_binding(&tx,&id,root,WriterOp::Complete)?{return Err(rusqlite::Error::InvalidQuery);}
        roster(&tx,true)?;let(h,_,f,_)=state(&tx)?;
        let bad:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM writer_pending WHERE ticket<=? OR ticket>? OR owner<=0) OR EXISTS(SELECT 1 FROM writer_effect WHERE ticket<=? OR ticket>? OR owner<=0) OR EXISTS(SELECT 1 FROM writer_pending JOIN writer_effect USING(ticket))",params![f,h,f,h],|r|r.get(0))?;if bad{return Err(rusqlite::Error::InvalidQuery);}tx.commit()?;Ok(Self{db,id})}
    pub fn apply(&mut self,key:&[u8;32],grant:&WriterGrant)->Result<bool>{let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;roster(&tx,true)?;let(h,c,f,g)=state(&tx)?;if grant.generation!=g||!role_binding(&tx,&self.id,key,grant.op)?{return Ok(false);}let t=grant.ticket;let o=grant.owner;
        // The verification host supplies the root for completion, not the remote worker.
        let derived;
        let verification_key=if grant.op==WriterOp::Complete{let Some(k)=derive_ticket_key(key,&self.id,g,t,o) else{return Ok(false);};derived=k;&derived}else{key};
        if transcript(verification_key,&self.id,grant).verify_slice(&grant.tag).is_err(){return Ok(false);}
        let ok=match grant.op{
            WriterOp::Enqueue if o>0&&t==h&&h<i64::MAX=>{let n:i64=tx.query_row(COUNT,[],|r|r.get(0))?;if n>=c{return Ok(false);}if tx.execute(ADVANCE,[h])?!=1{return Err(rusqlite::Error::InvalidQuery);}tx.execute(ENQUEUE,params![h+1,o])?;true},
            WriterOp::Complete if t>f&&o>0=>{let prior:Option<i64>=tx.query_row(LOOKUP,[t],|r|r.get(0)).optional()?;if let Some(p)=prior{p==o}else{let head:Option<(i64,i64)>=tx.query_row(HEAD,[],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;if head!=Some((t,o)){return Ok(false);}tx.execute(EFFECT,params![t,o])?;if tx.execute(CANCEL,params![t,o])?!=1{return Err(rusqlite::Error::InvalidQuery);}true}},
            WriterOp::Cancel if t>f&&o>0=>tx.execute(CANCEL,params![t,o])?==1,
            WriterOp::Rotate if t==0&&o==0=>tx.execute(ROTATE,[g])?==1,
            WriterOp::Retire if t==f&&o>=f&&o<=h=>{if tx.query_row(BLOCK,[o],|r|r.get::<_,bool>(0))?{return Ok(false);}let n:i64=tx.query_row(RETAINED,[o],|r|r.get(0))?;if n>256{return Ok(false);}if tx.execute(PRUNE,[o])?!=usize::try_from(n).map_err(|_|rusqlite::Error::InvalidQuery)?||tx.execute(RETIRE,params![o,f])?!=1{return Err(rusqlite::Error::InvalidQuery);}true},
            _=>false};if ok{tx.commit()?;}Ok(ok)}
}
fn rekey_mac(key:&[u8;32],id:&[u8;32],expected:i64,next:&[u8])->Hmac<Sha256>{let mut m=mac(key,b"atto.listener.writer.ticket.root.rekey.v1\0",id);m.update(&expected.to_be_bytes());m.update(next);m}
/// Supervisor authorizes exactly one new worker key and current generation.
pub fn sign_ticket_root_rekey(supervisor:&[u8;32],id:&[u8;32],expected:i64,new_worker:&[u8;32])->[u8;32]{let c=mac(new_worker,role_domain(WriterOp::Complete),id).finalize().into_bytes();rekey_mac(supervisor,id,expected,&c).finalize().into_bytes().into()}
impl TicketWriterAuthority{
    /// Atomically revoke the current worker key and all previous-generation grants.
    /// Trusted host must supply a fresh independent key, never a previously exposed key.
    pub fn rekey_root(&mut self,supervisor:&[u8;32],expected:i64,new_worker:&[u8;32],tag:&[u8;32])->Result<bool>{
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
fn per_ticket_credentials_are_not_interchangeable()->Result<()> {
    use crate::{WriterCompletion,WriterAuthority,ScopedWriterAuthority};
    let dir=tempfile::tempdir().unwrap();let p=dir.path().join("queue");let id=[83;32];let old=[7;32];let worker=[8;32];let supervisor=[9;32];let root=[10;32];
    let mut legacy=WriterCompletion::provision(&p,2,&id,&old)?;assert_eq!(legacy.enqueue(0,1)?,Some(1));assert_eq!(legacy.enqueue(1,2)?,Some(2));drop(legacy);
    drop(WriterAuthority::activate(&p,id,&old)?);let mut v4=ScopedWriterAuthority::activate(&p,id,&old,&worker,&supervisor)?;
    assert!(TicketWriterAuthority::activate(&p,id,&worker,&supervisor).is_err());let mut a=TicketWriterAuthority::activate(&p,id,&root,&supervisor)?;
    assert!(v4.apply(&worker,&crate::sign_scoped_writer_grant(&worker,&id,1,WriterOp::Complete,1,1)).is_err());
    let k1=derive_ticket_key(&root,&id,1,1,1).unwrap();let k2=derive_ticket_key(&root,&id,1,2,2).unwrap();
    assert!(a.apply(&root,&sign_ticket_writer_grant(&k1,&id,1,WriterOp::Complete,1,1))?);
    assert!(!a.apply(&root,&sign_ticket_writer_grant(&k1,&id,1,WriterOp::Complete,2,2))?);
    assert!(!a.apply(&k2,&sign_ticket_writer_grant(&k2,&id,1,WriterOp::Complete,2,2))?);
    assert!(a.apply(&root,&sign_ticket_writer_grant(&k2,&id,1,WriterOp::Complete,2,2))?);
    Ok(())
}
