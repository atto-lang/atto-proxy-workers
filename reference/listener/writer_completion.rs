//! Dedicated durable FIFO for transactional receipt effects. Trusted host owner IDs;
//! no external side effects, reader fencing, or storage rollback protection.
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Result, TransactionBehavior};
use std::{path::Path,time::Duration};
const SCHEMA:&str="CREATE TABLE writer_policy_v2(id INTEGER PRIMARY KEY CHECK(id=1), high INTEGER NOT NULL CHECK(high>=0), capacity INTEGER NOT NULL CHECK(capacity>0)); CREATE TABLE writer_pending(ticket INTEGER PRIMARY KEY CHECK(ticket>0),owner INTEGER NOT NULL CHECK(owner>0)); CREATE TABLE writer_effect(ticket INTEGER PRIMARY KEY CHECK(ticket>0),owner INTEGER NOT NULL CHECK(owner>0)); CREATE TABLE writer_retirement(id INTEGER PRIMARY KEY CHECK(id=1),floor INTEGER NOT NULL CHECK(typeof(floor)='integer' AND floor>=0)); INSERT INTO writer_retirement VALUES(1,0);";
const READ:&str="SELECT high,capacity FROM writer_policy_v2 WHERE id=1";
const COUNT:&str="SELECT (SELECT count(*) FROM writer_pending)+(SELECT count(*) FROM writer_effect)";
const ADVANCE:&str="UPDATE writer_policy_v2 SET high=high+1 WHERE id=1 AND high=? AND high<9223372036854775807";
const ENQUEUE:&str="INSERT INTO writer_pending VALUES(?,?)";
const LOOKUP:&str="SELECT owner FROM writer_effect WHERE ticket=?";
const HEAD:&str="SELECT ticket,owner FROM writer_pending ORDER BY ticket LIMIT 1";
const EFFECT:&str="INSERT INTO writer_effect VALUES(?,?)";
const RELEASE:&str="DELETE FROM writer_pending WHERE ticket=? AND owner=? AND ticket=(SELECT min(ticket) FROM writer_pending)";
const CANCEL:&str="DELETE FROM writer_pending WHERE ticket=? AND owner=?";

const FLOOR:&str="SELECT floor FROM writer_retirement WHERE id=1 AND typeof(floor)='integer' AND (SELECT count(*) FROM writer_retirement)=1";
const BLOCK:&str="SELECT EXISTS(SELECT 1 FROM writer_pending WHERE ticket<=?)";
const RETAINED:&str="SELECT count(*) FROM writer_effect WHERE ticket<=?";
const PRUNE:&str="DELETE FROM writer_effect WHERE ticket<=?";
const RETIRE:&str="UPDATE writer_retirement SET floor=? WHERE id=1 AND floor=?";
const BATCH:i64=256;

pub struct WriterCompletion { db:Connection, capacity:i64 }
impl WriterCompletion {
    /// Explicit creation only. An interrupted empty file needs operator recovery.
    pub fn provision(path:impl AsRef<Path>,capacity:i64,identity:&[u8;32],key:&[u8;32])->Result<Self>{
        if capacity<=0||*identity==[0;32]{return Err(rusqlite::Error::InvalidQuery);}
        let path=path.as_ref();
        std::fs::OpenOptions::new().write(true).create_new(true).open(path).map_err(|_|rusqlite::Error::InvalidQuery)?;
        let mut db=Self::connect(path)?;
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(SCHEMA)?;tx.execute("INSERT INTO writer_policy_v2 VALUES(1,0,?)",[capacity])?;crate::writer_auth::install(&tx,identity,key)?;tx.commit()?;
        Ok(Self{db,capacity})
    }
    fn connect(path:&Path)->Result<Connection>{
        let db=Connection::open_with_flags(path,OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(Duration::from_secs(5))?;db.execute_batch("PRAGMA synchronous=FULL;")?;Ok(db)
    }
    pub fn open(path:impl AsRef<Path>,capacity:i64)->Result<Self>{
        if capacity<=0{return Err(rusqlite::Error::InvalidQuery);}
        let mut db=Self::connect(path.as_ref())?;
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::validate_open(&tx,capacity)?;
        tx.commit()?;Ok(Self{db,capacity})
    }
    /// Explicit offline migration from the two earlier writer schemas.
    pub fn migrate_authenticated(path:impl AsRef<Path>,capacity:i64,identity:&[u8;32],key:&[u8;32])->Result<Self>{
        if capacity<=0||*identity==[0;32]{return Err(rusqlite::Error::InvalidQuery);}
        let mut db=Self::connect(path.as_ref())?;
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::writer_auth::migrate(&tx,identity,key)?;Self::validate_open(&tx,capacity)?;
        tx.commit()?;Ok(Self{db,capacity})
    }
    fn validate_open(tx:&rusqlite::Transaction<'_>,capacity:i64)->Result<()>{
        let (high,used)=Self::validate(tx,capacity)?;
        let invalid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM writer_pending WHERE ticket<=0 OR ticket>? OR owner<=0) OR EXISTS(SELECT 1 FROM writer_effect WHERE ticket<=0 OR ticket>? OR owner<=0) OR EXISTS(SELECT 1 FROM writer_pending JOIN writer_effect USING(ticket))",params![high,high],|r|r.get(0))?;
        let floor=Self::floor(&tx,high)?;
        let below:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM writer_pending WHERE ticket<=?) OR EXISTS(SELECT 1 FROM writer_effect WHERE ticket<=?)",params![floor,floor],|r|r.get(0))?;
        if invalid||below||used>high{return Err(rusqlite::Error::InvalidQuery);}
        Ok(())
    }
    fn validate(tx:&rusqlite::Transaction<'_>,capacity:i64)->Result<(i64,i64)>{
        crate::writer_auth::validate(tx)?;
        let (high,stored):(i64,i64)=tx.query_row(READ,[],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let used:i64=tx.query_row(COUNT,[],|r|r.get(0))?;
        if high<0||stored!=capacity||used>capacity{return Err(rusqlite::Error::InvalidQuery);}
        Self::floor(tx,high)?;
        Ok((high,used))
    }
    fn floor(tx:&rusqlite::Transaction<'_>,high:i64)->Result<i64>{
        let f:i64=tx.query_row(FLOOR,[],|r|r.get(0))?;
        if f<0||f>high{return Err(rusqlite::Error::InvalidQuery);}
        Ok(f)
    }
    /// Trusted host acknowledges that receipt replay is no longer required through
    /// this prefix. No pending ticket may be crossed. At most 256 receipts per call.
    /// This is retention deletion, NOT authorization of an external effect.
    pub fn retire_authenticated_prefix(&mut self,expected:i64,through:i64,identity:&[u8;32],key:&[u8;32],tag:&[u8;32])->Result<bool>{
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (high,_)=Self::validate(&tx,self.capacity)?;
        let floor=Self::floor(&tx,high)?;
        if !crate::writer_auth::verify(&tx,identity,key,expected,through,tag)?||expected!=floor||through<floor||through>high{return Ok(false);}
        if tx.query_row(BLOCK,[through],|r|r.get::<_,bool>(0))?{return Ok(false);}
        let n:i64=tx.query_row(RETAINED,[through],|r|r.get(0))?;
        if n<0||n>BATCH{return Ok(false);}
        if tx.execute(PRUNE,[through])?!=usize::try_from(n).map_err(|_|rusqlite::Error::InvalidQuery)?{return Err(rusqlite::Error::InvalidQuery);}
        if tx.execute(RETIRE,params![through,floor])?!=1{return Err(rusqlite::Error::InvalidQuery);}
        tx.commit()?;Ok(true)
    }
    /// A queued ticket reserves its eventual receipt slot; no unbounded retention.
    pub fn enqueue(&mut self,expected:i64,owner:i64)->Result<Option<i64>>{
        if owner<=0{return Ok(None);}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (high,used)=Self::validate(&tx,self.capacity)?;
        if expected!=high||used>=self.capacity{return Ok(None);}
        let Some(ticket)=high.checked_add(1) else{return Ok(None);};
        if tx.execute(ADVANCE,[high])?!=1{return Err(rusqlite::Error::InvalidQuery);}
        tx.execute(ENQUEUE,params![ticket,owner])?;tx.commit()?;Ok(Some(ticket))
    }
    /// Commit the receipt row (the entire reference effect) and release the FIFO
    /// head in one transaction. Exact retry returns success without a new effect.
    pub fn complete(&mut self,ticket:i64,owner:i64)->Result<bool>{
        if ticket<=0||owner<=0{return Ok(false);}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (high,_)=Self::validate(&tx,self.capacity)?;
        if ticket<=Self::floor(&tx,high)?{return Ok(false);}
        let prior:Option<i64>=tx.query_row(LOOKUP,[ticket],|r|r.get(0)).optional()?;
        if let Some(prior)=prior {tx.commit()?;return Ok(prior==owner);}
        let head:Option<(i64,i64)>=tx.query_row(HEAD,[],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if head!=Some((ticket,owner)){return Ok(false);}
        tx.execute(EFFECT,params![ticket,owner])?;
        if tx.execute(RELEASE,params![ticket,owner])?!=1{return Err(rusqlite::Error::InvalidQuery);}
        tx.commit()?;Ok(true)
    }
    pub fn cancel(&mut self,ticket:i64,owner:i64)->Result<bool>{
        if ticket<=0||owner<=0{return Ok(false);}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (high,_)=Self::validate(&tx,self.capacity)?;
        if ticket<=Self::floor(&tx,high)?{return Ok(false);}
        let ok=tx.execute(CANCEL,params![ticket,owner])?==1;tx.commit()?;Ok(ok)
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    const ID:[u8;32]=[83;32];const KEY:[u8;32]=[7;32];
    fn retire(w:&mut WriterCompletion,e:i64,t:i64)->Result<bool>{
        let tag=crate::writer_auth::sign_writer_retirement_ack(&KEY,&ID,e,t).unwrap();
        w.retire_authenticated_prefix(e,t,&ID,&KEY,&tag)
    }
    #[test]
    fn acknowledged_retirement_refunds_capacity_without_ticket_reuse()->Result<()> {
        let dir=tempfile::tempdir().unwrap();let p=dir.path().join("queue");
        let mut w=WriterCompletion::provision(&p,2,&ID,&KEY)?;
        assert_eq!(w.enqueue(0,1)?,Some(1));assert_eq!(w.enqueue(1,2)?,Some(2));
        assert!(w.complete(1,1)?);assert!(!retire(&mut w,0,2)?);
        assert!(!w.retire_authenticated_prefix(0,1,&ID,&KEY,&[0;32])?);
        let tag=crate::writer_auth::sign_writer_retirement_ack(&KEY,&ID,0,1).unwrap();
        assert!(!w.retire_authenticated_prefix(0,1,&[84;32],&KEY,&tag)?);
        assert!(!w.retire_authenticated_prefix(0,1,&ID,&[8;32],&tag)?);
        assert!(retire(&mut w,0,1)?);assert!(!retire(&mut w,0,1)?);
        assert!(retire(&mut w,1,1)?);drop(w);
        let mut w=WriterCompletion::open(&p,2)?;
        assert!(!w.complete(1,1)?);assert!(!w.cancel(1,1)?);assert_eq!(w.enqueue(2,1)?,Some(3));
        assert!(w.cancel(2,2)?);assert!(retire(&mut w,1,2)?);
        assert!(w.complete(3,1)?);assert!(!retire(&mut w,2,4)?);
        assert!(retire(&mut w,2,3)?);assert_eq!(w.enqueue(3,1)?,Some(4));
        Ok(())
    }
    #[test]
    fn offline_migration_blocks_legacy_sql()->Result<()> {
        let dir=tempfile::tempdir().unwrap();let p=dir.path().join("legacy");
        let db=Connection::open(&p)?;
        db.execute_batch(&SCHEMA.replace("writer_policy_v2","writer_policy"))?;
        db.execute_batch("INSERT INTO writer_policy VALUES(1,2,2); INSERT INTO writer_pending VALUES(2,2); INSERT INTO writer_effect VALUES(1,1);")?;
        assert!(WriterCompletion::migrate_authenticated(&p,3,&ID,&KEY).is_err());
        assert_eq!(db.query_row("SELECT high FROM writer_policy",[],|r|r.get::<_,i64>(0))?,2);
        let mut w=WriterCompletion::migrate_authenticated(&p,2,&ID,&KEY)?;
        assert!(db.execute("UPDATE writer_policy SET high=3",[]).is_err());
        assert!(WriterCompletion::migrate_authenticated(&p,2,&ID,&[8;32]).is_err());
        assert!(retire(&mut w,0,1)?);assert!(w.complete(2,2)?);
        Ok(())
    }
    #[test]
    fn atomic_completion_and_retained_capacity()->Result<()> {
        let dir=tempfile::tempdir().unwrap();let p=dir.path().join("queue");
        assert!(WriterCompletion::open(&p,2).is_err());assert!(!p.exists());
        let mut w=WriterCompletion::provision(&p,2,&ID,&KEY)?;
        assert_eq!(w.enqueue(0,1)?,Some(1));assert_eq!(w.enqueue(0,2)?,None);
        assert_eq!(w.enqueue(1,2)?,Some(2));assert_eq!(w.enqueue(2,1)?,None);
        assert!(!w.complete(2,2)?);assert!(!w.complete(1,2)?);
        assert!(w.complete(1,1)?);drop(w);
        assert!(WriterCompletion::open(&p,3).is_err());let mut w=WriterCompletion::open(&p,2)?;
        assert!(w.complete(1,1)?);assert!(!w.complete(1,2)?);assert!(!w.cancel(1,1)?);
        assert!(w.cancel(2,2)?);assert_eq!(w.enqueue(2,2)?,Some(3));assert!(w.complete(3,2)?);
        assert_eq!(w.enqueue(3,1)?,None);assert_eq!(w.db.query_row("SELECT count(*) FROM writer_effect",[],|r|r.get::<_,i64>(0))?,2);
        Ok(())
    }
}
