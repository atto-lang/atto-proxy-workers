//! Dedicated durable FIFO for transactional receipt effects. Trusted host owner IDs;
//! no external side effects, reader fencing, or storage rollback protection.
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Result, TransactionBehavior};
use std::{path::Path,time::Duration};
const SCHEMA:&str="CREATE TABLE writer_policy(id INTEGER PRIMARY KEY CHECK(id=1), high INTEGER NOT NULL CHECK(high>=0), capacity INTEGER NOT NULL CHECK(capacity>0)); CREATE TABLE writer_pending(ticket INTEGER PRIMARY KEY CHECK(ticket>0),owner INTEGER NOT NULL CHECK(owner>0)); CREATE TABLE writer_effect(ticket INTEGER PRIMARY KEY CHECK(ticket>0),owner INTEGER NOT NULL CHECK(owner>0));";
const READ:&str="SELECT high,capacity FROM writer_policy WHERE id=1";
const COUNT:&str="SELECT (SELECT count(*) FROM writer_pending)+(SELECT count(*) FROM writer_effect)";
const ADVANCE:&str="UPDATE writer_policy SET high=high+1 WHERE id=1 AND high=? AND high<9223372036854775807";
const ENQUEUE:&str="INSERT INTO writer_pending VALUES(?,?)";
const LOOKUP:&str="SELECT owner FROM writer_effect WHERE ticket=?";
const HEAD:&str="SELECT ticket,owner FROM writer_pending ORDER BY ticket LIMIT 1";
const EFFECT:&str="INSERT INTO writer_effect VALUES(?,?)";
const RELEASE:&str="DELETE FROM writer_pending WHERE ticket=? AND owner=? AND ticket=(SELECT min(ticket) FROM writer_pending)";
const CANCEL:&str="DELETE FROM writer_pending WHERE ticket=? AND owner=?";

pub struct WriterCompletion { db:Connection, capacity:i64 }
impl WriterCompletion {
    /// Explicit creation only. An interrupted empty file needs operator recovery.
    pub fn provision(path:impl AsRef<Path>,capacity:i64)->Result<Self>{
        if capacity<=0{return Err(rusqlite::Error::InvalidQuery);}
        let path=path.as_ref();
        std::fs::OpenOptions::new().write(true).create_new(true).open(path).map_err(|_|rusqlite::Error::InvalidQuery)?;
        let mut db=Self::connect(path)?;
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(SCHEMA)?;tx.execute("INSERT INTO writer_policy VALUES(1,0,?)",[capacity])?;tx.commit()?;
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
        let (high,used)=Self::validate(&tx,capacity)?;
        let invalid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM writer_pending WHERE ticket<=0 OR ticket>? OR owner<=0) OR EXISTS(SELECT 1 FROM writer_effect WHERE ticket<=0 OR ticket>? OR owner<=0) OR EXISTS(SELECT 1 FROM writer_pending JOIN writer_effect USING(ticket))",params![high,high],|r|r.get(0))?;
        if invalid||used>high{return Err(rusqlite::Error::InvalidQuery);}
        tx.commit()?;Ok(Self{db,capacity})
    }
    fn validate(tx:&rusqlite::Transaction<'_>,capacity:i64)->Result<(i64,i64)>{
        let (high,stored):(i64,i64)=tx.query_row(READ,[],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let used:i64=tx.query_row(COUNT,[],|r|r.get(0))?;
        if high<0||stored!=capacity||used>capacity{return Err(rusqlite::Error::InvalidQuery);}
        Ok((high,used))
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
        Self::validate(&tx,self.capacity)?;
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
        Self::validate(&tx,self.capacity)?;
        let ok=tx.execute(CANCEL,params![ticket,owner])?==1;tx.commit()?;Ok(ok)
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn atomic_completion_and_retained_capacity()->Result<()> {
        let dir=tempfile::tempdir().unwrap();let p=dir.path().join("queue");
        assert!(WriterCompletion::open(&p,2).is_err());assert!(!p.exists());
        let mut w=WriterCompletion::provision(&p,2)?;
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
