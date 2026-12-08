use crate::receipt::{ReceiptPolicy,verify_delivery,sign_destination_receipt};
use rusqlite::{params,Connection,OptionalExtension,Result,TransactionBehavior};
use std::{path::Path,time::Duration};

/// A durable DLQ inbox for one source/destination pair. Its committed row is the
/// reference effect. No arbitrary external effect or deletion API is provided.
pub struct Destination { db:Connection, policy:ReceiptPolicy, max_rows:i64, max_bytes:i64 }

impl Destination {
    pub fn open(path:impl AsRef<Path>,source:[u8;32],destination:[u8;32],secret:&[u8;32],max_rows:i64,max_bytes:i64)->Result<Self> {
        if source==destination || source==[0;32] || destination==[0;32] || max_rows<=0 || max_bytes<=0 {return Err(rusqlite::Error::InvalidQuery);}
        let policy=ReceiptPolicy::new(source,destination,secret);
        let mut db=Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch("PRAGMA synchronous=FULL;")?;
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let tables:i64=tx.query_row("SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('destination_policy','accepted')",[],|r|r.get(0))?;
        if tables==0 {
            tx.execute_batch("CREATE TABLE destination_policy(singleton INTEGER PRIMARY KEY CHECK(singleton=1),source BLOB NOT NULL,destination BLOB NOT NULL,commitment BLOB NOT NULL,max_rows INTEGER NOT NULL CHECK(max_rows>0),max_bytes INTEGER NOT NULL CHECK(max_bytes>0));
                CREATE TABLE accepted(id TEXT NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>0),fence INTEGER NOT NULL CHECK(fence>0),payload BLOB NOT NULL,PRIMARY KEY(id,epoch));")?;
            tx.execute("INSERT INTO destination_policy VALUES(1,?,?,?,?,?)",params![&source[..],&destination[..],&policy.commitment[..],max_rows,max_bytes])?;
        } else if tables!=2 {return Err(rusqlite::Error::InvalidQuery);}
        let (s,d,c,rows,bytes):(Vec<u8>,Vec<u8>,Vec<u8>,i64,i64)=tx.query_row("SELECT source,destination,commitment,max_rows,max_bytes FROM destination_policy WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        if s.as_slice()!=&source[..] || d.as_slice()!=&destination[..] || c.as_slice()!=&policy.commitment[..] || rows!=max_rows || bytes!=max_bytes {return Err(rusqlite::Error::InvalidQuery);}
        let (used_rows,used_bytes)=Self::usage(&tx)?;
        if used_rows>max_rows || used_bytes>max_bytes {return Err(rusqlite::Error::InvalidQuery);}
        tx.commit()?;
        Ok(Self{db,policy,max_rows,max_bytes})
    }

    fn usage(tx:&rusqlite::Transaction<'_>)->Result<(i64,i64)> {
        tx.query_row("SELECT count(*),coalesce(sum(length(CAST(id AS BLOB))+length(payload)+16),0) FROM accepted",[],|r|Ok((r.get(0)?,r.get(1)?)))
    }

    /// Authenticate before touching dedup state. Identical retries at the same
    /// or newer fence return a fresh receipt without duplicating the row.
    /// Return only after commit, including the retry/fence advancement path.
    pub fn accept(&mut self,key:&str,epoch:i64,fence:i64,payload:&[u8],secret:&[u8;32],authorization:&[u8;32])->Result<Option<[u8;32]>> {
        if epoch<=0 || fence<=0 || !self.policy.matches_key(secret) {return Ok(None);}
        let Some(charge)=key.len().checked_add(payload.len()).and_then(|n|n.checked_add(16)).and_then(|n|i64::try_from(n).ok()) else {return Ok(None);};
        if charge>self.max_bytes || !verify_delivery(secret,&self.policy.source,&self.policy.destination,key,epoch,fence,payload,authorization) {return Ok(None);}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing:Option<(i64,bool)>=tx.query_row("SELECT fence,payload=? FROM accepted WHERE id=? AND epoch=?",params![payload,key,epoch],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        match existing {
            Some((old,same))=>{
                if !same || fence<old {return Ok(None);}
                if fence>old && tx.execute("UPDATE accepted SET fence=? WHERE id=? AND epoch=? AND fence<?",params![fence,key,epoch,fence])?!=1 {return Err(rusqlite::Error::InvalidQuery);}
            }
            None=>{
                let (rows,bytes)=Self::usage(&tx)?;
                if rows>=self.max_rows || bytes>self.max_bytes-charge {return Ok(None);}
                tx.execute("INSERT INTO accepted(id,epoch,fence,payload) VALUES(?,?,?,?)",params![key,epoch,fence,payload])?;
            }
        }
        tx.commit()?;
        Ok(Some(sign_destination_receipt(secret,&self.policy.source,&self.policy.destination,key,epoch,fence,payload)))
    }
}
