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
        // Offline migration: all old accepted rows were already committed effects.
        // Never run old destination binaries after opening this schema.
        let has_committed:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('accepted') WHERE name='committed')",[],|r|r.get(0))?;
        if !has_committed {tx.execute_batch("ALTER TABLE accepted ADD COLUMN committed INTEGER NOT NULL DEFAULT 1 CHECK(typeof(committed)='integer' AND committed IN (0,1));")?;}
        let (s,d,c,rows,bytes):(Vec<u8>,Vec<u8>,Vec<u8>,i64,i64)=tx.query_row("SELECT source,destination,commitment,max_rows,max_bytes FROM destination_policy WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        if s.as_slice()!=&source[..] || d.as_slice()!=&destination[..] || c.as_slice()!=&policy.commitment[..] || rows!=max_rows || bytes!=max_bytes {return Err(rusqlite::Error::InvalidQuery);}
        let (used_rows,used_bytes)=Self::usage(&tx)?;
        if used_rows>max_rows || used_bytes>max_bytes {return Err(rusqlite::Error::InvalidQuery);}
        let usage_exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='destination_usage')",[],|r|r.get(0))?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS destination_usage(singleton INTEGER PRIMARY KEY CHECK(singleton=1),rows_used INTEGER NOT NULL CHECK(typeof(rows_used)='integer' AND rows_used>=0),bytes_used INTEGER NOT NULL CHECK(typeof(bytes_used)='integer' AND bytes_used>=0));")?;
        if !usage_exists {tx.execute("INSERT INTO destination_usage VALUES(1,?,?)",params![used_rows,used_bytes])?;}
        let accounted:(i64,i64)=tx.query_row("SELECT rows_used,bytes_used FROM destination_usage WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?)))?;
        if accounted!=(used_rows,used_bytes) {return Err(rusqlite::Error::InvalidQuery);}
        tx.commit()?;
        Ok(Self{db,policy,max_rows,max_bytes})
    }

    fn usage(tx:&rusqlite::Transaction<'_>)->Result<(i64,i64)> {
        tx.query_row("SELECT count(*),coalesce(sum(length(CAST(id AS BLOB))+length(payload)+16),0) FROM accepted",[],|r|Ok((r.get(0)?,r.get(1)?)))
    }

    /// Install an authenticated fence without committing the reference effect.
    /// Its reservation consumes the same durable row/byte budget as acceptance.
    pub fn install_fence(&mut self,key:&str,epoch:i64,fence:i64,payload:&[u8],secret:&[u8;32],authorization:&[u8;32])->Result<bool> {
        self.apply(key,epoch,fence,payload,secret,authorization,false)
    }

    /// Authenticate before touching dedup state. Identical retries at the same
    /// or newer fence return a fresh receipt without duplicating the row.
    /// Return only after commit, including the retry/fence advancement path.
    pub fn accept(&mut self,key:&str,epoch:i64,fence:i64,payload:&[u8],secret:&[u8;32],authorization:&[u8;32])->Result<Option<[u8;32]>> {
        if !self.apply(key,epoch,fence,payload,secret,authorization,true)? {return Ok(None);}
        Ok(Some(sign_destination_receipt(secret,&self.policy.source,&self.policy.destination,key,epoch,fence,payload)))
    }

    fn apply(&mut self,key:&str,epoch:i64,fence:i64,payload:&[u8],secret:&[u8;32],authorization:&[u8;32],commit_effect:bool)->Result<bool> {
        if epoch<=0 || fence<=0 || !self.policy.matches_key(secret) {return Ok(false);}
        let Some(charge)=key.len().checked_add(payload.len()).and_then(|n|n.checked_add(16)).and_then(|n|i64::try_from(n).ok()) else {return Ok(false);};
        if charge>self.max_bytes || !verify_delivery(secret,&self.policy.source,&self.policy.destination,key,epoch,fence,payload,authorization) {return Ok(false);}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing:Option<(i64,bool)>=tx.query_row("SELECT fence,payload=? FROM accepted WHERE id=? AND epoch=?",params![payload,key,epoch],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        match existing {
            Some((old,same))=>{
                if !same || fence<old {return Ok(false);}
                if fence>old && tx.execute("UPDATE accepted SET fence=? WHERE id=? AND epoch=? AND fence<?",params![fence,key,epoch,fence])?!=1 {return Err(rusqlite::Error::InvalidQuery);}
            }
            None=>{
                // Reserve once for either install or commit. Roll back on failed insert.
                if tx.execute("UPDATE destination_usage SET rows_used=rows_used+1,bytes_used=bytes_used+? WHERE singleton=1 AND rows_used>=0 AND rows_used<? AND bytes_used>=0 AND bytes_used<=?-?",params![charge,self.max_rows,self.max_bytes,charge])?!=1 {return Ok(false);}
                tx.execute("INSERT INTO accepted(id,epoch,fence,payload,committed) VALUES(?,?,?,?,?)",params![key,epoch,fence,payload,commit_effect])?;
            }
        }
        if commit_effect {
            tx.execute("UPDATE accepted SET committed=1 WHERE id=? AND epoch=? AND fence=? AND committed=0",params![key,epoch,fence])?;
        }
        tx.commit()?;
        Ok(true)
    }
}
