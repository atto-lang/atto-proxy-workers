use crate::receipt::{ReceiptPolicy,verify_delivery,sign_destination_receipt};
use rusqlite::{params,Connection,OptionalExtension,Result,TransactionBehavior};
use std::{path::Path,time::Duration};

/// A durable DLQ inbox for one source/destination pair. Its committed row is the
/// reference effect. No arbitrary external effect or deletion API is provided.
pub struct Destination { db:Connection, policy:ReceiptPolicy, max_rows:i64, max_bytes:i64, checked:bool }

impl Destination {
    pub fn open(path:impl AsRef<Path>,source:[u8;32],destination:[u8;32],secret:&[u8;32],max_rows:i64,max_bytes:i64)->Result<Self> {
        Self::open_inner(path,source,destination,secret,max_rows,max_bytes,None)
    }
    /// Use a trusted latest external checkpoint. Successful checked open
    /// permanently enables the local restore gate.
    pub fn open_checked(path:impl AsRef<Path>,source:[u8;32],destination:[u8;32],secret:&[u8;32],max_rows:i64,max_bytes:i64,minimum:&crate::DestinationCheckpoint)->Result<Self>{
        Self::open_inner(path,source,destination,secret,max_rows,max_bytes,Some(minimum))
    }
    fn open_inner(path:impl AsRef<Path>,source:[u8;32],destination:[u8;32],secret:&[u8;32],max_rows:i64,max_bytes:i64,minimum:Option<&crate::DestinationCheckpoint>)->Result<Self> {
        if source==destination || source==[0;32] || destination==[0;32] || max_rows<=0 || max_bytes<=0 {return Err(rusqlite::Error::InvalidQuery);}
        let policy=ReceiptPolicy::new(source,destination,secret);
        let mut db=Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch("PRAGMA synchronous=FULL;")?;
        let tx=db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let roster:(i64,i64,i64,i64)=tx.query_row("SELECT count(*),coalesce(sum(name='destination_policy' AND type='table'),0),coalesce(sum(name='accepted' AND type='table'),0),coalesce(sum(name='accepted_v2' AND type='table'),0) FROM sqlite_master WHERE name COLLATE NOCASE IN ('destination_policy','accepted','accepted_v2')",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
        if roster==(0,0,0,0) {
            tx.execute_batch("CREATE TABLE destination_policy(singleton INTEGER PRIMARY KEY CHECK(singleton=1),source BLOB NOT NULL,destination BLOB NOT NULL,commitment BLOB NOT NULL,max_rows INTEGER NOT NULL CHECK(max_rows>0),max_bytes INTEGER NOT NULL CHECK(max_bytes>0));
                CREATE TABLE accepted(id TEXT NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>0),fence INTEGER NOT NULL CHECK(fence>0),payload BLOB NOT NULL,PRIMARY KEY(id,epoch));")?;
            tx.execute("INSERT INTO destination_policy VALUES(1,?,?,?,?,?)",params![&source[..],&destination[..],&policy.commitment[..],max_rows,max_bytes])?;
        } else if roster!=(2,1,1,0) && roster!=(2,1,0,1) {return Err(rusqlite::Error::InvalidQuery);}
        // Offline migration. Pre-committed-column rows were already committed.
        // Remove the legacy table name atomically; old effect SQL must fail.
        if roster!=(2,1,0,1) {
            let has_committed:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('accepted') WHERE name='committed')",[],|r|r.get(0))?;
            if !has_committed {tx.execute_batch("ALTER TABLE accepted ADD COLUMN committed INTEGER NOT NULL DEFAULT 1 CHECK(typeof(committed)='integer' AND committed IN (0,1));")?;}
            tx.execute_batch("ALTER TABLE accepted RENAME TO accepted_v2;")?;
        }
        let invalid_committed:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM accepted_v2 WHERE typeof(committed)!='integer' OR committed NOT IN (0,1))",[],|r|r.get(0))?;
        if invalid_committed{return Err(rusqlite::Error::InvalidQuery);}
        let (s,d,c,rows,bytes):(Vec<u8>,Vec<u8>,Vec<u8>,i64,i64)=tx.query_row("SELECT source,destination,commitment,max_rows,max_bytes FROM destination_policy WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        if s.as_slice()!=&source[..] || d.as_slice()!=&destination[..] || c.as_slice()!=&policy.commitment[..] || rows!=max_rows || bytes!=max_bytes {return Err(rusqlite::Error::InvalidQuery);}
        let (used_rows,used_bytes)=Self::usage(&tx)?;
        if used_rows>max_rows || used_bytes>max_bytes {return Err(rusqlite::Error::InvalidQuery);}
        let usage_exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='destination_usage')",[],|r|r.get(0))?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS destination_usage(singleton INTEGER PRIMARY KEY CHECK(singleton=1),rows_used INTEGER NOT NULL CHECK(typeof(rows_used)='integer' AND rows_used>=0),bytes_used INTEGER NOT NULL CHECK(typeof(bytes_used)='integer' AND bytes_used>=0));")?;
        if !usage_exists {tx.execute("INSERT INTO destination_usage VALUES(1,?,?)",params![used_rows,used_bytes])?;}
        let accounted:(i64,i64)=tx.query_row("SELECT rows_used,bytes_used FROM destination_usage WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?)))?;
        if accounted!=(used_rows,used_bytes) {return Err(rusqlite::Error::InvalidQuery);}
        let exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='destination_retirement')",[],|r|r.get(0))?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS destination_retirement(singleton INTEGER PRIMARY KEY CHECK(singleton=1),enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),floor INTEGER NOT NULL CHECK(typeof(floor)='integer' AND floor>=0),CHECK(enabled=1 OR floor=0));")?;
        if !exists {tx.execute("INSERT INTO destination_retirement VALUES(1,0,0)",[])?;}
        let (enabled,floor)=Self::retirement_state(&tx)?;
        if enabled {
            let bad:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM accepted_v2 WHERE id!=printf('seq:%019lld',CAST(substr(id,5) AS INTEGER)) OR id<=?) OR EXISTS(SELECT id FROM accepted_v2 GROUP BY id HAVING count(*)>1)",[format!("seq:{floor:019}")],|r|r.get(0))?;
            if bad {return Err(rusqlite::Error::InvalidQuery);}
        }
        let evidence=minimum.map(|cp|enabled&&cp.accepts(&policy,secret,[floor]));
        crate::checkpoint::enforce_open_gate(&tx,evidence)?;
        tx.commit()?;
        Ok(Self{db,policy,max_rows,max_bytes,checked:evidence.is_some()})
    }

    fn retirement_state(tx:&rusqlite::Transaction<'_>)->Result<(bool,i64)>{
        let (en,floor):(i64,i64)=tx.query_row("SELECT enabled,floor FROM destination_retirement WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?)))?;
        if !(0..=1).contains(&en)||floor<0||(en==0&&floor!=0){return Err(rusqlite::Error::InvalidQuery);}
        Ok((en==1,floor))
    }

    /// Offline setup, on an empty sink for a fresh source identity. No disable.
    pub fn enable_sequential_retirement(&mut self)->Result<bool>{
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.checked)?;
        if Self::retirement_state(&tx)?.0 {tx.commit()?;return Ok(true);}
        let ok=tx.execute("UPDATE destination_retirement SET enabled=1 WHERE singleton=1 AND enabled=0 AND floor=0 AND NOT EXISTS(SELECT 1 FROM accepted_v2)",[])?==1;
        tx.commit()?;Ok(ok)
    }

    /// Deletes retained reference effects only after an authenticated source
    /// grant. The operator must have authorized payload retention deletion.
    /// This all-or-nothing API admits at most 256 new sequence identities.
    pub fn apply_retirement(&mut self,through:i64,secret:&[u8;32],tag:&[u8;32])->Result<bool>{
        Ok(self.apply_retirement_inner(through,secret,tag,false,None)?.is_some())
    }

    /// Recover older large retirement grants in bounded chunks. The grant
    /// authorizes an upper bound; return the actual committed floor, not the
    /// requested target. Repeat until the target is reached. Acknowledge only
    /// via retirement_acknowledgement, which reads the durable floor.
    pub fn apply_retirement_batch(&mut self,through:i64,secret:&[u8;32],tag:&[u8;32])->Result<Option<i64>>{
        self.apply_retirement_inner(through,secret,tag,true,None)
    }

    /// Advance at most 256 identities and reclaim at most max_reclaim_bytes
    /// of logical key/payload/accounting bytes. Sparse prefixes cost zero.
    /// If the first retained row cannot fit, advance only over preceding gaps;
    /// return None if no progress is possible. The caller may retry with a
    /// larger budget, up to the configured destination capacity.
    pub fn apply_retirement_batch_with_budget(&mut self,through:i64,secret:&[u8;32],tag:&[u8;32],max_reclaim_bytes:i64)->Result<Option<i64>>{
        if max_reclaim_bytes<=0 || max_reclaim_bytes>self.max_bytes {return Ok(None);}
        self.apply_retirement_inner(through,secret,tag,true,Some(max_reclaim_bytes))
    }

    fn apply_retirement_inner(&mut self,through:i64,secret:&[u8;32],tag:&[u8;32],partial:bool,byte_budget:Option<i64>)->Result<Option<i64>>{
        if !self.policy.matches_key(secret)||!crate::receipt::verify_retirement(secret,&self.policy.source,&self.policy.destination,through,tag){return Ok(None);}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.checked)?;
        let (enabled,floor)=Self::retirement_state(&tx)?;
        if !enabled||through<floor{return Ok(None);}
        let limit=floor.saturating_add(256);
        if !partial && through>limit {return Ok(None);}
        let mut through=through.min(limit);
        if let Some(mut remaining)=byte_budget {
            if through>floor {
                let start=format!("seq:{floor:019}");
                let end=format!("seq:{through:019}");
                let mut stmt=tx.prepare("SELECT id,length(CAST(id AS BLOB))+length(payload)+16,committed FROM accepted_v2 WHERE id>? AND id<=? ORDER BY id LIMIT 257")?;
                let mut rows=stmt.query(params![start,end])?;
                let mut visited=0;
                let mut previous=floor;
                while let Some(row)=rows.next()? {
                    visited+=1;
                    if visited>256{return Err(rusqlite::Error::InvalidQuery);}
                    let id:String=row.get(0)?;
                    let charge:i64=row.get(1)?;
                    let committed:i64=row.get(2)?;
                    let seq=id.strip_prefix("seq:").and_then(|v|v.parse::<i64>().ok()).ok_or(rusqlite::Error::InvalidQuery)?;
                    if seq<=previous || seq>through || id!=format!("seq:{seq:019}") || charge<39 || !(0..=1).contains(&committed){return Err(rusqlite::Error::InvalidQuery);}
                    if committed==0 || charge>remaining {through=seq-1;break;}
                    remaining-=charge;previous=seq;
                }
                if through==floor{return Ok(None);}
            }
        }
        if through>floor{
            let end=format!("seq:{through:019}");
            let (rows,bytes,pending):(i64,i64,i64)=tx.query_row("SELECT count(*),coalesce(sum(length(CAST(id AS BLOB))+length(payload)+16),0),coalesce(sum(CASE WHEN committed=1 THEN 0 ELSE 1 END),0) FROM accepted_v2 WHERE id<=?",[&end],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
            if pending!=0 || byte_budget.is_some_and(|budget|bytes>budget) {return Ok(None);}
            if tx.execute("UPDATE destination_usage SET rows_used=rows_used-?,bytes_used=bytes_used-? WHERE singleton=1 AND rows_used>=? AND bytes_used>=?",params![rows,bytes,rows,bytes])?!=1{return Err(rusqlite::Error::InvalidQuery);}
            if tx.execute("DELETE FROM accepted_v2 WHERE id<=? AND committed=1",[&end])?!=usize::try_from(rows).map_err(|_|rusqlite::Error::InvalidQuery)? {return Err(rusqlite::Error::InvalidQuery);}
            if tx.execute("UPDATE destination_retirement SET floor=? WHERE singleton=1 AND enabled=1 AND floor=?",params![through,floor])?!=1{return Err(rusqlite::Error::InvalidQuery);}
        }
        tx.commit()?;Ok(Some(through))
    }

    /// Regenerate the current applied floor acknowledgement after a lost response.
    /// No signature before a committed read of the persistent floor.
    pub fn retirement_acknowledgement(&mut self,secret:&[u8;32])->Result<Option<(i64,[u8;32])>>{
        if !self.policy.matches_key(secret){return Ok(None);}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.checked)?;
        let (enabled,floor)=Self::retirement_state(&tx)?;
        if !enabled||floor<=0{return Ok(None);}
        tx.commit()?;
        Ok(Some((floor,crate::receipt::sign_retirement_ack(secret,&self.policy.source,&self.policy.destination,floor))))
    }

    /// Export the current destination floor to an independent trusted store.
    pub fn destination_checkpoint(&mut self,secret:&[u8;32])->Result<Option<crate::DestinationCheckpoint>>{
        if !self.policy.matches_key(secret){return Ok(None);}
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.checked)?;
        let (enabled,floor)=Self::retirement_state(&tx)?;
        if !enabled{return Ok(None);}
        tx.commit()?;
        Ok(crate::DestinationCheckpoint::sign(&self.policy,secret,[floor]))
    }

    /// Restore validation only; does not gate existing dispatch methods.
    pub fn validate_destination_checkpoint(&mut self,secret:&[u8;32],minimum:&crate::DestinationCheckpoint)->Result<bool>{
        let tx=self.db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        crate::checkpoint::guard_live_handle(&tx,self.checked)?;
        let (enabled,floor)=Self::retirement_state(&tx)?;
        let ok=enabled&&minimum.accepts(&self.policy,secret,[floor]);
        tx.commit()?;Ok(ok)
    }

    fn usage(tx:&rusqlite::Transaction<'_>)->Result<(i64,i64)> {
        tx.query_row("SELECT count(*),coalesce(sum(length(CAST(id AS BLOB))+length(payload)+16),0) FROM accepted_v2",[],|r|Ok((r.get(0)?,r.get(1)?)))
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
        crate::checkpoint::guard_live_handle(&tx,self.checked)?;
        let (enabled,floor)=Self::retirement_state(&tx)?;
        if enabled {
            let seq=key.strip_prefix("seq:").and_then(|s|s.parse::<i64>().ok());
            if !seq.is_some_and(|n|n>floor&&key==format!("seq:{n:019}")){return Ok(false);}
            let collision:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM accepted_v2 WHERE id=? AND epoch!=?)",params![key,epoch],|r|r.get(0))?;
            if collision{return Ok(false);}
        }
        let existing:Option<(i64,bool)>=tx.query_row("SELECT fence,payload=? FROM accepted_v2 WHERE id=? AND epoch=?",params![payload,key,epoch],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        match existing {
            Some((old,same))=>{
                if !same || fence<old {return Ok(false);}
                if fence>old && tx.execute("UPDATE accepted_v2 SET fence=? WHERE id=? AND epoch=? AND fence<?",params![fence,key,epoch,fence])?!=1 {return Err(rusqlite::Error::InvalidQuery);}
            }
            None=>{
                // Reserve once for either install or commit. Roll back on failed insert.
                if tx.execute("UPDATE destination_usage SET rows_used=rows_used+1,bytes_used=bytes_used+? WHERE singleton=1 AND rows_used>=0 AND rows_used<? AND bytes_used>=0 AND bytes_used<=?-?",params![charge,self.max_rows,self.max_bytes,charge])?!=1 {return Ok(false);}
                tx.execute("INSERT INTO accepted_v2(id,epoch,fence,payload,committed) VALUES(?,?,?,?,?)",params![key,epoch,fence,payload,commit_effect])?;
            }
        }
        if commit_effect {
            tx.execute("UPDATE accepted_v2 SET committed=1 WHERE id=? AND epoch=? AND fence=? AND committed=0",params![key,epoch,fence])?;
        }
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod bounded_retirement_tests {
    use super::*;
    #[test]
    fn cumulative_grant_is_applied_in_bounded_restart_safe_chunks()->Result<()> {
        let dir=tempfile::tempdir().unwrap();
        let path=dir.path().join("bounded-retirement.db");
        let source=[83;32];let dest=[68;32];let secret=[7;32];
        let mut d=Destination::open(&path,source,dest,&secret,4,1024)?;
        assert!(d.enable_sequential_retirement()?);
        // Trusted test issuer simulates an older cumulative grant.
        let grant=crate::receipt::sign_retirement(&secret,&source,&dest,600);
        assert!(!d.apply_retirement(600,&secret,&grant)?);
        assert!(d.apply_retirement_batch(600,&secret,&[0;32])?.is_none());
        assert_eq!(d.apply_retirement_batch(600,&secret,&grant)?,Some(256));
        assert_eq!(d.retirement_acknowledgement(&secret)?.unwrap().0,256);
        drop(d);
        let mut d=Destination::open(&path,source,dest,&secret,4,1024)?;
        assert_eq!(d.apply_retirement_batch(600,&secret,&grant)?,Some(512));
        assert_eq!(d.apply_retirement_batch(600,&secret,&grant)?,Some(600));
        assert_eq!(d.apply_retirement_batch(600,&secret,&grant)?,Some(600));
        assert_eq!(d.retirement_acknowledgement(&secret)?.unwrap().0,600);
        let old=crate::receipt::sign_retirement(&secret,&source,&dest,256);
        assert!(d.apply_retirement_batch(256,&secret,&old)?.is_none());
        Ok(())
    }
    #[test]
    fn retirement_chunk_preserves_pending_later_identity()->Result<()> {
        let source=[83;32];let dest=[68;32];let secret=[7;32];
        let mut d=Destination::open(":memory:",source,dest,&secret,4,1024)?;
        assert!(d.enable_sequential_retirement()?);
        let k="seq:0000000000000000257";
        let auth=crate::receipt::sign_delivery(&secret,&source,&dest,k,8,1,b"x");
        assert!(d.install_fence(k,8,1,b"x",&secret,&auth)?);
        let grant=crate::receipt::sign_retirement(&secret,&source,&dest,300);
        assert_eq!(d.apply_retirement_batch(300,&secret,&grant)?,Some(256));
        assert!(d.apply_retirement_batch(300,&secret,&grant)?.is_none());
        assert_eq!(d.retirement_acknowledgement(&secret)?.unwrap().0,256);
        assert!(d.accept(k,8,1,b"x",&secret,&auth)?.is_some());
        assert_eq!(d.apply_retirement_batch(300,&secret,&grant)?,Some(300));
        assert!(d.accept(k,8,1,b"x",&secret,&auth)?.is_none());
        Ok(())
    }
}

#[cfg(test)]
mod byte_budget_retirement_tests {
    use super::*;
    #[test]
    fn sparse_prefix_budget_and_pending_effect_progress()->Result<()> {
        let dir=tempfile::tempdir().unwrap();let path=dir.path().join("bytes.db");
        let source=[83;32];let dest=[68;32];let secret=[7;32];
        let mut d=Destination::open(&path,source,dest,&secret,8,1024)?;
        assert!(d.enable_sequential_retirement()?);
        let k2="seq:0000000000000000002";let k4="seq:0000000000000000004";
        let a2=crate::receipt::sign_delivery(&secret,&source,&dest,k2,8,1,b"abc");
        let a4=crate::receipt::sign_delivery(&secret,&source,&dest,k4,8,1,b"x");
        assert!(d.accept(k2,8,1,b"abc",&secret,&a2)?.is_some());
        assert!(d.install_fence(k4,8,1,b"x",&secret,&a4)?);
        let grant=crate::receipt::sign_retirement(&secret,&source,&dest,6);
        assert_eq!(d.apply_retirement_batch_with_budget(6,&secret,&grant,41)?,Some(1));
        assert!(d.apply_retirement_batch_with_budget(6,&secret,&grant,41)?.is_none());
        assert_eq!(d.apply_retirement_batch_with_budget(6,&secret,&grant,42)?,Some(3));
        assert!(d.apply_retirement_batch_with_budget(6,&secret,&grant,1024)?.is_none());
        drop(d);
        let mut d=Destination::open(&path,source,dest,&secret,8,1024)?;
        assert_eq!(d.retirement_acknowledgement(&secret)?.unwrap().0,3);
        assert!(d.accept(k2,8,1,b"abc",&secret,&a2)?.is_none());
        assert!(d.accept(k4,8,1,b"x",&secret,&a4)?.is_some());
        assert!(d.apply_retirement_batch_with_budget(6,&secret,&grant,0)?.is_none());
        assert!(d.apply_retirement_batch_with_budget(6,&secret,&grant,1025)?.is_none());
        assert_eq!(d.apply_retirement_batch_with_budget(6,&secret,&grant,40)?,Some(6));
        assert_eq!(d.retirement_acknowledgement(&secret)?.unwrap().0,6);
        assert!(d.accept(k4,8,1,b"x",&secret,&a4)?.is_none());
        assert_eq!(d.apply_retirement_batch_with_budget(6,&secret,&grant,1)?,Some(6));
        Ok(())
    }
}
