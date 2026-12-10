use rusqlite::{params, Connection, OptionalExtension, Result};
use std::path::Path;
use std::time::Duration;

pub struct Inbox(Connection,bool);

mod worker_bridge;
pub use worker_bridge::{WorkerClaim,WorkerAttempt,AttemptState,SubmitFailure,BoundSubmission,NormalGrant,NormalReceipt,NormalDestination};
mod receipt;
mod checkpoint;
pub use checkpoint::{SourceCheckpoint,DestinationCheckpoint};
mod destination;
pub use destination::Destination;
mod writer_completion;
pub use writer_completion::WriterCompletion;
mod writer_authority;
pub use writer_authority::{WriterAuthority,WriterGrant,WriterOp,sign_writer_grant};
mod writer_scoped;
pub use writer_scoped::{ScopedWriterAuthority,sign_scoped_writer_grant,sign_worker_rekey};
mod writer_ticket;
pub use writer_ticket::{TicketWriterAuthority,derive_ticket_key,sign_ticket_writer_grant,sign_ticket_root_rekey};
mod writer_auth;
pub use writer_auth::sign_writer_retirement_ack;
pub use receipt::{sign_destination_receipt,LeaseTokenV2,ReceiptDomainV2,sign_v2,verify_v2};
use receipt::{ReceiptPolicy, verify_receipt};

#[derive(Debug,PartialEq,Eq)]
pub enum ScheduledClaim {
    Normal { key:String, epoch:i64, payload:Vec<u8> },
    DeadLetter { key:String, epoch:i64, fence:i64, payload:Vec<u8> },
}

impl Inbox {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path, None, 65_536, 67_108_864, 1_024, 67_108_864, 1_024, None)
    }

    /// Offline migration only: caller must establish a trusted time floor
    /// at least as large as every observation in the legacy database.
    /// Stop all old coordinators before migration. Do not derive it from a lease deadline.
    pub fn open_with_trusted_floor(path: impl AsRef<Path>, floor: i64) -> Result<Self> {
        if floor < 0 { return Err(rusqlite::Error::InvalidQuery); }
        Self::open_inner(path, Some(floor), 65_536, 67_108_864, 1_024, 67_108_864, 1_024, None)
    }

    /// Immutable persisted capacity includes completed tombstones.
    pub fn open_with_capacity(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, 67_108_864, 1_024, 67_108_864, 1_024, None)
    }

    /// Bound retained UTF-8 key bytes plus payload bytes, including tombstones.
    pub fn open_with_limits(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, max_bytes, 1_024, max_bytes, 1_024, None)
    }

    /// Persist a global limit on simultaneously live dispatch leases. Offline migration only.
    /// This bounds valid leases, not zombie workers or external side effects.
    pub fn open_with_dispatch_limit(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64, max_active: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, max_bytes, max_active, max_bytes, max_active, None)
    }

    fn active_count(tx: &rusqlite::Transaction<'_>, now: i64) -> Result<i64> {
        tx.query_row("SELECT count(*) FROM inbox WHERE done=0 AND deadline>?", [now], |r| r.get(0))
    }

    /// Separate active-payload cap; counts both dispatch kinds under one policy.
    pub fn open_with_dispatch_budgets(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64, max_active: i64, max_active_bytes: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, max_bytes, max_active, max_active_bytes, max_active, None)
    }

    /// Shared normal/DLQ subscription quota. Legacy constructors use the global limit.
    pub fn open_with_subscription_limit(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64, max_active: i64, max_per_subscription: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, max_bytes, max_active, max_bytes, max_per_subscription, None)
    }

    pub fn open_with_subscription_budgets(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64, max_active: i64, max_active_bytes: i64, max_per_subscription: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, max_bytes, max_active, max_active_bytes, max_per_subscription, None)
    }

    fn live_usage(tx: &rusqlite::Transaction<'_>, now:i64) -> Result<(i64,i64)> {
        let normal=Self::active_count(tx,now)?;
        let dlq:i64=tx.query_row("SELECT count(*) FROM inbox WHERE done=2 AND dlq_deadline>?",[now],|r|r.get(0))?;
        let bytes:i64=tx.query_row("SELECT coalesce(sum(length(payload)),0) FROM inbox WHERE (done=0 AND deadline>?) OR (done=2 AND dlq_deadline>?)",params![now,now],|r|r.get(0))?;
        Ok((normal.checked_add(dlq).ok_or(rusqlite::Error::InvalidQuery)?,bytes))
    }

    fn can_dispatch(tx:&rusqlite::Transaction<'_>,key:&str,now:i64) -> Result<bool> {
        let cap:i64=tx.query_row("SELECT max_active FROM dispatch_policy WHERE singleton=1",[],|r|r.get(0))?;
        let byte_cap:i64=tx.query_row("SELECT max_active_bytes FROM dispatch_byte_policy WHERE singleton=1",[],|r|r.get(0))?;
        let (active,used)=Self::live_usage(tx,now)?;
        let incoming:Option<i64>=tx.query_row("SELECT length(payload) FROM inbox WHERE id=?",[key],|r|r.get(0)).optional()?;
        let scoped_cap:i64=tx.query_row("SELECT max_per_subscription FROM subscription_policy WHERE singleton=1",[],|r|r.get(0))?;
        let scoped:i64=tx.query_row("SELECT count(*) FROM inbox WHERE subscription=(SELECT subscription FROM inbox WHERE id=?) AND ((done=0 AND deadline>?) OR (done=2 AND dlq_deadline>?))",params![key,now,now],|r|r.get(0))?;
        Ok(incoming.is_some_and(|n| n>=0 && n<=byte_cap && used>=0 && used<=byte_cap-n && active<cap && scoped<scoped_cap))
    }

    /// Production restore entry point: use the latest independently retained
    /// checkpoint. Passing a valid checkpoint permanently activates the local
    /// open gate. No trusted clock-floor override is accepted on this path.
    pub fn open_checked(path:impl AsRef<Path>,max_rows:i64,max_bytes:i64,max_active:i64,max_active_bytes:i64,max_per_subscription:i64,secret:&[u8;32],minimum:&SourceCheckpoint)->Result<Self>{
        Self::open_inner(path,None,max_rows,max_bytes,max_active,max_active_bytes,max_per_subscription,Some((secret,minimum)))
    }

    fn open_inner(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64, max_active: i64, max_active_bytes:i64, max_per_subscription:i64, checkpoint:Option<(&[u8;32],&SourceCheckpoint)>) -> Result<Self> {
        if max_per_subscription<=0 || max_per_subscription>max_active { return Err(rusqlite::Error::InvalidQuery); }
        if max_active_bytes<=0 || max_active_bytes>max_bytes { return Err(rusqlite::Error::InvalidQuery); }
        if max_active <= 0 { return Err(rusqlite::Error::InvalidQuery); }
        if max_bytes <= 0 { return Err(rusqlite::Error::InvalidQuery); }
        if max_rows <= 0 || floor.is_some_and(|v| v < 0) { return Err(rusqlite::Error::InvalidQuery); }
        let mut db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch("PRAGMA synchronous=FULL;")?;
        let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS inbox (
                id TEXT PRIMARY KEY, payload BLOB NOT NULL,
                epoch INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0, deadline INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS coordinator_clock (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), tick INTEGER NOT NULL CHECK(tick>=0)
            );")?;
        let tick: Option<i64> = tx.query_row("SELECT tick FROM coordinator_clock WHERE singleton=1", [], |r| r.get(0)).optional()?;
        if tick.is_none() {
            let has_rows: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox)", [], |r| r.get(0))?;
            if has_rows && floor.is_none() { return Err(rusqlite::Error::InvalidQuery); }
            tx.execute("INSERT INTO coordinator_clock VALUES (1,?)", [floor.unwrap_or(0)])?;
        } else if let Some(floor) = floor {
            tx.execute("UPDATE coordinator_clock SET tick=max(tick,?) WHERE singleton=1", [floor])?;
        }
        tx.execute_batch("CREATE TABLE IF NOT EXISTS inbox_policy (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), max_rows INTEGER NOT NULL CHECK(max_rows>0)
        );")?;
        tx.execute("INSERT OR IGNORE INTO inbox_policy VALUES (1,?)", [max_rows])?;
        let stored: i64 = tx.query_row("SELECT max_rows FROM inbox_policy WHERE singleton=1", [], |r| r.get(0))?;
        let count: i64 = tx.query_row("SELECT count(*) FROM inbox", [], |r| r.get(0))?;
        if stored != max_rows || count > max_rows { return Err(rusqlite::Error::InvalidQuery); }
        tx.prepare("SELECT id,payload,epoch,done,deadline FROM inbox LIMIT 0")?;
        // Offline schema migration; older coordinators must be stopped first.
        let has_retry: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('inbox') WHERE name='next_eligible')", [], |r| r.get(0))?;
        if !has_retry {
            tx.execute_batch("ALTER TABLE inbox ADD COLUMN next_eligible INTEGER NOT NULL DEFAULT 0 CHECK(next_eligible>=0);")?;
        }
        // Offline migration: independent DLQ dispatcher fence; original delivery epoch is stable.
        let dlq_schema: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('inbox') WHERE name='dlq_fence')", [], |r| r.get(0))?;
        if !dlq_schema {
            tx.execute_batch("ALTER TABLE inbox ADD COLUMN dlq_fence INTEGER NOT NULL DEFAULT 0 CHECK(dlq_fence>=0); ALTER TABLE inbox ADD COLUMN dlq_deadline INTEGER NOT NULL DEFAULT 0 CHECK(dlq_deadline>=0);")?;
        }
        tx.prepare("SELECT dlq_fence,dlq_deadline FROM inbox LIMIT 0")?;
        tx.execute_batch("CREATE INDEX IF NOT EXISTS inbox_dlq_deadline ON inbox(done,dlq_deadline);")?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS inbox_byte_policy (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), max_bytes INTEGER NOT NULL CHECK(max_bytes>0)
        );")?;
        tx.execute("INSERT OR IGNORE INTO inbox_byte_policy VALUES (1,?)", [max_bytes])?;
        let stored_bytes: i64 = tx.query_row("SELECT max_bytes FROM inbox_byte_policy WHERE singleton=1", [], |r| r.get(0))?;
        let used: i64 = tx.query_row("SELECT coalesce(sum(length(CAST(id AS BLOB))+length(payload)),0) FROM inbox", [], |r| r.get(0))?;
        if stored_bytes != max_bytes || used > max_bytes { return Err(rusqlite::Error::InvalidQuery); }
        // Offline migration: validate accounting once at open. Never repair drift silently.
        let usage_exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_usage')", [], |r| r.get(0))?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS inbox_usage (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            rows_used INTEGER NOT NULL CHECK(typeof(rows_used)='integer' AND rows_used>=0),
            bytes_used INTEGER NOT NULL CHECK(typeof(bytes_used)='integer' AND bytes_used>=0)
        );")?;
        if !usage_exists {
            tx.execute("INSERT INTO inbox_usage VALUES (1,?,?)", params![count,used])?;
        }
        let accounted: (i64,i64) = tx.query_row("SELECT rows_used,bytes_used FROM inbox_usage WHERE singleton=1", [], |r| Ok((r.get(0)?,r.get(1)?)))?;
        if accounted != (count,used) { return Err(rusqlite::Error::InvalidQuery); }
        tx.execute_batch("CREATE TABLE IF NOT EXISTS dispatch_policy (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), max_active INTEGER NOT NULL CHECK(typeof(max_active)='integer' AND max_active>0)
        );
        CREATE INDEX IF NOT EXISTS inbox_active_deadline ON inbox(done,deadline);")?;
        tx.execute("INSERT OR IGNORE INTO dispatch_policy VALUES (1,?)", [max_active])?;
        let stored_active: i64 = tx.query_row("SELECT max_active FROM dispatch_policy WHERE singleton=1", [], |r| r.get(0))?;
        let tick: i64 = tx.query_row("SELECT tick FROM coordinator_clock WHERE singleton=1", [], |r| r.get(0))?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS dispatch_byte_policy (singleton INTEGER PRIMARY KEY CHECK(singleton=1), max_active_bytes INTEGER NOT NULL CHECK(typeof(max_active_bytes)='integer' AND max_active_bytes>0));")?;
        tx.execute("INSERT OR IGNORE INTO dispatch_byte_policy VALUES (1,?)",[max_active_bytes])?;
        let stored_active_bytes:i64=tx.query_row("SELECT max_active_bytes FROM dispatch_byte_policy WHERE singleton=1",[],|r|r.get(0))?;
        let impossible:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox WHERE done IN (0,2) AND length(payload)>?)",[max_active_bytes],|r|r.get(0))?;
        if impossible { return Err(rusqlite::Error::InvalidQuery); }
        let (active,active_bytes)=Self::live_usage(&tx,tick)?;
        if stored_active != max_active || stored_active_bytes != max_active_bytes || active>max_active || active_bytes>max_active_bytes {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let has_subscription:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('inbox') WHERE name='subscription')",[],|r|r.get(0))?;
        if !has_subscription {
            tx.execute_batch("ALTER TABLE inbox ADD COLUMN subscription INTEGER NOT NULL DEFAULT 0 CHECK(typeof(subscription)='integer' AND subscription>=0);")?;
        }
        tx.execute_batch("CREATE TABLE IF NOT EXISTS subscription_policy (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), max_per_subscription INTEGER NOT NULL CHECK(typeof(max_per_subscription)='integer' AND max_per_subscription>0)
        );
        CREATE INDEX IF NOT EXISTS inbox_subscription_normal ON inbox(subscription,done,deadline);
        CREATE INDEX IF NOT EXISTS inbox_subscription_dlq ON inbox(subscription,done,dlq_deadline);")?;
        tx.execute("INSERT OR IGNORE INTO subscription_policy VALUES(1,?)",[max_per_subscription])?;
        let stored_scope:i64=tx.query_row("SELECT max_per_subscription FROM subscription_policy WHERE singleton=1",[],|r|r.get(0))?;
        let over_scope:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox WHERE (done=0 AND deadline>?) OR (done=2 AND dlq_deadline>?) GROUP BY subscription HAVING count(*)>?)",params![tick,tick,max_per_subscription],|r|r.get(0))?;
        if stored_scope!=max_per_subscription || over_scope {return Err(rusqlite::Error::InvalidQuery);}
        let scheduler_exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='dispatch_scheduler')",[],|r|r.get(0))?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS dispatch_scheduler (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            cursor TEXT NOT NULL DEFAULT '',
            reserved_id TEXT,
            reserved_kind INTEGER,
            CHECK((reserved_id IS NULL AND reserved_kind IS NULL) OR (reserved_id IS NOT NULL AND reserved_kind IS NOT NULL AND reserved_kind IN (0,2)))
        );")?;
        if !scheduler_exists {tx.execute("INSERT INTO dispatch_scheduler(singleton) VALUES(1)",[])?;}
        let pending=Self::reservation(&tx)?;
        if let Some((key,kind))=pending {
            let valid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox WHERE id=? AND done=? AND ((done=0 AND deadline=0 AND epoch<8 AND next_eligible<=?) OR (done=2 AND dlq_deadline<=? AND dlq_fence<9223372036854775807)))",params![key,kind,tick,tick],|r|r.get(0))?;
            if !valid { return Err(rusqlite::Error::InvalidQuery); }
        }
        let auth_exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='receipt_policy')",[],|r|r.get(0))?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS receipt_policy (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            source BLOB, destination BLOB, key_commitment BLOB,
            CHECK((source IS NULL AND destination IS NULL AND key_commitment IS NULL) OR
            (typeof(source)='blob' AND length(source)=32 AND typeof(destination)='blob' AND length(destination)=32 AND typeof(key_commitment)='blob' AND length(key_commitment)=32))
        );")?;
        if !auth_exists {tx.execute("INSERT INTO receipt_policy(singleton) VALUES(1)",[])?;}
        Self::receipt_policy(&tx)?;
        let seq_exists:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='sequence_policy')",[],|r|r.get(0))?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS sequence_policy(singleton INTEGER PRIMARY KEY CHECK(singleton=1),enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),high INTEGER NOT NULL CHECK(typeof(high)='integer' AND high>=0),CHECK(enabled=1 OR high=0));")?;
        if !seq_exists {tx.execute("INSERT INTO sequence_policy VALUES(1,0,0)",[])?;}
        let has_floor:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('sequence_policy') WHERE name='retired')",[],|r|r.get(0))?;
        if !has_floor {tx.execute_batch("ALTER TABLE sequence_policy ADD COLUMN retired INTEGER NOT NULL DEFAULT 0 CHECK(typeof(retired)='integer' AND retired>=0 AND retired<=high);")?;}
        let (enabled,high)=Self::sequence_state(&tx)?;
        let retired=Self::retired(&tx)?;
        let has_ack:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('sequence_policy') WHERE name='acknowledged')",[],|r|r.get(0))?;
        if !has_ack {tx.execute_batch("ALTER TABLE sequence_policy ADD COLUMN acknowledged INTEGER NOT NULL DEFAULT 0 CHECK(typeof(acknowledged)='integer' AND acknowledged>=0 AND acknowledged<=retired);")?;}
        Self::acknowledged(&tx)?;
        if enabled {
            let bad:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox WHERE id!=printf('seq:%019lld',CAST(substr(id,5) AS INTEGER)) OR CAST(substr(id,5) AS INTEGER)<=0 OR CAST(substr(id,5) AS INTEGER)>?)",[high],|r|r.get(0))?;
            let old:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox WHERE id<=?)",[format!("seq:{retired:019}")],|r|r.get(0))?;
            if bad || old || count!=high-retired || Self::receipt_policy(&tx)?.is_none() {return Err(rusqlite::Error::InvalidQuery);}
        }
        let evidence=match checkpoint {
            None=>None,
            Some((secret,minimum))=>{
                let Some(policy)=Self::receipt_policy(&tx)? else{return Err(rusqlite::Error::InvalidQuery);};
                let Some(current)=Self::checkpoint_state(&tx)? else{return Err(rusqlite::Error::InvalidQuery);};
                Some(minimum.accepts(&policy,secret,current))
            }
        };
        checkpoint::enforce_open_gate(&tx,evidence)?;
        worker_bridge::install_binding_schema(&tx)?;
        tx.commit()?;
        Ok(Self(db,evidence.is_some()))
    }

    /// True only after durable admission; false indicates identity collision or capacity exhaustion.
    pub fn admit(&mut self, key: &str, payload: &[u8]) -> Result<bool> {
        self.admit_in_subscription(key,payload,0)
    }

    fn sequence_state(tx:&rusqlite::Transaction<'_>)->Result<(bool,i64)> {
        let (enabled,high):(i64,i64)=tx.query_row("SELECT enabled,high FROM sequence_policy WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?)))?;
        if !(0..=1).contains(&enabled) || high<0 || (enabled==0 && high!=0) {return Err(rusqlite::Error::InvalidQuery);}
        Ok((enabled==1,high))
    }

    fn retired(tx:&rusqlite::Transaction<'_>)->Result<i64>{
        let floor:i64=tx.query_row("SELECT retired FROM sequence_policy WHERE singleton=1",[],|r|r.get(0))?;
        let (enabled,high)=Self::sequence_state(tx)?;
        if floor<0 || floor>high || (!enabled&&floor!=0) {return Err(rusqlite::Error::InvalidQuery);}
        Ok(floor)
    }

    fn acknowledged(tx:&rusqlite::Transaction<'_>)->Result<i64>{
        let floor:i64=tx.query_row("SELECT acknowledged FROM sequence_policy WHERE singleton=1",[],|r|r.get(0))?;
        if floor<0 || floor>Self::retired(tx)? {return Err(rusqlite::Error::InvalidQuery);}
        Ok(floor)
    }

    /// Durable acknowledgement of the destination's applied retirement floor.
    /// Acknowledgements may be replayed, but never advance beyond local retirement.
    pub fn acknowledge_retirement(&mut self,through:i64,secret:&[u8;32],tag:&[u8;32])->Result<bool>{
        if through<=0 {return Ok(false);}
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let Some(policy)=Self::receipt_policy(&tx)? else {return Ok(false);};
        if !Self::sequence_state(&tx)?.0 || !policy.matches_key(secret) || !receipt::verify_retirement_ack(secret,&policy.source,&policy.destination,through,tag){return Ok(false);}
        let old=Self::acknowledged(&tx)?;
        if through>Self::retired(&tx)? {return Ok(false);}
        if through>old && tx.execute("UPDATE sequence_policy SET acknowledged=? WHERE singleton=1 AND enabled=1 AND acknowledged<=? AND retired>=?",params![through,through,through])?!=1 {return Err(rusqlite::Error::InvalidQuery);}
        tx.commit()?;Ok(true)
    }

    fn checkpoint_state(tx:&rusqlite::Transaction<'_>)->Result<Option<[i64;4]>>{
        let (enabled,high)=Self::sequence_state(tx)?;
        if !enabled{return Ok(None);}
        let tick:i64=tx.query_row("SELECT tick FROM coordinator_clock WHERE singleton=1",[],|r|r.get(0))?;
        Ok(Some([high,Self::retired(tx)?,Self::acknowledged(tx)?,tick]))
    }

    /// Export a signed lower-bound snapshot for an independent trusted store.
    /// The operator must persist the latest checkpoint outside the backup domain.
    pub fn source_checkpoint(&mut self,secret:&[u8;32])->Result<Option<SourceCheckpoint>>{
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let Some(policy)=Self::receipt_policy(&tx)? else{return Ok(None);};
        if !policy.matches_key(secret){return Ok(None);}
        let Some(values)=Self::checkpoint_state(&tx)? else{return Ok(None);};
        tx.commit()?;
        Ok(SourceCheckpoint::sign(&policy,secret,values))
    }

    /// Restore validation only. Quiesce all workers and verify the independently
    /// retained latest checkpoint before enabling any dispatch or admission.
    pub fn validate_source_checkpoint(&mut self,secret:&[u8;32],minimum:&SourceCheckpoint)->Result<bool>{
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let Some(policy)=Self::receipt_policy(&tx)? else{return Ok(false);};
        let Some(current)=Self::checkpoint_state(&tx)? else{return Ok(false);};
        let ok=minimum.accepts(&policy,secret,current);
        tx.commit()?;Ok(ok)
    }

    /// (admitted, source retired, destination acknowledged).
    pub fn retirement_progress(&mut self)->Result<Option<(i64,i64,i64)>>{
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let (enabled,high)=Self::sequence_state(&tx)?;
        if !enabled{return Ok(None);}
        let result=(high,Self::retired(&tx)?,Self::acknowledged(&tx)?);
        tx.commit()?;Ok(Some(result))
    }

    /// Retire an explicitly requested terminal prefix, at most 256 identities.
    /// Call only with a dedicated sequential destination configured before use.
    /// At most 256 identities may be retired ahead of destination acknowledgement.
    /// Terminal payloads are discarded. A cumulative grant can be regenerated
    /// after a lost response. Trusted operator must authorize retention deletion.
    pub fn retire_prefix(&mut self,through:i64,secret:&[u8;32])->Result<Option<[u8;32]>>{
        if through<=0 {return Ok(None);}
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let (enabled,high)=Self::sequence_state(&tx)?;
        let Some(policy)=Self::receipt_policy(&tx)? else {return Ok(None);};
        if !enabled || !policy.matches_key(secret) {return Ok(None);}
        let floor=Self::retired(&tx)?;
        if through<floor || through>high || through-floor>256 {return Ok(None);}
        if through>floor {
            // Acknowledgements remain usable even if an older database has excess lag.
            // Reissuing the current grant is never blocked by this window.
            Self::acknowledged(&tx)?;
            let fits:bool=tx.query_row("SELECT ?-acknowledged<=256 FROM sequence_policy WHERE singleton=1 AND enabled=1",[through],|r|r.get(0))?;
            if !fits {return Ok(None);}
            let end=format!("seq:{through:019}");
            let (rows,bytes,unfinished):(i64,i64,i64)=tx.query_row("SELECT count(*),coalesce(sum(length(CAST(id AS BLOB))+length(payload)),0),coalesce(sum(CASE WHEN done IN (1,3) THEN 0 ELSE 1 END),0) FROM inbox WHERE id<=?",[&end],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
            if rows!=through-floor || unfinished!=0 {return Ok(None);}
            if Self::reservation(&tx)?.is_some_and(|(k,_)|k<=end) {return Err(rusqlite::Error::InvalidQuery);}
            if tx.execute("UPDATE inbox_usage SET rows_used=rows_used-?,bytes_used=bytes_used-? WHERE singleton=1 AND rows_used>=? AND bytes_used>=?",params![rows,bytes,rows,bytes])?!=1 {return Err(rusqlite::Error::InvalidQuery);}
            if tx.execute("DELETE FROM inbox WHERE id<=? AND done IN (1,3)",[&end])?!=usize::try_from(rows).map_err(|_|rusqlite::Error::InvalidQuery)? {return Err(rusqlite::Error::InvalidQuery);}
            if tx.execute("UPDATE sequence_policy SET retired=? WHERE singleton=1 AND enabled=1 AND retired=? AND high>=?",params![through,floor,through])?!=1 {return Err(rusqlite::Error::InvalidQuery);}
        }
        tx.commit()?;
        Ok(Some(receipt::sign_retirement(secret,&policy.source,&policy.destination,through)))
    }

    /// Offline opt-in, only on an empty authenticated inbox. No disable API.
    /// Source adapter must provide a stable contiguous sequence on retries.
    pub fn enable_sequential_admission(&mut self)->Result<bool> {
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if Self::receipt_policy(&tx)?.is_none() {return Ok(false);}
        if Self::sequence_state(&tx)?.0 {tx.commit()?;return Ok(true);}
        let ok=tx.execute("UPDATE sequence_policy SET enabled=1 WHERE singleton=1 AND enabled=0 AND high=0 AND NOT EXISTS(SELECT 1 FROM inbox)",[])?==1;
        tx.commit()?;
        Ok(ok)
    }

    /// Canonical key is the global sequence, independent of subscription.
    /// A new sequence must be exactly high+1; retry of a retained sequence
    /// must match both payload and subscription. No deletion yet.
    pub fn admit_sequenced(&mut self,sequence:i64,payload:&[u8],subscription:i64)->Result<bool> {
        if sequence<=0 {return Ok(false);}
        self.admit_inner(&format!("seq:{sequence:019}"),payload,subscription,Some(sequence))
    }

    /// Caller must authenticate and bind the subscription before admission.
    pub fn admit_in_subscription(&mut self, key: &str, payload: &[u8], subscription:i64) -> Result<bool> {
        self.admit_inner(key,payload,subscription,None)
    }

    fn admit_inner(&mut self,key:&str,payload:&[u8],subscription:i64,sequence:Option<i64>)->Result<bool>{
        if subscription<0 {return Ok(false);}
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let (enabled,high)=Self::sequence_state(&tx)?;
        if enabled!=sequence.is_some() {return Ok(false);}
        if sequence.is_some_and(|n|n<=0) {return Ok(false);}
        if enabled && sequence.unwrap_or(0)<=Self::retired(&tx)? {return Ok(false);}
        if sequence.is_some_and(|n|n<=0 || (n>high && high.checked_add(1)!=Some(n))) {return Ok(false);}
        let incoming = key.len().checked_add(payload.len()).and_then(|n| i64::try_from(n).ok());
        let Some(incoming) = incoming else { return Ok(false); };
        let limit: i64 = tx.query_row("SELECT max_bytes FROM inbox_byte_policy WHERE singleton=1", [], |r| r.get(0))?;
        if incoming > limit { return Ok(false); }
        let existing: Option<bool> = tx.query_row("SELECT payload=? FROM inbox WHERE id=?", params![payload,key], |r| r.get(0)).optional()?;
        if let Some(same) = existing {
            let stored:i64=tx.query_row("SELECT subscription FROM inbox WHERE id=?",[key],|r|r.get(0))?;
            tx.commit()?;
            return Ok(same && stored==subscription);
        }
        if sequence.is_some_and(|n|n<=high) {return Err(rusqlite::Error::InvalidQuery);}
        // New messages must be dispatchable under the immutable active byte policy.
        let dispatch_cap:i64=tx.query_row("SELECT max_active_bytes FROM dispatch_byte_policy WHERE singleton=1",[],|r|r.get(0))?;
        if i64::try_from(payload.len()).map_or(true,|n|n>dispatch_cap) { return Ok(false); }
        // Reserve exactly once, in the same immediate transaction as insertion.
        if tx.execute("UPDATE inbox_usage SET rows_used=rows_used+1, bytes_used=bytes_used+? WHERE singleton=1 AND rows_used < (SELECT max_rows FROM inbox_policy WHERE singleton=1) AND bytes_used <= (SELECT max_bytes FROM inbox_byte_policy WHERE singleton=1)-?", params![incoming,incoming])? != 1 { return Ok(false); }
        tx.execute("INSERT INTO inbox(id,payload) VALUES (?,?)", params![key,payload])?;
        tx.execute("UPDATE inbox SET subscription=? WHERE id=?",params![subscription,key])?;
        if sequence.is_some() && tx.execute("UPDATE sequence_policy SET high=high+1 WHERE singleton=1 AND enabled=1 AND high<9223372036854775807 AND high=?",[high])?!=1 {return Err(rusqlite::Error::InvalidQuery);}
        tx.commit()?;
        Ok(true)
    }

    fn issue_normal(tx:&rusqlite::Transaction<'_>,key:&str,now:i64,deadline:i64)->Result<Option<(i64,Vec<u8>)>> {
        tx.query_row("UPDATE inbox SET epoch=epoch+1, deadline=? WHERE id=? AND done=0 AND deadline<=? AND next_eligible<=? AND epoch<8 RETURNING epoch,payload",params![deadline,key,now,now],|r|Ok((r.get(0)?,r.get(1)?))).optional()
    }

    fn issue_dlq(tx:&rusqlite::Transaction<'_>,key:&str,now:i64,deadline:i64)->Result<Option<(i64,i64,Vec<u8>)>> {
        tx.query_row("UPDATE inbox SET dlq_fence=dlq_fence+1,dlq_deadline=? WHERE id=? AND done=2 AND dlq_deadline<=? AND dlq_fence<9223372036854775807 RETURNING epoch,dlq_fence,payload",params![deadline,key,now],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()
    }

    fn reservation(tx:&rusqlite::Transaction<'_>) -> Result<Option<(String,i64)>> {
        let pair:(Option<String>,Option<i64>)=tx.query_row("SELECT reserved_id,reserved_kind FROM dispatch_scheduler WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?)))?;
        match pair { (None,None)=>Ok(None), (Some(k),Some(kind @ (0|2)))=>Ok(Some((k,kind))), _=>Err(rusqlite::Error::InvalidQuery) }
    }

    /// Strict round-robin by durable message key. Reserve even when count or bytes
    /// are exhausted, and retain that reservation until its claim commits.
    /// Both targeted APIs must respect it; no new lease extensions during drain.
    pub fn claim_scheduled(&mut self,now:i64,ttl:i64)->Result<Option<ScheduledClaim>> {
        let Some(deadline)=now.checked_add(ttl).filter(|_|now>=0&&ttl>0) else {return Ok(None);};
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx,now)? {return Ok(None);}
        let chosen=match Self::reservation(&tx)? {
            Some(pair)=>Some(pair),
            None=>{
                let cursor:String=tx.query_row("SELECT cursor FROM dispatch_scheduler WHERE singleton=1",[],|r|r.get(0))?;
                let pair:Option<(String,i64)>=tx.query_row("SELECT id,done FROM inbox WHERE (done=0 AND deadline=0 AND next_eligible<=? AND epoch<8) OR (done=2 AND dlq_deadline<=? AND dlq_fence<9223372036854775807) ORDER BY CASE WHEN id>? THEN 0 ELSE 1 END,id LIMIT 1",params![now,now,cursor],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                if let Some((ref k,kind))=pair {
                    if tx.execute("UPDATE dispatch_scheduler SET reserved_id=?,reserved_kind=? WHERE singleton=1 AND reserved_id IS NULL",params![k,kind])?!=1 {return Err(rusqlite::Error::InvalidQuery);}
                }
                pair
            }
        };
        let Some((key,kind))=chosen else {tx.commit()?;return Ok(None);};
        if !Self::can_dispatch(&tx,&key,now)? {tx.commit()?;return Ok(None);}
        let result=if kind==0 {
            let (epoch,payload)=Self::issue_normal(&tx,&key,now,deadline)?.ok_or(rusqlite::Error::InvalidQuery)?;
            ScheduledClaim::Normal{key:key.clone(),epoch,payload}
        } else {
            let (epoch,fence,payload)=Self::issue_dlq(&tx,&key,now,deadline)?.ok_or(rusqlite::Error::InvalidQuery)?;
            ScheduledClaim::DeadLetter{key:key.clone(),epoch,fence,payload}
        };
        if tx.execute("UPDATE dispatch_scheduler SET cursor=?,reserved_id=NULL,reserved_kind=NULL WHERE singleton=1 AND reserved_id=? AND reserved_kind=?",params![key,key,kind])?!=1 {return Err(rusqlite::Error::InvalidQuery);}
        tx.commit()?;
        Ok(Some(result))
    }

    // Serialize clock observations with lease changes, including across reopen.
    fn observe(tx: &rusqlite::Transaction<'_>, now: i64) -> Result<bool> {
        Ok(tx.execute("UPDATE coordinator_clock SET tick=? WHERE singleton=1 AND tick<=?", params![now,now])? == 1)
    }

    /// now is trusted coordinator time in milliseconds; regressing observations fail closed.
    pub fn claim(&mut self, key: &str, now: i64, ttl: i64) -> Result<Option<(i64, Vec<u8>)>> {
        self.claim_inner(key, now, ttl, false)
    }

    /// Recovery-aware dispatch. An expired lease must first be settled by the
    /// bounded sweep; do not mix with legacy immediate-reclaim claim() callers.
    pub fn claim_recovered(&mut self, key: &str, now: i64, ttl: i64) -> Result<Option<(i64, Vec<u8>)>> {
        self.claim_inner(key, now, ttl, true)
    }

    fn claim_inner(&mut self, key: &str, now: i64, ttl: i64, require_recovery: bool) -> Result<Option<(i64, Vec<u8>)>> {
        let Some(deadline) = now.checked_add(ttl).filter(|_| now >= 0 && ttl > 0) else { return Ok(None); };
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx, now)? { return Ok(None); }
        if Self::reservation(&tx)?.is_some() {tx.commit()?;return Ok(None);}
        if require_recovery && tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox WHERE id=? AND done=0 AND deadline>0)", [key], |r| r.get::<_,bool>(0))? {
            tx.commit()?;
            return Ok(None);
        }
        if !Self::can_dispatch(&tx,key,now)? {
            // Valid time observations persist even when capacity rejects admission.
            tx.commit()?;
            return Ok(None);
        }
        let row = Self::issue_normal(&tx,key,now,deadline)?;
        tx.commit()?;
        Ok(row)
    }

    /// Extend only a live lease held by the current epoch; never shorten or resurrect it.
    pub fn renew(&mut self, key: &str, epoch: i64, now: i64, ttl: i64) -> Result<bool> {
        if epoch <= 0 { return Ok(false); }
        let Some(deadline) = now.checked_add(ttl).filter(|_| now >= 0 && ttl > 0) else { return Ok(false); };
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx, now)? { return Ok(false); }
        if Self::reservation(&tx)?.is_some() {tx.commit()?;return Ok(false);}
        let n = tx.execute("UPDATE inbox SET deadline=? WHERE id=? AND epoch=? AND done=0 AND deadline>? AND deadline<?", params![deadline,key,epoch,now,deadline])?;
        tx.commit()?;
        Ok(n == 1)
    }

    pub fn complete(&mut self, key: &str, epoch: i64, now: i64) -> Result<bool> {
        if epoch <= 0 || now < 0 { return Ok(false); }
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx, now)? { return Ok(false); }
        let n = tx.execute("UPDATE inbox SET done=1 WHERE id=? AND epoch=? AND done=0 AND deadline>? AND worker_binding_epoch=0", params![key,epoch,now])?;
        tx.commit()?;
        Ok(n == 1)
    }

    /// Fail a live attempt and persist its next eligible time. Epoch is also the
    /// attempt count. At eight attempts the retained row becomes a DLQ outbox item.
    pub fn fail(&mut self, key: &str, epoch: i64, now: i64, delay: i64) -> Result<bool> {
        if epoch <= 0 { return Ok(false); }
        let Some(next) = now.checked_add(delay).filter(|_| now >= 0 && delay > 0) else { return Ok(false); };
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx, now)? { return Ok(false); }
        let n = tx.execute("UPDATE inbox SET deadline=0,next_eligible=?,done=CASE WHEN epoch>=8 THEN 2 ELSE 0 END WHERE id=? AND epoch=? AND done=0 AND deadline>? AND worker_binding_epoch<epoch", params![next,key,epoch,now])?;
        tx.commit()?;
        Ok(n == 1)
    }

    /// Settle at most 256 expired leases per transaction, oldest deadline first.
    /// Nonterminal retry delay is 1, 2, 4, 8, 16, 32 or 64 seconds from expiry.
    /// Saturate signed i64 arithmetic instead of overflowing. Terminal attempts
    /// become pending DLQ intents. Returns None for invalid/regressing inputs.
    pub fn recover_expired_batch(&mut self, now: i64, limit: i64) -> Result<Option<usize>> {
        if now < 0 || !(1..=256).contains(&limit) { return Ok(None); }
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx, now)? { return Ok(None); }
        let n = tx.execute("UPDATE inbox SET next_eligible=CASE WHEN epoch>=8 THEN 0 WHEN deadline>9223372036854775807-(1000 << (epoch-1)) THEN 9223372036854775807 ELSE deadline+(1000 << (epoch-1)) END, done=CASE WHEN epoch>=8 THEN 2 ELSE 0 END, deadline=0 WHERE id IN (SELECT id FROM inbox WHERE done=0 AND epoch>0 AND deadline>0 AND deadline<=? ORDER BY deadline,id LIMIT ?)", params![now,limit])?;
        tx.commit()?;
        Ok(Some(n))
    }

    /// Settle exhausted leases after expiration; a coordinator must sweep these.
    /// Lower-attempt expired leases retain the original immediate-reclaim behavior.
    pub fn settle_exhausted(&mut self, key: &str, now: i64) -> Result<bool> {
        if now < 0 { return Ok(false); }
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx, now)? { return Ok(false); }
        let n = tx.execute("UPDATE inbox SET done=2,deadline=0 WHERE id=? AND done=0 AND epoch>=8 AND deadline<=?", params![key,now])?;
        tx.commit()?;
        Ok(n == 1)
    }

    /// A pending dead-letter row is itself the durable outbox; no copied payload.
    /// Concurrent readers may send duplicates: destination must deduplicate.
    pub fn pending_dead_letter(&self, key: &str) -> Result<Option<(i64, Vec<u8>)>> {
        // One read snapshot: the gate check and payload read linearize together.
        let tx=self.0.unchecked_transaction()?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let row=tx.query_row("SELECT epoch,payload FROM inbox WHERE id=? AND done=2", [key], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        tx.commit()?;
        Ok(row)
    }

    fn receipt_policy(tx:&rusqlite::Transaction<'_>)->Result<Option<ReceiptPolicy>> {
        let (source,destination,commitment):(Option<Vec<u8>>,Option<Vec<u8>>,Option<Vec<u8>>)=tx.query_row(
            "SELECT source,destination,key_commitment FROM receipt_policy WHERE singleton=1",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        match (source,destination,commitment) {
            (None,None,None)=>Ok(None),
            (Some(s),Some(d),Some(c))=>Ok(Some(ReceiptPolicy{
                source:s.try_into().map_err(|_|rusqlite::Error::InvalidQuery)?,
                destination:d.try_into().map_err(|_|rusqlite::Error::InvalidQuery)?,
                commitment:c.try_into().map_err(|_|rusqlite::Error::InvalidQuery)?,
            })),
            _=>Err(rusqlite::Error::InvalidQuery),
        }
    }

    /// Trusted offline configuration. Use independent random 32-byte IDs and key.
    /// Irreversible with this API; only a commitment to the key is stored.
    pub fn require_authenticated_receipts(&mut self,source:[u8;32],destination:[u8;32],secret:&[u8;32])->Result<bool>{
        if source==destination || source==[0;32] || destination==[0;32] {return Ok(false);}
        let policy=ReceiptPolicy::new(source,destination,secret);
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let ok=match Self::receipt_policy(&tx)? {
            Some(existing)=>existing==policy,
            None=>tx.execute("UPDATE receipt_policy SET source=?,destination=?,key_commitment=? WHERE singleton=1 AND source IS NULL",params![&source[..],&destination[..],&policy.commitment[..]])?==1,
        };
        tx.commit()?;
        Ok(ok)
    }

    /// Authorize an immutable payload for a current live DLQ lease. The destination
    /// may accept a delayed authorized request; source confirmation still requires
    /// a current live fence. Use an independent destination database.
    pub fn authorize_dead_letter(&mut self,key:&str,epoch:i64,fence:i64,now:i64,secret:&[u8;32])->Result<Option<(Vec<u8>,[u8;32])>> {
        if epoch<=0 || fence<=0 || now<0 {return Ok(None);}
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let Some(policy)=Self::receipt_policy(&tx)? else {return Ok(None);};
        if !policy.matches_key(secret) {return Ok(None);}
        if !Self::observe(&tx,now)? {return Ok(None);}
        let payload:Option<Vec<u8>>=tx.query_row("SELECT payload FROM inbox WHERE id=? AND epoch=? AND done=2 AND dlq_fence=? AND dlq_deadline>?",params![key,epoch,fence,now],|r|r.get(0)).optional()?;
        let answer=payload.map(|p| {let tag=receipt::sign_delivery(secret,&policy.source,&policy.destination,key,epoch,fence,&p);(p,tag)});
        tx.commit()?;
        Ok(answer)
    }

    /// Authenticate the destination's durable acceptance for exactly this lease.
    /// A trusted destination must sign only after committing its deduplication/effect transaction.
    pub fn confirm_authenticated_dead_letter(&mut self,key:&str,epoch:i64,fence:i64,now:i64,secret:&[u8;32],tag:&[u8;32])->Result<bool>{
        if epoch<=0 || fence<=0 || now<0 {return Ok(false);}
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        let Some(policy)=Self::receipt_policy(&tx)? else {return Ok(false);};
        if !policy.matches_key(secret) {return Ok(false);}
        let payload:Option<Vec<u8>>=tx.query_row("SELECT payload FROM inbox WHERE id=? AND epoch=? AND done=2 AND dlq_fence=? AND dlq_deadline>?",params![key,epoch,fence,now],|r|r.get(0)).optional()?;
        let Some(payload)=payload else {return Ok(false);};
        if !verify_receipt(secret,&policy.source,&policy.destination,key,epoch,fence,&payload,tag) {return Ok(false);}
        if !Self::observe(&tx,now)? {return Ok(false);}
        let ok=Self::finish_dlq(&tx,key,epoch,fence,now)?;
        tx.commit()?;
        Ok(ok)
    }

    fn finish_dlq(tx:&rusqlite::Transaction<'_>,key:&str,epoch:i64,fence:i64,now:i64)->Result<bool>{
        Ok(tx.execute("UPDATE inbox SET done=3,dlq_deadline=0 WHERE id=? AND epoch=? AND done=2 AND dlq_fence=? AND dlq_deadline>?",params![key,epoch,fence,now])?==1)
    }

    /// Call only after the destination durably accepts the dead-letter record.
    /// Retain the original tombstone and usage charge.
    pub fn confirm_dead_letter(&mut self, key: &str, epoch: i64) -> Result<bool> {
        if epoch <= 0 { return Ok(false); }
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if Self::receipt_policy(&tx)?.is_some() {return Ok(false);}
        // A reserved pending intent cannot disappear through the legacy API.
        if Self::reservation(&tx)?.is_some_and(|(k,kind)|k==key&&kind==2) {return Ok(false);}
        // Once leased dispatch has started, legacy confirmation cannot bypass its fence.
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox WHERE id=? AND dlq_fence>0)", [key], |r| r.get::<_,bool>(0))? { return Ok(false); }
        let n = tx.execute("UPDATE inbox SET done=3 WHERE id=? AND epoch=? AND done=2", params![key,epoch])?;
        tx.commit()?;
        Ok(n == 1)
    }

    /// Claim a pending dead-letter intent with a separate dispatcher fence.
    /// Normal and DLQ dispatch share the same count and active-payload budget.
    pub fn claim_dead_letter(&mut self, key: &str, now: i64, ttl: i64) -> Result<Option<(i64,i64,Vec<u8>)>> {
        let Some(deadline) = now.checked_add(ttl).filter(|_| now>=0 && ttl>0) else { return Ok(None); };
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx,now)? { return Ok(None); }
        if Self::reservation(&tx)?.is_some() {tx.commit()?;return Ok(None);}
        if !Self::can_dispatch(&tx,key,now)? { tx.commit()?; return Ok(None); }
        let row=Self::issue_dlq(&tx,key,now,deadline)?;
        tx.commit()?;
        Ok(row)
    }

    /// Trusted adapter only: call after durable destination acceptance.
    /// Fences local completion; destination must independently deduplicate (key,epoch).
    pub fn confirm_leased_dead_letter(&mut self,key:&str,epoch:i64,fence:i64,now:i64)->Result<bool>{
        if epoch<=0 || fence<=0 || now<0 { return Ok(false); }
        let tx=self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        checkpoint::guard_live_handle(&tx,self.1)?;
        if !Self::observe(&tx,now)? { return Ok(false); }
        if Self::receipt_policy(&tx)?.is_some() {return Ok(false);}
        let ok=Self::finish_dlq(&tx,key,epoch,fence,now)?;
        tx.commit()?;
        Ok(ok)
    }
}
