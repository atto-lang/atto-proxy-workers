use rusqlite::{params, Connection, OptionalExtension, Result};
use std::path::Path;
use std::time::Duration;

pub struct Inbox(Connection);

impl Inbox {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path, None, 65_536, 67_108_864, 1_024, 1_024)
    }

    /// Offline migration only: caller must establish a trusted time floor
    /// at least as large as every observation in the legacy database.
    /// Stop all old coordinators before migration. Do not derive it from a lease deadline.
    pub fn open_with_trusted_floor(path: impl AsRef<Path>, floor: i64) -> Result<Self> {
        if floor < 0 { return Err(rusqlite::Error::InvalidQuery); }
        Self::open_inner(path, Some(floor), 65_536, 67_108_864, 1_024, 1_024)
    }

    /// Immutable persisted capacity includes completed tombstones.
    pub fn open_with_capacity(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, 67_108_864, 1_024, 1_024)
    }

    /// Bound retained UTF-8 key bytes plus payload bytes, including tombstones.
    pub fn open_with_limits(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, max_bytes, 1_024, 1_024)
    }

    /// Persist a global limit on simultaneously live dispatch leases. Offline migration only.
    /// This bounds valid leases, not zombie workers or external side effects.
    pub fn open_with_dispatch_limit(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64, max_active: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, max_bytes, max_active, max_active)
    }

    /// Uniform per-subscription cap in addition to the global cap.
    /// Subscription 0 is reserved for legacy admission. IDs are assigned by a trusted host.
    pub fn open_with_subscription_limit(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64, max_active: i64, max_per_subscription: i64) -> Result<Self> {
        Self::open_inner(path, floor, max_rows, max_bytes, max_active, max_per_subscription)
    }

    fn active_count(tx: &rusqlite::Transaction<'_>, now: i64) -> Result<i64> {
        tx.query_row("SELECT count(*) FROM inbox WHERE done=0 AND deadline>?", [now], |r| r.get(0))
    }

    fn open_inner(path: impl AsRef<Path>, floor: Option<i64>, max_rows: i64, max_bytes: i64, max_active: i64, max_per_subscription: i64) -> Result<Self> {
        if max_per_subscription <= 0 || max_per_subscription > max_active { return Err(rusqlite::Error::InvalidQuery); }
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
        if stored_active != max_active || Self::active_count(&tx, tick)? > max_active {
            return Err(rusqlite::Error::InvalidQuery);
        }
        // Offline migration: old rows belong to the reserved subscription 0.
        let has_subscription: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('inbox') WHERE name='subscription')", [], |r| r.get(0))?;
        if !has_subscription {
            tx.execute_batch("ALTER TABLE inbox ADD COLUMN subscription INTEGER NOT NULL DEFAULT 0 CHECK(typeof(subscription)='integer' AND subscription>=0);")?;
        }
        tx.execute_batch("CREATE TABLE IF NOT EXISTS subscription_policy (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), max_per_subscription INTEGER NOT NULL CHECK(typeof(max_per_subscription)='integer' AND max_per_subscription>0)
        );
        CREATE INDEX IF NOT EXISTS inbox_subscription_active ON inbox(subscription,done,deadline);")?;
        tx.execute("INSERT OR IGNORE INTO subscription_policy VALUES (1,?)", [max_per_subscription])?;
        let stored_subscription: i64 = tx.query_row("SELECT max_per_subscription FROM subscription_policy WHERE singleton=1", [], |r| r.get(0))?;
        let over_limit: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM inbox WHERE done=0 AND deadline>? GROUP BY subscription HAVING count(*)>?)", params![tick,max_per_subscription], |r| r.get(0))?;
        if stored_subscription != max_per_subscription || over_limit { return Err(rusqlite::Error::InvalidQuery); }
        tx.commit()?;
        Ok(Self(db))
    }

    /// True only after durable admission; false indicates identity collision or capacity exhaustion.
    pub fn admit(&mut self, key: &str, payload: &[u8]) -> Result<bool> {
        self.admit_in_subscription(key,payload,0)
    }

    /// Admission identity is globally unique and permanently bound to its subscription.
    /// A caller cannot reassign a duplicate key to evade a quota.
    pub fn admit_in_subscription(&mut self, key: &str, payload: &[u8], subscription: i64) -> Result<bool> {
        if subscription < 0 { return Ok(false); }
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let incoming = key.len().checked_add(payload.len()).and_then(|n| i64::try_from(n).ok());
        let Some(incoming) = incoming else { return Ok(false); };
        let limit: i64 = tx.query_row("SELECT max_bytes FROM inbox_byte_policy WHERE singleton=1", [], |r| r.get(0))?;
        if incoming > limit { return Ok(false); }
        let existing: Option<bool> = tx.query_row("SELECT payload=? FROM inbox WHERE id=?", params![payload,key], |r| r.get(0)).optional()?;
        if let Some(same) = existing {
            let stored: i64 = tx.query_row("SELECT subscription FROM inbox WHERE id=?", [key], |r| r.get(0))?;
            tx.commit()?;
            return Ok(same && stored == subscription);
        }
        // Reserve exactly once, in the same immediate transaction as insertion.
        if tx.execute("UPDATE inbox_usage SET rows_used=rows_used+1, bytes_used=bytes_used+? WHERE singleton=1 AND rows_used < (SELECT max_rows FROM inbox_policy WHERE singleton=1) AND bytes_used <= (SELECT max_bytes FROM inbox_byte_policy WHERE singleton=1)-?", params![incoming,incoming])? != 1 { return Ok(false); }
        tx.execute("INSERT INTO inbox(id,payload) VALUES (?,?)", params![key,payload])?;
        tx.execute("UPDATE inbox SET subscription=? WHERE id=?", params![subscription,key])?;
        tx.commit()?;
        Ok(true)
    }

    // Serialize clock observations with lease changes, including across reopen.
    fn observe(tx: &rusqlite::Transaction<'_>, now: i64) -> Result<bool> {
        Ok(tx.execute("UPDATE coordinator_clock SET tick=? WHERE singleton=1 AND tick<=?", params![now,now])? == 1)
    }

    /// now is trusted coordinator time in milliseconds; regressing observations fail closed.
    pub fn claim(&mut self, key: &str, now: i64, ttl: i64) -> Result<Option<(i64, Vec<u8>)>> {
        let Some(deadline) = now.checked_add(ttl).filter(|_| now >= 0 && ttl > 0) else { return Ok(None); };
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if !Self::observe(&tx, now)? { return Ok(None); }
        let max_active: i64 = tx.query_row("SELECT max_active FROM dispatch_policy WHERE singleton=1", [], |r| r.get(0))?;
        if Self::active_count(&tx, now)? >= max_active {
            // Valid time observations persist even when capacity rejects admission.
            tx.commit()?;
            return Ok(None);
        }
        let max_per_subscription: i64 = tx.query_row("SELECT max_per_subscription FROM subscription_policy WHERE singleton=1", [], |r| r.get(0))?;
        let scoped_active: i64 = tx.query_row("SELECT count(*) FROM inbox WHERE subscription=(SELECT subscription FROM inbox WHERE id=?) AND done=0 AND deadline>?", params![key,now], |r| r.get(0))?;
        if scoped_active >= max_per_subscription {
            tx.commit()?;
            return Ok(None);
        }
        let row = tx.query_row("UPDATE inbox SET epoch=epoch+1, deadline=? WHERE id=? AND done=0 AND deadline<=? AND next_eligible<=? AND epoch<8 RETURNING epoch,payload", params![deadline,key,now,now], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        tx.commit()?;
        Ok(row)
    }

    /// Extend only a live lease held by the current epoch; never shorten or resurrect it.
    pub fn renew(&mut self, key: &str, epoch: i64, now: i64, ttl: i64) -> Result<bool> {
        if epoch <= 0 { return Ok(false); }
        let Some(deadline) = now.checked_add(ttl).filter(|_| now >= 0 && ttl > 0) else { return Ok(false); };
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if !Self::observe(&tx, now)? { return Ok(false); }
        let n = tx.execute("UPDATE inbox SET deadline=? WHERE id=? AND epoch=? AND done=0 AND deadline>? AND deadline<?", params![deadline,key,epoch,now,deadline])?;
        tx.commit()?;
        Ok(n == 1)
    }

    pub fn complete(&mut self, key: &str, epoch: i64, now: i64) -> Result<bool> {
        if epoch <= 0 || now < 0 { return Ok(false); }
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if !Self::observe(&tx, now)? { return Ok(false); }
        let n = tx.execute("UPDATE inbox SET done=1 WHERE id=? AND epoch=? AND done=0 AND deadline>?", params![key,epoch,now])?;
        tx.commit()?;
        Ok(n == 1)
    }

    /// Fail a live attempt and persist its next eligible time. Epoch is also the
    /// attempt count. At eight attempts the retained row becomes a DLQ outbox item.
    pub fn fail(&mut self, key: &str, epoch: i64, now: i64, delay: i64) -> Result<bool> {
        if epoch <= 0 { return Ok(false); }
        let Some(next) = now.checked_add(delay).filter(|_| now >= 0 && delay > 0) else { return Ok(false); };
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if !Self::observe(&tx, now)? { return Ok(false); }
        let n = tx.execute("UPDATE inbox SET deadline=0,next_eligible=?,done=CASE WHEN epoch>=8 THEN 2 ELSE 0 END WHERE id=? AND epoch=? AND done=0 AND deadline>?", params![next,key,epoch,now])?;
        tx.commit()?;
        Ok(n == 1)
    }

    /// Settle exhausted leases after expiration; a coordinator must sweep these.
    /// Lower-attempt expired leases retain the original immediate-reclaim behavior.
    pub fn settle_exhausted(&mut self, key: &str, now: i64) -> Result<bool> {
        if now < 0 { return Ok(false); }
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if !Self::observe(&tx, now)? { return Ok(false); }
        let n = tx.execute("UPDATE inbox SET done=2,deadline=0 WHERE id=? AND done=0 AND epoch>=8 AND deadline<=?", params![key,now])?;
        tx.commit()?;
        Ok(n == 1)
    }

    /// A pending dead-letter row is itself the durable outbox; no copied payload.
    /// Concurrent readers may send duplicates: destination must deduplicate.
    pub fn pending_dead_letter(&self, key: &str) -> Result<Option<(i64, Vec<u8>)>> {
        self.0.query_row("SELECT epoch,payload FROM inbox WHERE id=? AND done=2", [key], |r| Ok((r.get(0)?,r.get(1)?))).optional()
    }

    /// Call only after the destination durably accepts the dead-letter record.
    /// Retain the original tombstone and usage charge.
    pub fn confirm_dead_letter(&mut self, key: &str, epoch: i64) -> Result<bool> {
        if epoch <= 0 { return Ok(false); }
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let n = tx.execute("UPDATE inbox SET done=3 WHERE id=? AND epoch=? AND done=2", params![key,epoch])?;
        tx.commit()?;
        Ok(n == 1)
    }
}
