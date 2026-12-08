use rusqlite::{params, Connection, OptionalExtension, Result};
use std::path::Path;
use std::time::Duration;

pub struct Inbox(Connection);

impl Inbox {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_inner(path, None)
    }

    /// Offline migration only: caller must establish a trusted time floor
    /// at least as large as every observation in the legacy database.
    /// Stop all old coordinators before migration. Do not derive it from a lease deadline.
    pub fn open_with_trusted_floor(path: impl AsRef<Path>, floor: i64) -> Result<Self> {
        if floor < 0 { return Err(rusqlite::Error::InvalidQuery); }
        Self::open_inner(path, Some(floor))
    }

    fn open_inner(path: impl AsRef<Path>, floor: Option<i64>) -> Result<Self> {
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
        tx.commit()?;
        Ok(Self(db))
    }

    /// True only after durable admission; false indicates identity collision.
    pub fn admit(&mut self, key: &str, payload: &[u8]) -> Result<bool> {
        let tx = self.0.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute("INSERT OR IGNORE INTO inbox(id,payload) VALUES (?,?)", params![key,payload])?;
        let stored: Vec<u8> = tx.query_row("SELECT payload FROM inbox WHERE id=?", [key], |r| r.get(0))?;
        tx.commit()?;
        Ok(stored == payload)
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
        let row = tx.query_row("UPDATE inbox SET epoch=epoch+1, deadline=? WHERE id=? AND done=0 AND deadline<=? AND epoch<9223372036854775807 RETURNING epoch,payload", params![deadline,key,now], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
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
}
