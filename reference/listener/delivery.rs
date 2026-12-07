use rusqlite::{params, Connection, OptionalExtension, Result};
use std::path::Path;

pub struct Inbox(Connection);

impl Inbox {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Connection::open(path)?;
        db.execute_batch("PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS inbox (
                id TEXT PRIMARY KEY, payload BLOB NOT NULL,
                epoch INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0
            );")?;
        Ok(Self(db))
    }

    /// True only after durable admission; false indicates identity collision.
    pub fn admit(&mut self, key: &str, payload: &[u8]) -> Result<bool> {
        let tx = self.0.transaction()?;
        tx.execute("INSERT OR IGNORE INTO inbox(id,payload) VALUES (?,?)", params![key,payload])?;
        let stored: Vec<u8> = tx.query_row("SELECT payload FROM inbox WHERE id=?", [key], |r| r.get(0))?;
        tx.commit()?;
        Ok(stored == payload)
    }

    /// Caller must establish lease eligibility before reclaiming.
    pub fn claim(&mut self, key: &str) -> Result<Option<(i64, Vec<u8>)>> {
        let tx = self.0.transaction()?;
        let row = tx.query_row("UPDATE inbox SET epoch=epoch+1 WHERE id=? AND done=0 AND epoch<9223372036854775807 RETURNING epoch,payload", [key], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        tx.commit()?;
        Ok(row)
    }

    pub fn complete(&mut self, key: &str, epoch: i64) -> Result<bool> {
        if epoch <= 0 { return Ok(false); }
        let tx = self.0.transaction()?;
        let n = tx.execute("UPDATE inbox SET done=1 WHERE id=? AND epoch=? AND done=0", params![key,epoch])?;
        tx.commit()?;
        Ok(n == 1)
    }
}
