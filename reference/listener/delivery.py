"""Reference durable handoff model; single SQLite database, not a broker adapter."""
import sqlite3

class Inbox:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('CREATE TABLE IF NOT EXISTS inbox (id TEXT PRIMARY KEY, payload BLOB NOT NULL, epoch INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0)')
        self.db.commit()

    def admit(self, key, payload):
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO inbox(id,payload) VALUES (?,?)', (key,payload))
            if self.db.execute('SELECT payload FROM inbox WHERE id=?',(key,)).fetchone()[0] != payload:
                raise ValueError('message identity collision')
        return True

    def claim(self, key):
        # Caller must serialize claims or enforce lease expiry externally.
        with self.db:
            row = self.db.execute('UPDATE inbox SET epoch=epoch+1 WHERE id=? AND done=0 RETURNING epoch,payload',(key,)).fetchone()
            return row

    def complete(self, key, epoch):
        with self.db:
            changed = self.db.execute('UPDATE inbox SET done=1 WHERE id=? AND epoch=? AND done=0',(key,epoch)).rowcount
        return changed == 1

    def pending(self):
        return self.db.execute('SELECT id FROM inbox WHERE done=0 ORDER BY id').fetchall()

    def close(self):
        self.db.close()
