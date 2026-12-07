"""Bounded reference inbox with transactional admission and fenced leases.

Single-host SQLite reference. Clock must be shared and nondecreasing.
Completed rows count against capacity until an explicit retention policy exists.
"""
import sqlite3
import time

class Inbox:
    def __init__(self, path, capacity=1024, max_payload=1048576, clock=time.time):
        if capacity < 1 or max_payload < 1:
            raise ValueError('invalid limits')
        self.capacity, self.max_payload, self.clock = capacity, max_payload, clock
        self.db = sqlite3.connect(path)
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('CREATE TABLE IF NOT EXISTS inbox (id TEXT PRIMARY KEY, payload BLOB NOT NULL, epoch INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0, deadline REAL NOT NULL DEFAULT 0)')
        if 'deadline' not in [r[1] for r in self.db.execute('PRAGMA table_info(inbox)')]:
            self.db.execute('ALTER TABLE inbox ADD COLUMN deadline REAL NOT NULL DEFAULT 0')
        self.db.commit()

    def admit(self, key, payload):
        if not isinstance(payload, bytes) or len(payload) > self.max_payload or not isinstance(key,str) or not key or len(key.encode()) > 1024:
            raise ValueError('invalid message')
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            row = self.db.execute('SELECT payload FROM inbox WHERE id=?',(key,)).fetchone()
            if row is not None:
                if row[0] != payload:
                    raise ValueError('message identity collision')
                return True
            if self.db.execute('SELECT COUNT(*) FROM inbox').fetchone()[0] >= self.capacity:
                return False
            self.db.execute('INSERT INTO inbox(id,payload) VALUES (?,?)',(key,payload))
        return True

    def claim(self, key, ttl=30):
        if not 0 < ttl <= 3600:
            raise ValueError('invalid lease duration')
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            now = self.clock()
            return self.db.execute('UPDATE inbox SET epoch=epoch+1,deadline=? WHERE id=? AND done=0 AND deadline<=? RETURNING epoch,payload',(now+ttl,key,now)).fetchone()

    def renew(self, key, epoch, ttl=30):
        if not 0 < ttl <= 3600:
            raise ValueError('invalid lease duration')
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            now = self.clock()
            return self.db.execute('UPDATE inbox SET deadline=MAX(deadline,?) WHERE id=? AND epoch=? AND done=0 AND deadline>?',(now+ttl,key,epoch,now)).rowcount == 1

    def complete(self, key, epoch):
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            return self.db.execute('UPDATE inbox SET done=1 WHERE id=? AND epoch=? AND done=0 AND deadline>?',(key,epoch,self.clock())).rowcount == 1

    def pending(self):
        return self.db.execute('SELECT id FROM inbox WHERE done=0 ORDER BY id').fetchall()

    def close(self):
        self.db.close()
