"""SQLite predicate crash/refinement test; not Rust execution.
Reproduces destination.rs explicit fence installation and acceptance SQL.
Only a transactional row is the reference effect; authentication is assumed
verified before the transaction. No claim about arbitrary external effects.
"""
import itertools
import os
import sqlite3
import tempfile
from pathlib import Path

SCHEMA = "CREATE TABLE accepted(id TEXT NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>0),fence INTEGER NOT NULL CHECK(fence>0),payload BLOB NOT NULL,PRIMARY KEY(id,epoch));"
MIGRATE = "ALTER TABLE accepted ADD COLUMN committed INTEGER NOT NULL DEFAULT 1 CHECK(typeof(committed)='integer' AND committed IN (0,1));"
RENAME = "ALTER TABLE accepted RENAME TO accepted_v2;"
LOOKUP = "SELECT fence,payload=? FROM accepted_v2 WHERE id=? AND epoch=?"
ADVANCE = "UPDATE accepted_v2 SET fence=? WHERE id=? AND epoch=? AND fence<?"
INSERT = "INSERT INTO accepted_v2(id,epoch,fence,payload,committed) VALUES(?,?,?,?,?)"
COMMIT = "UPDATE accepted_v2 SET committed=1 WHERE id=? AND epoch=? AND fence=? AND committed=0"


def apply(db, op, fence, payload=b'x', mutant=None):
    prior = db.execute(LOOKUP, (payload, 'a', 1)).fetchone()
    if prior:
        old, same = prior
        if not same or (fence < old and mutant != 'stale'):
            return False
        if fence > old:
            assert db.execute(ADVANCE, (fence, 'a', 1, fence)).rowcount == 1
            if mutant == 'clear':
                db.execute('UPDATE accepted_v2 SET committed=0')
    else:
        db.execute(INSERT, ('a', 1, fence, payload, int(op == 'accept')))
    if op == 'accept' or mutant == 'early':
        db.execute(COMMIT, ('a', 1, fence))
    return True


def oracle(prior, op, fence, payload):
    if prior is not None:
        old, old_payload, committed = prior
        if fence < old or payload != old_payload:
            return False, prior
    else:
        committed = False
    return True, (fence, payload, int(committed or op == 'accept'))


def state(db):
    return db.execute('SELECT fence,payload,committed FROM accepted_v2').fetchone()


def connect(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=5)
    db.execute('PRAGMA synchronous=FULL')
    return db


def verify():
    rust = Path(__file__).with_name('destination.rs').read_text()
    for statement in (SCHEMA, MIGRATE, RENAME, LOOKUP, ADVANCE, INSERT, COMMIT):
        assert statement in rust, statement
    initial = [None] + list(itertools.product((1, 2), (b'x', b'y'), (0, 1)))
    operations = list(itertools.product(('install', 'accept'), (1, 2, 3), (b'x', b'y')))
    cases = 0
    with tempfile.TemporaryDirectory() as tmp:
        for mode, prior, (op, fence, payload), persist in itertools.product(('DELETE','WAL'), initial, operations, (False,True)):
            path = os.path.join(tmp, f'{cases}.sqlite')
            db = connect(path)
            assert db.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper() == mode
            db.execute(SCHEMA); db.execute(MIGRATE); db.execute(RENAME)
            if prior is not None:
                db.execute(INSERT, ('a', 1, *prior))
            db.close()
            expected_ok, expected_next = oracle(prior, op, fence, payload)
            pid = os.fork()
            if pid == 0:
                try:
                    db = connect(path); db.execute('BEGIN IMMEDIATE')
                    assert apply(db, op, fence, payload) == expected_ok
                    if persist: db.commit()
                    os._exit(73)
                except BaseException:
                    os._exit(74)
            _, status = os.waitpid(pid, 0)
            assert os.waitstatus_to_exitcode(status) == 73
            db = connect(path)
            expected = expected_next if persist else prior
            assert state(db) == expected, (mode, prior, op, fence, payload, persist)
            assert db.execute('PRAGMA integrity_check').fetchone() == ('ok',)
            for next_op, next_fence, next_payload in operations:
                db.execute('BEGIN IMMEDIATE')
                ok, nxt = oracle(expected, next_op, next_fence, next_payload)
                assert apply(db, next_op, next_fence, next_payload) == ok
                assert state(db) == nxt
                db.rollback()
                assert state(db) == expected
            db.close(); cases += 1
    mutants = dict.fromkeys(('stale','clear','early'),0)
    db = connect(':memory:'); db.execute(SCHEMA); db.execute(MIGRATE); db.execute(RENAME)
    for prior, (op,fence,payload) in itertools.product(initial, operations):
        want = oracle(prior,op,fence,payload)
        for m in mutants:
            db.execute('DELETE FROM accepted_v2')
            if prior is not None: db.execute(INSERT,('a',1,*prior))
            got = apply(db,op,fence,payload,m),state(db)
            mutants[m] += got != want
    db.close()
    assert all(mutants.values()), mutants
    assert cases == 432
    print('FENCE_CRASH_PASS', cases, 'recovery probes', cases*len(operations), 'mutant divergences', mutants)


if __name__ == '__main__':
    verify()
