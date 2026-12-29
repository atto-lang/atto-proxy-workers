"""Bounded SQL accounting refinement and rollback check (not Rust execution)."""
import itertools
import re
import sqlite3
from pathlib import Path

source = Path(__file__).with_name("delivery.rs").read_text()
def extract(prefix):
    matches = re.findall(r'"(' + re.escape(prefix) + r'[^"]*)"', source)
    assert len(matches) == 1, (prefix, matches)
    return matches[0]
SCHEMA = extract("CREATE TABLE IF NOT EXISTS inbox_usage")
RESERVE = extract("UPDATE inbox_usage SET rows_used")
INSERT = extract("INSERT INTO inbox(id,payload)")
READ = extract("SELECT rows_used,bytes_used FROM inbox_usage")
def fresh(rows, budget):
    db = sqlite3.connect(":memory:", isolation_level=None)
    db.executescript("CREATE TABLE inbox(id TEXT PRIMARY KEY,payload BLOB NOT NULL); CREATE TABLE inbox_policy(singleton INTEGER PRIMARY KEY,max_rows INTEGER); CREATE TABLE inbox_byte_policy(singleton INTEGER PRIMARY KEY,max_bytes INTEGER);")
    db.execute("INSERT INTO inbox_policy VALUES(1,?)",(rows,))
    db.execute("INSERT INTO inbox_byte_policy VALUES(1,?)",(budget,))
    db.executescript(SCHEMA)
    db.execute("INSERT INTO inbox_usage VALUES(1,0,0)")
    return db
def actual(db,key,payload,inject=False):
    db.execute("BEGIN IMMEDIATE")
    try:
        same = db.execute("SELECT payload=? FROM inbox WHERE id=?",(payload,key)).fetchone()
        if same is not None:
            return bool(same[0])
        n = len(key.encode("utf-8"))+len(payload)
        if db.execute(RESERVE,(n,n)).rowcount != 1:
            return False
        if inject:
            db.execute("ROLLBACK")
            return False
        db.execute(INSERT,(key,payload))
        db.execute("COMMIT")
        return True
    finally:
        if db.in_transaction:
            db.execute("ROLLBACK")
def check(db,state):
    assert dict(db.execute("SELECT id,payload FROM inbox")) == state
    assert db.execute(READ).fetchone() == (len(state),sum(len(k.encode("utf-8"))+len(v) for k,v in state.items()))
def main():
    ops=list(itertools.product(("a","é\x00"),(b"",b"x"),(False,True)))
    checks=0
    for rows,budget in itertools.product((1,2),(1,2,3,4,5)):
        for seq in itertools.product(ops,repeat=3):
            db=fresh(rows,budget)
            state={}
            for key,payload,inject in seq:
                n=len(key.encode("utf-8"))+len(payload)
                if key in state:
                    expected=state[key]==payload
                else:
                    expected=not inject and len(state)<rows and sum(len(k.encode("utf-8"))+len(v) for k,v in state.items())+n<=budget
                    if expected:
                        state[key]=payload
                assert actual(db,key,payload,inject)==expected
                check(db,state)
                checks+=1
            db.close()
    print(f"{checks} SQL/model transitions passed, including aborted reservations")
def crash_checks():
    import os
    import tempfile
    with tempfile.TemporaryDirectory() as directory:
        for journal,stage in itertools.product(("DELETE","WAL"),("reserve","insert","commit")):
            path=str(Path(directory)/f"{journal}-{stage}.db")
            db=sqlite3.connect(path,isolation_level=None)
            db.execute("PRAGMA journal_mode="+journal)
            db.executescript("CREATE TABLE inbox(id TEXT PRIMARY KEY,payload BLOB NOT NULL); CREATE TABLE inbox_policy(singleton INTEGER PRIMARY KEY,max_rows INTEGER); CREATE TABLE inbox_byte_policy(singleton INTEGER PRIMARY KEY,max_bytes INTEGER);")
            db.execute("INSERT INTO inbox_policy VALUES(1,1)")
            db.execute("INSERT INTO inbox_byte_policy VALUES(1,3)")
            db.executescript(SCHEMA)
            db.execute("INSERT INTO inbox_usage VALUES(1,0,0)")
            db.close()
            pid=os.fork()
            if pid==0:
                child=sqlite3.connect(path,isolation_level=None)
                child.execute("PRAGMA synchronous=FULL")
                child.execute("BEGIN IMMEDIATE")
                assert child.execute(RESERVE,(3,3)).rowcount==1
                if stage!="reserve":
                    child.execute(INSERT,("a",b"xx"))
                if stage=="commit":
                    child.execute("COMMIT")
                os._exit(73)
            _,status=os.waitpid(pid,0)
            assert os.waitstatus_to_exitcode(status)==73
            db=sqlite3.connect(path)
            check(db,{"a":b"xx"} if stage=="commit" else {})
            assert db.execute("PRAGMA integrity_check").fetchone()==("ok",)
            db.close()
            print(f"PASS abrupt process exit: {journal} {stage}")

if __name__=="__main__":
    main()
    crash_checks()

