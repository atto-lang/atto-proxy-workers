"""Bounded SQLite refinement for destination retirement; not Rust execution."""
import itertools
import sqlite3
import os
import tempfile
from pathlib import Path

REFUND = "UPDATE destination_usage SET rows_used=rows_used-?,bytes_used=bytes_used-? WHERE singleton=1 AND rows_used>=? AND bytes_used>=?"
DELETE = "DELETE FROM accepted_v2 WHERE id<=? AND committed=1"
ADVANCE = "UPDATE destination_retirement SET floor=? WHERE singleton=1 AND enabled=1 AND floor=?"
SCAN = "SELECT count(*),coalesce(sum(length(CAST(id AS BLOB))+length(payload)+16),0),coalesce(sum(CASE WHEN committed=1 THEN 0 ELSE 1 END),0) FROM accepted_v2 WHERE id<=?"

def key(n): return f"seq:{n:019}"
def charge(p): return 39+len(p)
def connect(path):
    d=sqlite3.connect(path,isolation_level=None);d.execute('PRAGMA synchronous=FULL');return d

def setup(d, floor, rows):
    d.executescript('CREATE TABLE accepted_v2(id TEXT PRIMARY KEY,payload BLOB,committed INTEGER);CREATE TABLE destination_usage(singleton INTEGER PRIMARY KEY,rows_used INTEGER,bytes_used INTEGER);CREATE TABLE destination_retirement(singleton INTEGER PRIMARY KEY,enabled INTEGER,floor INTEGER);')
    d.execute('INSERT INTO destination_retirement VALUES(1,1,?)',(floor,))
    d.executemany('INSERT INTO accepted_v2 VALUES(?,?,?)',[(key(n),p,c) for n,p,c in rows])
    d.execute('INSERT INTO destination_usage VALUES(1,?,?)',(len(rows),sum(charge(p) for _,p,_ in rows)))

def snapshot(d):
    return (d.execute('SELECT floor FROM destination_retirement').fetchone()[0],tuple((int(k[4:]),p,c) for k,p,c in d.execute('SELECT id,payload,committed FROM accepted_v2 ORDER BY id')),d.execute('SELECT rows_used,bytes_used FROM destination_usage').fetchone())

def apply(d,target,authenticated,mut=None):
    floor=d.execute('SELECT floor FROM destination_retirement').fetchone()[0]
    if (not authenticated and mut!='auth') or target<=0 or (target<floor and mut!='regress'):return False
    if target>floor or (target<floor and mut=='regress'):
        rows,bytes_,pending=d.execute(SCAN,(key(target),)).fetchone()
        if pending and mut!='pending':return False
        if mut=='pending':
            d.execute('DELETE FROM accepted_v2 WHERE id<=?',(key(target),))
        else:
            assert d.execute(DELETE,(key(target),)).rowcount==rows
        if mut!='refund':assert d.execute(REFUND,(rows,bytes_,rows,bytes_)).rowcount==1
        if mut!='floor':assert d.execute(ADVANCE,(target,floor)).rowcount==1
    return True

def oracle(floor,rows,target,auth):
    ok=auth and target>0 and target>=floor and not any(n<=target and not c for n,p,c in rows)
    kept=tuple(r for r in rows if not ok or r[0]>target)
    return bool(ok),(target if ok else floor,kept,(len(kept),sum(charge(p) for _,p,_ in kept)))

def verify():
    rust=Path(__file__).with_name('destination.rs').read_text()
    for q in (REFUND,DELETE,ADVANCE,SCAN):assert q in rust,q
    checks=0;mutants=dict.fromkeys(('auth','regress','pending','refund','floor'),0)
    for floor in range(4):
        for choices in itertools.product((None,(b'',0),(b'x',0),(b'',1),(b'x',1)),repeat=3-floor):
            rows=tuple((n,*r) for n,r in enumerate(choices,floor+1) if r is not None)
            for target,auth in itertools.product(range(5),(False,True)):
                want=oracle(floor,rows,target,auth)
                for m in (None,*mutants):
                    d=connect(':memory:');setup(d,floor,rows);d.execute('BEGIN IMMEDIATE')
                    got=apply(d,target,auth,m),snapshot(d);d.rollback();d.close()
                    if m is None:assert got==want,(floor,rows,target,auth,got,want)
                    else:mutants[m]+=got!=want
                checks+=1
    assert all(mutants.values()),mutants
    crashes=0
    with tempfile.TemporaryDirectory() as tmp:
        for mode,floor,target,persist,committed in itertools.product(('DELETE','WAL'),(0,1),(1,2),(False,True),(0,1)):
            rows=((2,b'x',committed),);path=os.path.join(tmp,str(crashes));d=connect(path)
            assert d.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode
            setup(d,floor,rows);before=snapshot(d);d.close()
            ok,after=oracle(floor,rows,target,True);pid=os.fork()
            if pid==0:
                try:
                    d=connect(path);d.execute('BEGIN IMMEDIATE');assert apply(d,target,True)==ok
                    if persist:d.commit()
                    os._exit(73)
                except BaseException:os._exit(74)
            _,status=os.waitpid(pid,0);assert os.waitstatus_to_exitcode(status)==73
            d=connect(path);assert snapshot(d)==(after if persist else before)
            assert d.execute('PRAGMA integrity_check').fetchone()==('ok',);d.close();crashes+=1
    assert checks==1560 and crashes==32
    print('DESTINATION_RETIREMENT_PASS',checks,'crash',crashes,'mutant divergences',mutants)

if __name__=='__main__':verify()
