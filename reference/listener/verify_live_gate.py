"""SQLite gate predicate reference, not Rust execution."""
import itertools, os, sqlite3, tempfile, threading
from pathlib import Path
SCHEMA="CREATE TABLE IF NOT EXISTS checkpoint_open_gate(singleton INTEGER PRIMARY KEY CHECK(singleton=1), required INTEGER NOT NULL CHECK(typeof(required)='integer' AND required IN (0,1)));"
READ="SELECT g.required FROM checkpoint_open_gate AS g WHERE g.singleton=1 AND typeof(g.singleton)='integer' AND typeof(g.required)='integer' AND g.required IN (0,1) AND (SELECT COUNT(*) FROM checkpoint_open_gate)=1"
ACTIVATE="UPDATE checkpoint_open_gate SET required=1 WHERE singleton=1 AND required IN (0,1)"
def init(db, state):
    db.execute(SCHEMA)
    if state is not None: db.execute("INSERT INTO checkpoint_open_gate VALUES(1,?)",(state,))
    db.execute("CREATE TABLE effects(n INTEGER NOT NULL)")
    db.execute("INSERT INTO effects VALUES(0)")
def op(db, action, mutant=None):
    db.execute("BEGIN IMMEDIATE")
    row=db.execute(READ).fetchone()
    ok=False
    if action=='activate':
        ok=row is not None and db.execute(ACTIVATE).rowcount==1
    else:
        checked=action=='checked'
        ok=(row is not None and row[0]==int(checked)) or (mutant=='stale' and not checked and row==(1,)) or (mutant=='missing' and row is None) or (mutant=='rollback' and checked and row==(0,))
        if ok: db.execute("UPDATE effects SET n=n+1")
    if ok: db.commit()
    else: db.rollback()
    return ok,db.execute(READ).fetchone(),db.execute('SELECT n FROM effects').fetchone()[0]
def model(s,n,a):
    ok=s is not None if a=='activate' else s==int(a=='checked')
    if ok and a=='activate':s=1
    elif ok:n+=1
    return (ok,None if s is None else (s,),n),s,n
def verify():
    checks=0; mutants=dict.fromkeys(('stale','missing','rollback'),0)
    for start,history in itertools.product((None,0,1),itertools.product(('activate','checked','unchecked'),repeat=6)):
        s=start;n=0;want=[]
        for a in history:
            v,s,n=model(s,n,a);want.append(v)
        for mut in (None,*mutants):
            db=sqlite3.connect(':memory:',isolation_level=None);init(db,start)
            got=[op(db,a,mut) for a in history];db.close()
            if mut is None:assert got==want;checks+=len(history)
            else:mutants[mut]+=sum(x!=y for x,y in zip(got,want))
    assert all(mutants.values())
    print('GATE_MODEL_PASS',checks,mutants)
    with tempfile.TemporaryDirectory() as root:
        races=crashes=0
        for journal in ('DELETE','WAL'):
            for i in range(32):
                path=str(Path(root)/f'{journal}-{i}.db');db=sqlite3.connect(path,isolation_level=None)
                assert db.execute('PRAGMA journal_mode='+journal).fetchone()[0].upper()==journal;init(db,0);db.close()
                barrier=threading.Barrier(2);result={};errors=[]
                def worker(a):
                    try:
                        conn=sqlite3.connect(path,isolation_level=None,timeout=5);barrier.wait(5)
                        result[a]=op(conn,a);conn.close()
                    except BaseException as e:errors.append(e)
                ts=[threading.Thread(target=worker,args=(a,)) for a in ('activate','unchecked')]
                for t in ts:t.start()
                for t in ts:t.join(10)
                assert not errors and len(result)==2 and result['activate'][0]
                db=sqlite3.connect(path,isolation_level=None);assert db.execute(READ).fetchone()==(1,)
                assert db.execute('SELECT n FROM effects').fetchone()[0]==int(result['unchecked'][0]);assert not op(db,'unchecked')[0];assert op(db,'checked')[0];db.close();races+=1
            for persist in (False,True):
                path=str(Path(root)/f'{journal}-crash-{persist}.db');db=sqlite3.connect(path,isolation_level=None);db.execute('PRAGMA journal_mode='+journal);init(db,0);db.close()
                pid=os.fork()
                if pid==0:
                    db=sqlite3.connect(path,isolation_level=None);db.execute('PRAGMA synchronous=FULL');db.execute('BEGIN IMMEDIATE');assert db.execute(ACTIVATE).rowcount==1
                    if persist:db.commit()
                    os._exit(73)
                _,status=os.waitpid(pid,0);assert os.waitstatus_to_exitcode(status)==73
                db=sqlite3.connect(path,isolation_level=None);assert db.execute(READ).fetchone()==(int(persist),);assert op(db,'unchecked')[0]==(not persist);assert op(db,'checked')[0]==persist;assert db.execute('PRAGMA integrity_check').fetchone()==('ok',);db.close();crashes+=1
        print('GATE_TRANSACTION_PASS',races,'races',crashes,'crashes')
if __name__=='__main__':verify()
