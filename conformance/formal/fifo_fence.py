"""Single-host composed FIFO/data-lock reference. Authenticated owner IDs assumed.
Only the SQLite effect is protected; never auto-release a crashed active ticket.
Dedicated new database and permanent private lock files; offline adoption only.
"""
import contextlib, fcntl, os, sqlite3, stat, tempfile, subprocess, sys
from pathlib import Path
from fifo_writer import SCHEMA, apply, read

@contextlib.contextmanager
def lock(path, exclusive):
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        s=os.fstat(fd)
        if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1:raise ValueError('lock')
        fcntl.flock(fd,(fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        yield (str(s.st_dev),str(s.st_ino))
    finally:os.close(fd)

def dbopen(root):
    return sqlite3.connect((root/'queue.db').resolve().as_uri()+'?mode=rw',uri=True,isolation_level=None,timeout=0)

def provision(root,mode):
    for n in ('gate','data','queue.db'):
        fd=os.open(root/n,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
    with lock(root/'gate',True) as g,lock(root/'data',True) as d,contextlib.closing(dbopen(root)) as db:
        assert g!=d
        assert db.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode
        db.executescript(SCHEMA+'CREATE TABLE binding(gd,gi,dd,di); CREATE TABLE effect(ticket INTEGER PRIMARY KEY, owner INTEGER NOT NULL);')
        db.execute('INSERT INTO binding VALUES(?,?,?,?)',g+d)

def check(db,g,d=None):
    rows=db.execute('SELECT * FROM binding').fetchall()
    if len(rows)!=1 or rows[0][:2]!=g or (d is not None and (g==d or rows[0][2:]!=d)):raise ValueError('binding')
    return read(db)

def submit(root,k,t,o):
    if k not in ('enqueue','cancel'):raise ValueError('operation')
    with lock(root/'gate',True) as g,contextlib.closing(dbopen(root)) as db:
        check(db,g);return apply(db,(k,t,o,True,False))[0]

@contextlib.contextmanager
def reader(root):
    with contextlib.ExitStack() as held:
        with lock(root/'gate',False) as g,contextlib.closing(dbopen(root)) as db:
            if check(db,g)[1]:raise BlockingIOError('queued writer')
            d=held.enter_context(lock(root/'data',False));check(db,g,d)
        yield

def perform(root,t,o,crash=None):
    # Gate stays held until release; a pre-existing reader prevents activation.
    with lock(root/'gate',True) as g,contextlib.closing(dbopen(root)) as db:
        _,rows=check(db,g)
        if not rows or rows[0]!=(t,o,0):return False
        with lock(root/'data',True) as d:
            check(db,g,d)
            if not apply(db,('activate',t,o,True,True))[0]:return False
            if crash=='active':os._exit(73)
            db.execute('BEGIN IMMEDIATE')
            if read(db)[1][0]!=(t,o,1):raise ValueError('active ticket')
            db.execute('INSERT INTO effect VALUES(?,?)',(t,o))
            if crash=='effect_uncommitted':os._exit(73)
            db.commit()
            if crash=='effect_committed':os._exit(73)
            assert apply(db,('release',t,o,True,True))[0]
            if crash=='released':os._exit(73)
            return True

def deny(fn):
    try:return fn() is False
    except (OSError,ValueError,sqlite3.Error):return True

def enter(root):
    with reader(root):return True

def state(root):
    with contextlib.closing(dbopen(root)) as db:return read(db),tuple(db.execute('SELECT * FROM effect ORDER BY ticket'))

def verify():
    scenarios=crashes=denials=0
    for mode in ('DELETE','WAL'):
        for _ in range(8):
            with tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp);provision(p,mode)
                with reader(p):
                    assert submit(p,'enqueue',0,1);assert submit(p,'enqueue',1,2)
                    assert deny(lambda:enter(p));assert deny(lambda:perform(p,1,1));assert not perform(p,2,2);denials+=3
                assert not perform(p,2,2);assert not submit(p,'cancel',1,2);denials+=2
                assert perform(p,1,1);assert deny(lambda:enter(p));denials+=1
                assert perform(p,2,2);assert enter(p);assert not perform(p,1,1);denials+=1
                assert state(p)==((2,()),((1,1),(2,2)));scenarios+=1
        for phase in ('active','effect_uncommitted','effect_committed','released'):
            with tempfile.TemporaryDirectory() as tmp:
                p=Path(tmp);provision(p,mode);assert submit(p,'enqueue',0,1);assert submit(p,'enqueue',1,2)
                c=subprocess.run([sys.executable,__file__,'child',tmp,phase],timeout=5);assert c.returncode==73
                rows=((2,2,0),) if phase=='released' else ((1,1,1),(2,2,0))
                effects=((1,1),) if phase in ('effect_committed','released') else ()
                assert state(p)==((2,rows),effects)
                assert deny(lambda:enter(p));assert not submit(p,'cancel',1,1);assert not perform(p,1,1);denials+=3
                if phase=='released':assert perform(p,2,2);assert enter(p)
                else:assert not perform(p,2,2);denials+=1
                crashes+=1
    print('HANDOFF',scenarios,'CRASH',crashes,'DENIALS',denials,flush=True)
if __name__=='__main__':
    if len(sys.argv)>1:perform(Path(sys.argv[2]),1,1,sys.argv[3]);sys.exit(2)
    verify()
