"""Single-host cooperating lock reference. Offline migration; no old publishers."""
import contextlib, fcntl, os, stat, sqlite3, tempfile, subprocess, sys, itertools
from pathlib import Path
from freshness import connect, load, publish, provision, grant, recover, KEY, IDENT
from runtime_seal import open_sealed

@contextlib.contextmanager
def reservation(lock, exclusive):
    fd=os.open(lock,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        s=os.fstat(fd)
        if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1:raise ValueError('invalid anchor lock')
        fcntl.flock(fd,(fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        yield
    finally:os.close(fd)

def provision_shared(path,lock,key,identity,cert):
    # A partial provisioning fails closed; never recreate a missing lock on open.
    provision(path,key,identity,cert)
    fd=os.open(lock,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    try:os.fsync(fd)
    finally:os.close(fd)
    fd=os.open(lock.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)

def publish_shared(path,lock,key,identity,expected,cert):
    try:
        with reservation(lock,True):return publish(path,key,identity,expected,cert)
    except (OSError,ValueError):return False

@contextlib.contextmanager
def open_shared(path,lock,root,key,identity):
    # All readers and publishers must use the same permanent inode.
    # Acquire anchor lock before snapshot lock; no lock upgrades.
    with reservation(lock,False):
        with contextlib.closing(connect(path)) as db:
            db.execute('BEGIN');r,cert,_=load(db,key,identity)
            with open_sealed(root,key,identity,cert) as snap:yield r,snap
            db.rollback()

def verify():
    checks=0;mutants=[0,0]
    with tempfile.TemporaryDirectory() as tmp:
        lock=Path(tmp)/'lock';lock.touch()
        # Independent descriptors; every sequence of three shared/exclusive attempts.
        for seq in itertools.product((False,True),repeat=6):
            with contextlib.ExitStack() as stack:
                readers=0;writer=False
                for exclusive in seq:
                    want=not writer and (not exclusive or readers==0)
                    try:stack.enter_context(reservation(lock,exclusive));got=True
                    except BlockingIOError:got=False
                    assert got==want
                    mutants[0]+=not want and exclusive and readers>0 and not writer
                    mutants[1]+=not want and not exclusive and writer
                    if got:
                        if exclusive:writer=True
                        else:readers+=1
                    checks+=1
        assert all(mutants)
    print('LOCK_MODEL',checks,mutants)
    with tempfile.TemporaryDirectory() as tmp:
        p=Path(tmp);root=p/'snapshot';root.mkdir();db=p/'anchor.db';lock=p/'anchor.lock'
        a=grant(KEY,IDENT,1,1,b'a');b=grant(KEY,IDENT,2,1,b'b')
        assert recover(root,KEY,IDENT,1,1,b'a',a);provision_shared(db,lock,KEY,IDENT,a)
        modes=0
        for mode in ('DELETE','WAL'):
            with contextlib.closing(connect(db)) as c:assert c.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode
            with open_shared(db,lock,root,KEY,IDENT) as first:
                with open_shared(db,lock,root,KEY,IDENT) as second:
                    assert first==second==(1,(1,1,b'a'))
                    assert not publish_shared(db,lock,KEY,IDENT,1,b)
                assert not publish_shared(db,lock,KEY,IDENT,1,b)
            with reservation(lock,True):
                try:
                    with open_shared(db,lock,root,KEY,IDENT):raise AssertionError('reader during writer')
                except BlockingIOError:pass
            modes+=1
        assert publish_shared(db,lock,KEY,IDENT,1,b)
        try:
            with open_shared(db,lock,root,KEY,IDENT):raise AssertionError('stale snapshot')
        except ValueError:pass
        lock.unlink();assert not publish_shared(db,lock,KEY,IDENT,2,b)
        try:
            with open_shared(db,lock,root,KEY,IDENT):raise AssertionError('missing lock')
        except FileNotFoundError:pass
        assert not lock.exists()
    print('INTEGRATION',modes,'journal modes, stale snapshot and missing lock')
    exits=0
    with tempfile.TemporaryDirectory() as tmp:
        lock=Path(tmp)/'lock';lock.touch()
        for exclusive in (False,True):
            for _ in range(8):
                child=subprocess.Popen([sys.executable,__file__,'child',str(lock),str(int(exclusive))],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
                try:
                    assert child.stdout.readline().strip()=='LOCKED'
                    try:
                        with reservation(lock,True):raise AssertionError('writer during child')
                    except BlockingIOError:pass
                    if not exclusive:
                        with reservation(lock,False):pass
                    else:
                        try:
                            with reservation(lock,False):raise AssertionError('reader during child')
                        except BlockingIOError:pass
                finally:
                    child.kill();child.communicate(timeout=5)
                assert child.returncode==-9
                with reservation(lock,True):pass
                exits+=1
    print('PROCESS_EXIT',exits)
if __name__=='__main__':
    if len(sys.argv)>1:
        with reservation(Path(sys.argv[2]),bool(int(sys.argv[3]))):
            print('LOCKED',flush=True);sys.stdin.read()
    else:verify()
