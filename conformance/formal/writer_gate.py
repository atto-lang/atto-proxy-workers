"""Writer admission barrier, single host and cooperating v2 clients only.
Once a writer owns the admission gate no new reader can enter; acquisition
of that gate itself is not fair. No mixed-version or distributed guarantee.
"""
import contextlib, itertools, os, subprocess, sys, tempfile, time
from pathlib import Path
from shared_anchor import reservation
from anchor_v2 import load_row, connect, token, MAX, open_sealed, setup, migrate, KEY, IDENT, grant, recover

def provision_gate(path):
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    try:os.fsync(fd)
    finally:os.close(fd)
    fd=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)

@contextlib.contextmanager
def reader(gate,data):
    with contextlib.ExitStack() as held:
        with reservation(gate,False):held.enter_context(reservation(data,False))
        yield

@contextlib.contextmanager
def writer(gate,data,timeout=1.0):
    if not 0<=timeout<=30:raise ValueError('invalid timeout')
    with reservation(gate,True),contextlib.ExitStack() as held:
        deadline=time.monotonic()+timeout
        while True:
            try:held.enter_context(reservation(data,True));break
            except BlockingIOError:
                remaining=deadline-time.monotonic()
                if remaining<=0:raise TimeoutError('reader drain')
                time.sleep(min(0.005,remaining))
        yield

@contextlib.contextmanager
def open_gated(path,gate,data,root,key,identity):
    with reader(gate,data),contextlib.closing(connect(path)) as db:
        db.execute('BEGIN');r,cert,_=load_row(db,2,key,identity)
        with open_sealed(root,key,identity,cert) as snap:yield r,snap
        db.rollback()

def publish_gated(path,gate,data,key,identity,expected,cert,timeout=1.0):
    try:
        t=token(cert,key,identity)
        if type(expected)!=int or not 1<=expected<MAX:return False
        with writer(gate,data,timeout),contextlib.closing(connect(path)) as db:
            db.execute('BEGIN IMMEDIATE');r,old,prior=load_row(db,2,key,identity)
            if r==expected+1 and old==cert:db.commit();return True
            if r!=expected or t<=prior:return False
            if db.execute('UPDATE anchor_v2 SET revision=?,certificate=? WHERE id=1 AND revision=?',(r+1,cert,r)).rowcount!=1:raise ValueError('CAS')
            db.commit();return True
    except (OSError,ValueError,__import__('sqlite3').Error):return False

def verify():
    checks=0;mutants=[0,0]
    with tempfile.TemporaryDirectory() as tmp:
        gate=Path(tmp)/'gate';data=Path(tmp)/'data';gate.touch();data.touch()
        # Three acquisitions/releases represented by independent descriptors.
        for seq in itertools.product(('read','intent','drain','release'),repeat=5):
            readers=[];intent=None;drain=None
            try:
                for op in seq:
                    want={'read':intent is None,'intent':intent is None,'drain':intent is not None and drain is None and not readers,'release':bool(readers)}[op]
                    got=False
                    if op=='read':
                        cm=reader(gate,data)
                        try:cm.__enter__();readers.append(cm);got=True
                        except BlockingIOError:pass
                    elif op=='intent' and intent is None:
                        cm=reservation(gate,True)
                        try:cm.__enter__();intent=cm;got=True
                        except BlockingIOError:pass
                    elif op=='drain' and intent is not None and drain is None:
                        cm=reservation(data,True)
                        try:cm.__enter__();drain=cm;got=True
                        except BlockingIOError:pass
                    elif op=='release' and readers:readers.pop().__exit__(None,None,None);got=True
                    assert got==want,(seq,op,want,got);checks+=1
                    mutants[0]+=op=='read' and not want and drain is None
                    mutants[1]+=op=='drain' and not want and intent is not None and drain is None and bool(readers)
            finally:
                if drain:drain.__exit__(None,None,None)
                if intent:intent.__exit__(None,None,None)
                for cm in readers:cm.__exit__(None,None,None)
        assert all(mutants)
        # A waiting writer excludes fresh readers, then acquires when old reader leaves.
        for _ in range(8):
            with reader(gate,data):
                child=subprocess.Popen([sys.executable,__file__,'child',str(gate),str(data)],stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True)
                try:
                    assert child.stdout.readline().strip()=='INTENT'
                    for __ in range(8):
                        try:
                            with reader(gate,data):raise AssertionError('reader barged')
                        except BlockingIOError:pass
                except BaseException:
                    child.kill();child.communicate(timeout=5);raise
            try:
                assert child.stdout.readline().strip()=='DRAINED'
                child.kill();child.communicate(timeout=5);assert child.returncode==-9
            finally:
                if child.poll() is None:child.kill();child.communicate(timeout=5)
            with reader(gate,data):pass
        with reader(gate,data):
            try:
                with writer(gate,data,0):raise AssertionError('unexpected writer')
            except TimeoutError:pass
            with reader(gate,data):pass
    print('LOCK',checks,'MUTANTS',mutants,'DRAIN_RACES',8,'BARGE_REJECTIONS',64,'KILLED_WRITERS',8,'TIMEOUT_RELEASE',1)
    for mode in ('DELETE','WAL'):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);db,data,a=setup(p,mode);gate=p/'admit';provision_gate(gate);migrate(db,data,KEY,IDENT)
            root=p/'snapshot';root.mkdir();assert recover(root,KEY,IDENT,1,1,b'a',a)
            b=grant(KEY,IDENT,2,1,b'b')
            with open_gated(db,gate,data,root,KEY,IDENT) as x,open_gated(db,gate,data,root,KEY,IDENT) as y:
                assert x==y==(1,(1,1,b'a'));assert not publish_gated(db,gate,data,KEY,IDENT,1,b,0)
            assert publish_gated(db,gate,data,KEY,IDENT,1,b);assert publish_gated(db,gate,data,KEY,IDENT,1,b)
            try:
                with open_gated(db,gate,data,root,KEY,IDENT):raise AssertionError('stale snapshot')
            except ValueError:pass
            gate.unlink();assert not publish_gated(db,gate,data,KEY,IDENT,2,b)
        print('INTEGRATION',mode)
if __name__=='__main__':
    if len(sys.argv)>1:
        with reservation(Path(sys.argv[2]),True):
            print('INTENT',flush=True)
            # Test process holds intent, retries drain with bounded deadline.
            deadline=time.monotonic()+5
            while True:
                try:
                    with reservation(Path(sys.argv[3]),True):
                        print('DRAINED',flush=True);sys.stdin.read();break
                except BlockingIOError:
                    if time.monotonic()>=deadline:raise
                    time.sleep(0.005)
    else:verify()
