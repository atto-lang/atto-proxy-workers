"""Read-only startup capability for the v3 bootstrap reference.
Trusted private directory and permanent cooperating lock inode required.
Caller supplies externally trusted current certificate; no freshness service.
"""
import contextlib, fcntl, hmac, itertools, os, stat, tempfile, subprocess, sys
from pathlib import Path
from atomic_install import HEADER, MAGIC, MAX, LIMIT, digest, read, syncdir
from bootstrap_recovery import grant, recover, KEY, IDENT, OTHER, STAGE

@contextlib.contextmanager
def open_sealed(root, key, identity, certificate):
    # No creation or recovery at startup. Keep lock through use of snapshot.
    fd=os.open(root/'lock',os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):raise ValueError('invalid lock')
        fcntl.flock(fd,fcntl.LOCK_SH|fcntl.LOCK_NB)
        if (root/STAGE).exists() or (root/STAGE).is_symlink():raise ValueError('pending staging')
        t,g,p=read(root)
        expected=grant(key,identity,t,g,p)
        if not hmac.compare_digest(expected,certificate):raise ValueError('untrusted snapshot')
        for name in ('intent','seal'):
            with (root/name).open('rb') as f:
                if not hmac.compare_digest(f.read(len(expected)+1),expected):raise ValueError('invalid '+name)
        # Seal may have been renamed immediately before writer process exit.
        syncdir(root)
        yield (t,g,p)
    finally:os.close(fd)

def check(root,key,identity,cert):
    try:
        with open_sealed(root,key,identity,cert) as v:return v
    except (OSError,ValueError):return None

def verify():
    a=grant(KEY,IDENT,1,1,b'a');b=grant(KEY,IDENT,2,1,b'b')
    records=(None,a,b,b'bad')
    snapshots=(None,(1,1,b'a'),(2,1,b'b'),(1,2,b'a'),b'corrupt')
    checks=accepted=0;mutants=dict.fromkeys(('ignore_intent','ignore_seal','ignore_external','ignore_stage','ignore_lock'),0)
    for intent,seal,snap,external,stage,lock in itertools.product(records,records,snapshots,(a,b,bytes(len(a))),(False,True),(False,True)):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            for name,data in [('intent',intent),('seal',seal), (STAGE,b'pending' if stage else None),('lock',b'' if lock else None)]:
                if data is not None:(root/name).write_bytes(data)
            if isinstance(snap,tuple):
                t,g,p=snap;(root/'current').write_bytes(HEADER.pack(MAGIC,t,g,digest(p))+p)
            elif snap is not None:(root/'current').write_bytes(snap)
            expected=grant(KEY,IDENT,*snap) if isinstance(snap,tuple) else None
            guards=(expected is not None,intent==expected,seal==expected,external==expected,not stage,lock)
            want=all(guards)
            before={p.name:p.read_bytes() for p in root.iterdir()}
            got=check(root,KEY,IDENT,external)
            assert got==(snap if want else None),(intent,seal,snap,external,stage,lock,got)
            assert before=={p.name:p.read_bytes() for p in root.iterdir()}
            checks+=1;accepted+=want
            for m,i in zip(mutants,(1,2,3,4,5)):
                mutants[m]+=all(v for j,v in enumerate(guards) if i!=j) and not want
    assert all(mutants.values());print('MODEL',checks,'ACCEPTED',accepted,'MUTANTS',mutants)
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);assert recover(root,KEY,IDENT,1,1,b'a',a)
        assert check(root,KEY,OTHER,a) is None
        assert check(root,b'X'*32,IDENT,a) is None
        with open_sealed(root,KEY,IDENT,a) as v:
            assert v==(1,1,b'a')
            # Independent open file description must not acquire exclusive lock.
            with (root/'lock').open('rb') as writer:
                try:fcntl.flock(writer,fcntl.LOCK_EX|fcntl.LOCK_NB)
                except BlockingIOError:pass
                else:raise AssertionError('writer admitted during read capability')
        with (root/'lock').open('rb') as writer:
            fcntl.flock(writer,fcntl.LOCK_EX|fcntl.LOCK_NB)
            assert check(root,KEY,IDENT,a) is None
        assert check(root,KEY,IDENT,a)==(1,1,b'a')
    print('LOCK_AND_IDENTITY',4)
    crashes=0
    for name,phase in itertools.product(('intent','current','seal'),('written','synced','renamed','durable')):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            result=subprocess.run([sys.executable,__file__,'child',tmp,name+'-'+phase],timeout=10)
            assert result.returncode==73
            visible=name=='seal' and phase in ('renamed','durable')
            assert check(root,KEY,IDENT,a)==((1,1,b'a') if visible else None)
            assert recover(root,KEY,IDENT,1,1,b'a',a)
            assert check(root,KEY,IDENT,a)==(1,1,b'a');crashes+=1
    print('CRASH',crashes)
if __name__=='__main__':
    if len(sys.argv)>1:
        _,_,tmp,phase=sys.argv
        recover(Path(tmp),KEY,IDENT,1,1,b'a',grant(KEY,IDENT,1,1,b'a'),phase);sys.exit(2)
    verify()
