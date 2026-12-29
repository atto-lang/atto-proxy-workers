"""Single-host provisioned snapshot installer. Trusted private directory; no old writers."""
import os, fcntl, stat, tempfile, subprocess, sys, itertools
from pathlib import Path
from atomic_install import MAX, LIMIT, HEADER, MAGIC, read, syncdir, digest
MARK=b'ATTO-PROVISIONED-1\n'
STAGE='.install-stage-v2'
def present(path):
    try:path.lstat();return True
    except FileNotFoundError:return False
def marker_ok(root):
    try:
        with (root/'provisioned').open('rb') as f:return f.read(len(MARK)+1)==MARK
    except FileNotFoundError:return False
def clear_stage(root):
    p=root/STAGE
    try:s=p.lstat()
    except FileNotFoundError:return
    if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1:raise ValueError('invalid staging entry')
    p.unlink();syncdir(root)
def write_snapshot(root,t,g,p,d,crash):
    fd=os.open(root/STAGE,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    try:
        with os.fdopen(fd,'wb') as f:
            f.write(HEADER.pack(MAGIC,t,g,d)+p);f.flush()
            if crash=='written':os._exit(73)
            os.fsync(f.fileno())
            if crash=='synced':os._exit(73)
        os.replace(root/STAGE,root/'current')
        if crash=='renamed':os._exit(73)
        syncdir(root)
        if crash=='durable':os._exit(73)
    finally:clear_stage(root)
def apply(root,mode,expected,t,g,p,d,crash=None):
    if mode not in ('provision','install') or not (0<=expected<=MAX and 0<t<=MAX and 0<g<=MAX and len(p)<=LIMIT and digest(p)==d):return False
    with (root/'lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        if mode=='provision':
            # Explicit, externally authorized one-time provisioning only.
            if expected!=0 or any(present(root/n) for n in ('provisioned','current',STAGE)):return False
            with (root/'provisioned').open('xb') as f:
                f.write(MARK);f.flush();os.fsync(f.fileno())
            syncdir(root)
            if crash=='marked':os._exit(73)
        else:
            if not marker_ok(root):return False
            old,og,op=read(root)
            if old==0:return False  # never infer bootstrap from missing current
            clear_stage(root)
            if t==old:
                if (g,p)!=(og,op):return False
                syncdir(root);return True
            if expected!=old or t<=old:return False
        write_snapshot(root,t,g,p,d,crash);return True
def verify():
    cases=0;mutants=[0,0,0]
    for marked,old,stage,mode,e,t in itertools.product((False,True),(0,1,2),(False,True),('provision','install'),(0,1,2),(1,2,3)):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            if marked:(root/'provisioned').write_bytes(MARK)
            if old:(root/'current').write_bytes(HEADER.pack(MAGIC,old,1,digest(b'x'))+b'x')
            if stage:(root/STAGE).write_bytes(b'orphan')
            want=(not marked and not old and not stage and e==0) if mode=='provision' else (marked and old>0 and (t==old or (e==old and t>old)))
            got=apply(root,mode,e,t,1,b'x',digest(b'x'));assert got==want,(marked,old,stage,mode,e,t)
            assert read(root)[0]==(t if want else old)
            assert marker_ok(root)==(marked or (want and mode=='provision'))
            assert present(root/STAGE)==(stage and not (mode=='install' and marked and old>0))
            if mode=='install':
                mutants[0]+=want!=(marked and (t==old or (e==old and t>old)))
                mutants[1]+=want!=(old>0 and (t==old or (e==old and t>old)))
            else:mutants[2]+=want!=(not old and not stage and e==0)
            cases+=1
    assert all(mutants);print('MODEL',cases,'abstract mutants',mutants)
    crashes=0
    for mode,phase in [(m,p) for m in ('provision','install') for p in ('written','synced','renamed','durable')]+[('provision','marked')]:
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);old=int(mode=='install')
            if old:assert apply(root,'provision',0,1,1,b'x',digest(b'x'))
            cmd=[sys.executable,__file__,'child',tmp,mode,str(old),str(old+1),phase]
            assert subprocess.run(cmd).returncode==73
            visible=phase in ('renamed','durable')
            assert read(root)[0]==(old+1 if visible else old)
            assert marker_ok(root)
            if not old and not visible:
                assert not apply(root,'provision',0,1,1,b'x',digest(b'x'))
                assert not apply(root,'install',0,1,1,b'x',digest(b'x'))
            else:
                assert apply(root,'install',old,old+1,1,b'x',digest(b'x'))
                assert not present(root/STAGE)
            crashes+=1
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);assert apply(root,'provision',0,1,1,b'x',digest(b'x'))
        for _ in range(16):
            assert subprocess.run([sys.executable,__file__,'child',tmp,'install','1','2','written']).returncode==73
            assert sorted(p.name for p in root.iterdir())==[STAGE,'current','lock','provisioned']
        assert apply(root,'install',1,2,1,b'x',digest(b'x'))
        assert not present(root/STAGE)
        (root/'current').unlink();assert not apply(root,'install',0,3,1,b'x',digest(b'x'));assert not apply(root,'provision',0,3,1,b'x',digest(b'x'))
    print('CRASH',crashes,'repeated staging exits',16,'missing snapshot regression',1)
if __name__=='__main__':
    if len(sys.argv)>1:
        _,_,root,mode,e,t,phase=sys.argv
        sys.exit(0 if apply(Path(root),mode,int(e),int(t),1,b'x',digest(b'x'),phase) else 2)
    verify()
