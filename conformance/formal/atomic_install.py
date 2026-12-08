"""Single-host POSIX snapshot install reference, trusted private directory.
Caller must supply authenticated current restore authorization and expected digest.
No live database replacement, external lock integration, or power-loss proof.
"""
import hashlib, os, fcntl, struct, tempfile, subprocess, sys, itertools
from pathlib import Path
MAX=(1<<63)-1
LIMIT=65536
HEADER=struct.Struct('>8sQQ32s')
MAGIC=b'ATTOINS1'

def read(root):
    path=root/'current'
    try:
        with path.open('rb') as f:
            raw=f.read(HEADER.size+LIMIT+1)
    except FileNotFoundError:return (0,0,b'')
    if len(raw)<HEADER.size or len(raw)>HEADER.size+LIMIT:raise ValueError('invalid length')
    magic,t,g,d=HEADER.unpack_from(raw);payload=raw[HEADER.size:]
    if magic!=MAGIC or not 0<t<=MAX or not 0<g<=MAX or hashlib.sha256(payload).digest()!=d:raise ValueError('invalid snapshot')
    return t,g,payload

def syncdir(root):
    fd=os.open(root,os.O_RDONLY|os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)

def install(root,expected,token,gen,payload,digest,crash=None):
    if not (0<=expected<=MAX and 0<token<=MAX and 0<gen<=MAX and len(payload)<=LIMIT and hashlib.sha256(payload).digest()==digest):return False
    # Permanent lock inode; all writers must use this lock and never unlink it.
    with (root/'lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        t,g,p=read(root)
        if token==t:
            if (gen,p)!=(g,payload):return False
            # A retry after an interrupted directory fsync must make it durable.
            syncdir(root);return True
        if t!=expected or token<=t:return False
        fd,name=tempfile.mkstemp(prefix='.stage-',dir=root)
        try:
            with os.fdopen(fd,'wb') as f:
                f.write(HEADER.pack(MAGIC,token,gen,digest)+payload);f.flush()
                if crash=='written':os._exit(73)
                os.fsync(f.fileno())
                if crash=='file_synced':os._exit(73)
            os.replace(name,root/'current')
            if crash=='renamed':os._exit(73)
            syncdir(root)
            if crash=='dir_synced':os._exit(73)
            return True
        finally:
            if os.path.exists(name):os.unlink(name)

def digest(p):return hashlib.sha256(p).digest()
def model(s,e,t,g,p,d):
    old,og,op=s
    if not (0<=e<=MAX and 0<t<=MAX and 0<g<=MAX and len(p)<=LIMIT and digest(p)==d):return False,s
    if t==old:return (g,p)==(og,op),s
    if e!=old or t<=old:return False,s
    return True,(t,g,p)
def verify():
    comparisons=0;mutants=dict.fromkeys(('no_expected','allow_stale','same_token_replace','no_digest'),0)
    for s in [(0,0,b'')]+list(itertools.product((1,2,MAX),(1,2),(b'a',b'b'))):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            for e,t,g,p,valid in itertools.product((0,1,2,MAX),(0,1,2,MAX),(0,1,2),(b'a',b'b'),(False,True)):
                if s[0]: (root/'current').write_bytes(HEADER.pack(MAGIC,s[0],s[1],digest(s[2]))+s[2])
                elif (root/'current').exists():(root/'current').unlink()
                d=digest(p) if valid else bytes(32);want=model(s,e,t,g,p,d)
                got=install(root,e,t,g,p,d),read(root);assert got==want,(s,e,t,g,p,valid,got,want);comparisons+=1
                old,og,op=s
                if g>0 and t>0:
                    for m in mutants:
                        ok=valid or m=='no_digest'
                        if t==old:ok=ok and ((g,p)==(og,op) or m=='same_token_replace')
                        else:ok=ok and (e==old or m=='no_expected') and (t>old or m=='allow_stale')
                        mutants[m]+=ok!=want[0]
    assert all(mutants.values());print('MODEL',comparisons,mutants)
    crashes=races=0
    for phase in ('written','file_synced','renamed','dir_synced'):
        for initial in (False,True):
            with tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp);old=1 if initial else 0
                if initial:assert install(root,0,1,1,b'old',digest(b'old'))
                result=subprocess.run([sys.executable,__file__,'child',tmp,str(old),str(old+1),'1','new',phase]);assert result.returncode==73
                expected=(old+1,1,b'new') if phase in ('renamed','dir_synced') else ((1,1,b'old') if initial else (0,0,b''))
                assert read(root)==expected;assert install(root,old,old+1,1,b'new',digest(b'new'));assert read(root)==(old+1,1,b'new');crashes+=1
    for _ in range(8):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);cmd=[sys.executable,__file__,'child',tmp,'0','1','1']
            a=subprocess.Popen(cmd+['a','none']);b=subprocess.Popen(cmd+['b','none']);assert sorted((a.wait(),b.wait()))==[0,2]
            assert read(root) in ((1,1,b'a'),(1,1,b'b'));races+=1
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);assert install(root,0,1,1,b'x',digest(b'x'));(root/'current').write_bytes(b'corrupt')
        try:install(root,1,2,1,b'y',digest(b'y'))
        except ValueError:pass
        else:raise AssertionError('corrupt manifest admitted')
    print('CRASH',crashes,'RACE',races,'CORRUPTION',1)
if __name__=='__main__':
    if len(sys.argv)>1:
        _,_,root,e,t,g,p,phase=sys.argv;p=p.encode();sys.exit(0 if install(Path(root),int(e),int(t),int(g),p,digest(p),phase) else 2)
    verify()
