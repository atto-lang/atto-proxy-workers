"""Single-host bootstrap recovery reference, new dedicated private directory.
No runtime use before seal; trusted external grant issuer and storage required.
"""
import hashlib,hmac,os,fcntl,struct,stat,tempfile,subprocess,sys,itertools
from pathlib import Path
from atomic_install import MAX,LIMIT,HEADER,MAGIC,read,syncdir,digest
DOMAIN=b'atto.listener.bootstrap.v3\0'
STAGE='.bootstrap-stage-v3'
KEY=bytes(range(32)) # test fixture only
IDENT=b'I'*32
OTHER=b'J'*32

def grant(key,identity,t,g,p):
    if len(key)!=32 or len(identity)!=32 or identity==bytes(32) or not(0<t<=MAX and 0<g<=MAX and len(p)<=LIMIT):raise ValueError('invalid grant fields')
    body=identity+struct.pack('>QQ',t,g)+digest(p)
    return body+hmac.digest(key,DOMAIN+body,'sha256')
def exists(path):
    try:path.lstat();return True
    except FileNotFoundError:return False
def exact(path,value):
    try:
        with path.open('rb') as f:return f.read(len(value)+1)==value
    except FileNotFoundError:return False
def cleanup(root):
    p=root/STAGE
    if exists(p):
        s=p.lstat()
        if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1:raise ValueError('invalid stage')
        p.unlink();syncdir(root)
def durable_write(root,name,content,crash):
    fd=os.open(root/STAGE,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,'wb') as f:
        f.write(content);f.flush()
        if crash==name+'-written':os._exit(73)
        os.fsync(f.fileno())
        if crash==name+'-synced':os._exit(73)
    os.replace(root/STAGE,root/name)
    if crash==name+'-renamed':os._exit(73)
    syncdir(root)
    if crash==name+'-durable':os._exit(73)
def recover(root,key,identity,t,g,p,certificate,crash=None):
    try:expected=grant(key,identity,t,g,p)
    except (ValueError,struct.error):return False
    if not hmac.compare_digest(expected,certificate):return False
    with (root/'lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        intent=root/'intent';seal=root/'seal';current=root/'current'
        # Seal is never cleared; exact retry only. Do not rewrite a missing snapshot.
        if exists(seal):
            if not exact(seal,expected) or not exact(intent,expected) or read(root)!=(t,g,p):return False
            cleanup(root);syncdir(root);return True
        if exists(intent):
            if not exact(intent,expected):return False
            if exists(current) and read(root)!=(t,g,p):return False
        elif exists(current):return False
        cleanup(root)
        if not exists(intent):durable_write(root,'intent',expected,crash)
        if not exists(current):durable_write(root,'current',HEADER.pack(MAGIC,t,g,digest(p))+p,crash)
        durable_write(root,'seal',expected,crash)
        return True

def oracle(state,choice,valid):
    # 0 absent, 1 intent only, 2 exact current, 3 sealed, 4 missing after seal,
    # 5 current without intent, 6 mismatched current, 7 mismatched seal.
    ok=valid and (state==0 or choice==0 and state in (1,2,3))
    return ok,3 if ok else state

def setup(root,state):
    tag=grant(KEY,IDENT,1,1,b'a')
    if state in (1,2,3,4,6,7):(root/'intent').write_bytes(tag)
    if state in (2,3,5,6,7):
        p=b'b' if state==6 else b'a';(root/'current').write_bytes(HEADER.pack(MAGIC,1,1,digest(p))+p)
    if state in (3,4,7):(root/'seal').write_bytes(tag if state!=7 else b'wrong')
def snapshot(root):return tuple((n,(root/n).read_bytes()) for n in ('intent','current','seal') if exists(root/n))
def verify_model():
    cases=0;rejected=0;mutants=dict.fromkeys(('ignore_auth','ignore_intent','missing_sealed','adopt_orphan'),0)
    choices=[(IDENT,1,1,b'a'),(OTHER,1,1,b'a'),(IDENT,2,1,b'a'),(IDENT,1,2,b'a'),(IDENT,1,1,b'b')]
    for state,choice,valid,stage in itertools.product(range(8),range(len(choices)),(False,True),(False,True)):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);setup(root,state)
            if stage:(root/STAGE).write_bytes(b'orphan')
            before=snapshot(root);i,t,g,p=choices[choice];tag=grant(KEY,i,t,g,p);tag=tag if valid else bytes(len(tag))
            want,_=oracle(state,choice,valid);got=recover(root,KEY,i,t,g,p,tag);assert got==want,(state,choice,valid,stage)
            if got:
                assert read(root)==(t,g,p) and exact(root/'intent',tag) and exact(root/'seal',tag) and not exists(root/STAGE)
            else:assert snapshot(root)==before
            cases+=1;rejected+=not got
            mutants['ignore_auth']+=oracle(state,choice,True)[0]!=want if not valid else 0
            mutants['ignore_intent']+=bool(valid and state==1 and choice!=0)
            mutants['missing_sealed']+=bool(valid and state==4 and choice==0)
            mutants['adopt_orphan']+=bool(valid and state==5 and choice==0)
    assert all(mutants.values());print('MODEL',cases,'rejected',rejected,'abstract mutants',mutants)
def verify_crashes():
    tag=grant(KEY,IDENT,1,1,b'a');crashes=0
    for name,phase in itertools.product(('intent','current','seal'),('written','synced','renamed','durable')):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);pid=os.fork()
            if pid==0:
                recover(root,KEY,IDENT,1,1,b'a',tag,name+'-'+phase);os._exit(2)
            assert os.waitstatus_to_exitcode(os.waitpid(pid,0)[1])==73
            assert recover(root,KEY,IDENT,1,1,b'a',tag);assert read(root)==(1,1,b'a');assert exact(root/'seal',tag);assert not exists(root/STAGE)
            (root/'current').unlink();assert not recover(root,KEY,IDENT,1,1,b'a',tag);assert not exists(root/'current');crashes+=1
    print('CRASH',crashes)
def verify_races():
    races=0
    for _ in range(8):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);pids=[]
            for payload in (b'a',b'b'):
                pid=os.fork()
                if pid==0:os._exit(0 if recover(root,KEY,IDENT,1,1,payload,grant(KEY,IDENT,1,1,payload)) else 2)
                pids.append(pid)
            assert sorted(os.waitstatus_to_exitcode(os.waitpid(pid,0)[1]) for pid in pids)==[0,2]
            p=read(root)[2];assert exact(root/'seal',grant(KEY,IDENT,1,1,p));races+=1
    print('RACES',races)
if __name__=='__main__':
    if len(sys.argv)>1:
        _,mode,tmp,arg=sys.argv;p=b'a' if mode=='child' else arg.encode();sys.exit(0 if recover(Path(tmp),KEY,IDENT,1,1,p,grant(KEY,IDENT,1,1,p),arg if mode=='child' else None) else 2)
    verify_model();verify_crashes();verify_races()
