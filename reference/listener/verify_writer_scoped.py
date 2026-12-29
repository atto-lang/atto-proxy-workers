"""Execute extracted Rust SQL and independent HMAC construction, not Rust wrapper."""
import sqlite3,re,hmac,struct,itertools,tempfile,subprocess,sys,os
from pathlib import Path
P=Path(__file__).parent
Q=dict(re.findall(r'const (\w+):&str="([^"]+)";', (P/'writer_scoped.rs').read_text()))
V=dict(re.findall(r'const (\w+):&str="([^"]+)";', (P/'writer_authority.rs').read_text()))
C=dict(re.findall(r'const (\w+):&str="([^"]+)";', (P/'writer_completion.rs').read_text()))
A=dict(re.findall(r'const (\w+):&str="([^"]+)";', (P/'writer_auth.rs').read_text()))
ID=b'S'*32; OLD=b'\x07'*32; WORKER=b'\x08'*32; SUP=b'\x09'*32

def commit(k,i,role):return hmac.digest(k,b'atto.listener.writer.'+role+b'.key.v1\0'+i,'sha256')
def tag(k,i,g,op,t,o):return hmac.digest(k,b'atto.listener.writer.scoped.grant.v1\0'+i+struct.pack('>qBqq',g,op,t,o),'sha256')
def conn(p=':memory:'):return sqlite3.connect(p,isolation_level=None,timeout=5)
def legacy(d):
    d.executescript(C['SCHEMA']);d.execute('INSERT INTO writer_policy_v2 VALUES(1,2,4)');d.execute(A['AUTH_SCHEMA']);d.execute(A['AUTH_INSERT'],(ID,hmac.digest(OLD,b'atto.listener.writer.key.v1\0'+ID,'sha256')));d.execute(V['RENAME']);d.executescript(V['GEN_SCHEMA']);d.execute(V['ENQUEUE'],(2,2));d.execute(V['EFFECT'],(1,1))
def names(d):return tuple(d.execute(Q['ROSTER']))
def migrate(d,phase=None):
    d.execute('BEGIN IMMEDIATE');d.execute(Q['RENAME'])
    if phase=='rename':os._exit(73)
    d.execute(Q['ROLE_SCHEMA']);d.execute(Q['ROLE_INSERT'],(ID,commit(WORKER,ID,b'worker'),commit(SUP,ID,b'supervisor')))
    if phase=='roles':os._exit(73)
    d.execute(Q['DROP_OLD'])
    if phase=='drop':os._exit(73)
    d.commit()
    if phase=='commit':os._exit(73)
def authorized(d,k,i,g,op,t,o,provided,mut=None):
    j,w,s=d.execute(Q['ROLE_READ']).fetchone();current=d.execute(Q['GEN']).fetchone()[0]
    role=b'worker' if op==2 else b'supervisor';chosen=w if op==2 else s
    role_ok=hmac.compare_digest(commit(k,i,role),chosen)
    if mut=='role':role_ok=any(hmac.compare_digest(commit(k,i,r),c) for r,c in [(b'worker',w),(b'supervisor',s)])
    return (g==current or mut=='generation') and i==j and role_ok and hmac.compare_digest(tag(k,i,g,op,t,o),provided)
def verify():
    d=conn();legacy(d);before=(d.execute(V['READ']).fetchone(),d.execute(V['GEN']).fetchone(),tuple(d.execute('SELECT * FROM writer_pending')),tuple(d.execute('SELECT * FROM writer_effect')));migrate(d)
    assert before==(d.execute(Q['READ']).fetchone(),d.execute(Q['GEN']).fetchone(),tuple(d.execute('SELECT * FROM writer_pending')),tuple(d.execute('SELECT * FROM writer_effect')))
    checks=0;mut=[0,0];accepted=0
    for k,i,g,op,t,o,valid in itertools.product((OLD,WORKER,SUP,b'X'*32),(ID,b'D'*32),(1,2),range(1,6),(0,1,2),(0,1,2),(False,True)):
        correct=tag(k,i,g,op,t,o);provided=correct if valid else bytes(32)
        want=i==ID and g==1 and valid and k==(WORKER if op==2 else SUP)
        assert authorized(d,k,i,g,op,t,o,provided)==want;checks+=1;accepted+=want
        for ix,m in enumerate(('role','generation')):mut[ix]+=authorized(d,k,i,g,op,t,o,provided,m)!=want
    assert all(mut);print('AUTH',checks,'ACCEPTED',accepted,'MUTATIONS',mut,flush=True)
    # Rotation revokes existing valid completion grants, not signing keys.
    old=tag(WORKER,ID,1,2,2,2);assert authorized(d,WORKER,ID,1,2,2,2,old)
    assert d.execute(Q['ROTATE'],(1,)).rowcount==1;assert not authorized(d,WORKER,ID,1,2,2,2,old)
    assert authorized(d,WORKER,ID,2,2,2,2,tag(WORKER,ID,2,2,2,2))
    d.execute('UPDATE writer_generation SET generation=?',(2**63-1,));assert d.execute(Q['ROTATE'],(2**63-1,)).rowcount==0
    crashes=0;legacy_reject=0
    for mode,phase in itertools.product(('WAL','DELETE'),('rename','roles','drop','commit')):
        with tempfile.TemporaryDirectory() as tmp:
            p=str(Path(tmp)/'db');d=conn(p);d.execute('PRAGMA journal_mode='+mode);legacy(d);oldnames=names(d);d.close()
            r=subprocess.run([sys.executable,__file__,'child',p,phase],timeout=5);assert r.returncode==73
            d=conn(p);assert d.execute('PRAGMA integrity_check').fetchone()==('ok',)
            if phase!='commit':assert names(d)==oldnames;migrate(d)
            assert d.execute(Q['READ']).fetchone()==(2,4);assert d.execute(Q['GEN']).fetchone()==(1,);assert tuple(d.execute('SELECT * FROM writer_pending'))==((2,2),);assert tuple(d.execute('SELECT * FROM writer_effect'))==((1,1),)
            for sql in (V['READ'],V['BIND']):
                try:d.execute(sql)
                except sqlite3.Error:legacy_reject+=1
                else:raise AssertionError('legacy authority readable')
            d.close();crashes+=1
    print('CRASH',crashes,'LEGACY_REJECT',legacy_reject)
if __name__=='__main__':
    if len(sys.argv)>1:migrate(conn(sys.argv[2]),sys.argv[3]);sys.exit(2)
    verify()
