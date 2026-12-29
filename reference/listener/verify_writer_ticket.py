"""Extract Rust SQL, execute independent HMAC and transaction model; not Rust execution."""
from verify_writer_scoped import *
Q5=dict(re.findall(r'const (\w+):&str="([^"]+)";', (P/'writer_ticket.rs').read_text()))
ROOT=b'R'*32

def derive(k,i,g,t,o):return hmac.digest(k,b'atto.listener.writer.ticket.key.v1\0'+i+struct.pack('>qqq',g,t,o),'sha256')
def sign(k,i,g,op,t,o):return hmac.digest(k,b'atto.listener.writer.ticket.grant.v1\0'+i+struct.pack('>qBqq',g,op,t,o),'sha256')
def adopt(d,phase=None):
    d.execute('BEGIN IMMEDIATE');d.execute(Q5['RENAME'])
    if phase=='rename':os._exit(73)
    assert d.execute(Q5['REKEY'],(commit(ROOT,ID,b'worker'),commit(WORKER,ID,b'worker'))).rowcount==1
    if phase=='key':os._exit(73)
    d.commit()
    if phase=='commit':os._exit(73)
def auth(d,k,i,g,op,t,o,tag,mut=None):
    j,w,s=d.execute(Q5['ROLE_READ']).fetchone();current=d.execute(Q5['GEN']).fetchone()[0]
    if i!=j or g!=current or not hmac.compare_digest(commit(k,i,b'worker' if op==2 else b'supervisor'),w if op==2 else s):return False
    if op==2:
        if min(g,t,o)<=0:return False
        k=derive(k,i,g,1 if mut=='ticket' else t,1 if mut=='owner' else o)
    return hmac.compare_digest(sign(k,i,g,op,t,o),tag)
def complete(d,g,t,o,k):
    d.execute('BEGIN IMMEDIATE');ok=False
    if auth(d,ROOT,ID,g,2,t,o,sign(k,ID,g,2,t,o)):
        p=d.execute(Q5['LOOKUP'],(t,)).fetchone()
        if p:ok=p==(o,)
        elif d.execute(Q5['HEAD']).fetchone()==(t,o):
            d.execute(Q5['EFFECT'],(t,o));assert d.execute(Q5['CANCEL'],(t,o)).rowcount==1;ok=True
    if ok:d.commit()
    else:d.rollback()
    return ok

def verify():
    d=conn();legacy(d);migrate(d);adopt(d);cases=allowed=0;mutants=[0,0]
    for i,g,t,o,ki,kg,kt,ko in itertools.product((ID,b'D'*32),(1,2),(1,2),(1,2),(ID,b'D'*32),(1,2),(1,2),(1,2)):
        k=derive(ROOT,ki,kg,kt,ko);tag=sign(k,i,g,2,t,o)
        want=i==ID and g==1 and (i,g,t,o)==(ki,kg,kt,ko)
        assert auth(d,ROOT,i,g,2,t,o,tag)==want;cases+=1;allowed+=want
        for n,m in enumerate(('ticket','owner')):mutants[n]+=auth(d,ROOT,i,g,2,t,o,tag,m)!=want
    assert all(mutants)
    k=derive(ROOT,ID,1,2,2);assert not complete(d,1,2,2,derive(ROOT,ID,1,1,1));assert complete(d,1,2,2,k);assert complete(d,1,2,2,k)
    for old in (WORKER,ROOT,SUP):assert not auth(d,ROOT,ID,1,2,2,2,sign(old,ID,1,2,2,2))
    for op in (1,3,4,5):
        assert auth(d,SUP,ID,1,op,0,0,sign(SUP,ID,1,op,0,0));assert not auth(d,SUP,ID,1,op,0,0,sign(k,ID,1,op,0,0))
    assert d.execute(Q5['ROTATE'],(1,)).rowcount==1;assert not complete(d,1,2,2,k);assert not complete(d,2,2,2,k);assert complete(d,2,2,2,derive(ROOT,ID,2,2,2))
    print('AUTH',cases,'ALLOWED',allowed,'MUTANTS',mutants,flush=True)
    crashes=0
    for mode,phase in itertools.product(('WAL','DELETE'),('rename','key','commit')):
        with tempfile.TemporaryDirectory() as tmp:
            p=str(Path(tmp)/'db');d=conn(p);d.execute('PRAGMA journal_mode='+mode);legacy(d);migrate(d);d.close()
            r=subprocess.run([sys.executable,__file__,'child',p,phase],timeout=5);assert r.returncode==73;d=conn(p)
            assert d.execute('PRAGMA integrity_check').fetchone()==('ok',)
            if phase!='commit':assert d.execute(Q['READ']).fetchone()==(2,4);assert d.execute(Q['ROLE_READ']).fetchone()[1]==commit(WORKER,ID,b'worker');adopt(d)
            assert d.execute(Q5['READ']).fetchone()==(2,4);assert d.execute(Q5['ROLE_READ']).fetchone()[1]==commit(ROOT,ID,b'worker')
            assert tuple(d.execute('SELECT * FROM writer_pending'))==((2,2),);assert tuple(d.execute('SELECT * FROM writer_effect'))==((1,1),)
            try:d.execute(Q['READ'])
            except sqlite3.Error:pass
            else:raise AssertionError('legacy policy accessible')
            d.close();crashes+=1
    print('CRASH',crashes)
if __name__=='__main__':
    if len(sys.argv)>1:adopt(conn(sys.argv[2]),sys.argv[3]);sys.exit(2)
    verify()
