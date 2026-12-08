"""Execute extracted Rust SQL and independent HMAC gate, not Rust wrapper."""
from verify_writer_scoped import *
NEW=b'\x0a'*32
MAX=2**63-1

def sig(k,i,g,n):return hmac.digest(k,b'atto.listener.writer.rekey.v1\0'+i+struct.pack('>q',g)+commit(n,i,b'worker'),'sha256')
def state(d):return d.execute(Q['ROLE_READ']).fetchone(),d.execute(Q['GEN']).fetchone()[0]
def rekey(d,k,i,e,n,t,crash=None):
    d.execute('BEGIN IMMEDIATE');(j,w,s),g=state(d);c=commit(n,i,b'worker')
    ok=0<e<MAX and e==g and i==j and n!=bytes(32) and n!=k and c!=w and hmac.compare_digest(commit(k,i,b'supervisor'),s) and hmac.compare_digest(sig(k,i,e,n),t)
    if ok:
        assert d.execute(Q['REKEY'],(c,w)).rowcount==1
        if crash=='key':os._exit(73)
        assert d.execute(Q['ROTATE'],(g,)).rowcount==1
        if crash=='generation':os._exit(73)
        d.commit()
        if crash=='commit':os._exit(73)
    else:d.rollback()
    return ok

def verify_rekey():
    d=conn();legacy(d);migrate(d);before=state(d);cases=allowed=0
    for k,i,g,n,valid in itertools.product((OLD,WORKER,SUP,NEW),(ID,b'D'*32),(0,1,2,MAX),(bytes(32),WORKER,SUP,NEW,b'Z'*32),(False,True)):
        d.execute('UPDATE writer_roles SET worker=?',(before[0][1],));d.execute('UPDATE writer_generation SET generation=1')
        t=sig(k,i,g,n) if valid else bytes(32)
        want=k==SUP and i==ID and g==1 and n in (NEW,b'Z'*32) and valid
        assert rekey(d,k,i,g,n,t)==want
        assert state(d)==((ID,commit(n,ID,b'worker'),before[0][2]),2) if want else state(d)==before
        cases+=1;allowed+=want
    print('REKEY',cases,'ALLOWED',allowed,flush=True)
    crashes=0
    for mode,phase in itertools.product(('WAL','DELETE'),('key','generation','commit')):
        with tempfile.TemporaryDirectory() as tmp:
            p=str(Path(tmp)/'db');d=conn(p);d.execute('PRAGMA journal_mode='+mode);legacy(d);migrate(d);b=state(d);d.close()
            r=subprocess.run([sys.executable,__file__,'child',p,phase],timeout=5);assert r.returncode==73
            d=conn(p);want=((ID,commit(NEW,ID,b'worker'),b[0][2]),2) if phase=='commit' else b;assert state(d)==want
            assert d.execute('PRAGMA integrity_check').fetchone()==('ok',)
            if phase!='commit':assert rekey(d,SUP,ID,1,NEW,sig(SUP,ID,1,NEW))
            assert not authorized(d,WORKER,ID,2,2,2,2,tag(WORKER,ID,2,2,2,2))
            assert authorized(d,NEW,ID,2,2,2,2,tag(NEW,ID,2,2,2,2))
            assert not authorized(d,NEW,ID,1,2,2,2,tag(NEW,ID,1,2,2,2))
            assert not rekey(d,SUP,ID,1,NEW,sig(SUP,ID,1,NEW));d.close();crashes+=1
    print('CRASH',crashes)
if __name__=='__main__':
    if len(sys.argv)>1:rekey(conn(sys.argv[2]),SUP,ID,1,NEW,sig(SUP,ID,1,NEW),sys.argv[3]);sys.exit(2)
    verify_rekey()
