"""Bounded differential model for explicit destination fence installation, not Rust execution."""
import sqlite3,itertools,hashlib,hmac,struct
from pathlib import Path
src=Path(__file__).with_name("destination.rs").read_text()
SCHEMA="CREATE TABLE accepted(id TEXT NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>0),fence INTEGER NOT NULL CHECK(fence>0),payload BLOB NOT NULL,PRIMARY KEY(id,epoch));"
MIGRATE="ALTER TABLE accepted ADD COLUMN committed INTEGER NOT NULL DEFAULT 1 CHECK(typeof(committed)='integer' AND committed IN (0,1));"
RENAME = "ALTER TABLE accepted RENAME TO accepted_v2;"
LOOKUP="SELECT fence,payload=? FROM accepted_v2 WHERE id=? AND epoch=?"
UPDATE="UPDATE accepted_v2 SET fence=? WHERE id=? AND epoch=? AND fence<?"
INSERT="INSERT INTO accepted_v2(id,epoch,fence,payload,committed) VALUES(?,?,?,?,?)"
COMMIT="UPDATE accepted_v2 SET committed=1 WHERE id=? AND epoch=? AND fence=? AND committed=0"
USAGE="SELECT count(*),coalesce(sum(length(CAST(id AS BLOB))+length(payload)+16),0) FROM accepted_v2"
for sql in (SCHEMA,MIGRATE,RENAME,LOOKUP,UPDATE,INSERT,COMMIT,USAGE):
    assert sql in src,sql
KEY=bytes(range(32));SOURCE=b'S'*32;DEST=b'D'*32

def tag(domain,k,e,f,p):
    b=k.encode('utf-8')
    return hmac.digest(KEY,domain+b'\0'+SOURCE+DEST+struct.pack('>Q',len(b))+b+struct.pack('>qq',e,f)+hashlib.sha256(p).digest(),'sha256')

def actual(db,op,k,e,f,p,auth,cap,bc,mutant=None):
    charge=len(k.encode('utf-8'))+len(p)+16
    if e<=0 or f<=0 or charge>bc or not hmac.compare_digest(auth,tag(b'atto.listener.dlq.delivery.v1',k,e,f,p)):return False
    old=db.execute(LOOKUP,(p,k,e)).fetchone()
    commit=op=='accept'
    if old:
        if not old[1] or (f<old[0] and mutant!='stale'):return False
        if f>old[0]:
            assert db.execute(UPDATE,(f,k,e,f)).rowcount==1
            if mutant=='clear':db.execute('UPDATE accepted_v2 SET committed=0 WHERE id=? AND epoch=?',(k,e))
    else:
        n,b=db.execute(USAGE).fetchone()
        if n>=cap or b>bc-charge:return False
        db.execute(INSERT,(k,e,f,p,commit or mutant=='early'))
    if commit or mutant=='early':db.execute(COMMIT,(k,e,f))
    return True

def oracle(state,op,k,e,f,p,authorized,cap,bc):
    out=dict(state);ident=(k,e);charge=len(k.encode())+len(p)+16
    if e<=0 or f<=0 or not authorized or charge>bc:return False,out
    if ident in out:
        prior,old,committed=out[ident]
        if old!=p or f<prior:return False,out
    else:
        if len(out)>=cap or sum(len(x[0].encode())+len(r[1])+16 for x,r in out.items())+charge>bc:return False,out
        committed=False
    out[ident]=(f,p,committed or op=='accept')
    return True,out

def verify():
    db=sqlite3.connect(':memory:');db.execute(SCHEMA)
    db.execute('INSERT INTO accepted VALUES(?,?,?,?)',('legacy',8,1,b'x'))
    db.execute(MIGRATE);db.execute(RENAME)
    assert db.execute('SELECT committed FROM accepted_v2').fetchone()==(1,)
    db.execute('DELETE FROM accepted_v2')
    keys=('a','é\0😀');ps=(b'',b'x',b'yy')
    options=[None]+list(itertools.product((1,2),ps,(False,True)))
    checks=0;mutants=dict.fromkeys(('stale','clear','early'),0)
    for left,right in itertools.product(options,repeat=2):
        state={k:v for k,v in zip(((keys[0],8),(keys[1],8)),(left,right)) if v is not None}
        for op,k,e,f,p,authorized,cap,bc in itertools.product(('install','accept'),keys,(8,9),(1,2,3),ps,(False,True),(1,2),(20,40,60)):
            if len(state)>cap or sum(len(x[0].encode())+len(r[1])+16 for x,r in state.items())>bc:continue
            expected=oracle(state,op,k,e,f,p,authorized,cap,bc)
            token=tag(b'atto.listener.dlq.delivery.v1' if authorized else b'atto.listener.dlq.receipt.v1',k,e,f,p)
            def run(m=None):
                db.execute('DELETE FROM accepted_v2');db.executemany(INSERT,[(x,y,*v) for (x,y),v in state.items()])
                ok=actual(db,op,k,e,f,p,token,cap,bc,m)
                result={(x,y):(f,p,bool(c)) for x,y,f,p,c in db.execute('SELECT id,epoch,fence,payload,committed FROM accepted_v2')}
                return ok,result
            assert run()==expected,(state,op,k,e,f,p,authorized,cap,bc)
            for m in mutants:mutants[m]+=run(m)!=expected
            checks+=1
    assert all(mutants.values()),mutants
    assert checks==41184
    print('EXPLICIT_INSTALL_PASS',checks,'mutants',mutants,'migration PASS')
if __name__=='__main__':verify()
