"""Local trusted anchor; no external service, rollback or live database guarantee."""
import contextlib, hashlib, hmac, itertools, os, sqlite3, struct, tempfile
from pathlib import Path
from atomic_install import MAX
from bootstrap_recovery import DOMAIN, KEY, IDENT, OTHER, grant, recover
from runtime_seal import open_sealed
SCHEMA="CREATE TABLE anchor(id INTEGER PRIMARY KEY CHECK(id=1), revision INTEGER NOT NULL CHECK(revision>=1), certificate BLOB NOT NULL CHECK(length(certificate)=112))"
READ="SELECT revision,certificate FROM anchor WHERE id=1"
UPDATE="UPDATE anchor SET revision=?,certificate=? WHERE id=1 AND revision=?"
def token(cert,key,identity):
    if len(key)!=32 or len(identity)!=32 or identity==bytes(32) or len(cert)!=112 or cert[:32]!=identity:raise ValueError('identity')
    if not hmac.compare_digest(hmac.digest(key,DOMAIN+cert[:80],'sha256'),cert[80:]):raise ValueError('tag')
    t,g=struct.unpack('>QQ',cert[32:48])
    if not(0<t<=MAX and 0<g<=MAX):raise ValueError('counter')
    return t
def connect(path):
    return sqlite3.connect(path.resolve().as_uri()+'?mode=rw',uri=True,isolation_level=None,timeout=0)
def load(db,key,identity):
    rows=db.execute(READ).fetchall()
    if len(rows)!=1:raise ValueError('anchor missing')
    r,cert=rows[0]
    if type(r)!=int or not 1<=r<=MAX or type(cert)!=bytes:raise ValueError('anchor malformed')
    return r,cert,token(cert,key,identity)
def provision(path,key,identity,cert):
    token(cert,key,identity)
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600);os.close(fd)
    with contextlib.closing(connect(path)) as db:
        db.execute('BEGIN IMMEDIATE');db.execute(SCHEMA);db.execute('INSERT INTO anchor VALUES(1,1,?)',(cert,));db.commit()
def publish(path,key,identity,expected,cert):
    try:
        t=token(cert,key,identity)
        if type(expected)!=int or not 1<=expected<MAX:return False
        with contextlib.closing(connect(path)) as db:
            db.execute('BEGIN IMMEDIATE');r,old,prior=load(db,key,identity)
            if r==expected+1 and cert==old:db.commit();return True
            if r!=expected or t<=prior:return False
            if db.execute(UPDATE,(r+1,cert,r)).rowcount!=1:raise ValueError('CAS')
            db.commit();return True
    except (sqlite3.Error,ValueError):return False
@contextlib.contextmanager
def open_fresh(path,root,key,identity):
    # Reservation excludes all cooperating publishers until scope exits.
    # Anchor first, then filesystem lock; never reverse this order.
    with contextlib.closing(connect(path)) as db:
        db.execute('BEGIN IMMEDIATE');r,cert,_=load(db,key,identity)
        with open_sealed(root,key,identity,cert) as snapshot:yield r,snapshot
        db.rollback()
def admitted(path,root,key,identity):
    try:
        with open_fresh(path,root,key,identity):return True
    except (sqlite3.Error,OSError,ValueError):return False
def verify():
    certs=[grant(KEY,IDENT,t,1,p) for t,p in itertools.product((1,2,MAX),(b'a',b'b'))]
    invalid=grant(KEY,OTHER,2,1,b'a');bad=bytes(112)
    checks=0;mutants=[0,0,0]
    with tempfile.TemporaryDirectory() as tmp:
        path=Path(tmp)/'anchor.db';provision(path,KEY,IDENT,certs[0])
        for r,old,e,c in itertools.product((1,2,MAX),certs,(0,1,2,MAX-1,MAX),certs+[invalid,bad]):
            with contextlib.closing(connect(path)) as db:db.execute(UPDATE,(r,old,db.execute(READ).fetchone()[0]))
            valid=c in certs and 1<=e<MAX
            advance=valid and r==e and token(c,KEY,IDENT)>token(old,KEY,IDENT)
            retry=valid and r==e+1 and c==old
            want=advance or retry;assert publish(path,KEY,IDENT,e,c)==want
            with contextlib.closing(connect(path)) as db:assert db.execute(READ).fetchone()==((r+1,c) if advance else (r,old))
            mutants[0]+=bool(valid and not retry and r!=e and token(c,KEY,IDENT)>token(old,KEY,IDENT))
            mutants[1]+=bool(valid and r==e and token(c,KEY,IDENT)<=token(old,KEY,IDENT))
            mutants[2]+=bool(valid and r==e+1 and c!=old)
            checks+=1
    assert all(mutants);print('MODEL',checks,'MUTANTS',mutants)
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)/'snapshot';root.mkdir();path=Path(tmp)/'anchor.db';a,b=certs[0],certs[2]
        assert recover(root,KEY,IDENT,1,1,b'a',a)
        assert not admitted(path,root,KEY,IDENT) and not path.exists()
        provision(path,KEY,IDENT,a)
        for journal in ('DELETE','WAL'):
            with contextlib.closing(connect(path)) as db:assert db.execute('PRAGMA journal_mode='+journal).fetchone()[0].upper()==journal
            with open_fresh(path,root,KEY,IDENT) as v:
                assert v==(1,(1,1,b'a'));assert not publish(path,KEY,IDENT,1,b)
                assert not admitted(path,root,KEY,IDENT)
        assert publish(path,KEY,IDENT,1,b);assert publish(path,KEY,IDENT,1,b)
        assert not admitted(path,root,KEY,IDENT)
        assert not publish(path,KEY,IDENT,2,a)
        with contextlib.closing(connect(path)) as db:db.execute('DELETE FROM anchor')
        assert not admitted(path,root,KEY,IDENT);assert not publish(path,KEY,IDENT,2,b)
    print('INTEGRATION', 'DELETE/WAL exclusion, stale snapshot, missing anchor, retry and regression passed')
if __name__=='__main__':verify()
