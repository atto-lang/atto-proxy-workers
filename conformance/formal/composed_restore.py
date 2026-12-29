"""Bounded composed restore reference: one anchor, authenticated actors abstracted.
A transactionally inserted effect row is the only protected effect.
"""
import collections, itertools, os, sqlite3, subprocess, sys, tempfile, threading
MAX=2
SCHEMA='''CREATE TABLE gate(id INTEGER PRIMARY KEY CHECK(id=1), token INTEGER NOT NULL CHECK(token>=0), owner INTEGER NOT NULL CHECK(owner>=0), generation INTEGER NOT NULL CHECK(generation>=0), worker INTEGER NOT NULL CHECK(worker>=0), committed INTEGER NOT NULL CHECK(committed IN (0,1)), revision INTEGER NOT NULL CHECK(revision>=0), CHECK(owner>0 OR (generation=0 AND worker=0 AND committed=0)), CHECK(committed=0 OR worker>0)); CREATE TABLE effects(token INTEGER PRIMARY KEY CHECK(token>0));'''
READ='SELECT token,owner,generation,worker,committed,revision FROM gate WHERE id=1'
SQL={
 'begin':'UPDATE gate SET token=token+1,owner=? WHERE id=1 AND owner=0 AND token=? AND token<? AND revision=?',
 'claim':'UPDATE gate SET generation=generation+1,worker=? WHERE id=1 AND token=? AND owner=? AND generation=? AND generation<? AND worker=0 AND committed=0',
 'commit':'UPDATE gate SET committed=1 WHERE id=1 AND token=? AND owner=? AND generation=? AND worker=? AND committed=0',
 'abort':'UPDATE gate SET worker=0 WHERE id=1 AND token=? AND owner=? AND generation=? AND worker=? AND committed=0',
 'release':'UPDATE gate SET owner=0,generation=0,worker=0,committed=0 WHERE id=1 AND token=? AND owner=? AND (worker=0 OR committed=1)',
 'publish':'UPDATE gate SET revision=revision+1 WHERE id=1 AND owner=0 AND revision=? AND revision<?',
}
START=(0,0,0,0,0,0,0)
MUTANTS={'release_live':'release','no_quiet':'release','stale_token':'commit','publish_active':'publish','no_owner':'claim'}
def connect(path=':memory:'):
    db=sqlite3.connect(path,isolation_level=None,timeout=5);db.execute('PRAGMA synchronous=FULL');return db
def init(db):
    db.executescript(SCHEMA);db.execute('INSERT INTO gate VALUES(1,0,0,0,0,0,0)')
def read(db):
    return (*db.execute(READ).fetchone(),sum(1<<r[0] for r in db.execute('SELECT token FROM effects')))
def load(db,s):
    db.execute('UPDATE gate SET token=?,owner=?,generation=?,worker=?,committed=?,revision=? WHERE id=1',s[:6]);db.execute('DELETE FROM effects');db.executemany('INSERT INTO effects VALUES(?)',[(i,) for i in range(1,MAX+1) if s[-1]&(1<<i)])
# Action (kind, outer token, owner, generation, worker, revision, authenticated, quiet).
def apply(db,a,mut=None,persist=True):
    k,t,o,g,w,r,auth,q=a;db.execute('BEGIN IMMEDIATE');ok=False
    try:
        if auth and (k=='publish' or o>0) and (k not in ('claim','commit','abort') or w>0) and (k not in ('abort','release') or q or mut=='no_quiet'):
            sql=SQL[k]
            args={'begin':(o,t,MAX,r),'claim':(w,t,o,g,MAX),'commit':(t,o,g,w),'abort':(t,o,g,w),'release':(t,o),'publish':(r,MAX)}[k]
            if mut=='release_live':sql=sql.replace(' AND (worker=0 OR committed=1)','')
            if mut=='stale_token':sql=sql.replace('token=? AND ','');args=args[1:]
            if mut=='publish_active':sql=sql.replace('owner=0 AND ','')
            if mut=='no_owner':sql=sql.replace('owner=?','owner>0');args=(w,t,g,MAX)
            ok=db.execute(sql,args).rowcount==1
            if ok and k=='commit':
                # Read actual token from gate: even a defective stale-token guard
                # cannot manufacture another identity for the same transactional effect.
                db.execute('INSERT INTO effects VALUES(?)',(db.execute(READ).fetchone()[0],))
        if ok and persist:db.commit()
        else:db.rollback()
    except BaseException:
        db.rollback();raise
    return ok,read(db)
def model(s,a):
    t,o,g,w,c,r,e=s;k,at,ao,ag,aw,ar,auth,q=a
    if not auth:return False,s
    if k=='begin' and not o and ao>0 and at==t and t<MAX and ar==r:return True,(t+1,ao,0,0,0,r,e)
    if k=='publish' and not o and ar==r and r<MAX:return True,(t,0,0,0,0,r+1,e)
    if ao>0 and at==t and ao==o:
        if k=='release' and q and (not w or c):return True,(t,0,0,0,0,r,e)
        if aw>0 and ag==g:
            if k=='claim' and not w and not c and g<MAX:return True,(t,o,g+1,aw,c,r,e)
            if aw==w and not c:
                if k=='commit':return True,(t,o,g,w,1,r,e|(1<<t))
                if k=='abort' and q:return True,(t,o,g,0,0,r,e)
    return False,s
def actions(s):
    # All in-range IDs, counter values and auth bits; quiet relevant only for release/abort.
    V=range(MAX+1)
    for t,o,r,a in itertools.product(V,(1,2),V,(False,True)):yield ('begin',t,o,0,0,r,a,False)
    for r,a in itertools.product(V,(False,True)):yield ('publish',0,0,0,0,r,a,False)
    for t,o,a,q in itertools.product(V,(1,2),(False,True),(False,True)):yield ('release',t,o,0,0,0,a,q)
    for k in ('claim','commit','abort'):
        for t,o,g,w,a,q in itertools.product(V,(1,2),V,(1,2),(False,True),(False,True) if k=='abort' else (False,)):yield (k,t,o,g,w,0,a,q)
def verify():
    db=connect();init(db);seen={START};queue=collections.deque([START]);checks=0;counts=dict.fromkeys(MUTANTS,0)
    while queue:
        s=queue.popleft()
        for a in actions(s):
            want=model(s,a);load(db,s);got=apply(db,a);assert got==want,(s,a,got,want);checks+=1
            for m,k in MUTANTS.items():
                if a[0]==k:load(db,s);counts[m]+=apply(db,a,m)!=want
            n=want[1];assert n[0]>=s[0] and n[5]>=s[5] and (n[6]&s[6])==s[6]
            if s[1] and a[0]=='publish':assert not want[0]
            if n not in seen:seen.add(n);queue.append(n)
    db.close();assert all(counts.values());print('MODEL',len(seen),checks,counts)
    return seen,checks,counts

def action(k,t=1,o=1,g=1,w=1,r=0,a=True,q=True):return (k,t,o,g,w,r,a,q)
def scenario(db):
    assert apply(db,action('begin',t=0))[0]
    assert apply(db,action('claim',g=0))[0]

def transaction_tests():
    races=crashes=0
    with tempfile.TemporaryDirectory() as root:
        for mode in ('DELETE','WAL'):
            # Race release against commit. Release can succeed only after commit,
            # and cannot erase the durable effect or permit a later stale commit.
            for i in range(32):
                p=f'{root}/{mode}-{i}.db';db=connect(p);assert db.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode;init(db);scenario(db);db.close()
                barrier=threading.Barrier(2);results={};errors=[]
                def worker(k):
                    try:
                        c=connect(p);barrier.wait(5);results[k]=apply(c,action(k))[0];c.close()
                    except BaseException as e:errors.append(e)
                ts=[threading.Thread(target=worker,args=(k,)) for k in ('commit','release')]
                for t in ts:t.start()
                for t in ts:t.join(10)
                assert not errors and len(results)==2 and results['commit']
                db=connect(p);s=read(db);assert s[-1]==2
                assert bool(s[1])!=results['release']
                if s[1]:assert not apply(db,action('publish'))[0];assert apply(db,action('release'))[0]
                assert apply(db,action('publish'))[0]
                assert apply(db,action('begin',t=1,r=1))[0]
                assert apply(db,action('claim',t=2,g=0))[0]
                assert not apply(db,action('commit',t=1))[0]
                assert apply(db,action('commit',t=2))[0];assert read(db)[-1]==6
                db.close();races+=1
            for k,persist in itertools.product(('commit','release'),(0,1)):
                p=f'{root}/{mode}-{k}-{persist}.db';db=connect(p);db.execute('PRAGMA journal_mode='+mode);init(db);scenario(db)
                if k=='release':assert apply(db,action('commit'))[0]
                before=read(db);db.close()
                out=subprocess.run([sys.executable,__file__,'child',p,k,str(persist)]);assert out.returncode==73
                db=connect(p);assert read(db)==(model(before,action(k))[1] if persist else before);assert db.execute('PRAGMA integrity_check').fetchone()==('ok',);db.close();crashes+=1
    print('RACES',races,'CRASHES',crashes)
if __name__=='__main__':
    if len(sys.argv)>1:
        _,_,p,k,persist=sys.argv;db=connect(p);db.execute('BEGIN IMMEDIATE')
        args=(1,1,1,1) if k=='commit' else (1,1)
        assert db.execute(SQL[k],args).rowcount==1
        if k=='commit':db.execute('INSERT INTO effects VALUES(1)')
        if int(persist):db.commit()
        os._exit(73)
    verify();transaction_tests()
