"""Extract SQL from Rust; independently reconstructed wrapper, not Rust execution."""
import sqlite3,re,hmac,struct,itertools,collections,tempfile,subprocess,sys,os
from pathlib import Path
Q=dict(re.findall(r'const (\w+):&str="([^"]+)";',Path(__file__).with_name('writer_authority.rs').read_text()))
OLD=dict(re.findall(r'const (\w+):&str="([^"]+)";',Path(__file__).with_name('writer_completion.rs').read_text()))
A=dict(re.findall(r'const (\w+):&str="([^"]+)";',Path(__file__).with_name('writer_auth.rs').read_text()))
ID=b'S'*32;KEY=b'\x07'*32

def tag(k,i,g,op,t,o):return hmac.digest(k,b'atto.listener.writer.grant.v1\0'+i+struct.pack('>qBqq',g,op,t,o),'sha256')
def connect(p=':memory:'):return sqlite3.connect(p,isolation_level=None,timeout=5)
def legacy(db):
    db.executescript(OLD['SCHEMA']);db.execute('INSERT INTO writer_policy_v2 VALUES(1,0,2)');db.execute(A['AUTH_SCHEMA']);db.execute(A['AUTH_INSERT'],(ID,hmac.digest(KEY,b'atto.listener.writer.key.v1\0'+ID,'sha256')))
def activate(db,crash=None):
    db.execute('BEGIN IMMEDIATE');db.execute(Q['RENAME'])
    if crash=='rename':os._exit(73)
    for s in Q['GEN_SCHEMA'].split(';'):
        if s.strip():db.execute(s)
    if crash=='generation':os._exit(73)
    db.commit()
    if crash=='commit':os._exit(73)
def snap(db):return (db.execute(Q['GEN']).fetchone()[0],db.execute(Q['READ']).fetchone()[0],db.execute(Q['FLOOR']).fetchone()[0],tuple(db.execute('SELECT * FROM writer_pending ORDER BY ticket')),tuple(db.execute('SELECT * FROM writer_effect ORDER BY ticket')))
def reset(db,s):
    g,h,f,p,e=s;db.execute('UPDATE writer_generation SET generation=?',(g,));db.execute('UPDATE writer_policy_v3 SET high=?',(h,));db.execute('UPDATE writer_retirement SET floor=?',(f,));db.execute('DELETE FROM writer_pending');db.execute('DELETE FROM writer_effect');db.executemany(Q['ENQUEUE'],p);db.executemany(Q['EFFECT'],e)
def actual(db,a,mut=None,crash=None):
    g,op,t,o,auth=a;db.execute('BEGIN IMMEDIATE');cg,h,f,p,e=snap(db);ok=False
    if (g==cg or mut=='generation') and (auth or mut=='auth'):
        if op==1 and o>0 and t==h and h<3 and db.execute(Q['COUNT']).fetchone()[0]<2:db.execute(Q['ADVANCE'],(h,));db.execute(Q['ENQUEUE'],(h+1,o));ok=True
        elif op==2 and t>f and o>0:
            prior=db.execute(Q['LOOKUP'],(t,)).fetchone()
            if prior:ok=prior==(o,)
            elif db.execute(Q['HEAD']).fetchone()==(t,o):
                db.execute(Q['EFFECT'],(t,o));db.execute(Q['CANCEL'],(t,o));ok=True
        elif op==3 and t>f and o>0:ok=db.execute(Q['CANCEL'],(t,o)).rowcount==1
        elif op==4 and t==o==0 and cg<2:ok=db.execute(Q['ROTATE'],(cg,)).rowcount==1
        elif op==5 and t==f and f<=o<=h and not db.execute(Q['BLOCK'],(o,)).fetchone()[0]:db.execute(Q['PRUNE'],(o,));db.execute(Q['RETIRE'],(o,f));ok=True
    if crash=='before':os._exit(73)
    if ok:db.commit()
    else:db.rollback()
    if crash=='after':os._exit(73)
    return ok,snap(db)
def model(s,a):
    cg,h,f,p,e=s;g,op,t,o,auth=a
    if g==cg and auth:
        if op==1 and o>0 and t==h and h<3 and len(p)+len(e)<2:return True,(cg,h+1,f,p+((h+1,o),),e)
        if op==2 and t>f and o>0:
            if (t,o) in e:return True,s
            if p and p[0]==(t,o):return True,(cg,h,f,p[1:],tuple(sorted(e+((t,o),))))
        if op==3 and (t,o) in p:return True,(cg,h,f,tuple(x for x in p if x!=(t,o)),e)
        if op==4 and t==o==0 and cg<2:return True,(cg+1,h,f,p,e)
        if op==5 and t==f and f<=o<=h and all(i>o for i,_ in p):return True,(cg,h,o,p,tuple(x for x in e if x[0]>o))
    return False,s

def verify():
    db=connect();legacy(db);activate(db);s=snap(db);seen={s};q=collections.deque([s]);n=0;mut={'generation':0,'auth':0}
    acts=list(itertools.product((1,2),range(1,6),range(4),range(4),(False,True)))
    while q:
        s=q.popleft()
        for a in acts:
            reset(db,s);w=model(s,a);assert actual(db,a)==w,(s,a,w);n+=1
            for m in mut:reset(db,s);mut[m]+=actual(db,a,m)!=w
            if w[1] not in seen:seen.add(w[1]);q.append(w[1])
    assert all(mut.values());print('MODEL',len(seen),n,mut,flush=True)
    checks=0
    for i,k,g,op,t,o in itertools.product((ID,b'D'*32),(KEY,b'X'*32),(1,2),(1,2,3,4,5),(0,1),(0,1)):
        a=tag(k,i,g,op,t,o);assert hmac.compare_digest(a,tag(KEY,ID,1,2,1,1))==(i==ID and k==KEY and g==1 and op==2 and t==o==1);checks+=1
    crashes=0
    for mode,phase in itertools.product(('WAL','DELETE'),('rename','generation','commit','before','after')):
        with tempfile.TemporaryDirectory() as tmp:
            path=str(Path(tmp)/'db');d=connect(path);d.execute('PRAGMA journal_mode='+mode);legacy(d)
            if phase in ('before','after'):activate(d);actual(d,(1,1,0,1,True))
            d.close();c=subprocess.run([sys.executable,__file__,'child',path,phase],timeout=5);assert c.returncode==73;d=connect(path)
            if phase in ('rename','generation'):assert d.execute("SELECT count(*) FROM sqlite_master WHERE name='writer_policy_v2'").fetchone()==(1,);activate(d)
            elif phase in ('before','after'):assert snap(d)[0]==(2 if phase=='after' else 1)
            assert d.execute('PRAGMA integrity_check').fetchone()==('ok',)
            try:d.execute('UPDATE writer_policy_v2 SET high=9')
            except sqlite3.Error:pass
            else:raise AssertionError('old policy accessible')
            d.close();crashes+=1
    print('AUTH_VECTORS',checks,'CRASH',crashes)
if __name__=='__main__':
    if len(sys.argv)>1:
        d=connect(sys.argv[2]);phase=sys.argv[3]
        if phase in ('before','after'):actual(d,(1,4,0,0,True),crash=phase)
        else:activate(d,phase)
        sys.exit(2)
    verify()
