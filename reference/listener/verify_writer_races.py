"""Actual SQL concurrent completion and i64 boundary checks; no Rust execution."""
import contextlib, tempfile, threading
from pathlib import Path
from verify_writer_completion import connect,init,actual,state,SQL

def race(path,actions):
    barrier=threading.Barrier(2);out=[None,None];errors=[]
    def worker(i):
        try:
            with contextlib.closing(connect(path)) as db:
                barrier.wait(5);out[i]=actual(db,actions[i])[0]
        except BaseException as e:errors.append(e)
    ts=[threading.Thread(target=worker,args=(i,)) for i in range(2)]
    for t in ts:t.start()
    for t in ts:t.join(10)
    assert not errors and all(not t.is_alive() for t in ts) and None not in out,errors
    return out

def verify():
    total=0
    for mode in ('WAL','DELETE'):
        for scenario in ('same','wrong_owner','cancel','successor'):
            for _ in range(8):
                with tempfile.TemporaryDirectory() as tmp:
                    path=str(Path(tmp)/'db')
                    with contextlib.closing(connect(path)) as db:
                        db.execute('PRAGMA journal_mode='+mode);init(db);actual(db,('enqueue',0,1));actual(db,('enqueue',1,2))
                    first=('complete',1,1)
                    second={'same':first,'wrong_owner':('complete',1,2),'cancel':('cancel',1,1),'successor':('complete',2,2)}[scenario]
                    r=race(path,(first,second))
                    with contextlib.closing(connect(path)) as db:
                        h,p,e=state(db);assert h==2
                        if scenario=='same':assert r==[True,True] and p==((2,2),) and e==((1,1),)
                        elif scenario=='wrong_owner':assert r==[True,False] and p==((2,2),) and e==((1,1),)
                        elif scenario=='cancel':assert sum(r)==1 and p==((2,2),) and e==(((1,1),) if r[0] else ())
                        else:assert r[0] and p==(() if r[1] else ((2,2),)) and e==(((1,1),(2,2)) if r[1] else ((1,1),))
                        assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
                    total+=1
    with contextlib.closing(connect()) as db:
        init(db);m=2**63-1;db.execute('UPDATE writer_policy_v2 SET high=?',(m-1,))
        assert db.execute(SQL['ADVANCE'],(m-1,)).rowcount==1
        assert db.execute(SQL['ADVANCE'],(m,)).rowcount==0
        assert db.execute(SQL['READ']).fetchone()==(m,2)
    print('RACES',total,'I64_SQL_BOUNDARY',2)
if __name__=='__main__':verify()
