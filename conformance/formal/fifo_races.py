"""Two independent SQLite connections, each operation serialized by BEGIN IMMEDIATE."""
import contextlib, tempfile, threading
from pathlib import Path
from fifo_writer import connect, SCHEMA, apply, read

def race(path,actions):
    barrier=threading.Barrier(2);results=[None,None];errors=[]
    def run(i):
        try:
            with contextlib.closing(connect(path)) as db:
                barrier.wait(5);results[i]=apply(db,actions[i])[0]
        except BaseException as e:errors.append(e)
    threads=[threading.Thread(target=run,args=(i,)) for i in range(2)]
    for t in threads:t.start()
    for t in threads:t.join(10)
    assert not errors and all(not t.is_alive() for t in threads) and None not in results,errors
    return results

def a(k,t,o):return k,t,o,True,True

def verify():
    total=0
    for mode in ('DELETE','WAL'):
        for scenario in ('enqueue','head','cancel','release'):
            for _ in range(8):
                with tempfile.TemporaryDirectory() as tmp:
                    path=str(Path(tmp)/'q.db')
                    with contextlib.closing(connect(path)) as db:
                        assert db.execute('PRAGMA journal_mode='+mode).fetchone()[0].upper()==mode;db.executescript(SCHEMA)
                        if scenario!='enqueue':
                            assert apply(db,a('enqueue',0,1))[0];assert apply(db,a('enqueue',1,2))[0]
                        if scenario=='release':assert apply(db,a('activate',1,1))[0]
                    actions={
                        'enqueue':(a('enqueue',0,1),a('enqueue',0,2)),
                        'head':(a('activate',1,1),a('activate',2,2)),
                        'cancel':(a('cancel',1,1),a('activate',1,1)),
                        'release':(a('release',1,1),a('activate',2,2))}[scenario]
                    r=race(path,actions)
                    with contextlib.closing(connect(path)) as db:
                        h,rows=read(db)
                        if scenario=='enqueue':assert sum(r)==1 and h==1 and rows==((1,1 if r[0] else 2,0),)
                        elif scenario=='head':assert r==[True,False] and rows==((1,1,1),(2,2,0))
                        elif scenario=='cancel':assert sum(r)==1 and rows==(((2,2,0),) if r[0] else ((1,1,1),(2,2,0)))
                        else:assert r[0] and rows==((2,2,int(r[1])),)
                        assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
                    total+=1
    print('CONTENTION',total)
if __name__=='__main__':verify()
