"""Exercise the exact binding SQL extracted from the Rust source."""
import re, sqlite3, tempfile
from pathlib import Path
source = Path(__file__).with_name("worker_bridge.rs").read_text()
def sql(name):
    return re.search(r'const '+name+r':&str="([^"]+)";',source).group(1)
def bind(db,key,epoch,now,token,payload=b'x'):
    return db.execute(sql("BIND"),(token,key,epoch,now,payload)).rowcount
def token(session,worker,request,actor=1):
    return bytes([session])*16+b"".join(n.to_bytes(8,"big") for n in (worker,request,actor,actor,1))
checks=0
with tempfile.TemporaryDirectory() as tmp:
    path=Path(tmp)/"inbox.db"
    db=sqlite3.connect(path)
    db.execute("CREATE TABLE inbox(id TEXT PRIMARY KEY,epoch INTEGER,done INTEGER,deadline INTEGER,payload BLOB)")
    for name in ("ADD_EPOCH","ADD_BINDING","INDEX"):
        db.execute(sql(name))
    db.executemany("INSERT INTO inbox(id,epoch,done,deadline,payload) VALUES(?,?,?,?,?)",[("a",1,0,10,b"x"),("b",1,0,10,b"x"),("c",1,1,10,b"x")])
    assert bind(db,"a",1,0,token(1,1,1),b"wrong")==0; checks+=1
    assert bind(db,"a",1,0,token(1,1,1))==1; checks+=1
    assert bind(db,"a",1,0,token(1,1,2))==0; checks+=1
    assert bind(db,"b",1,0,token(1,1,1,2))==0; checks+=1
    assert bind(db,"b",1,10,token(1,1,2))==0; checks+=1
    assert bind(db,"b",2,0,token(1,1,2))==0; checks+=1
    assert bind(db,"c",1,0,token(1,1,2))==0; checks+=1
    db.commit();db.close()
    db=sqlite3.connect(path)
    assert db.execute("SELECT worker_binding FROM inbox WHERE id='a'").fetchone()[0]==token(1,1,1); checks+=1
    db.execute("UPDATE inbox SET epoch=2,deadline=20 WHERE id='a'")
    assert bind(db,"a",1,10,token(2,1,1))==0; checks+=1
    assert bind(db,"a",2,10,token(2,1,1))==1; checks+=1
    assert not db.execute(sql("INVALID")).fetchone()[0]; checks+=1
    db.execute("UPDATE inbox SET worker_binding_epoch=0 WHERE id='a'")
    assert db.execute(sql("INVALID")).fetchone()[0]; checks+=1
    db.rollback();db.close()
print(f"exact SQL checks: {checks}")
