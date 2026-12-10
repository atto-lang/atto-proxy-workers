"""Direct SQLite matrix using SQL extracted from the Rust implementation."""
import itertools, re, sqlite3
from pathlib import Path
root=Path(__file__).parent
bridge=(root/"worker_bridge.rs").read_text()
delivery=(root/"delivery.rs").read_text()
q=re.search(r'const NORMAL_SETTLE:&str="([^"]+)";',bridge).group(1)
legacy=re.search(r'tx.execute\("(UPDATE inbox SET done=1 WHERE [^"]+)"',delivery).group(1)
fail=re.search(r'tx.execute\("(UPDATE inbox SET deadline=0,next_eligible=\?[^"]+)"',delivery).group(1)
db=sqlite3.connect(":memory:")
db.execute("CREATE TABLE inbox(id TEXT PRIMARY KEY,epoch INTEGER,done INTEGER,deadline INTEGER,worker_binding_epoch INTEGER,worker_binding BLOB,payload BLOB,next_eligible INTEGER)")
checks=0
for bits in itertools.product((False,True),repeat=8):
    k,e,pending,live,deadline,be,b,p=bits
    row=("a" if k else "b",2 if e else 3,0 if pending else 1,20 if live else 5,(2 if e else 3) if be else 1,b"x"*56 if b else b"y"*56,b"payload" if p else b"wrong",0)
    args=("a",2,5,10 if deadline else 30,b"x"*56,b"payload")
    db.execute("DELETE FROM inbox")
    db.execute("INSERT INTO inbox VALUES(?,?,?,?,?,?,?,?)",row)
    assert (db.execute(q,args).rowcount==1)==all(bits),bits
    checks+=1
for binding_epoch,epoch,allow_complete,allow_fail in [(0,2,True,True),(1,2,False,True),(2,2,False,False)]:
    for stmt,args,want in [(legacy,("a",epoch,5),allow_complete),(fail,(6,"a",epoch,5),allow_fail)]:
        db.execute("DELETE FROM inbox")
        db.execute("INSERT INTO inbox VALUES(?,?,?,?,?,?,?,?)",("a",epoch,0,20,binding_epoch,b"x"*56,b"payload",0))
        assert bool(db.execute(stmt,args).rowcount)==want
        checks+=1
print(f"normal settlement SQL: {checks} assertions passed")
