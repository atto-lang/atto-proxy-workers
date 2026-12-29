"""Bounded actual-SQL accounting verification."""
import itertools,re,sqlite3
from pathlib import Path
src=Path(__file__).with_name("destination.rs").read_text()
sql=re.findall(r'"(UPDATE destination_usage SET rows_used=rows_used\+1,[^"]*)"',src)
assert len(sql)==1
q=sql[0]
M=2**63-1
db=sqlite3.connect(":memory:")
db.execute("CREATE TABLE destination_usage(singleton INTEGER PRIMARY KEY,rows_used INTEGER,bytes_used INTEGER)")
checks=0;mut=[0,0,0]
for rows,used,charge,rc,bc in itertools.product((0,1,2,M-1,M),(0,16,18,M-1,M),(16,18,M),(1,2,M),(18,36,M)):
    if rows>rc or used>bc:continue
    ok=rows<rc and charge<=bc-used
    want=ok,(rows+1,used+charge) if ok else (rows,used)
    def run(query):
        db.execute("DELETE FROM destination_usage")
        db.execute("INSERT INTO destination_usage VALUES(1,?,?)",(rows,used))
        got=db.execute(query,(charge,rc,bc,charge)).rowcount==1
        return got,db.execute("SELECT rows_used,bytes_used FROM destination_usage").fetchone()
    assert run(q)==want
    for i,m in enumerate((q.replace("rows_used<?","rows_used<=?"),q.replace("bytes_used<=?-?","bytes_used<=?+?"),q.replace("bytes_used+?","bytes_used+0*?"))):mut[i]+=run(m)!=want
    checks+=1
assert all(mut),mut
print("destination usage comparisons",checks,"mutants",mut)
