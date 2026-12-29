"""Finite model of two-tier live lease admission, differential against extracted SQLite SQL."""
from pathlib import Path
from itertools import product
import re, sqlite3
src=Path(__file__).with_name("delivery.rs").read_text()
def extract(prefix):
    found=re.findall(r'"('+re.escape(prefix)+r'[^"]*)"',src)
    assert len(found)==1,(prefix,found)
    return found[0]
GLOBAL=extract("SELECT count(*) FROM inbox WHERE done=0 AND deadline>")
SCOPED=extract("SELECT count(*) FROM inbox WHERE subscription=")
CLAIM=extract("UPDATE inbox SET epoch")
RENEW=extract("UPDATE inbox SET deadline=?")
COMPLETE=extract("UPDATE inbox SET done=1")
FAIL=extract("UPDATE inbox SET deadline=0,next_eligible")
OBSERVE=extract("UPDATE coordinator_clock SET tick=? WHERE")
GROUPS=(1,1,2)
def live(r,t): return r[2]==0 and r[1]>t
def oracle(state,action,g,s):
    tick,rows=state
    op,key,now,token=action
    if now<tick or (op!="claim" and token==0): return state,False
    e,d,z,n=rows[key]; out=list(rows); ok=False
    if op=="claim" and z==0 and d<=now and n<=now and e<8 and sum(live(r,now) for r in rows)<g and sum(live(r,now) for i,r in enumerate(rows) if GROUPS[i]==GROUPS[key])<s:
        out[key]=(e+1,now+2,z,n);ok=True
    elif op!="claim" and token==e and live(rows[key],now):
        if op=="renew" and d<now+2: out[key]=(e,now+2,z,n);ok=True
        elif op=="complete": out[key]=(e,d,1,n);ok=True
        elif op=="fail": out[key]=(e,0,2 if e>=8 else 0,now+2);ok=True
    return (now,tuple(out)),ok
def actual(db,state,action,g,s,mutant=None):
    tick,rows=state
    db.execute("UPDATE coordinator_clock SET tick=?",(tick,))
    for i,r in enumerate(rows): db.execute("UPDATE inbox SET epoch=?,deadline=?,done=?,next_eligible=? WHERE id=?",(*r,str(i)))
    op,key,now,token=action; key=str(key); ok=False
    if (op=="claim" or token>0) and db.execute(OBSERVE,(now,now)).rowcount:
        if op=="claim":
            a=db.execute(GLOBAL,(now,)).fetchone()[0]
            b=db.execute(SCOPED,(key,now,now)).fetchone()[0]
            if (a<g or mutant=="global") and (b<s or mutant=="scope"):
                ok=db.execute(CLAIM,(now+2,key,now,now)).fetchone() is not None
        elif op=="renew": ok=db.execute(RENEW,(now+2,key,token,now,now+2)).rowcount==1
        elif op=="complete": ok=db.execute(COMPLETE,(key,token,now)).rowcount==1
        elif op=="fail": ok=db.execute(FAIL,(now+2,key,token,now)).rowcount==1
    return (db.execute("SELECT tick FROM coordinator_clock").fetchone()[0],tuple(db.execute("SELECT epoch,deadline,done,next_eligible FROM inbox ORDER BY id"))),ok
def main():
    db=sqlite3.connect(":memory:")
    db.executescript("CREATE TABLE inbox(id TEXT PRIMARY KEY,payload BLOB,epoch INTEGER,deadline INTEGER,done INTEGER,next_eligible INTEGER,subscription INTEGER,dlq_deadline INTEGER DEFAULT 0); CREATE TABLE coordinator_clock(singleton INTEGER PRIMARY KEY,tick INTEGER); INSERT INTO coordinator_clock VALUES(1,0);")
    for i,s in enumerate(GROUPS): db.execute("INSERT INTO inbox(id,payload,epoch,deadline,done,next_eligible,subscription) VALUES(?,X'01',0,0,0,0,?)",(str(i),s))
    ops=list(product(("claim","renew","complete","fail"),range(3),range(3),range(3)))
    checks=states=0; mutants={"global":0,"scope":0}
    for g,s in ((1,1),(2,1),(2,2)):
        initial=(0,((0,0,0,0),)*3); seen={initial}; frontier={initial}
        for _ in range(4):
            nxt=set()
            for state,op in product(frontier,ops):
                want=oracle(state,op,g,s); got=actual(db,state,op,g,s)
                assert got==want,(state,op,g,s,want,got)
                t,rows=got[0]
                assert sum(live(r,t) for r in rows)<=g
                assert all(sum(live(r,t) for i,r in enumerate(rows) if GROUPS[i]==sub)<=s for sub in set(GROUPS))
                checks+=1
                if op[0]=="claim":
                    for mutant in mutants:
                        mutants[mutant]+=actual(db,state,op,g,s,mutant)!=want
                if got[0] not in seen: nxt.add(got[0])
            seen|=nxt;frontier=nxt
        states+=len(seen)
    assert all(mutants.values()),mutants
    print(f"SUBSCRIPTION_CAP_PASS transitions={checks} states={states} mutants={mutants}")
if __name__=="__main__":main()
