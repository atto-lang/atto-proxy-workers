"""Exhaustively compare a bounded dispatch lease model to actual SQLite predicates."""
from itertools import product
from pathlib import Path
import re
import sqlite3

source = Path(__file__).with_name("delivery.rs").read_text()
def extract(prefix):
    matches = re.findall(r'"(' + re.escape(prefix) + r'[^"]*)"', source)
    assert len(matches) == 1, (prefix, matches)
    return matches[0]

COUNT = extract("SELECT count(*) FROM inbox WHERE done=0 AND deadline>")
OBSERVE = extract("UPDATE coordinator_clock SET tick=? WHERE")
CLAIM = extract("UPDATE inbox SET epoch")
RENEW = extract("UPDATE inbox SET deadline=?")
COMPLETE = extract("UPDATE inbox SET done=1")

def live(row, tick):
    return not row[2] and row[1] > tick

def model(state, action, cap):
    clock, rows = state
    op, key, now, arg, ttl = action
    if now < clock or (op != "claim" and arg < 1):
        return state, False
    e,d,done = rows[key]
    changed = list(rows)
    ok = False
    if op == "claim" and sum(live(r,now) for r in rows) < cap and not done and d <= now:
        changed[key] = (e+1,now+ttl,done)
        ok = True
    elif op == "renew" and arg == e and live(rows[key],now) and d < now+ttl:
        changed[key] = (e,now+ttl,done)
        ok = True
    elif op == "complete" and arg == e and live(rows[key],now):
        changed[key] = (e,d,1)
        ok = True
    return (now,tuple(changed)),ok

def actual(db,state,action,cap,mutant=False):
    clock,rows = state
    db.execute("UPDATE coordinator_clock SET tick=?", (clock,))
    for key,row in enumerate(rows):
        db.execute("UPDATE inbox SET epoch=?,deadline=?,done=? WHERE id=?", (*row,str(key)))
    op,key,now,arg,ttl = action
    key=str(key)
    ok=False
    if (op=="claim" or arg>0) and db.execute(OBSERVE,(now,now)).rowcount:
        if op=="claim":
            used=db.execute(COUNT,(now,)).fetchone()[0]
            if used < cap or mutant:
                ok=db.execute(CLAIM,(now+ttl,key,now,now)).fetchone() is not None
        elif op=="renew":
            ok=db.execute(RENEW,(now+ttl,key,arg,now,now+ttl)).rowcount==1
        else:
            ok=db.execute(COMPLETE,(key,arg,now)).rowcount==1
    rows=tuple(db.execute("SELECT epoch,deadline,done FROM inbox ORDER BY id"))
    clock=db.execute("SELECT tick FROM coordinator_clock").fetchone()[0]
    return (clock,rows),ok

def explore():
    db=sqlite3.connect(":memory:")
    db.executescript("CREATE TABLE inbox(id TEXT PRIMARY KEY,payload BLOB,epoch INTEGER,deadline INTEGER,done INTEGER,next_eligible INTEGER DEFAULT 0); CREATE TABLE coordinator_clock(singleton INTEGER PRIMARY KEY,tick INTEGER); INSERT INTO coordinator_clock VALUES(1,0);")
    for key in range(3):
        db.execute("INSERT INTO inbox(id,payload,epoch,deadline,done) VALUES(?,X'01',0,0,0)",(str(key),))
    ops=list(product(("claim","renew","complete"),range(3),range(3),range(3),(1,2)))
    totals=[0,0,0]
    for cap in (1,2):
        initial=(0,((0,0,0),)*3)
        seen={initial}
        frontier={initial}
        for _ in range(4):
            new=set()
            for state,op in product(frontier,ops):
                expected=model(state,op,cap)
                got=actual(db,state,op,cap)
                assert got==expected,(state,op,cap,expected,got)
                tick,rows=got[0]
                assert sum(live(r,tick) for r in rows)<=cap
                if op[0]=="claim" and actual(db,state,op,cap,True)!=expected:
                    totals[2]+=1
                totals[0]+=1
                if got[0] not in seen:
                    new.add(got[0])
            seen.update(new)
            frontier=new
        totals[1]+=len(seen)
    assert totals[2]>0
    print("DISPATCH_CAPACITY_PASS transitions=%d states=%d cap_mutant_divergences=%d"%tuple(totals))

if __name__=="__main__":
    explore()
