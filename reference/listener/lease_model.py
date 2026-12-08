"""Bounded SQLite lease refinement check, independent of Rust and its bindings."""
import sqlite3
from itertools import product
from pathlib import Path

SCHEMA = """CREATE TABLE inbox(id TEXT PRIMARY KEY, payload BLOB NOT NULL,
 epoch INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0,
 deadline INTEGER NOT NULL DEFAULT 0, next_eligible INTEGER NOT NULL DEFAULT 0)"""
CLAIM = """UPDATE inbox SET epoch=epoch+1, deadline=? WHERE id=? AND done=0
 AND deadline<=? AND next_eligible<=? AND epoch<8 RETURNING epoch,payload"""
COMPLETE = """UPDATE inbox SET done=1 WHERE id=? AND epoch=? AND done=0 AND deadline>?"""

# Model rows are (payload, epoch, done, deadline); None means absent.
def model(rows, op):
    kind, key, arg, now = op
    row = rows[key]
    out = list(rows)
    if kind == 'admit':
        if row is None:
            out[key] = (arg, 0, 0, 0)
        result = row is None or row[0] == arg
    elif kind == 'claim':
        result = None
        if arg > 0 and row is not None and not row[2] and row[3] <= now:
            out[key] = (row[0], row[1]+1, 0, now+arg)
            result = (row[1]+1, row[0])
    else:
        result = bool(arg > 0 and row is not None and not row[2] and row[1] == arg and now < row[3])
        if result:
            out[key] = (row[0], row[1], 1, row[3])
    return tuple(out), result

def sql(db, rows, op, mutant=False):
    db.execute('DELETE FROM inbox')
    for key, row in enumerate(rows):
        if row is not None:
            db.execute('INSERT INTO inbox(id,payload,epoch,done,deadline) VALUES(?,?,?,?,?)',(str(key),*row))
    kind, key, arg, now = op
    if kind == 'admit':
        existing = db.execute('SELECT payload=? FROM inbox WHERE id=?',(arg,str(key))).fetchone()
        if existing is None:
            db.execute('INSERT INTO inbox(id,payload) VALUES (?,?)',(str(key),arg))
        result = existing is None or bool(existing[0])
    elif kind == 'claim':
        result = None if arg <= 0 else db.execute(CLAIM,(now+arg,str(key),now,now)).fetchone()
    else:
        query = COMPLETE if not mutant else COMPLETE.replace(' AND deadline>?',' AND deadline<=?')
        result = bool(arg > 0 and db.execute(query,(str(key),arg,now)).rowcount == 1)
    actual = tuple(db.execute('SELECT payload,epoch,done,deadline FROM inbox WHERE id=?',(str(k),)).fetchone() for k in range(2))
    return actual, result

def main():
    # Fail closed if the SQL statements in the Rust implementation drift.
    rust = ' '.join(Path(__file__).with_name('delivery.rs').read_text().split())
    for query in (CLAIM, COMPLETE, 'INSERT INTO inbox(id,payload) VALUES (?,?)', 'SELECT payload=? FROM inbox WHERE id=?'):
        assert ' '.join(query.split()) in rust, query
    db=sqlite3.connect(':memory:'); db.execute(SCHEMA)
    frontier={(0,(None,None))}; seen=set(frontier); transitions=0; controls=0
    for depth in range(6):
        new=set()
        for clock, rows in sorted(frontier, key=repr):
            for now, key in product(range(clock,3), range(2)):
                operations=[('admit',key,p,now) for p in (b'a',b'b')]
                operations += [('claim',key,ttl,now) for ttl in (0,1,2)]
                operations += [('complete',key,epoch,now) for epoch in range(5)]
                for op in operations:
                    expected, result=model(rows,op)
                    actual, got=sql(db,rows,op)
                    assert (actual,got)==(expected,result),(rows,op,expected,result,actual,got)
                    other=1-key; assert actual[other]==rows[other]
                    transitions+=1
                    if op[0]=='complete' and sql(db,rows,op,mutant=True)!=(expected,result): controls+=1
                    state=(now,actual)
                    if state not in seen: new.add(state);seen.add(state)
        frontier=new
    assert controls>0, 'expiry predicate mutation was not detected'
    print(f'PASS: {len(seen)} reachable states; {transitions} SQL/model transitions; {controls} expiry-mutant divergences')

if __name__=='__main__': main()
