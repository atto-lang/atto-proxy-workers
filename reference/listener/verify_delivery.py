"""Bounded differential exploration of SQLite lease predicates vs independent state model."""
import itertools
import re
import sqlite3
from pathlib import Path

source = Path(__file__).with_name("delivery.rs").read_text()
def sql(prefix):
    matches = re.findall(r'"(' + re.escape(prefix) + r'[^"]*)"', source)
    assert len(matches) == 1, (prefix, matches)
    return matches[0]

observe = sql("UPDATE coordinator_clock SET tick=? WHERE")
claim = sql("UPDATE inbox SET epoch")
renew = sql("UPDATE inbox SET deadline=?")
complete = sql("UPDATE inbox SET done=1")
ops = [(op, now, epoch, ttl) for op in ("claim", "renew", "complete")
       for now in range(5) for epoch in (0, 1, 2, 3) for ttl in (1, 2)]

def model(s, action):
    e, d, done, clock = s
    op, now, token, ttl = action
    if (op != "claim" and token <= 0) or now < clock:
        return s, False
    clock = now
    if op == "claim" and not done and d <= now:
        return (e+1, now+ttl, done, clock), True
    if op == "renew" and not done and e == token and now < d < now+ttl:
        return (e, now+ttl, done, clock), True
    if op == "complete" and not done and e == token and now < d:
        return (e, d, 1, clock), True
    return (e, d, done, clock), False

def actual(db, s, action):
    e, d, done, clock = s
    db.execute("UPDATE inbox SET epoch=?,deadline=?,done=?", (e,d,done))
    db.execute("UPDATE coordinator_clock SET tick=?", (clock,))
    op, now, token, ttl = action
    result = False
    if (op == "claim" or token > 0) and db.execute(observe,(now,now)).rowcount:
        if op == "claim":
            result = db.execute(claim,(now+ttl,"q",now,now)).fetchone() is not None
        elif op == "renew":
            result = db.execute(renew,(now+ttl,"q",token,now,now+ttl)).rowcount == 1
        else:
            result = db.execute(complete,("q",token,now)).rowcount == 1
    state = db.execute("SELECT epoch,deadline,done FROM inbox").fetchone()
    return state + db.execute("SELECT tick FROM coordinator_clock").fetchone(), result

def explore():
    db = sqlite3.connect(":memory:")
    db.executescript("CREATE TABLE inbox(id TEXT PRIMARY KEY,payload BLOB,epoch INTEGER,deadline INTEGER,done INTEGER,next_eligible INTEGER DEFAULT 0); INSERT INTO inbox(id,payload,epoch,deadline,done) VALUES('q',X'01',0,0,0); CREATE TABLE coordinator_clock(singleton INTEGER PRIMARY KEY,tick INTEGER); INSERT INTO coordinator_clock VALUES(1,0);")
    seen = {(0,0,0,0)}
    frontier = seen.copy()
    checks = 0
    for _ in range(6):
        nxt = set()
        for state, action in itertools.product(frontier, ops):
            expected = model(state, action)
            assert actual(db, state, action) == expected, (state, action, expected)
            new, accepted = expected
            assert new[0] >= state[0] and new[2] >= state[2] and new[3] >= state[3]
            if accepted and action[0] == "complete":
                assert action[2] == state[0] and action[1] < state[1] and not state[2]
            if new not in seen:
                nxt.add(new)
            checks += 1
        seen |= nxt
        frontier = nxt
    print(f"bounded SQL/model equivalence: {checks} transitions, {len(seen)} states")

if __name__ == "__main__":
    explore()
