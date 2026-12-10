"""Crash-cut tests of exact destination SQL; not Rust/HMAC execution or power-loss testing."""
import itertools, os, re, sqlite3, subprocess, sys, tempfile
from pathlib import Path

source = Path(__file__).with_name("worker_bridge.rs").read_text()
def sql(name):
    return re.search(r'const DEST_'+name+r':&str="([^"]+)";',source).group(1)
SCHEMA, ADVANCE, APPLY = (sql(name) for name in ("SCHEMA", "ADVANCE", "APPLY"))

def child(path, cut):
    db = sqlite3.connect(path)
    db.execute("PRAGMA synchronous=FULL")
    db.execute("BEGIN IMMEDIATE")
    assert db.execute(ADVANCE, (10,)).rowcount == 1
    if cut != "clock":
        assert db.execute(APPLY, ("a", b"x"*32, 2, b"b"*56, 1, 1, 97)).rowcount == 1
    if cut == "committed":
        db.commit()
    os._exit(17)

def main():
    count = 0
    with tempfile.TemporaryDirectory() as tmp:
        for journal, cut in itertools.product(("DELETE", "WAL"), ("clock", "effect", "committed")):
            for rep in range(4):
                path = str(Path(tmp)/f"{journal}-{cut}-{rep}.db")
                db = sqlite3.connect(path)
                assert db.execute("PRAGMA journal_mode="+journal).fetchone()[0].upper() == journal
                db.execute("PRAGMA synchronous=FULL")
                db.executescript(SCHEMA)
                with db:
                    assert db.execute(ADVANCE, (0,)).rowcount == 1
                    assert db.execute(APPLY, ("a", b"x"*32, 1, b"a"*56, 0, 1, 97)).rowcount == 1
                db.close()
                p = subprocess.run([sys.executable, __file__, path, cut], capture_output=True, timeout=10)
                assert p.returncode == 17, p.stderr
                db = sqlite3.connect(path)
                row = db.execute("SELECT epoch,binding,committed FROM normal_effect").fetchone()
                tick = db.execute("SELECT tick FROM normal_clock").fetchone()[0]
                expected = (2,b"b"*56,1) if cut=="committed" else (1,b"a"*56,0)
                assert row == expected and tick == (10 if cut=="committed" else 0), (journal,cut,row,tick)
                with db:
                    assert db.execute(ADVANCE, (10,)).rowcount == 1
                    assert db.execute(APPLY, ("a", b"x"*32, 2, b"b"*56, 1, 1, 97)).rowcount == 1
                assert db.execute("SELECT epoch,committed FROM normal_effect").fetchall() == [(2,1)]
                assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
                db.close()
                count += 1
    assert count == 24
    print(f"process-exit/reopen scenarios: {count}")

if __name__ == "__main__":
    if len(sys.argv) == 3:
        child(sys.argv[1], sys.argv[2])
    else:
        main()
