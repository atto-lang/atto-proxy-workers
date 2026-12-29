"""V3 runtime regressions; exact schema, lock entry types and actual drain barrier."""
import contextlib, os, subprocess, sys, tempfile, time
from pathlib import Path
from anchor_v3 import (fixture, migrate_v3, open_v3, publish_v3, lock_fd,
                       connect, denied, KEY, IDENT, grant, recover)

def startup(db,g,d,root):
    with open_v3(db,g,d,root,KEY,IDENT) as value:return value

def verify():
    b=grant(KEY,IDENT,2,1,b'b');neg=drains=0
    for mode in ('DELETE','WAL'):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);db,g,d,a=fixture(p,mode);root=p/'snapshot';root.mkdir()
            assert recover(root,KEY,IDENT,1,1,b'a',a);migrate_v3(db,g,d,KEY,IDENT)
            for ddl,undo in (
                ('CREATE TABLE extra(x)','DROP TABLE extra'),
                ('CREATE VIEW extra AS SELECT * FROM anchor_v3','DROP VIEW extra'),
                ('CREATE TRIGGER extra AFTER UPDATE ON anchor_v3 BEGIN SELECT 1; END','DROP TRIGGER extra'),
                ('CREATE INDEX extra ON anchor_v3(revision)','DROP INDEX extra')):
                with contextlib.closing(connect(db)) as c:c.execute(ddl);before=list(c.iterdump())
                assert denied(lambda:startup(db,g,d,root));assert not publish_v3(db,g,d,KEY,IDENT,1,b)
                with contextlib.closing(connect(db)) as c:
                    assert list(c.iterdump())==before;c.execute(undo)
                neg+=2
            for path in (g,d):
                backup=path.with_suffix('.saved');path.rename(backup)
                for kind in ('missing','symlink','hardlink','directory'):
                    if kind=='symlink':path.symlink_to(backup)
                    elif kind=='hardlink':os.link(backup,path)
                    elif kind=='directory':path.mkdir()
                    assert denied(lambda:startup(db,g,d,root));assert not publish_v3(db,g,d,KEY,IDENT,1,b,0)
                    if kind=='directory':path.rmdir()
                    elif kind!='missing':path.unlink()
                    neg+=2
                backup.rename(path)
            # A real v3 publisher holds gate while waiting on an existing reader.
            with open_v3(db,g,d,root,KEY,IDENT) as snap:
                assert snap==(1,(1,1,b'a'))
                child=subprocess.Popen([sys.executable,__file__,'child',str(db),str(g),str(d)],stdout=subprocess.PIPE,text=True)
                try:
                    deadline=time.monotonic()+3
                    while True:
                        try:
                            with lock_fd(g,False):pass
                        except BlockingIOError:break
                        assert child.poll() is None and time.monotonic()<deadline
                        time.sleep(0.005)
                    for _ in range(8):assert denied(lambda:startup(db,g,d,root));neg+=1
                except BaseException:
                    child.kill();child.communicate(timeout=5);raise
            try:
                out,_=child.communicate(timeout=6);assert child.returncode==0,out
            finally:
                if child.poll() is None:child.kill();child.communicate(timeout=5)
            assert denied(lambda:startup(db,g,d,root));assert publish_v3(db,g,d,KEY,IDENT,1,b)
            drains+=1
        print('RUNTIME',mode,flush=True)
    print('NEGATIVE_CHECKS',neg,'ACTUAL_PUBLISHER_DRAINS',drains)
if __name__=='__main__':
    if len(sys.argv)>1:
        _,_,db,g,d=sys.argv
        sys.exit(0 if publish_v3(Path(db),Path(g),Path(d),KEY,IDENT,1,grant(KEY,IDENT,2,1,b'b'),5) else 2)
    verify()
