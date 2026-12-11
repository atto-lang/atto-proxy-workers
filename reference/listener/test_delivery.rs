use atto_listener_reference::Inbox;
use rusqlite::Result;

#[test]
    fn reopen_and_fence() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("inbox.db");
        let mut a = Inbox::open(&path)?;
        assert!(a.admit("q:1", b"hello")?);
        assert!(!a.complete("q:1", 0, 0)?);
        let (old, _) = a.claim("q:1", 0, 10)?.unwrap();
        drop(a);
        let mut b = Inbox::open(&path)?;
        assert!(b.claim("q:1", 9, 10)?.is_none());
        assert!(!b.complete("q:1", old, 10)?);
        let (new, payload) = b.claim("q:1", 10, 10)?.unwrap();
        assert_eq!(payload, b"hello");
        assert!(new > old);
        assert!(!b.complete("q:1", old, 11)?);
        assert!(b.complete("q:1", new, 11)?);
        assert!(!b.complete("q:1", new, 11)?);
        assert!(b.admit("q:1", b"hello")?);
        assert!(b.claim("q:1", 20, 10)?.is_none());
        Ok(())
    }

    #[test]
    fn collision_and_missing() -> Result<()> {
        let mut a = Inbox::open(":memory:")?;
        assert!(a.admit("q:1", b"a")?);
        assert!(!a.admit("q:1", b"b")?);
        assert!(a.claim("missing", 0, 10)?.is_none());
        assert!(!a.complete("missing", 1, 0)?);
        assert_eq!(a.claim("q:1", 0, 10)?.unwrap().1, b"a");
        Ok(())
    }

#[test]
fn renew_and_clock_regression_after_reopen() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("clock.db");
    let mut a = Inbox::open(&path)?;
    assert!(a.admit("q", b"x")?);
    let (old, _) = a.claim("q", 5, 5)?.unwrap();
    assert!(!a.renew("q", old, 6, 4)?);
    assert!(a.renew("q", old, 7, 10)?);
    assert!(a.claim("q", 16, 1)?.is_none());
    drop(a);
    let mut b = Inbox::open(&path)?;
    assert!(!b.complete("q", old, 15)?);
    assert!(!b.renew("q", old, 17, 10)?);
    assert!(!b.complete("q", old, 16)?);
    let (new, _) = b.claim("q", 17, 5)?.unwrap();
    assert!(new > old);
    assert!(!b.renew("q", old, 18, 10)?);
    assert!(!b.complete("q", old, 18)?);
    assert!(b.complete("q", new, 18)?);
    assert!(!b.renew("q", new, 18, 10)?);
    Ok(())
}

#[test]
fn invalid_duration_and_overflow() -> Result<()> {
    let mut a = Inbox::open(":memory:")?;
    assert!(a.admit("q", b"x")?);
    assert!(a.claim("q", -1, 1)?.is_none());
    assert!(a.claim("q", 0, 0)?.is_none());
    assert!(a.claim("q", i64::MAX, 1)?.is_none());
    let (e, _) = a.claim("q", 0, 1)?.unwrap();
    assert!(!a.renew("q", e, 0, -1)?);
    assert!(!a.renew("q", e, 1, i64::MAX)?);
    assert!(a.complete("q", e, 0)?);
    Ok(())
}

#[test]
fn legacy_migration_requires_trusted_floor() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    {
        let db = rusqlite::Connection::open(&path)?;
        db.execute_batch("CREATE TABLE inbox(id TEXT PRIMARY KEY,payload BLOB NOT NULL,epoch INTEGER NOT NULL,done INTEGER NOT NULL,deadline INTEGER NOT NULL);
            INSERT INTO inbox VALUES('q',X'61',1,0,10);")?;
    }
    assert!(Inbox::open(&path).is_err());
    assert!(Inbox::open_with_trusted_floor(&path,-1).is_err());
    let mut a = Inbox::open_with_trusted_floor(&path,10)?;
    assert!(!a.complete("q",1,9)?);
    let (epoch,_) = a.claim("q",10,5)?.unwrap();
    assert_eq!(epoch,2);
    drop(a);
    let mut b = Inbox::open_with_trusted_floor(&path,0)?;
    assert!(!b.complete("q",epoch,9)?);
    assert!(b.complete("q",epoch,10)?);
    Ok(())
}

#[test]
fn concurrent_claim_has_one_winner() -> Result<()> {
    use std::sync::{Arc, Barrier};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("concurrent.db");
    let mut a = Inbox::open(&path)?;
    assert!(a.admit("q",b"x")?);
    drop(a);
    let gate = Arc::new(Barrier::new(2));
    let handles: Vec<_> = (0..2).map(|_| {
        let p = path.clone();
        let g = gate.clone();
        std::thread::spawn(move || {
            let mut db = Inbox::open(p).expect("open");
            g.wait();
            db.claim("q",0,10).expect("claim").is_some()
        })
    }).collect();
    let winners = handles.into_iter().map(|h| h.join().unwrap() as usize).sum::<usize>();
    assert_eq!(winners,1);
    Ok(())
}

#[test]
fn retained_capacity_survives_reopen_and_counts_tombstones() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bounded.db");
    let mut a = Inbox::open_with_capacity(&path, None, 1)?;
    let mut b = Inbox::open_with_capacity(&path, None, 1)?;
    assert!(a.admit("a", b"x")?);
    assert!(b.admit("a", b"x")?);
    assert!(!b.admit("a", b"y")?);
    assert!(!b.admit("b", b"x")?);
    let (e, _) = a.claim("a", 0, 10)?.unwrap();
    assert!(a.complete("a", e, 1)?);
    assert!(!b.admit("b", b"x")?);
    drop(a); drop(b);
    assert!(Inbox::open_with_capacity(&path, None, 2).is_err());
    let mut c = Inbox::open_with_capacity(&path, None, 1)?;
    assert!(c.admit("a", b"x")?);
    assert!(!c.admit("b", b"x")?);
    Ok(())
}

#[test]
fn invalid_capacity_and_racing_admission() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("race.db");
    assert!(Inbox::open_with_capacity(&path, None, 0).is_err());
    drop(Inbox::open_with_capacity(&path, None, 1)?);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let handles: Vec<_> = ["a","b"].into_iter().map(|key| {
        let path = path.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            let mut db = Inbox::open_with_capacity(path, None, 1).unwrap();
            barrier.wait();
            db.admit(key, b"x").unwrap()
        })
    }).collect();
    assert_eq!(handles.into_iter().map(|h| h.join().unwrap() as usize).sum::<usize>(),1);
    Ok(())
}

#[test]
fn byte_limit_counts_utf8_and_nul_and_tombstones() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bytes.db");
    let mut a = Inbox::open_with_limits(&path, None, 10, 5)?;
    assert!(a.admit("é\0", b"ab")?); // 3 UTF-8 key bytes + 2 payload bytes
    assert!(a.admit("é\0", b"ab")?);
    assert!(!a.admit("é\0", b"ac")?);
    assert!(!a.admit("z", b"")?);
    let (e, _) = a.claim("é\0", 0, 10)?.unwrap();
    assert!(a.complete("é\0", e, 1)?);
    drop(a);
    assert!(Inbox::open_with_limits(&path, None, 10, 6).is_err());
    let mut b = Inbox::open_with_limits(&path, None, 10, 5)?;
    assert!(b.admit("é\0", b"ab")?);
    assert!(!b.admit("z", b"")?);
    Ok(())
}

#[test]
fn byte_limit_serializes_concurrent_admission() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("byte-race.db");
    drop(Inbox::open_with_limits(&path, None, 10, 3)?);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let handles: Vec<_> = ["a","b"].into_iter().map(|key| {
        let path = path.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            let mut db = Inbox::open_with_limits(path, None, 10, 3).unwrap();
            barrier.wait();
            db.admit(key, b"xx").unwrap()
        })
    }).collect();
    assert_eq!(handles.into_iter().map(|h| h.join().unwrap() as usize).sum::<usize>(),1);
    Ok(())
}

#[test]
fn usage_counter_migrates_and_detects_drift() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("usage.db");
    let mut a = Inbox::open_with_limits(&path, None, 2, 6)?;
    assert!(a.admit("a", b"xx")?);
    assert!(a.admit("a", b"xx")?);
    assert!(!a.admit("a", b"yy")?);
    assert!(!a.admit("b", b"yyy")?);
    drop(a);
    let db = rusqlite::Connection::open(&path)?;
    let usage: (i64,i64) = db.query_row("SELECT rows_used,bytes_used FROM inbox_usage WHERE singleton=1", [], |r| Ok((r.get(0)?,r.get(1)?)))?;
    assert_eq!(usage,(1,3));
    db.execute_batch("DROP TABLE inbox_usage;")?;
    drop(db);
    let mut a = Inbox::open_with_limits(&path, None, 2, 6)?;
    assert!(a.admit("b", b"yy")?);
    assert!(!a.admit("c", b"")?);
    drop(a);
    let db = rusqlite::Connection::open(&path)?;
    db.execute("UPDATE inbox_usage SET bytes_used=5", [])?;
    drop(db);
    assert!(Inbox::open_with_limits(&path, None, 2, 6).is_err());
    Ok(())
}

#[test]
fn failed_insert_rolls_back_reserved_capacity() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rollback.db");
    let mut a = Inbox::open_with_limits(&path, None, 1, 3)?;
    let db = rusqlite::Connection::open(&path)?;
    db.execute_batch("CREATE TRIGGER reject_insert BEFORE INSERT ON inbox WHEN NEW.id='x' BEGIN SELECT RAISE(ABORT,'injected'); END;")?;
    assert!(a.admit("x", b"xx").is_err());
    assert!(a.admit("y", b"yy")?);
    assert!(!a.admit("z", b"")?);
    Ok(())
}

#[test]
fn retry_deadline_and_exhaustion_survive_reopen() -> Result<()> {
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("retry.db");
    let mut a=Inbox::open(&path)?;
    assert!(a.admit("q",b"x")?);
    let (e,_)=a.claim("q",0,10)?.unwrap();
    assert!(a.fail("q",e,1,4)?);
    assert!(!a.complete("q",e,1)?);
    assert!(!a.renew("q",e,1,20)?);
    drop(a);
    let mut a=Inbox::open(&path)?;
    assert!(a.claim("q",4,10)?.is_none());
    for epoch in 2..=8 {
        let now=5+(epoch-2)*2;
        let (e,_)=a.claim("q",now,10)?.unwrap();
        assert_eq!(e,epoch);
        assert!(!a.fail("q",e-1,now,2)?);
        assert!(a.fail("q",e,now,2)?);
    }
    drop(a);
    let mut a=Inbox::open(&path)?;
    assert!(a.claim("q",100,10)?.is_none());
    assert_eq!(a.pending_dead_letter("q")?,Some((8,b"x".to_vec())));
    assert!(!a.confirm_dead_letter("q",7)?);
    assert!(a.confirm_dead_letter("q",8)?);
    assert!(!a.confirm_dead_letter("q",8)?);
    assert!(a.pending_dead_letter("q")?.is_none());
    assert!(a.admit("q",b"x")?);
    assert!(a.claim("q",101,10)?.is_none());
    Ok(())
}

#[test]
fn exhausted_expiration_cannot_reclaim_or_complete() -> Result<()> {
    let mut a=Inbox::open(":memory:")?;
    assert!(a.admit("q",b"x")?);
    for now in 0..8 {
        assert_eq!(a.claim("q",now,1)?.unwrap().0,now+1);
    }
    assert!(!a.settle_exhausted("q",7)?);
    assert!(a.claim("q",8,1)?.is_none());
    assert!(!a.complete("q",8,8)?);
    assert!(a.settle_exhausted("q",8)?);
    assert_eq!(a.pending_dead_letter("q")?,Some((8,b"x".to_vec())));
    Ok(())
}

#[test]
fn dispatch_limit_is_durable_and_releases_on_expiry_or_completion() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dispatch.db");
    let mut a = Inbox::open_with_dispatch_limit(&path,None,10,100,1)?;
    let mut b = Inbox::open_with_dispatch_limit(&path,None,10,100,1)?;
    assert!(a.admit("a",b"x")?);
    assert!(b.admit("b",b"x")?);
    let (ea,_) = a.claim("a",0,10)?.unwrap();
    assert!(b.claim("b",9,10)?.is_none());
    assert!(!a.complete("a",ea,8)?);
    assert!(a.renew("a",ea,9,10)?);
    assert!(b.claim("b",10,10)?.is_none());
    let (eb,_) = b.claim("b",19,10)?.unwrap();
    assert!(!a.complete("a",ea,19)?);
    assert!(b.complete("b",eb,19)?);
    assert!(a.claim("a",19,10)?.is_some());
    drop(a); drop(b);
    assert!(Inbox::open_with_dispatch_limit(&path,None,10,100,2).is_err());
    let mut c = Inbox::open_with_dispatch_limit(&path,None,10,100,1)?;
    assert!(c.admit("c",b"x")?);
    assert!(c.claim("c",20,10)?.is_none());
    assert!(c.claim("c",29,10)?.is_some());
    Ok(())
}

#[test]
fn dispatch_limit_serializes_different_message_claims() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dispatch-race.db");
    let mut a = Inbox::open_with_dispatch_limit(&path,None,10,100,1)?;
    for key in ["a","b","c","d"] { assert!(a.admit(key,b"x")?); }
    drop(a);
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
    let handles: Vec<_> = ["a","b","c","d"].into_iter().map(|key| {
        let path = path.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            let mut db = Inbox::open_with_dispatch_limit(path,None,10,100,1).unwrap();
            barrier.wait();
            db.claim(key,0,10).unwrap().is_some()
        })
    }).collect();
    assert_eq!(handles.into_iter().map(|h| h.join().unwrap() as usize).sum::<usize>(),1);
    Ok(())
}

#[test]
fn subscription_quota_is_durable_and_identity_bound() -> Result<()> {
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("scoped.db");
    let mut a=Inbox::open_with_subscription_limit(&path,None,20,1000,2,1)?;
    assert!(a.admit_in_subscription("a",b"x",1)?);
    assert!(a.admit_in_subscription("b",b"x",1)?);
    assert!(a.admit_in_subscription("c",b"x",2)?);
    assert!(a.admit_in_subscription("d",b"x",3)?);
    assert!(!a.admit_in_subscription("a",b"x",2)?);
    assert!(!a.admit("a",b"x")?);
    assert!(a.admit_in_subscription("a",b"x",1)?);
    assert!(!a.admit_in_subscription("bad",b"x",-1)?);
    let e=a.claim("a",0,10)?.unwrap().0;
    assert!(a.claim("b",1,10)?.is_none());
    let c=a.claim("c",1,10)?.unwrap().0;
    assert!(a.claim("d",1,10)?.is_none());
    assert!(a.fail("a",e,2,2)?);
    assert!(a.claim("b",2,10)?.is_some());
    assert!(a.complete("c",c,2)?);
    drop(a);
    assert!(Inbox::open_with_subscription_limit(&path,None,20,1000,2,2).is_err());
    let mut b=Inbox::open_with_subscription_limit(&path,None,20,1000,2,1)?;
    assert!(b.claim("a",4,10)?.is_none());
    assert!(b.claim("d",4,10)?.is_some());
    assert!(b.claim("a",12,10)?.is_some());
    Ok(())
}
#[test]
fn subscription_quota_serializes_independent_coordinators() -> Result<()> {
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("subrace.db");
    let mut a=Inbox::open_with_subscription_limit(&path,None,20,1000,3,1)?;
    let keys=[("a",1),("b",1),("c",2),("d",2)];
    for (k,s) in keys { assert!(a.admit_in_subscription(k,b"x",s)?); }
    drop(a);
    let barrier=std::sync::Arc::new(std::sync::Barrier::new(4));
    let handles: Vec<_>=keys.into_iter().map(|(k,s)| {
        let p=path.clone(); let g=barrier.clone();
        std::thread::spawn(move || {
            let mut a=Inbox::open_with_subscription_limit(p,None,20,1000,3,1).unwrap();
            g.wait(); (s,a.claim(k,0,10).unwrap().is_some())
        })
    }).collect();
    let outcomes:Vec<_>=handles.into_iter().map(|h|h.join().unwrap()).collect();
    for s in [1,2] { assert_eq!(outcomes.iter().filter(|(g,ok)|*g==s&&*ok).count(),1); }
    Ok(())
}
