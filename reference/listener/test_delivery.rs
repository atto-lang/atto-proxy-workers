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
fn bounded_recovery_orders_and_preserves_backoff_across_reopen() -> Result<()> {
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("sweep.db");
    let mut a=Inbox::open(&path)?;
    for key in ["a","b","c"] {
        assert!(a.admit(key,b"x")?);
        assert_eq!(a.claim_recovered(key,0,10)?.unwrap().0,1);
    }
    assert_eq!(a.recover_expired_batch(9,2)?,Some(0));
    assert!(a.claim_recovered("a",10,10)?.is_none());
    assert_eq!(a.recover_expired_batch(10,2)?,Some(2));
    assert_eq!(a.recover_expired_batch(10,2)?,Some(1));
    assert_eq!(a.recover_expired_batch(10,2)?,Some(0));
    assert_eq!(a.recover_expired_batch(9,2)?,None);
    assert_eq!(a.recover_expired_batch(10,257)?,None);
    drop(a);
    let mut a=Inbox::open(&path)?;
    assert!(a.claim_recovered("a",1009,10)?.is_none());
    assert_eq!(a.claim_recovered("a",1010,10)?.unwrap().0,2);
    assert!(!a.complete("a",1,1010)?);
    assert_eq!(a.recover_expired_batch(1020,1)?,Some(1));
    assert!(a.claim_recovered("a",3019,10)?.is_none());
    assert_eq!(a.claim_recovered("a",3020,10)?.unwrap().0,3);
    Ok(())
}

#[test]
fn recovery_saturates_deadline_and_settles_exhaustion() -> Result<()> {
    let mut a=Inbox::open(":memory:")?;
    assert!(a.admit("final",b"x")?);
    for now in 0..8 {
        assert_eq!(a.claim("final",now,1)?.unwrap().0,now+1);
    }
    assert_eq!(a.recover_expired_batch(8,1)?,Some(1));
    assert_eq!(a.pending_dead_letter("final")?,Some((8,b"x".to_vec())));
    assert!(a.admit("edge",b"x")?);
    assert!(a.claim_recovered("edge",i64::MAX-1,1)?.is_some());
    assert_eq!(a.recover_expired_batch(i64::MAX,1)?,Some(1));
    assert!(a.claim_recovered("edge",i64::MAX,1)?.is_none());
    Ok(())
}

#[test]
fn dlq_dispatch_fences_survive_reopen_and_disable_legacy_confirmation() -> Result<()> {
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("dlq-dispatch.db");
    let mut a=Inbox::open_with_dispatch_limit(&path,None,10,100,1)?;
    for key in ["a","b"] {
        assert!(a.admit(key,b"x")?);
        for now in 0..8 {
            // use nondecreasing time across both message histories
            let tick=if key=="a" {now} else {now+8};
            assert_eq!(a.claim(key,tick,1)?.unwrap().0,now+1);
        }
        assert!(a.settle_exhausted(key,if key=="a" {8} else {16})?);
    }
    let (e,f,p)=a.claim_dead_letter("a",16,5)?.unwrap();
    assert_eq!((e,f,p),(8,1,b"x".to_vec()));
    assert!(a.claim_dead_letter("b",16,5)?.is_none());
    assert!(!a.confirm_dead_letter("a",8)?);
    drop(a);
    let mut a=Inbox::open_with_dispatch_limit(&path,None,10,100,1)?;
    assert!(a.claim_dead_letter("a",20,5)?.is_none());
    assert!(!a.confirm_leased_dead_letter("a",8,1,21)?);
    assert_eq!(a.claim_dead_letter("a",21,5)?.unwrap().1,2);
    assert!(!a.confirm_leased_dead_letter("a",8,1,21)?);
    assert!(!a.confirm_leased_dead_letter("a",7,2,21)?);
    assert!(a.confirm_leased_dead_letter("a",8,2,21)?);
    assert!(a.claim_dead_letter("b",21,5)?.is_some());
    Ok(())
}

#[test]
fn normal_and_dlq_share_active_count_and_payload_budget() -> Result<()> {
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("shared.db");
    let mut a=Inbox::open_with_dispatch_budgets(&path,None,20,100,2,5)?;
    assert!(a.admit("dead",b"xxx")?);
    for now in 0..8 { assert!(a.claim("dead",now,1)?.is_some()); }
    assert!(a.settle_exhausted("dead",8)?);
    assert!(a.admit("normal",b"xxx")?);
    assert!(a.admit("small",b"xx")?);
    let (_,f,_)=a.claim_dead_letter("dead",8,10)?.unwrap();
    assert!(a.claim("normal",8,10)?.is_none());
    let (e,_)=a.claim("small",8,10)?.unwrap();
    drop(a);
    assert!(Inbox::open_with_dispatch_budgets(&path,None,20,100,2,6).is_err());
    let mut a=Inbox::open_with_dispatch_budgets(&path,None,20,100,2,5)?;
    assert!(a.claim("normal",9,10)?.is_none());
    assert!(a.confirm_leased_dead_letter("dead",8,f,9)?);
    assert!(a.claim("normal",9,10)?.is_some());
    assert!(a.complete("small",e,9)?);
    Ok(())
}
#[test]
fn active_count_is_shared_even_with_zero_payload() -> Result<()> {
    let mut a=Inbox::open_with_dispatch_budgets(":memory:",None,20,100,1,1)?;
    assert!(a.admit("dead",b"")?);
    for now in 0..8 { assert!(a.claim("dead",now,1)?.is_some()); }
    assert!(a.settle_exhausted("dead",8)?);
    assert!(a.admit("normal",b"")?);
    let (e,_)=a.claim("normal",8,5)?.unwrap();
    assert!(a.claim_dead_letter("dead",8,5)?.is_none());
    assert!(a.complete("normal",e,9)?);
    assert!(a.claim_dead_letter("dead",9,5)?.is_some());
    Ok(())
}

#[test]
fn oversized_new_admission_and_impossible_legacy_migration_fail_closed() -> Result<()> {
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("oversize.db");
    let mut a=Inbox::open_with_dispatch_budgets(&path,None,10,100,2,3)?;
    assert!(!a.admit("oversized",b"xxxx")?);
    assert!(a.admit("fits",b"xxx")?);
    assert!(a.admit("fits",b"xxx")?);
    drop(a);
    let db=rusqlite::Connection::open(&path)?;
    db.execute_batch("DROP TABLE dispatch_byte_policy;")?;
    drop(db);
    assert!(Inbox::open_with_dispatch_budgets(&path,None,10,100,2,2).is_err());
    let mut a=Inbox::open_with_dispatch_budgets(&path,None,10,100,2,3)?;
    assert!(a.claim("fits",0,1)?.is_some());
    Ok(())
}

#[test]
fn scheduled_reservation_drains_count_and_rejects_renewal_and_targeted_claims() -> Result<()> {
    use atto_listener_reference::ScheduledClaim;
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("schedule.db");
    let mut a=Inbox::open_with_dispatch_budgets(&path,None,20,100,1,5)?;
    assert!(a.admit("a",b"xxx")?);
    assert!(a.admit("b",b"xxxxx")?);
    assert!(a.admit("c",b"x")?);
    assert!(matches!(a.claim_scheduled(0,5)?,Some(ScheduledClaim::Normal{key,..}) if key=="a"));
    assert!(a.claim_scheduled(0,5)?.is_none());
    assert!(!a.renew("a",1,1,10)?);
    assert!(a.claim("c",1,5)?.is_none());
    assert!(a.claim_recovered("c",1,5)?.is_none());
    drop(a);
    let mut a=Inbox::open_with_dispatch_budgets(&path,None,20,100,1,5)?;
    assert!(a.claim_scheduled(4,5)?.is_none());
    assert!(matches!(a.claim_scheduled(5,5)?,Some(ScheduledClaim::Normal{key,..}) if key=="b"));
    assert!(a.complete("b",1,5)?);
    assert!(matches!(a.claim_scheduled(5,5)?,Some(ScheduledClaim::Normal{key,..}) if key=="c"));
    Ok(())
}
#[test]
fn scheduled_dlq_reservation_blocks_legacy_confirm_and_survives_reopen() -> Result<()> {
    use atto_listener_reference::ScheduledClaim;
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("schedule-dlq.db");
    let mut a=Inbox::open_with_dispatch_budgets(&path,None,20,100,1,5)?;
    assert!(a.admit("z",b"x")?);
    for now in 0..8 {assert!(a.claim("z",now,1)?.is_some());}
    assert!(a.settle_exhausted("z",8)?);
    assert!(a.admit("a",b"x")?);
    assert!(a.claim("a",8,5)?.is_some());
    assert!(a.claim_scheduled(8,5)?.is_none());
    assert!(!a.confirm_dead_letter("z",8)?);
    assert!(a.claim_dead_letter("z",8,5)?.is_none());
    drop(a);
    let mut a=Inbox::open_with_dispatch_budgets(&path,None,20,100,1,5)?;
    assert!(matches!(a.claim_scheduled(13,5)?,Some(ScheduledClaim::DeadLetter{key,fence:1,..}) if key=="z"));
    assert!(a.confirm_leased_dead_letter("z",8,1,13)?);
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

#[test]
fn shared_subscription_quota_covers_dlq_targeted_and_scheduled_claims() -> Result<()> {
    use atto_listener_reference::ScheduledClaim;
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("shared-scope.db");
    let mut a=Inbox::open_with_subscription_budgets(&path,None,20,100,3,10,1)?;
    assert!(a.admit_in_subscription("a-dead",b"x",1)?);
    for now in 0..8 { assert!(a.claim("a-dead",now,1)?.is_some()); }
    assert!(a.settle_exhausted("a-dead",8)?);
    assert!(a.admit_in_subscription("b-normal",b"x",1)?);
    assert!(a.admit_in_subscription("c-other",b"x",2)?);
    let (_,f,_)=a.claim_dead_letter("a-dead",8,5)?.unwrap();
    assert!(a.claim("b-normal",8,5)?.is_none());
    assert!(a.claim_recovered("b-normal",8,5)?.is_none());
    assert!(a.claim("c-other",8,5)?.is_some());
    assert!(a.claim_scheduled(8,5)?.is_none());
    drop(a);
    let mut a=Inbox::open_with_subscription_budgets(&path,None,20,100,3,10,1)?;
    assert!(a.confirm_leased_dead_letter("a-dead",8,f,9)?);
    assert!(matches!(a.claim_scheduled(9,5)?,Some(ScheduledClaim::Normal{key,..}) if key=="b-normal"));
    Ok(())
}

#[test]
fn authenticated_confirmation_fences_legacy_and_stale_receipts_across_reopen()->Result<()> {
    use atto_listener_reference::sign_destination_receipt;
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("auth.db");
    let source=[83u8;32];let dest=[68u8;32];let secret=[7u8;32];
    let mut a=Inbox::open(&path)?;
    assert!(a.require_authenticated_receipts(source,dest,&secret)?);
    assert!(!a.require_authenticated_receipts(source,[88;32],&secret)?);
    assert!(a.admit("é\0😀",b"x")?);
    for now in 0..8 {assert!(a.claim("é\0😀",now,1)?.is_some());}
    assert!(a.settle_exhausted("é\0😀",8)?);
    assert!(!a.confirm_dead_letter("é\0😀",8)?);
    let (_,f,_)=a.claim_dead_letter("é\0😀",8,5)?.unwrap();
    let old=sign_destination_receipt(&secret,&source,&dest,"é\0😀",8,f,b"x");
    assert!(!a.confirm_leased_dead_letter("é\0😀",8,f,8)?);
    assert!(!a.confirm_authenticated_dead_letter("é\0😀",8,f,8,&secret,&[0;32])?);
    drop(a);
    let mut a=Inbox::open(&path)?;
    assert!(a.require_authenticated_receipts(source,dest,&secret)?);
    assert!(!a.require_authenticated_receipts(source,dest,&[8;32])?);
    assert!(!a.confirm_authenticated_dead_letter("é\0😀",8,f,13,&secret,&old)?);
    let (_,fresh,_)=a.claim_dead_letter("é\0😀",13,5)?.unwrap();
    assert!(!a.confirm_authenticated_dead_letter("é\0😀",8,fresh,13,&secret,&old)?);
    let wrong=sign_destination_receipt(&secret,&source,&dest,"é\0😀",8,fresh,b"y");
    assert!(!a.confirm_authenticated_dead_letter("é\0😀",8,fresh,13,&secret,&wrong)?);
    let tag=sign_destination_receipt(&secret,&source,&dest,"é\0😀",8,fresh,b"x");
    assert!(!a.confirm_authenticated_dead_letter("é\0😀",8,fresh,13,&[8;32],&tag)?);
    assert!(a.confirm_authenticated_dead_letter("é\0😀",8,fresh,13,&secret,&tag)?);
    assert!(!a.confirm_authenticated_dead_letter("é\0😀",8,fresh,13,&secret,&tag)?);
    Ok(())
}

#[test]
fn durable_destination_deduplicates_retries_after_source_expiry()->Result<()> {
    use atto_listener_reference::Destination;
    let dir=tempfile::tempdir().unwrap();
    let source=[83;32];let dest=[68;32];let secret=[7;32];
    let mut inbox=Inbox::open(dir.path().join("source"))?;
    let dp=dir.path().join("destination");
    let mut sink=Destination::open(&dp,source,dest,&secret,1,20)?;
    assert!(inbox.require_authenticated_receipts(source,dest,&secret)?);
    assert!(inbox.admit("q",b"x")?);
    for now in 0..8 {assert!(inbox.claim("q",now,1)?.is_some());}
    assert!(inbox.settle_exhausted("q",8)?);
    let (_,f,_)=inbox.claim_dead_letter("q",8,5)?.unwrap();
    let (payload,auth)=inbox.authorize_dead_letter("q",8,f,8,&secret)?.unwrap();
    assert!(sink.accept("q",8,f,b"y",&secret,&auth)?.is_none());
    let tag=sink.accept("q",8,f,&payload,&secret,&auth)?.unwrap();
    assert!(sink.accept("q",8,f,&payload,&secret,&tag)?.is_none());
    drop(sink);
    assert!(Destination::open(&dp,source,[88;32],&secret,1,20).is_err());
    let mut sink=Destination::open(&dp,source,dest,&secret,1,20)?;
    assert!(!inbox.confirm_authenticated_dead_letter("q",8,f,13,&secret,&tag)?);
    let (_,fresh,_)=inbox.claim_dead_letter("q",13,5)?.unwrap();
    let (p2,a2)=inbox.authorize_dead_letter("q",8,fresh,13,&secret)?.unwrap();
    let tag2=sink.accept("q",8,fresh,&p2,&secret,&a2)?.unwrap();
    assert!(sink.accept("q",8,f,&payload,&secret,&auth)?.is_none());
    assert!(inbox.confirm_authenticated_dead_letter("q",8,fresh,13,&secret,&tag2)?);
    let db=rusqlite::Connection::open(&dp)?;
    assert_eq!(db.query_row("SELECT count(*) FROM accepted_v2",[],|r|r.get::<_,i64>(0))?,1);
    Ok(())
}

#[test]
fn explicit_destination_fence_blocks_old_authorization_before_effect()->Result<()> {
    use atto_listener_reference::Destination;
    let dir=tempfile::tempdir().unwrap();
    let source=[83;32];let dest=[68;32];let secret=[7;32];
    let mut inbox=Inbox::open(dir.path().join("source"))?;
    let dp=dir.path().join("destination");
    let mut sink=Destination::open(&dp,source,dest,&secret,1,20)?;
    assert!(inbox.require_authenticated_receipts(source,dest,&secret)?);
    assert!(inbox.admit("q",b"x")?);
    for now in 0..8 {assert!(inbox.claim("q",now,1)?.is_some());}
    assert!(inbox.settle_exhausted("q",8)?);
    let (_,f,_)=inbox.claim_dead_letter("q",8,5)?.unwrap();
    let (payload,auth)=inbox.authorize_dead_letter("q",8,f,8,&secret)?.unwrap();
    assert!(sink.install_fence("q",8,f,&payload,&secret,&auth)?);
    let (_,fresh,_)=inbox.claim_dead_letter("q",13,5)?.unwrap();
    let (p2,a2)=inbox.authorize_dead_letter("q",8,fresh,13,&secret)?.unwrap();
    assert!(sink.install_fence("q",8,fresh,&p2,&secret,&a2)?);
    drop(sink);
    let db=rusqlite::Connection::open(&dp)?;
    assert_eq!(db.query_row("SELECT committed FROM accepted_v2",[],|r|r.get::<_,i64>(0))?,0);
    // Recreate the prior schema name while all destination handles are offline.
    db.execute_batch("ALTER TABLE accepted_v2 RENAME TO accepted;")?;
    assert_eq!(db.query_row("SELECT committed FROM accepted",[],|r|r.get::<_,i64>(0))?,0);
    let mut sink=Destination::open(&dp,source,dest,&secret,1,20)?;
    assert!(db.execute("UPDATE accepted SET committed=1",[]).is_err());
    assert!(db.query_row("SELECT fence FROM accepted",[],|r|r.get::<_,i64>(0)).is_err());
    assert_eq!(db.query_row("SELECT committed FROM accepted_v2",[],|r|r.get::<_,i64>(0))?,0);
    drop(db);
    assert!(sink.accept("q",8,f,&payload,&secret,&auth)?.is_none());
    assert!(!sink.install_fence("q",8,f,&payload,&secret,&auth)?);
    let tag=sink.accept("q",8,fresh,&p2,&secret,&a2)?.unwrap();
    assert!(sink.install_fence("q",8,fresh,&p2,&secret,&a2)?);
    assert_eq!(sink.accept("q",8,fresh,&p2,&secret,&a2)?,Some(tag));
    assert!(inbox.confirm_authenticated_dead_letter("q",8,fresh,13,&secret,&tag)?);
    let db=rusqlite::Connection::open(&dp)?;
    assert_eq!(db.query_row("SELECT count(*) FROM accepted_v2 WHERE committed=1",[],|r|r.get::<_,i64>(0))?,1);
    Ok(())
}

#[test]
fn sequential_admission_is_contiguous_durable_and_exclusive()->Result<()> {
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("seq.db");
    let mut a=Inbox::open_with_capacity(&path,None,2)?;
    assert!(!a.enable_sequential_admission()?);
    assert!(a.require_authenticated_receipts([83;32],[68;32],&[7;32])?);
    assert!(a.enable_sequential_admission()?);
    assert!(!a.admit("seq:0000000000000000001",b"x")?);
    assert!(!a.admit_sequenced(2,b"x",0)?);
    assert!(a.admit_sequenced(1,b"x",1)?);
    assert!(a.admit_sequenced(1,b"x",1)?);
    assert!(!a.admit_sequenced(1,b"x",2)?);
    assert!(!a.admit_sequenced(1,b"y",1)?);
    drop(a);
    let mut a=Inbox::open_with_capacity(&path,None,2)?;
    assert!(a.enable_sequential_admission()?);
    assert!(a.admit_sequenced(2,b"x",0)?);
    assert!(!a.admit_sequenced(3,b"x",0)?);
    assert!(!a.admit_sequenced(i64::MAX,b"x",0)?);
    drop(a);
    let db=rusqlite::Connection::open(&path)?;
    assert_eq!(db.query_row("SELECT high FROM sequence_policy",[],|r|r.get::<_,i64>(0))?,2);
    Ok(())
}
#[test]
fn nonempty_legacy_inbox_cannot_enter_sequence_mode()->Result<()> {
    let mut a=Inbox::open(":memory:")?;
    assert!(a.require_authenticated_receipts([83;32],[68;32],&[7;32])?);
    assert!(a.admit("legacy",b"x")?);
    assert!(!a.enable_sequential_admission()?);
    assert!(!a.admit_sequenced(1,b"x",0)?);
    Ok(())
}

#[test]
fn retirement_reclaims_both_sides_and_rejects_delayed_replay()->Result<()>{
    use atto_listener_reference::Destination;
    let dir=tempfile::tempdir().unwrap();
    let sp=dir.path().join("src");let dp=dir.path().join("dst");
    let source=[83;32];let dest=[68;32];let secret=[7;32];
    let mut a=Inbox::open_with_capacity(&sp,None,1)?;
    let mut b=Destination::open(&dp,source,dest,&secret,1,40)?;
    assert!(a.require_authenticated_receipts(source,dest,&secret)?);
    assert!(a.enable_sequential_admission()?);assert!(b.enable_sequential_retirement()?);
    assert!(a.admit_sequenced(1,b"x",0)?);
    let k="seq:0000000000000000001";
    assert!(a.retire_prefix(1,&secret)?.is_none());
    for now in 0..8 {assert!(a.claim(k,now,1)?.is_some());}
    assert!(a.settle_exhausted(k,8)?);
    let (_,f,_)=a.claim_dead_letter(k,8,5)?.unwrap();
    let (p,auth)=a.authorize_dead_letter(k,8,f,8,&secret)?.unwrap();
    let tag=b.accept(k,8,f,&p,&secret,&auth)?.unwrap();
    assert!(a.retire_prefix(1,&secret)?.is_none());
    assert!(a.confirm_authenticated_dead_letter(k,8,f,8,&secret,&tag)?);
    let grant=a.retire_prefix(1,&secret)?.unwrap();
    drop(a);let mut a=Inbox::open_with_capacity(&sp,None,1)?;
    assert_eq!(a.retire_prefix(1,&secret)?,Some(grant));
    assert!(!a.admit_sequenced(1,b"x",0)?);
    assert!(a.admit_sequenced(2,b"x",0)?);
    assert!(!b.apply_retirement(1,&secret,&[0;32])?);
    assert!(b.apply_retirement(1,&secret,&grant)?);
    drop(b);let mut b=Destination::open(&dp,source,dest,&secret,1,40)?;
    assert!(b.apply_retirement(1,&secret,&grant)?);
    assert!(b.accept(k,8,f,&p,&secret,&auth)?.is_none());
    assert!(!b.install_fence(k,8,f,&p,&secret,&auth)?);
    Ok(())
}

#[test]
fn retirement_releases_only_terminal_prefix_and_refunds_source_capacity()->Result<()> {
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("prefix-capacity.db");
    let secret=[7;32];
    let mut a=Inbox::open_with_capacity(&path,None,2)?;
    assert!(a.require_authenticated_receipts([83;32],[68;32],&secret)?);
    assert!(a.enable_sequential_admission()?);
    assert!(a.admit_sequenced(1,b"x",0)?);
    assert!(a.admit_sequenced(2,b"y",0)?);
    assert!(a.retire_prefix(2,&secret)?.is_none());
    let key="seq:0000000000000000001";
    let (epoch,_)=a.claim(key,0,10)?.unwrap();
    assert!(a.complete(key,epoch,1)?);
    assert!(a.retire_prefix(1,&[8;32])?.is_none());
    assert!(a.retire_prefix(2,&secret)?.is_none());
    let cert=a.retire_prefix(1,&secret)?.unwrap();
    drop(a);
    let mut a=Inbox::open_with_capacity(&path,None,2)?;
    assert_eq!(a.retire_prefix(1,&secret)?,Some(cert));
    assert!(!a.admit_sequenced(1,b"x",0)?);
    assert!(a.admit_sequenced(3,b"z",0)?);
    assert!(!a.admit_sequenced(4,b"w",0)?);
    Ok(())
}

#[test]
fn retirement_acknowledgement_is_monotonic_and_restart_safe()->Result<()>{
    use atto_listener_reference::Destination;
    let dir=tempfile::tempdir().unwrap();
    let sp=dir.path().join("src");let dp=dir.path().join("dst");
    let source=[83;32];let dest=[68;32];let secret=[7;32];
    let mut a=Inbox::open_with_capacity(&sp,None,1)?;
    let mut b=Destination::open(&dp,source,dest,&secret,1,40)?;
    assert!(a.require_authenticated_receipts(source,dest,&secret)?);
    assert!(a.enable_sequential_admission()?);assert!(b.enable_sequential_retirement()?);
    assert!(b.retirement_acknowledgement(&secret)?.is_none());
    assert!(a.admit_sequenced(1,b"x",0)?);
    let (e,_)=a.claim("seq:0000000000000000001",0,5)?.unwrap();
    assert!(a.complete("seq:0000000000000000001",e,1)?);
    let grant=a.retire_prefix(1,&secret)?.unwrap();
    assert!(!a.acknowledge_retirement(1,&secret,&grant)?);
    assert_eq!(a.retirement_progress()?,Some((1,1,0)));
    assert!(b.apply_retirement(1,&secret,&grant)?);
    drop(b);let mut b=Destination::open(&dp,source,dest,&secret,1,40)?;
    let (floor,tag)=b.retirement_acknowledgement(&secret)?.unwrap();
    assert_eq!(floor,1);
    assert!(!a.acknowledge_retirement(2,&secret,&tag)?);
    assert!(a.acknowledge_retirement(floor,&secret,&tag)?);
    drop(a);let mut a=Inbox::open_with_capacity(&sp,None,1)?;
    assert_eq!(a.retirement_progress()?,Some((1,1,1)));
    assert!(a.acknowledge_retirement(floor,&secret,&tag)?);
    assert!(a.admit_sequenced(2,b"x",0)?);
    let (e,_)=a.claim("seq:0000000000000000002",2,5)?.unwrap();
    assert!(a.complete("seq:0000000000000000002",e,3)?);
    let grant2=a.retire_prefix(2,&secret)?.unwrap();
    assert!(b.apply_retirement(2,&secret,&grant2)?);
    let (floor2,tag2)=b.retirement_acknowledgement(&secret)?.unwrap();
    assert!(a.acknowledge_retirement(floor2,&secret,&tag2)?);
    assert!(a.acknowledge_retirement(floor,&secret,&tag)?);
    assert_eq!(a.retirement_progress()?,Some((2,2,2)));
    Ok(())
}

#[test]
fn retirement_window_backpressures_until_acknowledgement()->Result<()>{
    use atto_listener_reference::Destination;
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("window.db");
    let source=[83;32];let dest=[68;32];let secret=[7;32];
    let mut a=Inbox::open_with_capacity(&path,None,2)?;
    let mut b=Destination::open(":memory:",source,dest,&secret,2,100)?;
    assert!(a.require_authenticated_receipts(source,dest,&secret)?);
    assert!(a.enable_sequential_admission()?);assert!(b.enable_sequential_retirement()?);
    for seq in 1i64..=257 {
        assert!(a.admit_sequenced(seq,b"x",0)?);
        let key=format!("seq:{seq:019}");
        let (epoch,_)=a.claim(&key,seq,1)?.unwrap();
        assert!(a.complete(&key,epoch,seq)?);
        if seq<=256 {assert!(a.retire_prefix(seq,&secret)?.is_some());}
    }
    assert_eq!(a.retirement_progress()?,Some((257,256,0)));
    assert!(a.retire_prefix(257,&secret)?.is_none());
    let grant=a.retire_prefix(256,&secret)?.unwrap();
    drop(a);
    let mut a=Inbox::open_with_capacity(&path,None,2)?;
    assert!(a.retire_prefix(257,&secret)?.is_none());
    assert_eq!(a.retire_prefix(256,&secret)?,Some(grant));
    assert!(!a.acknowledge_retirement(256,&secret,&grant)?);
    assert!(b.apply_retirement(256,&secret,&grant)?);
    let (floor,tag)=b.retirement_acknowledgement(&secret)?.unwrap();
    assert!(a.acknowledge_retirement(floor,&secret,&tag)?);
    assert!(a.retire_prefix(257,&secret)?.is_some());
    assert_eq!(a.retirement_progress()?,Some((257,257,256)));
    Ok(())
}

#[test]
fn trusted_external_checkpoint_rejects_stale_source_and_destination()->Result<()>{
    use atto_listener_reference::Destination;
    let dir=tempfile::tempdir().unwrap();
    let sp=dir.path().join("source");let dp=dir.path().join("dest");
    let source=[83;32];let dest=[68;32];let secret=[7;32];
    let mut a=Inbox::open(&sp)?;let mut b=Destination::open(&dp,source,dest,&secret,2,100)?;
    assert!(a.require_authenticated_receipts(source,dest,&secret)?);
    assert!(a.enable_sequential_admission()?);assert!(b.enable_sequential_retirement()?);
    let old=a.source_checkpoint(&secret)?.unwrap();
    drop(a);drop(b);
    let sb=dir.path().join("source-backup");let db=dir.path().join("dest-backup");
    std::fs::copy(&sp,&sb).unwrap();std::fs::copy(&dp,&db).unwrap();
    let mut a=Inbox::open(&sp)?;let mut b=Destination::open(&dp,source,dest,&secret,2,100)?;
    assert!(a.admit_sequenced(1,b"x",0)?);
    let (epoch,_)=a.claim("seq:0000000000000000001",1,2)?.unwrap();
    assert!(a.complete("seq:0000000000000000001",epoch,1)?);
    let grant=a.retire_prefix(1,&secret)?.unwrap();assert!(b.apply_retirement(1,&secret,&grant)?);
    let (floor,tag)=b.retirement_acknowledgement(&secret)?.unwrap();assert!(a.acknowledge_retirement(floor,&secret,&tag)?);
    let sc=a.source_checkpoint(&secret)?.unwrap();let dc=b.destination_checkpoint(&secret)?.unwrap();
    assert!(a.validate_source_checkpoint(&secret,&sc)?);assert!(b.validate_destination_checkpoint(&secret,&dc)?);
    assert!(a.validate_source_checkpoint(&secret,&old)?);
    let mut stale=Inbox::open(&sb)?;let mut stale_dest=Destination::open(&db,source,dest,&secret,2,100)?;
    assert!(!stale.validate_source_checkpoint(&secret,&sc)?);
    assert!(!stale_dest.validate_destination_checkpoint(&secret,&dc)?);
    let mut tampered=sc.clone();tampered.values[3]=0;
    assert!(!a.validate_source_checkpoint(&secret,&tampered)?);
    Ok(())
}

#[test]
fn checked_open_activates_gate_and_rejects_unchecked_reopen()->Result<()>{
    use atto_listener_reference::Destination;
    let dir=tempfile::tempdir().unwrap();let sp=dir.path().join("src");let dp=dir.path().join("dst");
    let src=[83;32];let dst=[68;32];let secret=[7;32];
    let mut a=Inbox::open(&sp)?;let mut b=Destination::open(&dp,src,dst,&secret,2,100)?;
    assert!(a.require_authenticated_receipts(src,dst,&secret)?);
    assert!(a.enable_sequential_admission()?);assert!(b.enable_sequential_retirement()?);
    let sc=a.source_checkpoint(&secret)?.unwrap();let dc=b.destination_checkpoint(&secret)?.unwrap();
    drop(a);drop(b);
    let mut invalid=sc.clone();invalid.tag[0]^=1;
    assert!(Inbox::open_checked(&sp,65536,67108864,1024,67108864,1024,&secret,&invalid).is_err());
    assert!(Inbox::open(&sp).is_ok());
    drop(Inbox::open_checked(&sp,65536,67108864,1024,67108864,1024,&secret,&sc)?);
    drop(Destination::open_checked(&dp,src,dst,&secret,2,100,&dc)?);
    assert!(Inbox::open(&sp).is_err());
    assert!(Inbox::open_with_trusted_floor(&sp,1).is_err());
    assert!(Destination::open(&dp,src,dst,&secret,2,100).is_err());
    assert!(Inbox::open_checked(&sp,65536,67108864,1024,67108864,1024,&secret,&sc).is_ok());
    assert!(Destination::open_checked(&dp,src,dst,&secret,2,100,&dc).is_ok());
    let db=rusqlite::Connection::open(&sp)?;db.execute("DELETE FROM checkpoint_open_gate",[])?;drop(db);
    assert!(Inbox::open_checked(&sp,65536,67108864,1024,67108864,1024,&secret,&sc).is_err());
    Ok(())
}

#[test]
fn gate_activation_revokes_preexisting_unchecked_handles()->Result<()> {
    use atto_listener_reference::Destination;
    let dir=tempfile::tempdir().unwrap();let sp=dir.path().join("src");let dp=dir.path().join("dst");
    let src=[83;32];let dst=[68;32];let secret=[7;32];
    let mut old=Inbox::open(&sp)?;
    let mut old_sink=Destination::open(&dp,src,dst,&secret,2,100)?;
    assert!(old.require_authenticated_receipts(src,dst,&secret)?);
    assert!(old.enable_sequential_admission()?);assert!(old_sink.enable_sequential_retirement()?);
    let sc=old.source_checkpoint(&secret)?.unwrap();let dc=old_sink.destination_checkpoint(&secret)?.unwrap();
    let mut current=Inbox::open_checked(&sp,65536,67108864,1024,67108864,1024,&secret,&sc)?;
    let mut sink=Destination::open_checked(&dp,src,dst,&secret,2,100,&dc)?;
    assert!(old.admit_sequenced(1,b"x",0).is_err());
    assert!(old.claim("seq:0000000000000000001",0,5).is_err());
    assert!(old.pending_dead_letter("seq:0000000000000000001").is_err());
    assert!(old.source_checkpoint(&secret).is_err());
    assert!(old_sink.destination_checkpoint(&secret).is_err());
    assert!(old_sink.enable_sequential_retirement().is_err());
    assert!(current.admit_sequenced(1,b"x",0)?);
    let key="seq:0000000000000000001";
    for now in 0..8 {assert!(current.claim(key,now,1)?.is_some());}
    assert!(current.settle_exhausted(key,8)?);
    let (_,f,_)=current.claim_dead_letter(key,8,5)?.unwrap();
    let (p,auth)=current.authorize_dead_letter(key,8,f,8,&secret)?.unwrap();
    assert!(old_sink.install_fence(key,8,f,&p,&secret,&auth).is_err());
    assert!(old_sink.accept(key,8,f,&p,&secret,&auth).is_err());
    let tag=sink.accept(key,8,f,&p,&secret,&auth)?.unwrap();
    assert!(current.confirm_authenticated_dead_letter(key,8,f,8,&secret,&tag)?);
    let db=rusqlite::Connection::open(&sp)?;db.execute("DELETE FROM checkpoint_open_gate",[])?;drop(db);
    assert!(current.source_checkpoint(&secret).is_err());
    Ok(())
}

#[test]
fn destination_schema_migration_preserves_legacy_effect_and_rejects_split_roster()->Result<()> {
    use atto_listener_reference::Destination;
    let dir=tempfile::tempdir().unwrap();
    let path=dir.path().join("legacy");
    let source=[83;32];let dest=[68;32];let secret=[7;32];
    drop(Destination::open(&path,source,dest,&secret,2,40)?);
    let db=rusqlite::Connection::open(&path)?;
    db.execute_batch("DROP TABLE accepted_v2; CREATE TABLE accepted(id TEXT NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>0),fence INTEGER NOT NULL CHECK(fence>0),payload BLOB NOT NULL,PRIMARY KEY(id,epoch)); INSERT INTO accepted VALUES('q',1,2,X'78'); UPDATE destination_usage SET rows_used=1,bytes_used=18;")?;
    assert!(Destination::open(&path,source,dest,&[8;32],2,40).is_err());
    assert_eq!(db.query_row("SELECT count(*) FROM accepted",[],|r|r.get::<_,i64>(0))?,1);
    drop(Destination::open(&path,source,dest,&secret,2,40)?);
    assert_eq!(db.query_row("SELECT committed FROM accepted_v2",[],|r|r.get::<_,i64>(0))?,1);
    assert!(db.execute("DELETE FROM accepted",[]).is_err());
    db.execute_batch("CREATE VIEW accepted AS SELECT * FROM accepted_v2;")?;
    assert!(Destination::open(&path,source,dest,&secret,2,40).is_err());
    db.execute_batch("DROP VIEW accepted;")?;
    drop(Destination::open(&path,source,dest,&secret,2,40)?);
    Ok(())
}

#[test]
fn worker_bridge_reopen_and_reassignment_respects_existing_lease() -> Result<()> {
    use atto_listener_reference::AttemptState as S;
    use atto_proxy::{executor::{PersistentExecutor,ExecutorEvent},pool::PoolLimits,supervisor::WorkerLimits,worker::Cancellation};
    use std::time::{Instant,Duration};
    let dir=tempfile::tempdir().unwrap();let path=dir.path().join("worker-bridge.db");
    let mut inbox=Inbox::open(&path)?;
    assert!(inbox.admit("work:1",b"payload")?);
    let claim=inbox.claim_for_worker("work:1",0,10)?.unwrap();
    let old=claim.epoch();
    let mut executor=PersistentExecutor::new([1;16],PoolLimits{max_workers:1,
        worker:WorkerLimits{actors:1,queue:1,pending:1},bytes_per_worker:64,max_reserved_bytes:64}).unwrap();
    let w=executor.scale_up().unwrap();
    let a=executor.register(&w,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    let producer=executor.producer(&a).unwrap();
    let attempt=match inbox.submit_worker_claim(claim,&producer,1,0)?{
        atto_listener_reference::BoundSubmission::Admitted(a)=>a,_=>panic!("binding rejected")
    };
    match executor.wait_next(1,&Cancellation::default(),Instant::now()+Duration::from_secs(5)){
        Some(ExecutorEvent::Completion(c))=>{
            assert!(attempt.matches_completion(&c));assert_eq!(c.result,Ok(Some(b"payload".to_vec())));
        },other=>panic!("unexpected {other:?}")
    }
    // A local result never acknowledges durable completion.
    assert_eq!(inbox.inspect_worker_attempt(attempt.key(),old,1)?,Some(S::Live));
    drop(inbox);drop(executor);
    let mut reopened=Inbox::open(&path)?;
    assert_eq!(reopened.inspect_worker_attempt("work:1",old,9)?,Some(S::Live));
    assert!(reopened.claim_for_worker("work:1",9,10)?.is_none());
    assert_eq!(reopened.inspect_worker_attempt("work:1",old,10)?,Some(S::Expired));
    assert!(!reopened.complete("work:1",old,10)?);
    assert!(reopened.claim_for_worker("work:1",10,10)?.is_none());
    assert_eq!(reopened.recover_expired_batch(10,1)?,Some(1));
    assert_eq!(reopened.inspect_worker_attempt("work:1",old,10)?,Some(S::AwaitingRetry));
    assert!(reopened.claim_for_worker("work:1",1009,10)?.is_none());
    let new=reopened.claim_for_worker("work:1",1010,10)?.unwrap();
    assert!(new.epoch()>old);
    assert_eq!(reopened.inspect_worker_attempt("work:1",old,1010)?,Some(S::Superseded));
    assert!(!reopened.complete("work:1",old,1010)?);
    assert_eq!(reopened.inspect_worker_attempt("work:1",new.epoch(),1009)?,None);
    Ok(())
}
#[test]
fn worker_bridge_rejects_unrelated_completion_and_failed_admission_keeps_lease() -> Result<()> {
    use atto_listener_reference::AttemptState as S;
    use atto_proxy::{executor::{PersistentExecutor,ExecutorEvent},pool::PoolLimits,supervisor::WorkerLimits,worker::Cancellation};
    use std::time::{Instant,Duration};
    let mut inbox=Inbox::open(":memory:")?;
    assert!(inbox.admit("a",b"a")?);assert!(inbox.admit("b",b"b")?);
    let mut executor=PersistentExecutor::new([1;16],PoolLimits{max_workers:2,
        worker:WorkerLimits{actors:1,queue:1,pending:1},bytes_per_worker:64,max_reserved_bytes:128}).unwrap();
    let w1=executor.scale_up().unwrap();let w2=executor.scale_up().unwrap();
    let a=executor.register(&w1,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    let b=executor.register(&w2,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    let p=executor.producer(&a).unwrap();let q=executor.producer(&b).unwrap();
    let claim=inbox.claim_for_worker("a",0,10)?.unwrap();
    let attempt=match inbox.submit_worker_claim(claim,&p,1,0)?{
        atto_listener_reference::BoundSubmission::Admitted(a)=>a,_=>panic!("binding rejected")
    };
    q.send(atto_proxy::host::Message{request:Some(1),bytes:vec![2]}).unwrap();
    let c=Cancellation::default();assert_eq!(executor.try_start(&w2,&c),Ok(true));
    // Only the second worker was dispatched manually; ceiling one prevents
    // pumping the first worker until its peer completion is collected.
    match executor.wait_next(1,&c,Instant::now()+Duration::from_secs(5)){
        Some(ExecutorEvent::Completion(c))=>assert!(!attempt.matches_completion(&c)),
        other=>panic!("unexpected {other:?}")
    }
    let claim=inbox.claim_for_worker("b",0,10)?.unwrap();let epoch=claim.epoch();
    assert!(matches!(inbox.submit_worker_claim(claim,&p,1,0)?,atto_listener_reference::BoundSubmission::Rejected));
    assert_eq!(inbox.inspect_worker_attempt("b",epoch,1)?,Some(S::Live));
    assert_eq!(inbox.worker_binding("b",epoch)?,None);
    Ok(())
}

#[test]
fn worker_binding_survives_reopen_and_rejects_expired_claim() -> Result<()>{
    use atto_listener_reference::BoundSubmission as B;
    use atto_proxy::{executor::PersistentExecutor,pool::PoolLimits,supervisor::WorkerLimits};
    let dir=tempfile::tempdir().unwrap();let path=dir.path().join("binding.db");
    let mut db=Inbox::open(&path)?;
    assert!(db.admit("a",b"a")?);assert!(db.admit("b",b"b")?);
    let mut e=PersistentExecutor::new([7;16],PoolLimits{max_workers:1,
        worker:WorkerLimits{actors:1,queue:1,pending:1},bytes_per_worker:64,max_reserved_bytes:64}).unwrap();
    let w=e.scale_up().unwrap();let a=e.register(&w,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    let p=e.producer(&a).unwrap();
    let claim=db.claim_for_worker("a",0,10)?.unwrap();let epoch=claim.epoch();
    assert!(matches!(db.submit_worker_claim(claim,&p,1,0)?,B::Admitted(_)));
    let late=db.claim_for_worker("b",0,10)?.unwrap();let late_epoch=late.epoch();
    drop(db);let mut db=Inbox::open(&path)?;
    assert_eq!(db.worker_binding("a",epoch)?,Some(p.durable_binding(1)));
    assert!(matches!(db.submit_worker_claim(late,&p,2,10)?,B::Rejected));
    assert_eq!(db.worker_binding("b",late_epoch)?,None);
    assert_eq!(db.recover_expired_batch(10,2)?,Some(2));
    let new=db.claim_for_worker("a",1010,10)?.unwrap();let next=new.epoch();
    // The first request still occupies the local mailbox; a failed send
    // must leave the newly committed binding for conservative recovery.
    assert!(matches!(db.submit_worker_claim(new,&p,3,1010)?,B::LocalRejected(_)));
    assert_eq!(db.worker_binding("a",epoch)?,None);
    assert_eq!(db.worker_binding("a",next)?,Some(p.durable_binding(3)));
    Ok(())
}

#[test]
fn worker_binding_rejects_mismatched_claim_payload() -> Result<()>{
    use atto_listener_reference::BoundSubmission as B;
    use atto_proxy::{executor::PersistentExecutor,pool::PoolLimits,supervisor::WorkerLimits};
    let mut a=Inbox::open(":memory:")?;let mut b=Inbox::open(":memory:")?;
    assert!(a.admit("same",b"first")?);assert!(b.admit("same",b"second")?);
    let claim=a.claim_for_worker("same",0,10)?.unwrap();
    let other=b.claim_for_worker("same",0,10)?.unwrap();
    let epoch=other.epoch();assert_eq!(claim.epoch(),epoch);
    let mut e=PersistentExecutor::new([3;16],PoolLimits{max_workers:1,
        worker:WorkerLimits{actors:1,queue:1,pending:1},bytes_per_worker:64,max_reserved_bytes:64}).unwrap();
    let w=e.scale_up().unwrap();let actor=e.register(&w,Box::new(|v,_|Ok(v.to_vec()))).unwrap();
    let p=e.producer(&actor).unwrap();
    assert!(matches!(b.submit_worker_claim(claim,&p,1,0)?,B::Rejected));
    assert_eq!(b.worker_binding("same",epoch)?,None);
    assert!(matches!(b.submit_worker_claim(other,&p,1,0)?,B::Admitted(_)));
    Ok(())
}

#[test]
fn normal_worker_receipt_exact_epoch_and_legacy_bypass_denial() -> Result<()> {
    use atto_listener_reference::BoundSubmission as B;
    use atto_proxy::{executor::PersistentExecutor,pool::PoolLimits,supervisor::WorkerLimits};
    let src=[83;32];let dst=[68;32];let key=[7;32];
    let mut db=Inbox::open(":memory:")?;
    assert!(db.require_authenticated_receipts(src,dst,&key)?);
    let mut e=PersistentExecutor::new([8;16],PoolLimits{max_workers:1,
        worker:WorkerLimits{actors:1,queue:3,pending:3},bytes_per_worker:64,max_reserved_bytes:64}).unwrap();
    let w=e.scale_up().unwrap();let a=e.register(&w,Box::new(|v,_|Ok(v.to_vec()))).unwrap();let p=e.producer(&a).unwrap();
    assert!(db.admit("work",b"x")?);
    let claim=db.claim_for_worker("work",0,10)?.unwrap();let epoch=claim.epoch();
    assert!(matches!(db.submit_worker_claim(claim,&p,1,0)?,B::Admitted(_)));
    assert!(!db.complete("work",epoch,0)?);
    assert!(!db.fail("work",epoch,0,1)?);
    let first=db.authorize_normal_worker("work",epoch,0,&key)?.unwrap();
    assert!(first.sign_committed_receipt(src,dst,&[8;32]).is_none());
    // Test-only trusted adapter simulates a committed destination effect.
    let old=first.sign_committed_receipt(src,dst,&key).unwrap();
    assert!(!db.confirm_normal_worker(&first,&old,10,&key)?);
    assert_eq!(db.recover_expired_batch(10,1)?,Some(1));
    let next=db.claim_for_worker("work",1010,10)?.unwrap();let newer=next.epoch();
    assert!(!db.complete("work",newer,1010)?);
    assert!(matches!(db.submit_worker_claim(next,&p,2,1010)?,B::Admitted(_)));
    let second=db.authorize_normal_worker("work",newer,1010,&key)?.unwrap();
    assert!(!db.confirm_normal_worker(&second,&old,1010,&key)?);
    let receipt=second.sign_committed_receipt(src,dst,&key).unwrap();
    assert!(db.confirm_normal_worker(&second,&receipt,1010,&key)?);
    assert!(!db.confirm_normal_worker(&second,&receipt,1010,&key)?);
    Ok(())
}

#[test]
fn normal_destination_reopens_and_deduplicates_across_epochs() -> Result<()> {
    use atto_listener_reference::{BoundSubmission as B,NormalDestination};
    use atto_proxy::{executor::PersistentExecutor,pool::PoolLimits,supervisor::WorkerLimits};
    let dir=tempfile::tempdir().unwrap();let path=dir.path().join("normal-destination.db");
    let src=[83;32];let dst=[68;32];let key=[7;32];
    let mut db=Inbox::open(":memory:")?;
    assert!(db.require_authenticated_receipts(src,dst,&key)?);
    let mut dest=NormalDestination::provision(&path,src,dst,&key,1,100)?;
    let mut e=PersistentExecutor::new([8;16],PoolLimits{max_workers:1,
        worker:WorkerLimits{actors:1,queue:3,pending:3},bytes_per_worker:64,max_reserved_bytes:64}).unwrap();
    let w=e.scale_up().unwrap();let a=e.register(&w,Box::new(|v,_|Ok(v.to_vec()))).unwrap();let p=e.producer(&a).unwrap();
    assert!(db.admit("work",b"x")?);
    let claim=db.claim_for_worker("work",0,10)?.unwrap();let epoch=claim.epoch();
    assert!(matches!(db.submit_worker_claim(claim,&p,1,0)?,B::Admitted(_)));
    let first=db.authorize_normal_worker("work",epoch,0,&key)?.unwrap();
    assert!(dest.install_fence(&first,0,&key)?);
    let old_receipt=dest.accept(&first,1,&key)?.unwrap();
    assert!(dest.accept(&first,10,&key)?.is_none());
    drop(dest);
    assert!(NormalDestination::open(&path,src,dst,&[8;32],1,100).is_err());
    let mut dest=NormalDestination::open(&path,src,dst,&key,1,100)?;
    assert!(dest.accept(&first,9,&key)?.is_none());
    assert!(!db.confirm_normal_worker(&first,&old_receipt,10,&key)?);
    assert_eq!(db.recover_expired_batch(10,1)?,Some(1));
    let next=db.claim_for_worker("work",1010,10)?.unwrap();let newer=next.epoch();
    assert!(matches!(db.submit_worker_claim(next,&p,2,1010)?,B::Admitted(_)));
    let second=db.authorize_normal_worker("work",newer,1010,&key)?.unwrap();
    assert!(dest.install_fence(&second,1010,&key)?);
    assert!(dest.accept(&first,1010,&key)?.is_none());
    assert!(!db.confirm_normal_worker(&second,&old_receipt,1010,&key)?);
    let receipt=dest.accept(&second,1010,&key)?.unwrap();
    assert!(db.confirm_normal_worker(&second,&receipt,1010,&key)?);
    assert!(!db.confirm_normal_worker(&second,&receipt,1010,&key)?);
    let conn=rusqlite::Connection::open(&path)?;
    let count:i64=conn.query_row("SELECT count(*) FROM normal_effect WHERE committed=1",[],|r|r.get(0))?;
    assert_eq!(count,1);
    Ok(())
}
