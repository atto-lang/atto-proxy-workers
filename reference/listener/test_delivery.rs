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
