// Standalone independently authored synthetic reference; no repository dependencies.
use std::sync::{Arc, Mutex};

struct Token { next: i64 }
struct State { epoch: i64, active: usize, capacity: usize, pending: Option<Arc<Token>> }
#[derive(Clone)]
pub struct PublicationGate { state: Arc<Mutex<State>> }
#[derive(Clone)]
pub struct Transition { token: Arc<Token> }
pub struct Permit { owner: Option<Arc<Mutex<State>>> }

impl Permit {
    pub fn close(&mut self) {
        if let Some(owner) = self.owner.take() {
            // Poison is fail-closed; never revive a possibly inconsistent gate.
            if let Ok(mut s) = owner.lock() { s.active -= 1; }
        }
    }
}
impl Drop for Permit { fn drop(&mut self) { self.close(); } }

impl PublicationGate {
    pub fn new(epoch: i64, capacity: usize) -> Option<Self> {
        if epoch <= 0 || capacity == 0 { return None; }
        Some(Self { state: Arc::new(Mutex::new(State { epoch, active: 0, capacity, pending: None })) })
    }
    pub fn try_acquire(&self, epoch: i64) -> Option<Permit> {
        let mut s = self.state.lock().ok()?;
        if s.pending.is_some() || epoch != s.epoch || s.active >= s.capacity { return None; }
        s.active += 1;
        Some(Permit { owner: Some(Arc::clone(&self.state)) })
    }
    pub fn begin_transition(&self, next: i64) -> Option<Transition> {
        let mut s = self.state.lock().ok()?;
        if s.pending.is_some() || next <= s.epoch { return None; }
        let token = Arc::new(Token { next });
        s.pending = Some(Arc::clone(&token));
        Some(Transition { token })
    }
    pub fn is_drained(&self, t: &Transition) -> bool {
        let Ok(s) = self.state.lock() else { return false; };
        s.active == 0 && s.pending.as_ref().is_some_and(|p| Arc::ptr_eq(p, &t.token))
    }
    // Trusted host only; observed epoch must come from independent durable fence.
    pub fn activate(&self, t: &Transition, observed: i64) -> bool {
        let Ok(mut s) = self.state.lock() else { return false; };
        if s.active != 0 || observed != t.token.next ||
            !s.pending.as_ref().is_some_and(|p| Arc::ptr_eq(p, &t.token)) { return false; }
        s.epoch = t.token.next;
        s.pending = None;
        true
    }
    pub fn snapshot(&self) -> Option<(i64, usize)> {
        let s = self.state.lock().ok()?;
        Some((s.epoch, s.active))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::thread;
    #[test]
    fn exhaustive_histories() {
        for h in 0..100000 {
            let g = PublicationGate::new(1, 2).unwrap();
            let foreign = PublicationGate::new(1, 2).unwrap().begin_transition(2).unwrap();
            let mut slots: [Option<Permit>; 2] = [None, None];
            let mut ticket: Option<Transition> = None;
            let (mut epoch, mut target, mut live) = (1, 0, 0);
            let mut code = h;
            for _ in 0..5 {
                let a = code % 10; code /= 10;
                match a {
                    0..=3 => {
                        let slot = a % 2;
                        let writer = (1+a/2) as i64;
                        if slots[slot].is_none() {
                            let want = target == 0 && writer == epoch && live < 2;
                            slots[slot] = g.try_acquire(writer);
                            assert_eq!(slots[slot].is_some(), want);
                            if want { live += 1; }
                        }
                    }
                    4..=5 => {
                        if let Some(mut p) = slots[a-4].take() { p.close(); p.close(); live -= 1; }
                    }
                    6..=7 => {
                        let next = (a-4) as i64;
                        let want = target == 0 && next > epoch;
                        let got = g.begin_transition(next);
                        assert_eq!(got.is_some(), want);
                        if want { ticket = got; target = next; }
                    }
                    _ => {
                        let want = a == 8 && target != 0 && live == 0;
                        assert_eq!(ticket.as_ref().is_some_and(|t| g.is_drained(t)), target != 0 && live == 0);
                        let use_ticket = if a == 8 { ticket.as_ref() } else { Some(&foreign) };
                        assert_eq!(use_ticket.is_some_and(|t| g.activate(t,target)), want);
                        if want { epoch = target; target = 0; }
                    }
                }
                assert_eq!(g.snapshot(), Some((epoch,live)));
            }
        }
        println!("PASS histories=100000 transitions=500000");
    }
    #[test]
    fn races_and_lifetime() {
        for _ in 0..128 {
            let g = PublicationGate::new(1,1).unwrap();
            let start = Arc::new(Barrier::new(2));
            let a = g.clone(); let b = g.clone(); let sa = start.clone(); let sb = start.clone();
            let x = thread::spawn(move || { sa.wait(); a.try_acquire(1) });
            let y = thread::spawn(move || { sb.wait(); b.begin_transition(2).unwrap() });
            let p = x.join().unwrap(); let t = y.join().unwrap();
            assert!(g.try_acquire(1).is_none() && g.try_acquire(2).is_none());
            if p.is_some() { assert!(!g.is_drained(&t) && !g.activate(&t,2)); }
            drop(p);
            assert!(g.is_drained(&t) && !g.activate(&t,1) && !g.activate(&t,3));
            assert!(g.activate(&t,2) && !g.activate(&t,2) && g.try_acquire(1).is_none());
            { let _p = g.try_acquire(2).unwrap(); assert!(g.try_acquire(2).is_none()); }
            assert_eq!(g.snapshot(),Some((2,0)));
        }
        let g = PublicationGate::new(i64::MAX,1).unwrap();
        assert!(g.begin_transition(i64::MAX).is_none() && g.begin_transition(i64::MIN).is_none());
        let p = g.try_acquire(i64::MAX).unwrap(); drop(g); drop(p);
        assert!(PublicationGate::new(0,1).is_none() && PublicationGate::new(1,0).is_none());
        println!("PASS concurrent_races=128 lifetime_and_exhaustion");
    }
    #[test]
    fn poison_fails_closed() {
        let g = PublicationGate::new(1,1).unwrap();
        let a = g.clone();
        assert!(thread::spawn(move || { let _guard = a.state.lock().unwrap(); panic!("synthetic poison"); }).join().is_err());
        assert!(g.try_acquire(1).is_none() && g.begin_transition(2).is_none() && g.snapshot().is_none());
    }
}
