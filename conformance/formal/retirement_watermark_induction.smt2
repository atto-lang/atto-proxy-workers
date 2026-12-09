; Mathematical integer induction for authenticated retirement watermarks.
; Assumes monotone durable state, valid grant/ack provenance, no rollback,
; a consistent stream identity, and a fresh initial state. Not a Rust proof.
(set-logic QF_LIA)
(declare-const h Int)
(declare-const s Int)
(declare-const d Int)
(declare-const a Int)
(declare-const r Int)
(declare-const auth Bool)
(declare-const terminal Bool)
(declare-const clear_reservation Bool)
(declare-const no_pending Bool)
(define-fun cap () Int 9223372036854775807)
(define-fun inv ((hh Int) (ss Int) (dd Int) (aa Int)) Bool
  (and (<= 0 aa dd ss hh cap) (<= (- ss aa) 256)))
(assert (inv h s d a))
; An authenticated grant is from some past source floor <= s. An ack is
; from some past destination floor <= d. Replayed older grants are denied;
; older acknowledgements are no-ops. Admission advances high by one only.
(define-fun src () Bool (and auth terminal clear_reservation (< s r) (<= r h) (<= (- r s) 256) (<= (- r a) 256)))
(define-fun dst () Bool (and auth no_pending (< d r) (<= r s) (<= (- r d) 256)))
(define-fun ack () Bool (and auth (< a r) (<= r d)))
(define-fun ns () Int (ite src r s))
(define-fun nd () Int (ite dst r d))
(define-fun na () Int (ite ack r a))
; 1-4: initial and inductive transition preservation, including i64 bounds.
(push)(assert (not (inv 0 0 0 0)))(check-sat)(pop)
(push)(assert (not (inv (ite (< h cap) (+ h 1) h) s d a)))(check-sat)(pop)
(push)(assert (not (inv h ns d a)))(check-sat)(pop)
(push)(assert (not (inv h s nd a)))(check-sat)(pop)
; 5-8: ack, monotonicity, stale/unauthenticated inputs and pending work.
(push)(assert (not (inv h s d na)))(check-sat)(pop)
(push)(assert (or (< ns s) (< nd d) (< na a)))(check-sat)(pop)
(push)(assert (not auth))(assert (or (distinct ns s) (distinct nd d) (distinct na a)))(check-sat)(pop)
(push)(assert (or (and src (or (not terminal) (not clear_reservation))) (and dst (not no_pending))))(check-sat)(pop)
; 9: replay of any older grant/ack cannot advance the relevant watermark.
(push)(assert (or (and (<= r d) (distinct nd d)) (and (<= r a) (distinct na a))))(check-sat)(pop)
; 10: lost message/restart (stutter) preserves the invariant.
(push)(assert (not (inv h s d a)))(check-sat)(pop)
; Negative controls: remove window, provenance checks, or monotone ack.
(push)(assert (and auth terminal clear_reservation (< s r) (<= r h) (<= (- r s) 256) (> (- r a) 256)))(check-sat)(pop)
(push)(assert (and auth no_pending (< d r) (<= (- r d) 256) (> r s) (<= r h)))(check-sat)(pop)
(push)(assert (and auth (< a r) (> r d) (<= r s)))(check-sat)(pop)
(push)(assert (and auth (<= 0 r) (< r a)))(check-sat)(pop)
; Non-vacuity witnesses: valid advancing transitions for each phase.
(push)(assert src)(check-sat)(pop)
(push)(assert dst)(check-sat)(pop)
(push)(assert ack)(check-sat)(pop)
