; Abstract accounting refinement for a destination retirement transaction.
; Selected/retained aggregates are assumed to be the disjoint partition of
; actual rows, with canonical unique identities and minimum charge 39.
; Authentication, no-pending, and prefix ordering are trusted guard inputs.
; This is not a proof of SQL scanning, Rust, storage or key provenance.
(set-logic QF_LIA)
(declare-const rows Int)
(declare-const bytes Int)
(declare-const maxr Int)
(declare-const maxb Int)
(declare-const selected Int)
(declare-const charge Int)
(declare-const kept Int)
(declare-const keptbytes Int)
(declare-const budget Int)
(declare-const floor Int)
(declare-const target Int)
(declare-const incoming Int)
(declare-const auth Bool)
(declare-const pending Bool)
(declare-const fresh Bool)
(define-fun cap () Int 9223372036854775807)
(define-fun inv ((r Int) (b Int)) Bool
  (and (<= 0 r maxr cap) (<= (* 39 r) b maxb cap)))
(assert (inv rows bytes))
(assert (and (<= 0 selected) (<= 0 kept) (= rows (+ selected kept))
             (<= (* 39 selected) charge) (<= (* 39 kept) keptbytes)
             (= bytes (+ charge keptbytes))))
(assert (and (<= 0 floor cap) (<= 0 target cap) (<= 0 budget cap) (<= 39 incoming cap)))
(define-fun retire () Bool
  (and auth (not pending) (< floor target) (<= (- target floor) 256)
       (<= selected (- target floor)) (<= 1 budget maxb) (<= charge budget)))
(define-fun nr () Int (ite retire (- rows selected) rows))
(define-fun nb () Int (ite retire (- bytes charge) bytes))
(define-fun nf () Int (ite retire target floor))
(define-fun admit () Bool (and fresh (< rows maxr) (<= incoming (- maxb bytes))))
(define-fun ar () Int (ite admit (+ rows 1) rows))
(define-fun ab () Int (ite admit (+ bytes incoming) bytes))
; Initialization and preservation.
(push)(assert (not (inv 0 0)))(check-sat)(pop)
(push)(assert (not (inv nr nb)))(check-sat)(pop)
(push)(assert (not (inv ar ab)))(check-sat)(pop)
; Exact conservation and no signed underflow/overflow in committed transitions.
(push)(assert retire)(assert (or (distinct nr kept) (distinct nb keptbytes)))(check-sat)(pop)
(push)(assert retire)(assert (or (< (- rows selected) 0) (< (- bytes charge) 0)))(check-sat)(pop)
(push)(assert admit)(assert (or (> (+ rows 1) cap) (> (+ bytes incoming) cap)))(check-sat)(pop)
; Bounded reclamation, monotone floor, and atomic denial.
(push)(assert retire)(assert (or (> (- rows nr) 256) (> (- bytes nb) budget)))(check-sat)(pop)
(push)(assert (or (< nf floor) (> nf cap)))(check-sat)(pop)
(push)(assert (not retire))(assert (or (distinct nr rows) (distinct nb bytes) (distinct nf floor)))(check-sat)(pop)
(push)(assert (not admit))(assert (or (distinct ar rows) (distinct ab bytes)))(check-sat)(pop)
(push)(assert (or (not auth) pending))(assert retire)(check-sat)(pop)
; Negative controls: absent byte bound, missing pending guard, no admission cap,
; incorrect refund of selected bytes twice, and row count above prefix width.
(push)(assert (and auth (not pending) (< floor target) (<= (- target floor) 256) (<= selected (- target floor)) (<= 1 budget maxb) (> charge budget)))(check-sat)(pop)
(push)(assert (and auth pending (< floor target) (<= (- target floor) 256) (<= selected (- target floor)) (<= 1 budget maxb) (<= charge budget)))(check-sat)(pop)
(push)(assert (and fresh (< rows maxr) (> (+ bytes incoming) maxb)))(check-sat)(pop)
(push)(assert retire)(assert (< (- bytes charge charge) (* 39 kept)))(check-sat)(pop)
(push)(assert (and auth (not pending) (< floor target) (<= (- target floor) 256) (> selected (- target floor)) (<= 1 budget maxb) (<= charge budget)))(check-sat)(pop)
; Non-vacuity controls for nonempty retirement, sparse progress and admission.
(push)(assert retire)(assert (> selected 0))(check-sat)(pop)
(push)(assert retire)(assert (= selected 0))(assert (= charge 0))(check-sat)(pop)
(push)(assert admit)(check-sat)(pop)
