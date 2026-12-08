; Abstract atomic restore lock; trusted auth and quiescence, no rollback.
(set-logic QF_LIA)
(declare-const r Int)
(declare-const h Int)
(declare-const d Int)
(declare-const c Int)
(declare-const l Int)
(declare-const max Int)
(declare-const er Int)
(declare-const nh Int)
(declare-const nd Int)
(declare-const token Int)
(declare-const auth Bool)
(declare-const quiescent Bool)
(declare-const op Int)
(assert (and (> max 0) (<= 0 r max) (<= 0 h max) (<= 0 c max) (or (= l 0) (= l c)) (<= 0 op 2)))
(define-fun pub () Bool (and (= op 0) auth (= l 0) (= er r) (< r max) (<= h nh max)))
(define-fun begin () Bool (and (= op 1) auth (= l 0) (< c max) (= er r) (= nh h) (= nd d)))
(define-fun end () Bool (and (= op 2) auth quiescent (> l 0) (= token l)))
(define-fun rr () Int (ite pub (+ r 1) r))
(define-fun hh () Int (ite pub nh h))
(define-fun dd () Int (ite pub nd d))
(define-fun cc () Int (ite begin (+ c 1) c))
(define-fun ll () Int (ite begin (+ c 1) (ite end 0 l)))
; monotonic revision, watermark and token counter, invariant preserved
(push)(assert (not (and (<= r rr max) (<= h hh max) (<= c cc max) (or (= ll 0) (= ll cc)))))(check-sat)(pop)
; active restore freezes publication tuple
(push)(assert (> l 0))(assert (or (distinct rr r) (distinct hh h) (distinct dd d)))(check-sat)(pop)
; begin must match exact snapshot
(push)(assert begin)(assert (or (distinct er r) (distinct nh h) (distinct nd d)))(check-sat)(pop)
; stale token cannot release
(push)(assert end)(assert (distinct token l))(check-sat)(pop)
; release requires quiescence
(push)(assert end)(assert (not quiescent))(check-sat)(pop)
; unauthenticated operations do not change state
(push)(assert (not auth))(assert (or pub begin end))(check-sat)(pop)
; token exhaustion fails closed
(push)(assert (= c max))(assert begin)(check-sat)(pop)
; competing begin cannot succeed while active
(push)(assert (> l 0))(assert begin)(check-sat)(pop)
; weakened controls
(push)(assert (= op 0))(assert auth)(assert (> l 0))(assert (= er r))(assert (< r max))(assert (<= h nh max))(check-sat)(pop)
(push)(assert (= op 1))(assert auth)(assert (= l 0))(assert (< c max))(assert (= er r))(assert (= nh h))(assert (distinct nd d))(check-sat)(pop)
(push)(assert (= op 2))(assert auth)(assert quiescent)(assert (> l 0))(assert (distinct token l))(check-sat)(pop)
(push)(assert (= op 2))(assert auth)(assert (not quiescent))(assert (> l 0))(assert (= token l))(check-sat)(pop)
