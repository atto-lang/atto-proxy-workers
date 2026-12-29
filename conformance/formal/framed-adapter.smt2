(set-logic QF_UF)
; Abstract two-stream single-writer adapter. A valid pin settles only after
; Write returns. Successful physical Close is reported only after poison.
(declare-const p Bool)
(declare-const c Bool)
(declare-const a Bool)
(declare-const b Bool)
(declare-const r Bool)
(declare-const s Bool)
(declare-const w Bool)
(declare-const op0 Bool)
(declare-const op1 Bool)
(declare-const op2 Bool)
(declare-const op3 Bool)
(declare-const op4 Bool)
(declare-const op5 Bool)
(declare-const op6 Bool)
(declare-const op7 Bool)
; p poison, c close confirmed, a/b active pins, r/s retired, w writer busy.
(define-fun inv ((p Bool)(c Bool)(a Bool)(b Bool)(r Bool)(s Bool)(w Bool)) Bool
 (and (=> c p) (not (and a b)) (= w (or a b))
      (=> r (and c (not a))) (=> s (and c (not b)))))
(assert (inv p c a b r s w))
; One event per transition: admit A/B, successful return, failed return,
; poison, close confirmation, retire A/B. Invalid operations stutter.
(assert (or op0 op1 op2 op3 op4 op5 op6 op7))
(assert (not (or (and op0 (or op1 op2 op3 op4 op5 op6 op7))
 (and op1 (or op2 op3 op4 op5 op6 op7)) (and op2 (or op3 op4 op5 op6 op7))
 (and op3 (or op4 op5 op6 op7)) (and op4 (or op5 op6 op7))
 (and op5 (or op6 op7)) (and op6 op7))))
(define-fun admitA () Bool (and op0 (not p) (not w) (not r)))
(define-fun admitB () Bool (and op1 (not p) (not w) (not s)))
(define-fun returned () Bool (and (or op2 op3) w))
(define-fun pn () Bool (or p op4 (and op3 w)))
(define-fun cn () Bool (or c (and op5 p)))
(define-fun an () Bool (or admitA (and a (not returned))))
(define-fun bn () Bool (or admitB (and b (not returned))))
(define-fun rn () Bool (or r (and op6 c (not a))))
(define-fun sn () Bool (or s (and op7 c (not b))))
(define-fun wn () Bool (or admitA admitB (and w (not returned))))
; Initial state, inductive invariant, poison monotonicity, admission exclusion,
; retirement safety, close without callback cannot settle a pin.
(push)(assert (not (inv false false false false false false false)))(check-sat)(pop)
(push)(assert (not (inv pn cn an bn rn sn wn)))(check-sat)(pop)
(push)(assert p)(assert (not pn))(check-sat)(pop)
(push)(assert (or p w))(assert (or admitA admitB))(check-sat)(pop)
(push)(assert (or (and rn (not r) (or (not c) a)) (and sn (not s) (or (not c) b))))(check-sat)(pop)
(push)(assert (or op4 op5))(assert (or (distinct a an) (distinct b bn)))(check-sat)(pop)
; Negative controls: missing busy guard, missing close confirmation,
; ignoring active pin, treating close as write return.
(push)(assert op1)(assert a)(assert (not p))(assert (not s))(assert (and a (and op1 (not p) (not s))))(check-sat)(pop)
(push)(assert op6)(assert (not c))(assert (not a))(assert (not r))(check-sat)(pop)
(push)(assert op6)(assert c)(assert a)(assert (not r))(check-sat)(pop)
(push)(assert op5)(assert p)(assert a)(assert (not c))(check-sat)(pop)
