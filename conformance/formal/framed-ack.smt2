(set-logic QF_LIA)
; Per-stream offsets. C is successfully returned writes, S admitted bytes.
; Model assumes one in-flight write and trusted full-write return semantics.
(declare-const A Int)
(declare-const C Int)
(declare-const S Int)
(declare-const N Int)
(declare-const X Int)
(define-fun M () Int 18446744073709551615)
(define-fun inv ((a Int)(c Int)(s Int)) Bool (and (<= 0 a) (<= a c) (<= c s) (<= s M)))
(assert (inv A C S))
; Admit new bytes without changing ACK or completed offset.
(push)(assert (> N 0))(assert (<= (+ S N) M))(assert (not (inv A C (+ S N))))(check-sat)(pop)
; A successful callback advances only by admitted bytes.
(push)(assert (> N 0))(assert (<= (+ C N) S))(assert (not (inv A (+ C N) S)))(check-sat)(pop)
; ACK can advance only to completed bytes.
(push)(assert (<= A X))(assert (<= X C))(assert (not (inv X C S)))(check-sat)(pop)
; A failed callback leaves completed offset unchanged; no ACK to uncompleted debt.
(push)(assert (> X C))(assert (<= X C))(check-sat)(pop)
; Negative: old ACK rule uses S instead of C.
(push)(assert (< C S))(assert (< C X))(assert (<= X S))(assert (not (inv X C S)))(check-sat)(pop)
; Negative: completion without admission bound can exceed S.
(push)(assert (> N 0))(assert (> (+ C N) S))(assert (not (inv A (+ C N) S)))(check-sat)(pop)
