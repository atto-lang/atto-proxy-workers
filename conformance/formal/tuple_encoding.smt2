; Fixed-width numeric suffix and version/domain discriminators. Not an HMAC proof.
(set-logic QF_BV)
(declare-const e (_ BitVec 64))
(declare-const i (_ BitVec 64))
(declare-const f (_ BitVec 64))
(declare-const e2 (_ BitVec 64))
(declare-const i2 (_ BitVec 64))
(declare-const f2 (_ BitVec 64))
(define-fun valid ((x (_ BitVec 64))) Bool (bvsgt x (_ bv0 64)))
(assert (and (valid e) (valid i) (valid f) (valid e2) (valid i2) (valid f2)))
(define-fun packed ((a (_ BitVec 64)) (b (_ BitVec 64)) (c (_ BitVec 64))) (_ BitVec 192) (concat a b c))
; Numeric suffix injective.
(push)(assert (= (packed e i f) (packed e2 i2 f2)))(assert (or (distinct e e2) (distinct i i2) (distinct f f2)))(check-sat)(pop)
; Signed positive ordering matches unsigned comparison.
(push)(assert (distinct (bvslt i i2) (bvult i i2)))(check-sat)(pop)
; Lexicographic tuple ordering matches unsigned concatenation.
(push)(assert (distinct (or (bvult i i2) (and (= i i2) (bvult f f2))) (bvult (concat i f) (concat i2 f2))))(check-sat)(pop)
; Domain byte distinguishes delivery and receipt before HMAC.
(push)(assert (= (concat #x01 (packed e i f)) (concat #x02 (packed e2 i2 f2))))(check-sat)(pop)
; A checked nonterminal increment stays positive and increases.
(push)(assert (distinct f #x7fffffffffffffff))(assert (not (and (valid (bvadd f (_ bv1 64))) (bvult f (bvadd f (_ bv1 64))))))(check-sat)(pop)
; Negative control: omit incarnation.
(push)(assert (= (concat e f) (concat e2 f2)))(assert (distinct i i2))(check-sat)(pop)
; Negative control: unchecked signed max increment.
(push)(assert (= f #x7fffffffffffffff))(assert (not (valid (bvadd f (_ bv1 64)))))(check-sat)(pop)
