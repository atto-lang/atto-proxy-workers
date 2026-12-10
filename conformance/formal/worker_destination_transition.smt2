; One retained reference-effect row. Abstract SQL transition, not a proof of
; SQLite durability, HMAC security, trusted clock, or external side effects.
(set-logic QF_LIA)
(declare-const oldEpoch Int)
(declare-const epoch Int)
(declare-const tick Int)
(declare-const now Int)
(declare-const deadline Int)
(declare-const authenticated Bool)
(declare-const sameDigest Bool)
(declare-const sameBinding Bool)
(declare-const committed Bool)
(declare-const commit Bool)
(assert (and (> oldEpoch 0) (> epoch 0) (>= tick 0) (>= now 0) (> deadline 0)))
(define-fun timeOK () Bool (and (>= now tick) (< now deadline)))
(define-fun fenceOK () Bool (and (>= epoch oldEpoch) (or (> epoch oldEpoch) sameBinding)))
(define-fun allowed () Bool (and authenticated timeOK sameDigest fenceOK))
(define-fun nextEpoch () Int (ite allowed epoch oldEpoch))
(define-fun nextCommitted () Bool (or committed (and allowed commit)))
(push) (assert (< nextEpoch oldEpoch)) (check-sat) (pop)
(push) (assert (and committed (not nextCommitted))) (check-sat) (pop)
(push) (assert (and allowed (or (not authenticated) (not sameDigest) (< now tick) (>= now deadline)))) (check-sat) (pop)
(push) (assert (and allowed (= epoch oldEpoch) (not sameBinding))) (check-sat) (pop)
(push) (assert (and (not allowed) (or (distinct nextEpoch oldEpoch) (distinct nextCommitted committed)))) (check-sat) (pop)
(push) (assert (and (not committed) nextCommitted (or (not allowed) (not commit)))) (check-sat) (pop)
; Positive witness: newer valid epoch can recover a receipt without clearing the effect.
(push) (assert (and committed allowed (> epoch oldEpoch) nextCommitted (not commit))) (check-sat) (pop)
; Defective guard omits epoch monotonicity.
(push) (assert (and authenticated timeOK sameDigest (< epoch oldEpoch) sameBinding)) (check-sat) (pop)
; Defective guard omits expiry.
(push) (assert (and authenticated (>= now tick) (>= now deadline) sameDigest fenceOK)) (check-sat) (pop)
; Defective update overwrites prior committed flag instead of preserving it.
(push) (assert (and committed allowed (not commit))) (check-sat) (pop)
