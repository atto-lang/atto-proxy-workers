; Inductive scanner arithmetic and first-blocker maximality.
; Assumes sorted unique canonical IDs, a complete snapshot of the range,
; nonnegative charges, and exact prefix aggregates. Not a Rust/SQL proof.
(set-logic QF_LIA)
(declare-const floor Int)
(declare-const grant Int)
(declare-const prev Int)
(declare-const seq Int)
(declare-const count Int)
(declare-const used Int)
(declare-const remaining Int)
(declare-const budget Int)
(declare-const charge Int)
(declare-const committed Bool)
(declare-const candidate Int)
(declare-const latercost Int)
(declare-const laterpending Int)
(define-fun cap () Int 9223372036854775807)
(define-fun limit () Int (ite (<= (+ floor 256) cap) (+ floor 256) cap))
(define-fun end () Int (ite (<= grant limit) grant limit))
(assert (and (<= 0 floor grant cap) (<= floor prev end)))
(assert (and (<= 0 count (- prev floor)) (<= (* 39 count) used)))
(assert (and (<= 0 used budget cap) (<= 0 remaining) (= (+ used remaining) budget)))
(assert (and (< prev seq) (<= seq end) (<= 39 charge cap)))
(define-fun take () Bool (and committed (<= charge remaining)))
(define-fun stop () Bool (not take))
(define-fun cut () Int (- seq 1))
; Saturating endpoint and signed subtraction are safe.
(push)(assert (or (< end floor) (> end cap) (> (- end floor) 256)))(check-sat)(pop)
; Successful row maintains exact accounting and nonnegative remaining.
(push)(assert take)(assert (or (< (- remaining charge) 0) (> (+ used charge) cap) (distinct (+ used charge (- remaining charge)) budget)))(check-sat)(pop)
; Unique ordered IDs bound row count and minimum charged bytes.
(push)(assert take)(assert (or (> (+ count 1) (- seq floor)) (> (+ count 1) 256) (< (+ used charge) (* 39 (+ count 1)))))(check-sat)(pop)
; A rejected row cannot consume charge or advance the accepted row cursor.
(push)(assert stop)(assert (or (distinct (ite take (- remaining charge) remaining) remaining) (distinct (ite take seq prev) prev)))(check-sat)(pop)
; Cut is the last sequence before the blocker, never earlier than prior progress.
(push)(assert stop)(assert (or (< cut prev) (< cut floor) (>= cut seq) (> cut end)))(check-sat)(pop)
; Under complete ordered scan, every later candidate contains the blocker.
(push)(assert stop)(assert (> candidate cut))(assert (<= candidate end))(assert (< candidate seq))(check-sat)(pop)
; Exact aggregate extension contains the blocker charge and pending witness.
(push)(assert stop)(assert (<= seq candidate end))(assert (>= latercost (+ used charge)))(assert (>= laterpending (ite committed 0 1)))(assert (and (<= latercost budget) (= laterpending 0)))(check-sat)(pop)
; Prefix before blocker is affordable; under scan assumptions it has no pending rows.
(push)(assert stop)(assert (> used budget))(check-sat)(pop)
; Immediate blocker permits no advancing cut if it is the next identity.
(push)(assert stop)(assert (= seq (+ floor 1)))(assert (distinct cut floor))(check-sat)(pop)
; Exhausted scan can advance through the final sparse gap, within the bounded range.
(push)(assert (or (< end prev) (> (- end floor) 256) (> used budget)))(check-sat)(pop)
; Defective controls: skip pending, ignore budget, off-by-one cut, omit saturation.
(push)(assert (not committed))(assert (<= charge remaining))(check-sat)(pop)
(push)(assert committed)(assert (> charge remaining))(check-sat)(pop)
(push)(assert stop)(assert (= candidate seq))(check-sat)(pop)
(push)(assert (> (+ floor 256) cap))(check-sat)(pop)
; Non-vacuity: admitted row, blocked row after gap, blocked immediate row.
(push)(assert take)(check-sat)(pop)
(push)(assert stop)(assert (> cut floor))(check-sat)(pop)
(push)(assert stop)(assert (= cut floor))(check-sat)(pop)
