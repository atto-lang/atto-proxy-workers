; Per-message incarnation/fence order; bounded positive integer fields.
; Abstract one-step safety, trusted issuance/receipt assumptions, no rollback proof.
(set-logic QF_LIA)
(declare-const i Int)
(declare-const f Int)
(declare-const j Int)
(declare-const g Int)
(declare-const x Int)
(declare-const y Int)
(declare-const imax Int)
(declare-const fmax Int)
(declare-const now Int)
(declare-const deadline Int)
(declare-const done Bool)
(declare-const committed Bool)
(declare-const issued Bool)
(declare-const receipt Bool)
(declare-const accept_effect Bool)
(define-fun le ((a Int)(b Int)(c Int)(d Int)) Bool (or (< a c) (and (= a c) (<= b d))))
(assert (and (<= 1 i imax) (<= 0 f fmax) (> fmax 0) (>= now 0) (>= deadline 0)))
(assert (and (<= 0 j imax) (<= 0 g fmax) (le j g i f)))
(assert (= (= j 0) (= g 0)))
(assert (=> committed (> j 0)))
(assert (=> done committed))
(assert (=> issued (and (<= 1 x imax) (<= 1 y fmax) (le x y i f))))
(assert (=> receipt (and issued committed (le x y j g))))
(define-fun claim () Bool (and (not done) (>= now deadline) (or (< f fmax) (< i imax))))
(define-fun rotate () Bool (and claim (= f fmax)))
(define-fun ni () Int (ite rotate (+ i 1) i))
(define-fun nf () Int (ite claim (ite rotate 1 (+ f 1)) f))
(define-fun install () Bool (and issued (le j g x y)))
(define-fun nj () Int (ite install x j))
(define-fun ng () Int (ite install y g))
(define-fun nc () Bool (or committed (and install accept_effect)))
(define-fun ack () Bool (and (not done) receipt (= x i) (= y f) (< now deadline)))
; source tuple monotone and bounded
(push)(assert (not (and (le i f ni nf) (<= 1 ni imax) (<= 0 nf fmax))))(check-sat)(pop)
; rotation is expired and exhausted
(push)(assert rotate)(assert (or (< now deadline) (< f fmax) (>= i imax)))(check-sat)(pop)
; cannot claim at terminal exhaustion
(push)(assert (= i imax))(assert (= f fmax))(assert claim)(check-sat)(pop)
; destination tuple monotone
(push)(assert (not (le j g nj ng)))(check-sat)(pop)
; older incarnation cannot install after newer installed
(push)(assert (< x j))(assert install)(check-sat)(pop)
; committed effect preserved
(push)(assert committed)(assert (not nc))(check-sat)(pop)
; install-only does not commit effect
(push)(assert (not committed))(assert (not accept_effect))(assert nc)(check-sat)(pop)
; stale tuple cannot acknowledge
(push)(assert (or (not (= x i)) (not (= y f))))(assert ack)(check-sat)(pop)
; expired receipt cannot acknowledge
(push)(assert (>= now deadline))(assert ack)(check-sat)(pop)
; source completion implies committed effect
(push)(assert (or done ack))(assert (not committed))(check-sat)(pop)
; negative control: compare only fence; prior incarnation with greater fence passes
(push)(assert issued)(assert (< x j))(assert (>= y g))(check-sat)(pop)
; negative control: receipt check ignores incarnation
(push)(assert receipt)(assert (not done))(assert (< x i))(assert (= y f))(assert (< now deadline))(check-sat)(pop)
; terminal exhaustion still exists even with two counters
(push)(assert (= i imax))(assert (= f fmax))(assert (not done))(assert (>= now deadline))(check-sat)(pop)
