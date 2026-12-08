# Bounded lease refinement

The Python model checks the actual claim and completion SQL predicates against an independent transition model over two keys, two payloads, nondecreasing time 0..2, TTL 0..2, completion epochs 0..4 and up to six transitions. Checks row isolation, rejection atomicity, expiry and stale completion. Expiry mutation must be detected. This is bounded SQL-level model checking, not proof of Rust binding correctness, concurrent transactions, crash durability, clock authority, or unbounded correctness. Rust tests and exact-head hosted execution remain required.
