# Bounded reference model

The Rust exhaustive integration test enumerates 7^6 = 117649 six-operation histories (705894 transitions), with one actor, one request ID, one queue slot and one pending slot. Operations: send, receive, complete, cancel, stop, forged generation receive and count observation. Compares results and counts against an independent finite-state model. This is bounded model testing, not an unbounded proof; multiple actors, concurrency, restart and wire authentication are outside its scope. Execution evidence pending.
