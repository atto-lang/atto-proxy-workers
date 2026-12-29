# Retained row capacity

Immediate transactions serialize admission; persisted immutable capacity includes tombstones. Duplicate same-payload admission succeeds at capacity; new keys fail. False is non-admission, not a broker acknowledgement. Default 65,536 rows is provisional; explicit capacity must match on reopen. Older writers must not share this DB. No byte/disk bound, retention/eviction or capacity proof yet. Added race and reopen tests, execution pending.
