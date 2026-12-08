# nails-framework-cache

Production cache stores for [Nails](https://github.com/wesleygrimes/nails): Solid Cache (SQLite/PostgreSQL), `RedisCacheStore` (`features = ["redis"]`), and `MemCacheStore` (Memcached binary protocol).

- **Solid Cache (`SolidCacheStore`):** Maglev consistent-hash sharding across multiple databases, FIFO expiration by `max_age` / `max_entries` / `max_size` (with outlier-aware moving-average size estimation), background thread or `ExpiryJob` cleanup, transient DB error failsafes, `LocalCache`, and optional AES-256-GCM encryption.
- **Redis (`RedisCacheStore`, `features = ["redis"]`):** Single-node, multi-node consistent-hash ring, Redis Cluster (`CLUSTER SLOTS` + `MOVED`/`ASK`), TLS (`rediss://`), Sentinel, connection pooling, pipelined `write_multi`, `MGET`, `UNLINK`, `GETDEL` (`read(..., delete: true)`), `SCAN` glob `delete_matched_glob`, atomic `INCRBY` + `EXPIRE NX`, `LocalCache`, and failsafe error handling.
- **Memcached (`MemCacheStore`):** Backed by the `memcache` crate with `r2d2` connection pooling, multi-server Maglev clustering and failover, optional SASL PLAIN auth, multi-key `gets`, per-server batched `write_multi`/`delete_multi`, atomic `incr`/`decr`, `stats`, `LocalCache`, and failsafe error handling.
