# nails-framework-cache

A Solid Cache-style database-backed cache store for [Nails](https://github.com/wesleygrimes/nails), on SQLite or PostgreSQL.

Supports Maglev consistent-hash sharding across multiple databases, FIFO expiration by `max_age` / `max_entries` / `max_size` (with outlier-aware moving average size estimation), background thread or `ExpiryJob` cleanup, transient DB error failsafes, `LocalCache` integration, and optional AES-256-GCM value encryption.
