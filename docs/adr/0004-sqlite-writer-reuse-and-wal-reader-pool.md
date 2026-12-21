---
status: accepted
---

**English** | [简体中文](../zh-CN/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)

# SQLite Writer Reuse of `Factory.SQLDB` and WAL Reader Pool

On SQLite, Arkin keeps `Factory.SQLDB` as the sole Writer pool (`MaxOpenConns(1)`, `ConnMaxLifetime(0)`, `_txlock=immediate`). For file-backed WAL databases, Arkin also opens an independent read-only Reader pool (`mode=ro`, `PRAGMA query_only=ON`, default 4 connections). In-memory (`:memory:`) databases fall back to sharing `Factory.SQLDB`.

## Considered Options

- **Use one single-connection pool (`MaxOpenConns(1)`)**: Every concurrent `Get`, `List`, and `Watch` read waits behind writes and background compaction. Read tail latency spikes under load.
- **Create a private Writer pool separate from `Factory.SQLDB`**: Upstream fault-injection tests call `SetMaxOpenConns(1)`, `PRAGMA query_only = ON`, and `Close()` on `Factory.SQLDB`. A hidden writer pool breaks those tests and creates write-lock contention.
- **Reuse `Factory.SQLDB` as Writer plus a file-WAL Reader pool (chosen)**: Writes always honor caller settings and fault injection on `Factory.SQLDB`. Concurrent WAL reads run without waiting on writes or compaction. Setting `ConnMaxLifetime(0)` keeps SQLite page caches warm and protects `:memory:` databases from eviction.

## Consequences

- `Factory.Close()` closes both Writer and Reader pools. `Strategy.Destroy()` never closes shared pools.
- SQLite write transactions use `BEGIN IMMEDIATE` (`_txlock=immediate`) with configurable WAL pragmas (`busy_timeout`, `cache_size`, `temp_store=MEMORY`, validated `synchronous`). This prevents lock-upgrade `SQLITE_BUSY` errors.
- Callers can pass `WithDisableReaderPool()` when strict single-connection mode is required.
