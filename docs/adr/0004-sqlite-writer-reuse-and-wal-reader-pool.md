---
status: accepted
---

[English](0004-sqlite-writer-reuse-and-wal-reader-pool.md) | [简体中文](../zh-CN/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)

# SQLite Writer Reuse of `Factory.SQLDB` and Independent WAL Reader Pool

On SQLite, `arkin` keeps the exported `Factory.SQLDB` as the sole **Writer pool** (`MaxOpenConns(1)`, `ConnMaxLifetime(0)`, `_txlock=immediate`), and automatically opens an independent read-only **Reader pool** (`mode=ro` / `PRAGMA query_only=ON`, default 4 connections) for file-backed WAL databases; `:memory:` databases fall back to sharing `Factory.SQLDB`.

## Considered Options

- **Keep a single connection pool (`MaxOpenConns(1)`)**: Serializes all concurrent `Get`, `List`, and `Watch` reads behind write transactions and background compaction, severely hurting read tail latency.
- **Open a separate internal Writer pool distinct from `Factory.SQLDB`**: Breaks `archer`'s fault-injection tests (which run `SetMaxOpenConns(1)`, `PRAGMA query_only = ON`, and `Close()` directly on `Factory.SQLDB`) and introduces two pools competing for SQLite's write lock.
- **Reuse `Factory.SQLDB` as Writer + independent file-WAL Reader pool (chosen)**: Write paths honor caller configuration and fault injection on `Factory.SQLDB` 100%; concurrent WAL reads execute without blocking on writes or compaction; `ConnMaxLifetime(0)` prevents 3-minute connection recycling from flushing SQLite's page cache or destroying `:memory:` databases.

## Consequences

- `Factory.Close()` closes both Writer and Reader pools; `Strategy.Destroy()` never closes shared pools (fixing the baseline `kinm` bug where destroying one strategy broke all 54 tables).
- SQLite write transactions use `BEGIN IMMEDIATE` (`_txlock=immediate`) with configurable WAL pragmas (`busy_timeout`, `cache_size`, `temp_store=MEMORY`, validated `synchronous`) to eliminate lock-upgrade `SQLITE_BUSY` failures.
- Callers can opt out of the Reader pool via `WithDisableReaderPool()` when strict single-connection behavior is required.
