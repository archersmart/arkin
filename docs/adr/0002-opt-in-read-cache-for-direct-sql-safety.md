---
status: accepted
---

**English** | [简体中文](../zh-CN/adr/0002-opt-in-read-cache-for-direct-sql-safety.md)

# Opt-In Read Cache for Direct-SQL Safety

Arkin disables cross-request in-memory **Read Cache** by default. `Get` and `List` read from the indexed SQL engine, while the zero-staleness **Watch Stream** ring buffer runs by default. Callers enable **Read Cache** explicitly with `WithReadCache`, per-Kind filters, and `Factory.Invalidate`.

## Considered Options

- **Enable Read Cache for all Kinds by default on SQLite**: This makes every read fast right away. However, upstream code and tests run `UPDATE` and `DELETE` directly on `Factory.SQLDB`. Bypassing the engine would serve stale data or deleted ghost objects.
- **Use SQLite triggers or SQL hooks to catch external writes**: Triggers add intrusive DDL to pure-Go SQLite (`glebarez/sqlite`). They slow down writes, complicate debugging, and still miss edge-case mutations.
- **Safe SQL default plus opt-in per-Kind Read Cache (chosen)**: Zero-code adoption gets indexed SQL, dedicated `get`, zero idle polling, WAL reader pools, Direct Loopback, and Watch fanout with zero stale reads. Callers opt into `WithReadCache` and exclude direct-SQL tables (or call `Invalidate`) to unlock sub-microsecond hot reads.

## Consequences

- Zero-code adoption never hits cache staleness from external direct-SQL writes.
- Use **Read Cache** only in single-process or controlled-write setups. Historical `List` queries with a specific **Revision Number** always bypass the cache to guarantee exact snapshots and `410 Gone` checks.
