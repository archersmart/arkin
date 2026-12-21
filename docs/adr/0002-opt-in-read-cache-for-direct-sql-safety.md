---
status: accepted
---

[English](0002-opt-in-read-cache-for-direct-sql-safety.md) | [简体中文](../zh-CN/adr/0002-opt-in-read-cache-for-direct-sql-safety.md)

# Opt-In Read Cache for Direct-SQL Safety

`arkin` keeps cross-request in-memory **Read Cache** disabled by default—routing `Get` and `List` to the optimized indexed SQL engine while enabling the zero-staleness **Watch Stream** ring-buffer fanout by default—and exposes an explicit opt-in `WithReadCache` option (with per-Kind inclusion/exclusion lists and `Factory.Invalidate` hooks).

## Considered Options

- **Enable in-memory Read Cache globally by default on single-process SQLite**: Delivers sub-microsecond `Get`/`List` out of the box, but `archer` production paths (`channelreceipts` in-place gzip archival and physical retention purges, `resourceevents` physical purges) and multiple unit tests execute `UPDATE`/`DELETE` directly on `Factory.SQLDB`, bypassing `arkin` writes and causing stale or ghost cache reads.
- **Attach SQLite triggers or SQL interception hooks to detect external writes automatically**: Under pure-Go SQLite (`glebarez/sqlite` / `modernc.org/sqlite`), table-level trigger DDL or wrapper drivers intrude on table definitions, add write latency and debugging complexity, and still miss edge-case cross-connection or test mutations.
- **Safe direct-SQL default + opt-in per-Kind Read Cache (chosen)**: Day-1 zero-code adoption receives full indexed SQL, dedicated `get`, zero idle polling, WAL reader pool, Direct Loopback, and Watch fanout with zero staleness risk; callers opt into `WithReadCache` (excluding direct-SQL-mutated Kinds or calling `Factory.Invalidate`) to unlock 100×–200× hot-read throughput.

## Consequences

- Replacing `kinm` with zero business-code edits can never introduce cache staleness from external direct-SQL mutations.
- **Read Cache** applies to single-process or explicitly controlled write topologies; historical point-in-time `List` queries specifying a **Revision Number** always bypass the cache and hit storage directly for strict version accuracy and `410 Gone` semantics.
