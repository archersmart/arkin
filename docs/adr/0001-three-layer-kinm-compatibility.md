---
status: accepted
---

[English](0001-three-layer-kinm-compatibility.md) | [简体中文](../zh-CN/adr/0001-three-layer-kinm-compatibility.md)

# Three-Layer Zero-Breaking `kinm` Compatibility

`arkin` maintains 100% compatibility with `kinm` (baseline `2231aa14b6a7`) across three layers—Go package APIs, on-disk database and direct-SQL table contracts, and Kubernetes wire protocols—while exposing all new capabilities strictly as additive opt-in APIs so `archer` can adopt `arkin` with zero business-logic changes.

## Considered Options

- **Keep only the Kubernetes wire protocol and redesign both storage tables and Go APIs**: Would eliminate append-only table baggage (for example, splitting current-state and history tables), but would immediately break `archer`'s 54 registered Kinds, existing on-disk SQLite databases, and direct-SQL modules (`channelreceipts`, `resourceevents`, `local_credentials`) coupled to `Factory.SQLDB` / `Factory.DB`.
- **Keep Go APIs and Kubernetes wire protocol while changing the underlying table layout**: Still breaks `archer`'s direct-SQL readers, physical retention purgers, offline credential recovery, and test fixtures, forcing a large coordinated rewrite upstream.
- **Three-layer compatibility + additive evolution (chosen)**: Preserves all 6 public package signatures, `Factory.DB`/`Factory.SQLDB` exposure, lowercase Kind table names, and core column semantics while achieving order-of-magnitude gains via composite indexes, a dedicated single-row `get` query, dynamic SQL, clearing historical `created=1` row values, Watch ring-buffer fanout, Direct Loopback, and opt-in Read Cache.

## Consequences

- `archer` can switch its 6 `kinm` package imports to `github.com/archersmart/arkin` with zero business-code edits and pass its existing SQLite/Postgres test suites and database upgrade checks.
- Schema changes must remain strictly backward-compatible and additive (such as new indexes, Postgres `BIGINT` widening, and clearing `value` on compacted historical non-latest rows); existing core columns are never dropped or renamed.
- Clear defects in baseline `kinm` (empty-table **Revision Number** reset, missed `410 Gone` on Watch, unchecked `rows.Err()`, broken `!=` field selector) are treated as bug fixes rather than breaking changes.
