---
status: accepted
---

**English** | [简体中文](../zh-CN/adr/0001-three-layer-compatibility.md)

# Three-Layer Zero-Breaking Compatibility

Arkin keeps full compatibility across three layers: Go package APIs, on-disk SQL table contracts, and Kubernetes wire protocols. All new features are additive and opt-in so upstream apps like `archer` can adopt Arkin with zero business-code changes.

## Considered Options

- **Keep only the Kubernetes wire protocol and redesign tables and Go APIs**: Splitting current state and history into separate tables is clean. However, it breaks existing SQLite files, 54 registered resource types, and direct-SQL modules (`channelreceipts`, `resourceevents`, `local_credentials`) that read `Factory.SQLDB` and `Factory.DB`.
- **Keep Go APIs and wire protocols but change table layouts**: Direct-SQL readers, retention purgers, credential recovery, and test fixtures still break. Upstream apps would need a large rewrite.
- **Keep all three layers compatible and add opt-in extensions (chosen)**: Preserve all 6 public packages, `Factory.DB`/`Factory.SQLDB`, lowercase table names, and core columns. Gain speed through composite indexes, a dedicated `get` query, dynamic SQL, compaction value stripping, Watch ring-buffer fanout, Direct Loopback, and opt-in Read Cache.

## Consequences

- Upstream apps switch imports to `github.com/archersmart/arkin` with zero business-logic edits. Existing SQLite and PostgreSQL databases upgrade in place.
- Schema changes must stay strictly additive. Never drop or rename core columns.
- Fixing clear baseline bugs (empty-table **Revision Number** reset, missed `410 Gone`, unchecked `rows.Err()`, broken `!=` selector) counts as bug fixes, not breaking changes.
