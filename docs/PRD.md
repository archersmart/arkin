[English](PRD.md) | [简体中文](zh-CN/PRD.md)

# Arkin Product Requirements Document (PRD)

- **Project**: `arkin` (`github.com/archersmart/arkin`)
- **Status**: Implemented & Verified (Phase 1 + Phase 2 complete on `feat/arkin-prd`; Gates 1–5 passing)
- **Baseline**: `github.com/obot-platform/kinm v0.0.0-20260903173654-2231aa14b6a7`
- **Primary Upstream Consumer**: `archer` (54 CRD Kinds; single-process desktop SQLite WAL primary, single/multi-replica cloud PostgreSQL)
- **Related Docs**: [README.md](../README.md) · [GLOSSARY.md](../GLOSSARY.md) · [ADRs](adr/)

---

## 1. Background & Problem Statement

`archer` embeds `kinm` as its Kubernetes-style resource storage and local API plane across 54 **Resource** Kinds (4 cluster-scoped, 50 namespace-scoped) plus `/status` subresources. At this scale—and with high-churn Kinds such as `ChannelMessage`, `ResourceEvent`, `Session`, `SteeringRequest`, and `ExecutionReceipt`—baseline `kinm` exhibits five structural bottlenecks and defects:

1. **SQLite Idle Watch Polling Storm**: `kinm` leaves `listener = nil` on single-process SQLite, yet `watchPollDelay()` treats `listener == nil` as a disconnected Postgres listener and polls every active **Watch Stream** every 2 seconds without jitter (plus a second `tablemeta` query on empty results), generating ~50–100+ QPS of idle load serialized onto a single SQLite connection.
2. **Full Table Scans & Read Amplification**: Tables lack a `(namespace, name, id DESC)` index; `list.sql` uses `OR $N IS NULL` / `OR $N = 0` defeating B-tree indexes; single-object `Get` delegates to the full window-function `List` query inside a transaction (and every write runs `Get` twice); every same-process request traverses local TLS, TCP loopback, and repeated JSON marshaling.
3. **Data Consistency & Resource Leak Defects**:
   - Compacting an empty table resets `MAX(id)` so the next insert reuses `id = 1`, permanently blinding active **Watch Stream** consumers at higher **Revision Number**s;
   - Watch (`after=true`) `410 Gone` checks compare `meta.ListID < meta.CompactionID` instead of `rev < meta.CompactionID`, and empty historical `List` queries skip `getTableMeta()`, silently missing `410 Gone`;
   - `doList` never checks `rows.Err()`, returning silently truncated lists on mid-stream errors;
   - `FieldSelector` ignores `!=` and pushes it as SQL `=`, returning empty results;
   - `streamWatch` sends on an unbuffered channel without `ctx.Done()` protection (goroutine leaks/deadlocks); `Strategy.Destroy()` closes the shared `Factory.SQLDB`; Bookmarks emit `Object: nil`.
4. **Storage Bloat, Pool Hazards & Slow Cold Startup**:
   - Compaction retains every live object's initial `created = 1` row and its full JSON `value` forever (2× storage bloat) to preserve `UNIQUE (name, namespace, created)`, and runs 54 unconditional write transactions every 15 minutes even while idle;
   - SQLite sets `ConnMaxLifetime(3m)` on `MaxOpenConns(1)`, evicting page/statement caches and threatening `:memory:` databases, while serializing all reads behind writes and compaction;
   - Startup drops and rebuilds `idx_<table>_field_names` on every boot, runs 54 redundant `compaction` DDL checks and Postgres-only `information_schema` probes on SQLite, generates RSA-2048 certs, and builds both OpenAPI v2 and v3 unconditionally;
   - Tracing-off hot paths still hit global `os.Getenv("KINM_TRACE_LEVEL")` locks and eagerly allocate attribute slices.
5. **Heavy Upstream Workarounds**: Lacking declarative field indexes, keyset ordering, native TTL/tombstone retention, and strict `/status` isolation, `archer` had to build 22 hand-written partial SQL indexes, raw SQL readers/purgers, and a 90-line `/status` type switch.

---

## 2. Goals & Non-Goals

### 2.1 Goals

1. **100% `archer` Feature Parity with Zero Breaking Changes**: Drop-in compatibility across Go APIs, on-disk database/direct-SQL table contracts, and Kubernetes wire protocols.
2. **Order-of-Magnitude Performance Gains (up to 100×+)** without sacrificing durability (no disabling WAL/fsync):
   - Idle & Watch efficiency: **≥100×** improvement (0 idle QPS on SQLite, sub-millisecond local Watch P99);
   - Read path (`Get` / `List`): **30×–200×** speedup via indexed SQL, Direct Loopback, and opt-in Read Cache;
   - Write throughput, cold startup, and disk footprint: **5×–20×** improvement (~50% lower disk usage).
3. **First-Class Dual Backends**: Deep topology-aware engineering for both desktop single-process SQLite and cloud single/multi-replica PostgreSQL.
4. **Zero P0 Reliability Defects & Additive Evolution**: Fix all P0 defects first, then expose opt-in Phase 2 capabilities so `archer` can gradually retire its raw-SQL workarounds.

### 2.2 Explicit Non-Goals

- **Do not merge `nah`**: No controller routers, reconcilers, declarative apply engines, or leader election inside `arkin`.
- **No cross-Kind distributed multi-object transactions**: Preserve clean single-**Resource** Kubernetes semantics.
- **No built-in business RBAC / tenancy logic**: Keep thin authn/authz hooks; domain authorization remains upstream.
- **No durability-compromising shortcuts**: Never default SQLite to `synchronous=OFF` or skip conflict checks.

---

## 3. Three-Layer Zero-Breaking Compatibility Contract

See [ADR-0001](adr/0001-three-layer-kinm-compatibility.md).

### 3.1 Go Package & Exported API Contract

Preserve 100% compatibility across all 6 public packages:

| Package | Contract |
| :--- | :--- |
| `pkg/db` | `NewFactory(scheme, dsn, ...FactoryOption)` (variadic, 2-arg compatible), `Factory.DB` (`*gorm.DB`), `Factory.SQLDB` (`*sql.DB`), `Factory.NewDBStrategy(obj)`, `Factory.Close()`, `Factory.Check(req)` |
| `pkg/server` | `DefaultOpts()`, `Config`, `New(cfg)`, `Handler(ctx)`, `Loopback *rest.Config` (preserving `Host`, `BearerToken`, `CAData`) |
| `pkg/apigroup` | `ForStores(...)` |
| `pkg/stores` | `NewComplete(...)`, `NewStatus(...)` |
| `pkg/strategy` | `CompleteStrategy`, `NewTable`, `NewCreate`, and all optional hook interfaces (`Getter`, `Lister`, `Validator`, `ValidateUpdater`, `PrepareForCreator`, `PrepareForUpdater`, `StatusUpdater`, etc.) |
| `pkg/types` | `Object`, `ObjectList`, `NamespaceScoper` |

### 3.2 On-Disk Database & Direct-SQL Contract

- Existing SQLite (`glebarez/sqlite`, no CGO) and PostgreSQL databases open and migrate idempotently in place with zero data loss.
- Preserve lowercase Kind table names (`channelmessage`, `resourceevent`, `user`, `secret`, etc.), core columns (`id`, `name`, `namespace`, `previous_id`, `uid`, `created`, `deleted`, `value`, plus `FieldNames()` projection columns), and latest-revision semantics.
- Preserve caller control over `Factory.SQLDB` (compatible with `SetMaxOpenConns(1)`, `PRAGMA query_only = ON`, and `Close()` fault-injection tests).

### 3.3 Kubernetes Wire & Tooling Contract

- Full compatibility with `client-go`, `controller-runtime`, `nah`, `kubectl`, and `k9s` for CRUD, `/status`, `List` (`Limit`/`Continue`/`ResourceVersion`/`LabelSelector`/`FieldSelector`), `Watch` (`Bookmark` + `410 Gone`), `SelfSubjectAccessReview`, and `Table` responses.
- Keep the live HTTPS listener on the configured address (e.g. `127.0.0.1:<port>`) alongside same-process **Direct Loopback**.

---

## 4. Architecture Overview

### 4.1 Topology-Adaptive Execution Model

| Dimension | Single-Process SQLite (Desktop Primary) | Single/Multi-Replica PostgreSQL (Cloud) |
| :--- | :--- | :--- |
| Connection Pools | Writer reuses `Factory.SQLDB` (`MaxOpenConns(1)`, `ConnMaxLifetime(0)`, `_txlock=immediate`); file-backed WAL auto-enables read-only Reader Pool (4 conns); `:memory:` falls back to single pool ([ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)) | `pgx` native pool + `BIGINT` 64-bit keys + dedicated `LISTEN/NOTIFY` connection |
| Watch Wakeup | Commit-path pushes straight into per-table **Watch Ring Buffer**; **2s idle polling disabled** | `pg_notify` payload carries process `originID` (no self-echo); peer notifications trigger 1 `listafter` per table into ring buffer + jittered safety poll |
| Read Caching | Safe indexed SQL by default; opt-in Write-Through **Read Cache** via `WithReadCache` + `Invalidate` ([ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)) | Safe indexed SQL by default; optional Read Cache on single-replica deployments |
| Same-Process Transport | **Direct Loopback** enabled by default via `Loopback.WrapTransport` with caller context-value isolation ([ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md)) | Same, while external clients use the live HTTPS listener |

### 4.2 Layered Components

1. **Embedded API Plane (`pkg/server`, `pkg/apigroup`, `pkg/stores`)**: K8s apiserver wiring, ECDSA P-256 cert generation, optional `DisableOpenAPIV2`, and **Direct Loopback** transport.
2. **Strategy & Cache Plane (`pkg/strategy`, `pkg/db` strategy layer)**: Per-table **Watch Ring Buffer**, opt-in **Read Cache** with generation guards and `Invalidate`, cached metadata/scoping, and strict `/status` isolation.
3. **Storage & SQL Engine (`pkg/db`, `pkg/db/statements`)**: Dialect-aware dynamic SQL builder, prepared statement cache, dedicated single-row `get.sql`, idempotent migrator, dual-pool routing, and unified `Factory` compaction/retention scheduler.

---

## 5. Phase 1 Requirements (Drop-In Compatibility + Core Engine)

### 5.1 P0 Correctness & Reliability Fixes

| ID | Requirement | Acceptance Behavior |
| :--- | :--- | :--- |
| **F1-01** | Monotonic **Revision Number** & **Revision Watermark** | Even after full deletion and compaction leave a table empty, the next `Create` allocates a **Revision Number** strictly greater than `compaction.id`; `compaction.id` never regresses; Postgres widens `id`/`previous_id`/`compaction.id` to `BIGINT` idempotently. |
| **F1-02** | Accurate `410 Gone` Watermark Checks | Both Watch (`after=true`) and historical `List` check `rev < meta.CompactionID`, fetching `tablemeta` before setting `meta.ListID = rev` on empty results. |
| **F1-03** | Complete Row Stream Error Checking | `doList` returns `rows.Err()` after iterating rows; never silently returns truncated lists. |
| **F1-04** | Correct `FieldSelector` Operator Semantics | Only `=`/`==` push as SQL `=`; `!=` pushes as NULL-safe inequality instead of `=`. |
| **F1-05** | Deadlock-Free Watch & Valid Bookmarks | Buffered `watch.Event` channels with `ctx.Done()` on every send; Bookmarks fire for `ProgressNotify || AllowWatchBookmarks` with a valid typed object; unmarshal errors terminate the stream immediately. |
| **F1-06** | Shared Pool & Duplicate Registration Safety | `Strategy.Destroy()` never closes shared `Factory.SQLDB`; `Factory.Close()` releases all pools/schedulers; duplicate `NewDBStrategy(obj)` calls share table state, ring buffer, Read Cache, and compaction registration. |
| **F1-07** | Clean Shutdown & Lifecycle Edge Cases | `Handler(ctx)` never deadlocks on `ctx.Done()` or start error; `Run()` treats `http.ErrServerClosed` as normal exit; `Listener.Close()` stops pending debounce timers; `Delete` preserves `rest.BeforeDelete` / Finalizer `deletedImmediately` semantics. |

### 5.2 SQL Storage Engine & Indexing

- **F1-08 Composite Index & Window Alignment**: Create `idx_<table>_ns_name_id ON "<table>" (namespace, name, id DESC)` and align `PARTITION BY namespace, name ORDER BY id DESC`.
- **F1-09 Dedicated Single-Row `Get`**: `get.sql` (`WHERE namespace = $1 AND name = $2 ORDER BY id DESC LIMIT 1`) with Go-side `deleted == 0` check, zero tx/subqueries/window/404 `tablemeta`.
- **F1-10 Dynamic SQL, Parameterized `LIMIT`, Stmt Cache & Adaptive `listiter`**: Omit unused `WHERE` clauses, bind `LIMIT` as parameter, cache prepared `*sql.Stmt`, and grow selective `listiter` batches exponentially.
- **F1-11 SQLite WAL Dual Pool & Pragmas**: Implement [ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md) with `BEGIN IMMEDIATE` (`_txlock=immediate`) and configurable `WithSQLitePragmas` (`BusyTimeout`, `CacheSizeKB`, `TempStoreMemory`, validated `Synchronous`).

### 5.3 Watch Fanout & Zero Idle Polling

- **F1-12 Eliminate SQLite Idle Polling**: Disable 2s polling on single-process SQLite; wake solely on in-process commit broadcasts, bookmarks, or `ctx.Done()`.
- **F1-13 Per-Table Watch Ring Buffer**: Fixed-capacity ring buffer (default 1024) fed only on committed writes (`err == nil`, new revision created); N concurrent watchers share O(1) memory fanout with automatic DB fallback for slow consumers; Postgres adds `originID` self-echo suppression and single-flight O(1) peer sync into the ring buffer.

### 5.4 Compaction Value Stripping & Unified Scheduler

- **F1-14 Eliminate 2× JSON Bloat**: Compaction clears `value = ''` on compacted historical `created = 1` rows (`rn > 1`, `id <= compaction.id`), preserving `UNIQUE (name, namespace, created)` while cutting disk usage ~50%.
- **F1-15 Dirty-Table Skipping & Unified Scheduler**: Track compaction phases (`compactionClean` / `compactionNeedsCompact` / `compactionNeedsWatermark`) so idle tables perform 0 write transactions; consolidate per-table goroutines into one `Factory` round-robin scheduler with inter-batch yields and Postgres advisory locking.

### 5.5 Cold Startup, Hot-Path Allocations & Transport

- **F1-16 Idempotent Startup Migrations**: Create `compaction` once in `NewFactory`; inspect `PRAGMA table_info`/`sqlite_master` (SQLite) and `pg_indexes`/`information_schema` (Postgres) to skip unchanged DDL; wrap SQLite startup migration in a single transaction.
- **F1-17 Fast Certs & Optional OpenAPI v2**: Default ECDSA P-256 self-signed certificates + additive `Config.DisableOpenAPIV2`.
- **F1-18 Direct Loopback**: Implement [ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md) with caller context-value isolation and `Config.DisableDirectLoopback`.
- **F1-19 Opt-In Read Cache**: Implement [ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md) with `WithReadCache`, generation-guarded bounded caching, historical `rev > 0` DB bypass, and `Factory.Invalidate` / `Factory.InvalidateAll`.
- **F1-20 Zero-Waste Hot Path**: Atomic cached `KINM_TRACE_LEVEL` + `Enabled()` guard, cached `NamespaceScoped()`, `[]byte` value scanning, no-op `Update` dedup before bumping `Generation`, short-circuited `glogrus.Trace`, and removal of unused `lib/pq`.

---

## 6. Phase 2 Additive Capabilities

1. **F2-01 Declarative Projection Field Indexes & Keyset Queries**: `WithFieldIndexes` / `Factory.EnsureFieldIndexes` for single, composite, directional, and partial (`WHERE deleted = 0`) indexes, plus `Strategy.QueryByFields` with `AfterRevision`/`AfterValue` keyset pagination and NULL-safe ordering.
2. **F2-02 Native Retention / TTL & Fast Tombstone Purge**: `WithRetentionPolicy` supporting independent `MaxAge`, `TombstoneMaxAge`, and `MinKeepPerKey` per `KeyField` inside the unified compactor, with Postgres table locking, Watch ring reset/notification, and Read Cache invalidation.
3. **F2-03 Strict `/status` Isolation**: `strategy.WithStrictStatusIsolation` preserving `Spec`, `Labels`, `Annotations`, `Finalizers`, `DeletionTimestamp`, `OwnerReferences`, `Generation`, and all optional wrapped strategy hook interfaces.
4. **F2-04 Opt-In Lightweight Observability**: `WithMetrics`, lock-free `AtomicMetrics` (cache hits/misses, watch fanout/fallbacks, DB queries, slow queries, pool wait, compaction revisions/bytes reclaimed), `WithSlowQueryThreshold`, and `NewPrometheusCollector`.

---

## 7. Quantitative Acceptance Gates & Verified Outcomes

Baseline: `kinm v0.0.0-20260903173654-2231aa14b6a7` on the 54-CRD Archer simulation profile.

| Gate | Requirement | Verified Outcome |
| :--- | :--- | :--- |
| **Gate 1: Zero-Breaking Compatibility** | `archer` switches imports to `arkin` with zero business-code changes; existing suites pass 100% | **PASS** — `archer` `./pkg/storage/...` & `./pkg/controller/...` 100% green |
| **Gate 2: Idle & Watch (≥100×)** | 54-Kind SQLite idle = **0 QPS**; Watch P99 **< 1ms**; 10-watcher DB amplification = **1×** | **PASS** — 0 idle QPS; P99 **16.75 µs** (Strategy) / **245.3 µs** (API); 1× fanout |
| **Gate 3: Read Path (50×–200×)** | 10K `Get` ≥30× (SQL) / ≥150× (Cache+Direct); 1K `List` ≥20× / ≥100× | **PASS** — 10K `Get` **14.9 µs** (SQL) / **178.2 ns** (Cache) / **57.3 µs** (API); 1K `List` **211 µs** (Cache) |
| **Gate 4: Write, Startup & Disk** | 54-Kind cold start ≥80% faster; Compaction volume ≥45% smaller; 80/20 mixed ≥10× | **PASS** — Cold start **103.3 ms**; Compaction **50.0%** reduction; Mixed **40.9k ops/s** |
| **Gate 5: Reliability & Zero Leaks** | `-race` 0 races; zero goroutine leaks; automated P0 regression suite | **PASS** — 9/9 packages `-race` PASS; churn goroutine delta `+2` |

---

## 8. Risks & Mitigations

| Risk | Impact | Mitigation |
| :--- | :--- | :--- |
| External direct-SQL mutations vs **Read Cache** | Stale or ghost reads | Read Cache disabled by default ([ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)); `ExcludeKinds` + `Factory.Invalidate` |
| SQLite dual pool vs fault-injection tests | `PRAGMA query_only` / `SQLDB.Close` drift | Writer strictly reuses `Factory.SQLDB` ([ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)); verified via Gate 1 |
| **Direct Loopback** context bleed or watch deadlock | Caller context values leaking into server handlers; blocked pipe writes | Fresh server `context.Background()` bridged via `context.AfterFunc`, `io.Pipe` + bidirectional cancel |
| Pure-Go SQLite constraint (`glebarez/sqlite`) | No CGO / no duplicate `modernc.org/sqlite` driver registration | Same pure-Go driver stack as `archer`, verified under Gate 1 |

---

## 9. Milestones

- **M0 (Done)**: Architecture design, `GLOSSARY.md`, 4 ADRs, `README.md`, `docs/PRD.md`.
- **M1 (Done)**: `kinm` baseline import, P0 fixes (`F1-01`–`F1-07`), Gate 1 verification.
- **M2 (Done)**: Indexed SQL engine, SQLite WAL dual pool + `BEGIN IMMEDIATE`, zero idle polling, Watch Ring Buffer, Postgres `originID` dedup, unified Compaction with value stripping, fast cold start & zero-waste hot paths.
- **M3 (Done)**: Direct Loopback, opt-in Read Cache + `Invalidate`, 54-CRD benchmark suite & Gate 1–5 verification.
- **M4 (Done)**: Phase 2 additive capabilities (`F2-01`–`F2-04`) and dual-axis code review fixes.
