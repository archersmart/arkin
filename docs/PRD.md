**English** | [简体中文](zh-CN/PRD.md)

# Arkin Product Requirements Document (PRD)

- **Project**: `arkin` (`github.com/archersmart/arkin`)
- **Status**: Implemented and Verified (Phase 1 and Phase 2 complete, Gates 1–5 passing)
- **Primary Consumer**: `archer` (54 CRD Kinds on desktop SQLite WAL and cloud PostgreSQL)
- **Related Docs**: [README.md](../README.md) · [GLOSSARY.md](../GLOSSARY.md) · [ADRs](adr/)

---

## 1. Problem Statement

`archer` runs an embedded Kubernetes-style storage engine across 54 **Resource** Kinds (4 cluster-scoped and 50 namespace-scoped) plus `/status` subresources. High-churn Kinds such as `ChannelMessage`, `ResourceEvent`, `Session`, `SteeringRequest`, and `ExecutionReceipt` expose five bottlenecks in the baseline engine:

1. **SQLite Idle Watch Polling Storm**: Single-process SQLite has no cross-process listener. The watch loop mistakes that for a broken connection and polls every table every 2 seconds. Across 54 Kinds, idle load hits 50–100+ QPS on one connection.
2. **Full Table Scans and Heavy Read Paths**: Tables lack a `(namespace, name, id DESC)` index. `list.sql` uses `OR $N IS NULL` and `OR $N = 0`, which disables B-tree indexes. Single-object `Get` runs a full window-function `List` inside a transaction. Same-process calls also pay full local TCP and TLS overhead.
3. **Consistency and Leak Bugs**:
   - Compacting an empty table resets `MAX(id)`. The next insert reuses `id = 1`, which blinds active **Watch Stream** clients.
   - Watch `410 Gone` checks compare `meta.ListID < meta.CompactionID` instead of `rev < meta.CompactionID`. Empty historical `List` queries skip `getTableMeta()` and miss `410 Gone`.
   - `doList` ignores `rows.Err()` and can return truncated lists silently.
   - `FieldSelector` pushes `!=` as SQL `=`, returning empty results.
   - Unbuffered watch sends lack `ctx.Done()` selects and can leak goroutines. `Strategy.Destroy()` closes the shared `Factory.SQLDB`. Bookmarks send `Object: nil`.
4. **Disk Bloat, Pool Risks, and Slow Startup**:
   - Compaction keeps every live object's initial `created = 1` row and full JSON `value` forever (2× disk use). It also runs 54 write transactions every 15 minutes even when idle.
   - SQLite sets `ConnMaxLifetime(3m)` on `MaxOpenConns(1)`, which drops page caches and risks losing `:memory:` databases. Single-connection pooling blocks reads behind writes.
   - Every startup drops and rebuilds field indexes, runs redundant DDL, creates RSA-2048 certs, and builds OpenAPI v2 and v3 unconditionally.
   - Tracing-off paths hit global `os.Getenv` locks and allocate attribute slices on every DB call.
5. **Upstream Workarounds**: Without declarative field indexes, keyset ordering, native TTL retention, or strict `/status` isolation, `archer` maintains 22 manual SQL indexes, custom raw-SQL readers and purgers, and a 90-line `/status` type switch.

---

## 2. Goals and Non-Goals

### 2.1 Goals

1. **Zero Breaking Changes**: Stay 100% compatible across Go APIs, on-disk SQL table contracts, and Kubernetes wire protocols.
2. **Order-of-Magnitude Speed Without Sacrificing Durability**:
   - Idle and Watch efficiency: ≥100× gain (0 idle QPS on SQLite, <1 ms local Watch P99).
   - Read path (`Get` and `List`): 30×–200× speedup via indexed SQL, Direct Loopback, and opt-in Read Cache.
   - Write throughput, cold start, and disk space: 5×–20× gain (~50% lower disk use).
3. **First-Class SQLite and PostgreSQL**: Optimize each backend for its real deployment topology.
4. **Fix All P0 Bugs and Add Opt-In Extensions**: Ship a rock-solid drop-in engine first, then offer additive tools to retire raw-SQL workarounds.

### 2.2 Non-Goals

- **No controller framework**: Keep routers, reconcilers, declarative apply, and leader election in `nah`.
- **No cross-Kind distributed transactions**: Keep clean single-**Resource** Kubernetes semantics.
- **No business RBAC or tenancy logic**: Keep thin authn/authz hooks only.
- **No durability shortcuts**: Never default SQLite to `synchronous=OFF` or skip conflict checks.

---

## 3. Three-Layer Compatibility Contract

See [ADR-0001](adr/0001-three-layer-compatibility.md).

### 3.1 Go Package APIs

Keep 100% source and behavior compatibility across six public packages:

| Package | Required Contract |
| :--- | :--- |
| `pkg/db` | `NewFactory(scheme, dsn, ...FactoryOption)` (2-arg compatible), `Factory.DB`, `Factory.SQLDB`, `Factory.NewDBStrategy`, `Factory.Close`, `Factory.Check` |
| `pkg/server` | `DefaultOpts`, `Config`, `New`, `Handler`, `Loopback` (keeps `Host`, `BearerToken`, `CAData`) |
| `pkg/apigroup` | `ForStores` |
| `pkg/stores` | `NewComplete`, `NewStatus` |
| `pkg/strategy` | `CompleteStrategy`, `NewTable`, `NewCreate`, and all optional validation and lifecycle hook interfaces |
| `pkg/types` | `Object`, `ObjectList`, `NamespaceScoper` |

### 3.2 On-Disk Database and Direct-SQL Contract

- Existing SQLite (`glebarez/sqlite`, pure-Go) and PostgreSQL databases open and migrate idempotently in place.
- Lowercase Kind table names (`channelmessage`, `resourceevent`, `user`, `secret`) and core columns (`id`, `name`, `namespace`, `previous_id`, `uid`, `created`, `deleted`, `value`, plus `FieldNames()`) remain intact.
- `Factory.SQLDB` stays controllable by callers (supports `SetMaxOpenConns(1)`, `PRAGMA query_only = ON`, and `Close()` fault-injection tests).

### 3.3 Kubernetes Wire Protocol

- Full compatibility with `client-go`, `controller-runtime`, `nah`, `kubectl`, and `k9s`.
- The real HTTPS listener (for example `127.0.0.1:<port>`) always stays live alongside **Direct Loopback**.

---

## 4. Architecture

### 4.1 Topology-Adaptive Model

| Dimension | Single-Process SQLite (Desktop) | Single/Multi-Replica PostgreSQL (Cloud) |
| :--- | :--- | :--- |
| Connection Pools | Writer reuses `Factory.SQLDB` (`MaxOpenConns(1)`, `ConnMaxLifetime(0)`, `_txlock=immediate`). File WAL adds a read-only Reader pool (default 4). `:memory:` shares `Factory.SQLDB` ([ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)). | Native `pgx` pool, 64-bit `BIGINT` keys, and dedicated `LISTEN/NOTIFY` connection. |
| Watch Wakeup | Committed writes push directly into per-table **Watch Ring Buffer**. 2-second idle polling is off. | `pg_notify` carries process `originID` to drop self-echoes. Peer updates run one `listafter` per table into the ring buffer, plus jittered fallback polling. |
| Read Cache | Off by default for direct-SQL safety. Opt in via `WithReadCache` and `Factory.Invalidate` ([ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)). | Off by default. Optional on single-replica deployments. |
| Local Transport | **Direct Loopback** enabled by default via `Loopback.WrapTransport` with caller context-value isolation ([ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md)). | Same for local calls. External clients use HTTPS. |

### 4.2 Layered Components

1. **Embedded API Plane (`pkg/server`, `pkg/apigroup`, `pkg/stores`)**: Runs K8s apiserver, generates ECDSA P-256 certs, supports `DisableOpenAPIV2`, and provides **Direct Loopback**.
2. **Strategy and Cache Plane (`pkg/strategy`, `pkg/db`)**: Manages **Watch Ring Buffer**, opt-in **Read Cache**, cached metadata scoping, and strict `/status` isolation.
3. **Storage and SQL Engine (`pkg/db`, `pkg/db/statements`)**: Builds dialect-aware dynamic SQL, caches prepared statements, runs dedicated single-row `get.sql`, handles idempotent migrations, routes dual pools, and schedules unified compaction and retention.

---

## 5. Phase 1 Requirements (Drop-In Core Engine)

### 5.1 P0 Reliability Fixes

| ID | Requirement | Target Behavior |
| :--- | :--- | :--- |
| **F1-01** | Monotonic **Revision Number** & **Revision Watermark** | Even after a table empties, the next `Create` allocates a **Revision Number** above `compaction.id`. `compaction.id` never moves backward. Postgres widens `id`, `previous_id`, and `compaction.id` to `BIGINT` idempotently. |
| **F1-02** | Accurate `410 Gone` Checks | Both Watch (`after=true`) and historical `List` compare `rev < meta.CompactionID`. Empty historical queries fetch `tablemeta` before setting `meta.ListID = rev`. |
| **F1-03** | Row Stream Error Checking | `doList` checks `rows.Err()` after iteration so mid-stream errors never return truncated data. |
| **F1-04** | Correct `FieldSelector` Operators | Push `=` and `==` as SQL equality. Handle `!=` as NULL-safe inequality instead of `=`. |
| **F1-05** | Safe Watch Streams & Valid Bookmarks | Buffer `watch.Event` channels and select on `ctx.Done()` for every send. Emit typed Bookmarks for `ProgressNotify` or `AllowWatchBookmarks`. Stop immediately on unmarshal errors. |
| **F1-06** | Shared Pool & Strategy Lifecycle | `Strategy.Destroy()` never closes shared `Factory.SQLDB`. `Factory.Close()` owns pool teardown. Duplicate `NewDBStrategy` calls share table state, ring buffer, Read Cache, and compaction registration. |
| **F1-07** | Clean Shutdown & Edge Cases | `Handler(ctx)` never deadlocks on cancel or startup error. `Run()` ignores `http.ErrServerClosed` on clean shutdown. `Listener.Close()` stops debounce timers. `Delete` honors `rest.BeforeDelete` and finalizers. |

### 5.2 SQL Engine and Indexing

- **F1-08 Composite Index**: Add `idx_<table>_ns_name_id (namespace, name, id DESC)` and align `PARTITION BY namespace, name ORDER BY id DESC`.
- **F1-09 Dedicated `Get`**: Add `get.sql` (`WHERE namespace = $1 AND name = $2 ORDER BY id DESC LIMIT 1`) with Go-side `deleted == 0` check, no tx, no window sort, and no 404 `tablemeta`.
- **F1-10 Dynamic SQL & Statement Cache**: Omit unused `WHERE` clauses, parameterize `LIMIT`, cache prepared `*sql.Stmt`, and grow selective `listiter` batches exponentially.
- **F1-11 SQLite WAL Dual Pool & Pragmas**: Implement [ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md) with `BEGIN IMMEDIATE` and `WithSQLitePragmas`.

### 5.3 Watch Fanout and Compaction

- **F1-12 Zero SQLite Idle Polling**: Disable 2-second polling on single-process SQLite.
- **F1-13 Per-Table Watch Ring Buffer**: Feed committed writes into a fixed ring buffer (default 1024) for O(1) multi-watcher fanout. Fall back to DB for slow consumers. Suppress Postgres self-echoes with `originID` and run single-flight O(1) peer loads.
- **F1-14 Strip Compacted JSON Bloat**: Set `value = ''` on compacted historical `created = 1` rows (`rn > 1`, `id <= compaction.id`) to cut disk use ~50% while keeping uniqueness intact.
- **F1-15 Unified Compactor**: Skip clean tables with 0 write transactions. Run one `Factory` round-robin scheduler with batch yields and Postgres advisory locking.

### 5.4 Startup, Transport, Cache, and Hot Paths

- **F1-16 Idempotent Startup Migrations**: Create `compaction` once in `NewFactory`. Inspect `PRAGMA table_info`/`sqlite_master` and `pg_indexes` to skip unchanged DDL. Run SQLite startup DDL in one transaction.
- **F1-17 Fast Certs & Optional OpenAPI v2**: Use ECDSA P-256 certs by default and add `Config.DisableOpenAPIV2`.
- **F1-18 Direct Loopback**: Implement [ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md) with context-value isolation and `DisableDirectLoopback`.
- **F1-19 Opt-In Read Cache**: Implement [ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md) with `WithReadCache`, generation-guarded bounded caching, historical DB bypass, and `Factory.Invalidate`.
- **F1-20 Zero-Waste Hot Paths**: Cache trace level atomically with `Enabled()` guards. Cache `NamespaceScoped()`. Scan `record.value` as `[]byte`. Deduplicate no-op `Update` before bumping `Generation`. Short-circuit `glogrus.Trace` and drop unused `lib/pq`.

---

## 6. Phase 2 Additive Capabilities

1. **F2-01 Declarative Projection Field Indexes & Keyset Queries**: `WithFieldIndexes` and `Factory.EnsureFieldIndexes` support single, composite, ordered, and partial (`WHERE deleted = 0`) indexes. `Strategy.QueryByFields` supports `AfterRevision`/`AfterValue` keyset pagination and NULL-safe ordering.
2. **F2-02 Native Retention & Tombstone Purge**: `WithRetentionPolicy` supports independent `MaxAge`, `TombstoneMaxAge`, and per-key `MinKeepPerKey` floors inside the unified compactor, with Postgres table locks, Watch ring reset, and Read Cache invalidation.
3. **F2-03 Strict `/status` Isolation**: `strategy.WithStrictStatusIsolation` preserves `Spec`, metadata, finalizers, and all wrapped optional hook interfaces during `UpdateStatus`.
4. **F2-04 Lightweight Observability**: `WithMetrics`, lock-free `AtomicMetrics`, `WithSlowQueryThreshold`, and `NewPrometheusCollector`.

---

## 7. Acceptance Gates and Verified Outcomes

Tested on the 54-CRD Archer simulation profile:

| Gate | Requirement | Verified Outcome |
| :--- | :--- | :--- |
| **Gate 1: Compatibility** | Zero business-code edits for `archer`, 100% test pass | **PASS** — `archer` `./pkg/storage/...` and `./pkg/controller/...` 100% green |
| **Gate 2: Idle & Watch** | 0 SQLite idle QPS, Watch P99 < 1 ms, 10-watcher DB amplification 1× | **PASS** — 0 idle QPS, P99 **16.75 µs** (Strategy) / **245.3 µs** (API), 1× fanout |
| **Gate 3: Read Path** | 10K `Get` ≥30× SQL / ≥150× Cache, 1K `List` ≥20× / ≥100× | **PASS** — 10K `Get` **14.9 µs** (SQL) / **178.2 ns** (Cache) / **57.3 µs** (API), 1K `List` **211 µs** (Cache) |
| **Gate 4: Write, Start & Disk** | Cold start ≥80% faster, compaction ≥45% smaller, 80/20 mixed ≥10× | **PASS** — Cold start **103.3 ms**, compaction **50.0%** smaller, mixed **40.9k ops/s** |
| **Gate 5: Reliability** | 0 races, 0 goroutine leaks, P0 regression suite | **PASS** — 9/9 packages `-race` PASS, churn delta `+2` goroutines |

---

## 8. Risks and Mitigations

| Risk | Impact | Mitigation |
| :--- | :--- | :--- |
| External direct-SQL writes vs **Read Cache** | Stale or ghost reads | Off by default ([ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)). Provide `ExcludeKinds` and `Factory.Invalidate`. |
| SQLite dual pool vs fault-injection tests | `PRAGMA query_only` or `Close` mismatch | Writer reuses `Factory.SQLDB` ([ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)). Verified in Gate 1. |
| **Direct Loopback** context bleed or pipe deadlock | Caller values leak into server handlers | Use fresh `context.Background()` bridged via `context.AfterFunc` and `io.Pipe` bidirectional close. |
| Pure-Go SQLite constraint (`glebarez/sqlite`) | No CGO or duplicate `modernc.org/sqlite` registration | Use the same pure-Go driver stack as `archer`. Verified in Gate 1. |

---

## 9. Milestones

- **M0 (Done)**: Design alignment, `GLOSSARY.md`, 4 ADRs, `README.md`, and `docs/PRD.md`.
- **M1 (Done)**: Baseline scaffold, P0 fixes (`F1-01`–`F1-07`), and Gate 1 compatibility verification.
- **M2 (Done)**: Indexed SQL engine, SQLite WAL dual pool with `BEGIN IMMEDIATE`, zero idle polling, Watch Ring Buffer, Postgres `originID` dedup, unified compactor with value stripping, and fast startup.
- **M3 (Done)**: Direct Loopback, opt-in Read Cache with `Invalidate`, 54-CRD benchmarks, and Gates 1–5 verification.
- **M4 (Done)**: Phase 2 additive capabilities (`F2-01`–`F2-04`) and dual-axis code review fixes.
