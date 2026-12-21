[English](README.md) | [简体中文](README.zh-CN.md)

# Arkin

**Arkin** (`github.com/archersmart/arkin`) is a high-performance, embedded Kubernetes-style resource storage and API plane refactored from [`kinm`](https://github.com/obot-platform/kinm).

Built for production workloads such as **Archer**—with dozens of CRDs running across **single-process desktop SQLite** and **single/multi-replica cloud PostgreSQL**—Arkin delivers order-of-magnitude gains in idle efficiency, read throughput, watch latency, cold startup speed, disk footprint, and data consistency with **zero breaking changes**.

---

## Key Capabilities

- **Three-Layer Zero-Breaking Compatibility (Drop-In Replacement)**
  - **Go API compatibility**: 100% compatible with `kinm`'s 6 public packages (`pkg/db`, `pkg/server`, `pkg/apigroup`, `pkg/stores`, `pkg/strategy`, `pkg/types`) including `Factory.DB` and `Factory.SQLDB`.
  - **On-disk DB & direct-SQL compatibility**: Seamless in-place upgrade for existing SQLite and PostgreSQL databases; preserves lowercase Kind table names, core columns, and latest-revision semantics for external direct-SQL readers.
  - **Kubernetes wire compatibility**: Full compatibility with `client-go`, `controller-runtime`, `nah`, `kubectl`, and `k9s`.
- **Dual-Backend First-Class Engineering (SQLite + PostgreSQL)**
  - **SQLite (desktop primary)**: Eliminates the 2s idle watch polling storm (**0 QPS** idle); Writer reuses `Factory.SQLDB` (`MaxOpenConns(1)`, `ConnMaxLifetime(0)`, `_txlock=immediate` / `BEGIN IMMEDIATE`) alongside an automatic independent WAL read-only Reader Pool and configurable safe WAL pragmas (`WithSQLitePragmas`).
  - **PostgreSQL (cloud single/multi-replica)**: 64-bit `BIGINT` primary keys (with idempotent migration from legacy `INTEGER`), `LISTEN/NOTIFY` with `originID` self-echo suppression, and O(1) per-table peer sync into local ring buffers.
- **High-Throughput Architecture**
  - **Indexed SQL Engine**: Composite `(namespace, name, id DESC)` index, dedicated single-row `get.sql` (no tx/subqueries/window sort), dynamic `WHERE` predicates (no `OR $N IS NULL`), parameterized `LIMIT`, prepared statement cache, and adaptive `listiter` batching.
  - **Direct Loopback**: Enabled by default via `Loopback.WrapTransport` to skip local TCP/TLS while isolating caller `context.Value` entries and keeping the live `127.0.0.1` HTTPS listener and `Host`/`BearerToken`/`CAData` intact.
  - **Per-Table Watch Ring Buffer**: O(1) in-memory event fanout to N concurrent **Watch Stream** subscribers with zero extra DB queries or duplicate JSON unmarshaling.
  - **Opt-In Per-Kind Read Cache**: Disabled by default for 100% direct-SQL safety; opt in via `WithReadCache` (with `IncludeKinds`/`ExcludeKinds`, bounded generation-safe concurrency, and `Factory.Invalidate`) for sub-microsecond hot reads.
- **Production Reliability & Additive Phase 2 Capabilities**
  - Fixes all baseline `kinm` P0 defects: monotonic **Revision Number** & **Revision Watermark** across empty compacted tables, Watch/historical `410 Gone` checks, `rows.Err()`, `!=` field selectors, buffered `ctx.Done()`-safe Watch sends, typed Bookmarks (`ProgressNotify` & `AllowWatchBookmarks`), and safe `Strategy.Destroy()` lifecycle.
  - Strips historical `created = 1` row `value` payloads on compaction (~50% disk reduction) via a unified `Factory` compaction scheduler that skips clean tables.
  - Additive opt-in extensions: declarative **Projection Field** composite/partial indexes + `QueryByFields` keyset pagination, native `RetentionPolicy` (`MaxAge`, `TombstoneMaxAge`, `MinKeepPerKey`), strict `/status` isolation (`strategy.WithStrictStatusIsolation`), and lock-free `AtomicMetrics` + Prometheus collector.

---

## Verified Benchmark & Gate Results (54-CRD Archer Profile, Apple M5 `darwin/arm64`)

Measured against baseline `kinm v0.0.0-20260903173654-2231aa14b6a7` via `go test -race -count=1 ./...` and `go test -bench=. -benchmem ./pkg/bench/...`:

| Dimension | Baseline `kinm` | `arkin` Measured Result |
| :--- | :--- | :--- |
| **Gate 1**: Archer zero-code compatibility (`pkg/storage/...`, `pkg/controller/...`) | Baseline | **100% PASS** (all 54 CRDs, direct SQL, fault injection, `nah` controllers) |
| **Gate 2**: 54-Kind active Watches idle (SQLite) | ~54 QPS polling storm | **0 QPS** (`DBQueries delta = 0`) |
| **Gate 2**: Single-process Watch P99 latency (under `-race`) | 2ms–2000ms | **16.75 µs** (Strategy) / **245.3 µs** (Direct Loopback API) |
| **Gate 2**: 10 concurrent Watches on 1 table (150 deliveries) | 10× DB query amplification | **1× (`0` extra DB queries, `150/150` ring fanout)** |
| **Gate 3**: 10,000-object `Get` | Full table scan + window sort + TLS | Strategy SQL **14.9 µs/op** · Strategy Read Cache **178.2 ns/op (2 allocs)** · API Read Cache + Direct Loopback **57.3 µs/op** |
| **Gate 3**: 1,000-object namespaced `List` | Full table scan + window sort + TLS | Strategy Read Cache **211.0 µs/op** · API Read Cache + Direct Loopback **5.51 ms/op** |
| **Gate 4**: 54-Kind cold start (SQLite + ECDSA + OpenAPI) | Rebuilds all indexes + RSA-2048 | **103.3 ms** (`DisableOpenAPIV2`) / **140.6 ms** (OpenAPI v2 enabled) |
| **Gate 4**: Compaction disk/value reduction on updated objects | Retains 2× JSON `value` forever | **50.0% total value reduction** (`100%` historical `created=1` values stripped) |
| **Gate 4**: 80/20 mixed concurrent throughput (SQLite WAL) | Single-pool serial + double Get | **40.9k ops/s** (DualPool + ReadCache) / **28.8k ops/s** (DualPool SQL) |
| **Gate 5**: `-race` & goroutine leak soak | Races & channel leaks | **9/9 packages 100% `-race` PASS**, 3×54-Kind churn delta `+2` goroutines |

---

## Architecture Overview

```mermaid
flowchart TB
    subgraph InProcess["Same-Process Callers (Archer Services / nah Router)"]
        KClient["kclient / nah Controller"]
        DirectSQL["External Direct-SQL Modules (Factory.SQLDB / Factory.DB)"]
    end

    subgraph External["External Clients"]
        CLI["kubectl / k9s / CLI"]
    end

    subgraph Arkin["Arkin Control Plane & Storage Engine"]
        DL["Direct Loopback (WrapTransport, skips TCP/TLS, isolates ctx values)"]
        HTTPS["127.0.0.1 HTTPS Listener (ECDSA P-256)"]
        API["Embedded K8s APIServer (optional DisableOpenAPIV2)"]
        RC["Read Cache (Opt-In per-Kind Write-Through + Invalidate)"]
        WB["Per-Table Watch Ring Buffer (O(1) fanout, zero idle polling)"]
        SQL["Indexed Dynamic SQL Engine + Dedicated Get + Unified Compactor"]
    end

    subgraph Storage["First-Class Dual Backends"]
        SQLite["SQLite WAL: Writer (Factory.SQLDB, BEGIN IMMEDIATE) + Reader Pool"]
        PG["PostgreSQL: BIGINT + pgx Pool + LISTEN/NOTIFY (originID dedup)"]
    end

    KClient --> DL --> API
    CLI --> HTTPS --> API
    API --> RC --> SQL
    API --> WB
    SQL --> WB
    SQL --> SQLite
    SQL --> PG
    DirectSQL --> SQLite
    DirectSQL --> PG
```

---

## Adoption Guide

### Stage 1: Zero-Business-Code Migration (Day 1)

Switch your `kinm` imports (`pkg/db`, `pkg/server`, `pkg/apigroup`, `pkg/stores`, `pkg/strategy`, `pkg/types`) from `github.com/obot-platform/kinm` to `github.com/archersmart/arkin` and add `github.com/archersmart/arkin` to `go.mod`. Zero business-logic edits are required to immediately unlock indexed SQL, dedicated `get`, zero SQLite idle polling, WAL dual pools, Direct Loopback, Watch ring-buffer fanout, and all P0 fixes.

### Stage 2: Opt-In Read Cache & Additive Capabilities (Day 2)

```go
metrics := db.NewAtomicMetrics()

factory, err := db.NewFactory(scheme, dsn,
    db.WithReadCache(db.ReadCacheOptions{
        Enabled:      true,
        ExcludeKinds: []string{"ChannelMessage", "ResourceEvent"},
    }),
    db.WithSQLitePragmas(db.SQLitePragmas{
        BusyTimeout:     30 * time.Second,
        CacheSizeKB:     -16000,
        TempStoreMemory: true,
        Synchronous:     "NORMAL",
    }),
    db.WithRetentionPolicy("ResourceEvent", db.RetentionPolicy{
        MaxAge:          365 * 24 * time.Hour,
        TombstoneMaxAge: 24 * time.Hour,
        MinKeepPerKey:   20,
        KeyField:        "regarding_uid",
    }),
    db.WithMetrics(metrics),
)
```

For direct-SQL mutations against a cached Kind, call `factory.Invalidate("ChannelMessage")` or `factory.InvalidateAll()`.

---

## Testing & Benchmarks

```bash
# Run full test suite with race detector
go test -race -count=1 ./...

# Run 54-CRD Archer-profile benchmarks
go test -bench=. -benchmem -benchtime=200ms ./pkg/bench/...
```

---

## Documentation

- **Product Requirements Document (PRD)**: [English](docs/PRD.md) | [简体中文](docs/zh-CN/PRD.md)
- **Domain Glossary**: [English](GLOSSARY.md) | [简体中文](GLOSSARY.zh-CN.md)
- **Architecture Decision Records (ADRs)**:
  - ADR-0001 Three-Layer `kinm` Compatibility: [EN](docs/adr/0001-three-layer-kinm-compatibility.md) | [ZH](docs/zh-CN/adr/0001-three-layer-kinm-compatibility.md)
  - ADR-0002 Opt-In Read Cache for Direct-SQL Safety: [EN](docs/adr/0002-opt-in-read-cache-for-direct-sql-safety.md) | [ZH](docs/zh-CN/adr/0002-opt-in-read-cache-for-direct-sql-safety.md)
  - ADR-0003 Direct Loopback via `WrapTransport`: [EN](docs/adr/0003-direct-loopback-via-wrap-transport.md) | [ZH](docs/zh-CN/adr/0003-direct-loopback-via-wrap-transport.md)
  - ADR-0004 SQLite Writer Reuse & WAL Reader Pool: [EN](docs/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md) | [ZH](docs/zh-CN/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)
