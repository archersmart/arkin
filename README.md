**English** | [简体中文](README.zh-CN.md)

# Arkin

**Arkin** (`github.com/archersmart/arkin`) is a fast, embedded Kubernetes-style resource storage engine and API server.

It powers apps like **Archer** that manage dozens of CRDs across **single-process desktop SQLite** and **cloud PostgreSQL**. Arkin gives you Kubernetes APIs, sub-millisecond local watches, and 100× read speed without running etcd or a cluster.

---

## Why Arkin

- **Drop-In Compatibility Across Three Layers**
  - **Go APIs**: Keeps full compatibility across `pkg/db`, `pkg/server`, `pkg/apigroup`, `pkg/stores`, `pkg/strategy`, and `pkg/types`, including `Factory.DB` and `Factory.SQLDB`.
  - **SQL Tables**: Upgrades existing SQLite and PostgreSQL databases in place. Keeps lowercase table names, core columns, and latest-revision rules intact for external direct-SQL queries.
  - **Kubernetes Wire Protocol**: Works out of the box with `client-go`, `controller-runtime`, `nah`, `kubectl`, and `k9s`.
- **First-Class SQLite and PostgreSQL**
  - **SQLite (Desktop)**: Runs **0 QPS** when idle with active watches. Uses `Factory.SQLDB` as a single `BEGIN IMMEDIATE` Writer pool (`ConnMaxLifetime(0)`) and adds an independent WAL Reader pool for concurrent reads.
  - **PostgreSQL (Cloud)**: Uses 64-bit `BIGINT` keys with automatic upgrades from legacy `INTEGER`. Deduplicates self-echo `LISTEN/NOTIFY` events with per-process `originID` and syncs peers into local ring buffers in O(1).
- **High-Throughput Engine**
  - **Indexed Dynamic SQL**: Adds a `(namespace, name, id DESC)` index and a dedicated single-row `get.sql` query. Builds dynamic `WHERE` clauses, binds `LIMIT` as a parameter, caches prepared statements, and adapts `List` batch sizes.
  - **Direct Loopback**: Routes same-process `Loopback` calls straight to the embedded API handler through `WrapTransport`. Skips local TCP and TLS while keeping the real `127.0.0.1` HTTPS port and credentials active.
  - **Watch Ring Buffer**: Shares one in-memory event ring per table across all **Watch Stream** subscribers. Eliminates O(N) database queries and duplicate JSON parsing.
  - **Opt-In Read Cache**: Stays off by default so external direct-SQL writes never cause stale reads. Enable `WithReadCache` per Kind (with `Factory.Invalidate`) for sub-microsecond hot reads.
- **Production Safety and Additive Tools**
  - Guarantees monotonic **Revision Number** and **Revision Watermark** values even after emptying a table. Enforces strict `410 Gone` checks, `rows.Err()`, `!=` selectors, typed Bookmarks, and leak-free watch cancellation.
  - Clears `value` payloads on compacted historical `created = 1` rows to cut disk use by ~50%. Runs a unified `Factory` compactor that skips idle tables.
  - Includes opt-in declarative **Projection Field** indexes with `QueryByFields`, native `RetentionPolicy`, strict `/status` isolation (`strategy.WithStrictStatusIsolation`), and `AtomicMetrics` with a Prometheus collector.

---

## Benchmarks (54-CRD Profile, Apple M5 `darwin/arm64`)

Measured with `go test -race -count=1 ./...` and `go test -bench=. -benchmem ./pkg/bench/...`:

| Area | Baseline Behavior | Arkin Measured Result |
| :--- | :--- | :--- |
| **Archer Compatibility (Gate 1)** | Existing 54-CRD test suite | **100% PASS** (`pkg/storage/...` and `pkg/controller/...`) |
| **54 Active Watches Idle (SQLite)** | ~54 QPS polling loop | **0 QPS** (`DBQueries delta = 0`) |
| **Local Watch P99 Latency (`-race`)** | 2 ms to 2,000 ms | **16.75 µs** (Strategy) / **245.3 µs** (Direct Loopback API) |
| **10 Watches on 1 Table (150 events)** | 10× DB queries | **1× (`0` extra DB queries, `150/150` ring fanout)** |
| **10,000-Object `Get`** | Full scan + window sort + TLS | Strategy SQL **14.9 µs/op** · Read Cache **178.2 ns/op (2 allocs)** · API **57.3 µs/op** |
| **1,000-Object Namespaced `List`** | Full scan + window sort + TLS | Strategy Read Cache **211.0 µs/op** · API **5.51 ms/op** |
| **54-Kind Cold Start (SQLite)** | Drops/rebuilds indexes + RSA-2048 | **103.3 ms** (`DisableOpenAPIV2`) / **140.6 ms** (OpenAPI v2 on) |
| **Compaction Storage Footprint** | Keeps 2× JSON `value` forever | **50.0% smaller** (`100%` historical `created=1` values cleared) |
| **80/20 Mixed Concurrent Throughput** | Single-pool serial + double Get | **40.9k ops/s** (DualPool + ReadCache) / **28.8k ops/s** (DualPool SQL) |
| **Race & Leak Soak** | Races and blocked watch channels | **9/9 packages `-race` PASS**, 3×54-Kind churn delta `+2` goroutines |

---

## Architecture

```mermaid
flowchart TB
    subgraph InProcess["Same-Process Callers"]
        KClient["kclient / nah Controller"]
        DirectSQL["Direct-SQL Modules (Factory.SQLDB / Factory.DB)"]
    end

    subgraph External["External Tools"]
        CLI["kubectl / k9s / CLI"]
    end

    subgraph Arkin["Arkin Engine"]
        DL["Direct Loopback (WrapTransport, skips TCP/TLS)"]
        HTTPS["127.0.0.1 HTTPS Listener (ECDSA P-256)"]
        API["Embedded K8s APIServer"]
        RC["Read Cache (Opt-In per-Kind Write-Through)"]
        WB["Per-Table Watch Ring Buffer (O(1) fanout)"]
        SQL["Indexed Dynamic SQL + Dedicated Get + Unified Compactor"]
    end

    subgraph Storage["Storage Backends"]
        SQLite["SQLite WAL: Writer (Factory.SQLDB) + Reader Pool"]
        PG["PostgreSQL: BIGINT + pgx Pool + LISTEN/NOTIFY"]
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

## Quick Start

### Step 1: Drop-In Adoption

Add `github.com/archersmart/arkin` to `go.mod` and point your imports to `github.com/archersmart/arkin/pkg/...`. You need zero business-code edits to get indexed SQL, dedicated `get`, zero SQLite idle polling, WAL dual pools, Direct Loopback, and Watch ring-buffer fanout.

### Step 2: Enable Opt-In Speed and Governance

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

If external code mutates a cached table directly on `Factory.SQLDB`, call `factory.Invalidate("ChannelMessage")` or `factory.InvalidateAll()`.

---

## Development

```bash
make fmt-check      # Check gofmt formatting
make build          # Build all packages
make validate       # Run go vet and golangci-lint
make test           # Run full race test suite (SQLite)
make bench          # Run 54-CRD benchmarks
```

---

## Documentation

- **PRD**: [English](docs/PRD.md) | [简体中文](docs/zh-CN/PRD.md)
- **Glossary**: [English](GLOSSARY.md) | [简体中文](GLOSSARY.zh-CN.md)
- **ADRs**:
  - ADR-0001 Three-Layer Compatibility: [EN](docs/adr/0001-three-layer-compatibility.md) | [ZH](docs/zh-CN/adr/0001-three-layer-compatibility.md)
  - ADR-0002 Opt-In Read Cache: [EN](docs/adr/0002-opt-in-read-cache-for-direct-sql-safety.md) | [ZH](docs/zh-CN/adr/0002-opt-in-read-cache-for-direct-sql-safety.md)
  - ADR-0003 Direct Loopback: [EN](docs/adr/0003-direct-loopback-via-wrap-transport.md) | [ZH](docs/zh-CN/adr/0003-direct-loopback-via-wrap-transport.md)
  - ADR-0004 SQLite Writer & WAL Reader Pool: [EN](docs/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md) | [ZH](docs/zh-CN/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)

---

## Reference

Arkin evolved from [obot-platform/kinm](https://github.com/obot-platform/kinm) and keeps drop-in API and schema compatibility.
