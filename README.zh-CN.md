[English](README.md) | [简体中文](README.zh-CN.md)

# Arkin

**Arkin**（`github.com/archersmart/arkin`）是基于 [`kinm`](https://github.com/obot-platform/kinm) 深度重构的高性能嵌入式 Kubernetes 风格资源存储与 API 控制面。

它面向像 **Archer** 这样拥有数十个 CRD、同时覆盖**桌面端单进程 SQLite** 与**云端单/多副本 PostgreSQL** 的生产应用，在不引入任何 Breaking Changes 的前提下，将空闲功耗、读吞吐、Watch 延迟、启动速度、存储效率与数据一致性全面推向数量级跃升。

---

## 核心特性

- **三层零破坏兼容（Drop-In Replacement）**
  - **Go API 兼容**：100% 保留 `kinm` 的 6 个公开包（`pkg/db`、`pkg/server`、`pkg/apigroup`、`pkg/stores`、`pkg/strategy`、`pkg/types`）签名与 `Factory.DB` / `Factory.SQLDB` 字段。
  - **磁盘与直连 SQL 兼容**：现有 SQLite / PostgreSQL 数据库无损升级；完整保留小写 Kind 表名、核心列及最新行语义，兼容外部模块直连 `Factory.SQLDB` 的查询与迁移。
  - **K8s 协议兼容**：100% 兼容 `client-go`、`controller-runtime`、`nah`、`kubectl` 与 `k9s`。
- **双后端一等公民（SQLite + PostgreSQL）**
  - **SQLite（桌面端主力）**：彻底消除空闲 2s Watch 轮询风暴（**0 QPS**）；Writer 复用 `Factory.SQLDB`（`MaxOpenConns(1)`、`ConnMaxLifetime(0)`、`_txlock=immediate` / `BEGIN IMMEDIATE`），文件型 WAL 自动启用独立只读 Reader Pool，并支持可配置安全 WAL pragmas（`WithSQLitePragmas`）。
  - **PostgreSQL（云端多副本）**：`BIGINT` 64 位版本主键（支持存量 `INTEGER` 幂等自动升级）、`LISTEN/NOTIFY` 携带 `originID` 消除自唤醒、跨副本变更 O(1) 拉取并本地环形缓冲扇出。
- **数量级性能架构**
  - **索引与查询重构**：新增 `(namespace, name, id DESC)` 复合主索引、专用单行 `get.sql`（免事务/子查询/窗口排序）、动态 `WHERE` 消除 `OR $N IS NULL` 全表扫描、参数化 `LIMIT`、预编译语句缓存与自适应批大小 `listiter`。
  - **Direct Loopback**：通过 `Loopback.WrapTransport` 默认启用同进程直连（跳过本地 TCP/TLS，同时严格隔离调用方 `context.Value` 跨 HTTP 边界语义），完整保留 `127.0.0.1` 真实 HTTPS 监听与 `Host`/`BearerToken`/`CAData` 凭证。
  - **表级 Watch Ring Buffer**：N 路同表 **Watch Stream** 共享 1 份内存事件扇出，消除 O(N) 数据库查询与重复 JSON 反序列化。
  - **按 Kind 可选 Read Cache**：默认关闭确保外部直连 SQL 零脏读；通过 `WithReadCache` 按需开启写穿内存 **Read Cache**（支持 `IncludeKinds`/`ExcludeKinds`、有界代次并发保护与 `Factory.Invalidate`），热读直达亚微秒级。
- **工程级可靠性与 Phase 2 增量能力**
  - 修复原版 `kinm` 全部 P0 缺陷：空表压缩后 **Revision Number** 与 **Revision Watermark** 单调不回退、Watch/历史 List `410 Gone` 校验、`rows.Err()`、`!=` 字段选择器、带缓冲且响应 `ctx.Done()` 的 Watch 通道、合法强类型 Bookmark（兼容 `ProgressNotify` 与 `AllowWatchBookmarks`）以及安全的 `Strategy.Destroy()` 生命周期。
  - Compaction 自动清空已过期历史 `created=1` 行的 `value`（零 schema 变更省 ~50% 磁盘），统一 `Factory` 调度器跳过无变化表，启动不再重复 `DROP/CREATE INDEX`。
  - 提供 Additive 增量能力：声明式 **Projection Field** 复合/部分索引与 `QueryByFields` 键集游标分页、原生 `RetentionPolicy`（`MaxAge` / `TombstoneMaxAge` / `MinKeepPerKey`）、严格 `/status` 隔离包装器（`strategy.WithStrictStatusIsolation`）以及锁无关 `AtomicMetrics` + Prometheus Collector。

---

## 实测基准与五大门禁结果（54-CRD Archer 模型，Apple M5 `darwin/arm64`）

对标基线 `kinm v0.0.0-20260903173654-2231aa14b6a7`，通过 `go test -race -count=1 ./...` 与 `go test -bench=. -benchmem ./pkg/bench/...` 实测：

| 验收维度 | 基线 `kinm` | `arkin` 实测结果 |
| :--- | :--- | :--- |
| **Gate 1**：Archer 零业务改动兼容（`pkg/storage/...`、`pkg/controller/...`） | 基线 | **100% PASS**（全部 54 CRD、直连 SQL、故障注入、`nah` 控制器全绿） |
| **Gate 2**：54 Kind 全量 Watch 空闲（SQLite） | ~54 QPS 持续轮询 | **0 QPS**（`DBQueries delta = 0`） |
| **Gate 2**：单进程 Watch P99 延迟（`-race` 下） | 2ms–2000ms | **16.75 µs**（策略层）/ **245.3 µs**（Direct Loopback API） |
| **Gate 2**：10 路同表并发 Watch（150 次投递） | 10× DB 查询放大 | **1×（`0` 次额外 DB 查询，`150/150` 内存扇出）** |
| **Gate 3**：10,000 对象点查 `Get` | 全表扫 + 窗口排序 + TLS | 策略层 SQL **14.9 µs/op** · 策略层 Read Cache **178.2 ns/op（2 allocs）** · API 缓存+直连 **57.3 µs/op** |
| **Gate 3**：1,000 对象命名空间 `List` | 全表扫 + 窗口排序 + TLS | 策略层 Read Cache **211.0 µs/op** · API 缓存+直连 **5.51 ms/op** |
| **Gate 4**：54 Kind 冷启动（SQLite + ECDSA + OpenAPI） | 全量删建索引 + RSA-2048 | **103.3 ms**（`DisableOpenAPIV2`）/ **140.6 ms**（全开 OpenAPI v2） |
| **Gate 4**：持续更新表 Compaction 体积缩减 | 永久保留 2× JSON `value` | **表总 value 体积降低 50.0%**（历史 `created=1` 行 `value` 100% 清空） |
| **Gate 4**：80/20 混合读写并发吞吐（SQLite WAL） | 单连接串行 + 双次 Get | **40.9k ops/s**（双池 + Read Cache）/ **28.8k ops/s**（双池 SQL） |
| **Gate 5**：`-race` 与 goroutine 泄漏验证 | 存在竞态与通道泄漏 | **9/9 测试包 100% `-race` PASS**，3 轮 54-Kind 压测 goroutine 增量 `+2` |

---

## 架构概览

```mermaid
flowchart TB
    subgraph InProcess["同进程调用方（Archer Services / nah Router）"]
        KClient["kclient / nah Controller"]
        DirectSQL["外部直连 SQL 模块（Factory.SQLDB / Factory.DB）"]
    end

    subgraph External["外部客户端"]
        CLI["kubectl / k9s / CLI"]
    end

    subgraph Arkin["Arkin 控制面与存储引擎"]
        DL["Direct Loopback（WrapTransport，跳过 TCP/TLS，隔离 ctx value）"]
        HTTPS["127.0.0.1 HTTPS Listener（ECDSA P-256 证书）"]
        API["Embedded K8s APIServer（可选 DisableOpenAPIV2）"]
        RC["Read Cache（按 Kind 可选写穿缓存 + Invalidate）"]
        WB["表级 Watch Ring Buffer（O(1) 扇出，零空闲轮询）"]
        SQL["动态索引 SQL 引擎 + 专用 Get + 统一 Compaction 调度器"]
    end

    subgraph Storage["双后端一等公民"]
        SQLite["SQLite WAL：Writer (Factory.SQLDB, BEGIN IMMEDIATE) + Reader Pool"]
        PG["PostgreSQL：BIGINT + pgx 池 + LISTEN/NOTIFY（originID 去自唤醒）"]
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

## 接入方式

### 阶段一：零业务代码改动平滑替换（Day 1）

将 `github.com/obot-platform/kinm` 的 6 个包导入路径切换为 `github.com/archersmart/arkin` 并在 `go.mod` 中引入 `github.com/archersmart/arkin`，无需修改任何业务逻辑即可立即获得索引重构、专用 `get`、SQLite 零空闲轮询、WAL 读写分离、Direct Loopback、Watch 环形缓冲扇出与全部 P0 缺陷修复。

### 阶段二：按需开启满血读缓存与增量能力（Day 2，Additive API）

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

若外部模块通过 `Factory.SQLDB` 直接修改了已开启缓存的表，调用 `factory.Invalidate("ChannelMessage")` 或 `factory.InvalidateAll()` 即可立即刷新视图。

---

## 测试与基准运行

```bash
# 运行全量竞态检测测试
go test -race -count=1 ./...

# 运行 54-CRD Archer 仿真基准套件
go test -bench=. -benchmem -benchtime=200ms ./pkg/bench/...
```

---

## 项目文档

- **产品需求文档（PRD）**：[English](docs/PRD.md) | [简体中文](docs/zh-CN/PRD.md)
- **领域词汇表（GLOSSARY）**：[English](GLOSSARY.md) | [简体中文](GLOSSARY.zh-CN.md)
- **架构决策记录（ADRs）**：
  - ADR-0001 三层零破坏兼容契约：[EN](docs/adr/0001-three-layer-kinm-compatibility.md) | [ZH](docs/zh-CN/adr/0001-three-layer-kinm-compatibility.md)
  - ADR-0002 默认安全直读与增量开启 Read Cache：[EN](docs/adr/0002-opt-in-read-cache-for-direct-sql-safety.md) | [ZH](docs/zh-CN/adr/0002-opt-in-read-cache-for-direct-sql-safety.md)
  - ADR-0003 通过 `WrapTransport` 默认启用 Direct Loopback：[EN](docs/adr/0003-direct-loopback-via-wrap-transport.md) | [ZH](docs/zh-CN/adr/0003-direct-loopback-via-wrap-transport.md)
  - ADR-0004 SQLite Writer 复用 `Factory.SQLDB` 与文件型 WAL 独立只读连接池：[EN](docs/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md) | [ZH](docs/zh-CN/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)
