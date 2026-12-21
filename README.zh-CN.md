[English](README.md) | **简体中文**

# Arkin

**Arkin**（`github.com/archersmart/arkin`）是一个高性能的嵌入式 Kubernetes 风格资源存储引擎与 API 服务。

它为 **Archer** 这类管理数十个 CRD 的应用而构建，同时支持**桌面端单进程 SQLite** 与**云端 PostgreSQL**。无需部署 etcd 或完整集群，就能获得标准 K8s API、亚毫秒级本地 Watch 和百倍级读性能。

---

## 核心优势

- **三层平滑兼容**
  - **Go API 兼容**：完整保留 `pkg/db`、`pkg/server`、`pkg/apigroup`、`pkg/stores`、`pkg/strategy` 和 `pkg/types` 公开接口，包括 `Factory.DB` 与 `Factory.SQLDB`。
  - **SQL 表结构兼容**：既有 SQLite 和 PostgreSQL 数据库可直接原地升级。保留小写表名、核心列和最新行语义，兼容外部直连 SQL 读取。
  - **K8s 协议兼容**：开箱兼容 `client-go`、`controller-runtime`、`nah`、`kubectl` 和 `k9s`。
- **SQLite 与 PostgreSQL 双后端一等公民**
  - **SQLite（桌面主力）**：活跃 Watch 空闲时实现 **0 QPS**。`Factory.SQLDB` 作为唯一 `BEGIN IMMEDIATE` 写连接池（`ConnMaxLifetime(0)`），文件型 WAL 自动启用独立只读池支撑并发读。
  - **PostgreSQL（云端扩展）**：采用 64 位 `BIGINT` 主键并支持旧表自动迁移。通过每进程 `originID` 消除 `LISTEN/NOTIFY` 自唤醒，跨副本变更按 O(1) 拉取并注入本地环形缓冲。
- **高吞吐架构**
  - **索引化动态 SQL**：新增 `(namespace, name, id DESC)` 复合索引与专用单行 `get.sql`。动态拼接 `WHERE` 条件、参数化 `LIMIT`、缓存预编译语句，并按过滤命中率自适应调整分页批次。
  - **Direct Loopback**：通过 `WrapTransport` 默认把同进程 `Loopback` 请求直投到嵌入式 API 处理器。跳过本地 TCP 和 TLS，同时保留真实 `127.0.0.1` HTTPS 监听和完整凭证。
  - **表级 Watch Ring Buffer**：每张表维护一份内存事件环，向全部 **Watch Stream** 订阅者 O(1) 扇出，消除重复查库和重复 JSON 反序列化。
  - **按 Kind 可选 Read Cache**：默认关闭，避免外部直连 SQL 导致脏读。按需开启 `WithReadCache`（配合 `Factory.Invalidate`），即可把热读压到亚微秒级。
- **生产级可靠性与增量能力**
  - 保证 **Revision Number** 与 **Revision Watermark** 严格单调递增（即使表被清空）。严格校验 `410 Gone`、`rows.Err()`、`!=` 选择器、强类型 Bookmark 与无泄漏 Watch 退出。
  - 压缩时清空过期 `created = 1` 历史行的 `value`，磁盘占用降低约 50%。统一 `Factory` 调度器自动跳过空闲表。
  - 提供声明式 **Projection Field** 索引与 `QueryByFields` 游标分页、原生 `RetentionPolicy`、严格 `/status` 隔离（`strategy.WithStrictStatusIsolation`）以及 `AtomicMetrics` + Prometheus Collector。

---

## 实测性能（54-CRD 模型，Apple M5 `darwin/arm64`）

通过 `go test -race -count=1 ./...` 与 `go test -bench=. -benchmem ./pkg/bench/...` 实测：

| 维度 | 优化前基线表现 | Arkin 实测结果 |
| :--- | :--- | :--- |
| **Archer 零改动兼容（Gate 1）** | 既有 54-CRD 测试套件 | **100% 通过**（`pkg/storage/...` 与 `pkg/controller/...`） |
| **54 路活跃 Watch 空闲（SQLite）** | ~54 QPS 持续轮询 | **0 QPS**（`DBQueries delta = 0`） |
| **本地 Watch P99 延迟（`-race`）** | 2 ms 至 2,000 ms | **16.75 µs**（策略层）/ **245.3 µs**（Direct Loopback API） |
| **单表 10 路 Watch（150 次事件）** | 10× 数据库查询放大 | **1×（`0` 次额外查库，`150/150` 内存扇出）** |
| **10,000 对象点查 `Get`** | 全表扫 + 窗口排序 + TLS | 策略 SQL **14.9 µs/op** · Read Cache **178.2 ns/op（2 allocs）** · API **57.3 µs/op** |
| **1,000 对象命名空间 `List`** | 全表扫 + 窗口排序 + TLS | 策略 Read Cache **211.0 µs/op** · API **5.51 ms/op** |
| **54 Kind 冷启动（SQLite）** | 删建全部索引 + RSA-2048 | **103.3 ms**（`DisableOpenAPIV2`）/ **140.6 ms**（开启 OpenAPI v2） |
| **Compaction 存储占用** | 永久保留双份 JSON `value` | **体积减少 50.0%**（历史 `created=1` 行 `value` 100% 清空） |
| **80/20 混合并发吞吐** | 单连接串行 + 双次 Get | **40.9k ops/s**（双池 + ReadCache）/ **28.8k ops/s**（双池 SQL） |
| **竞态与泄漏压测** | 存在竞态与通道阻塞 | **9/9 包 `-race` 全绿**，3×54-Kind 压测协程增量 `+2` |

---

## 架构图

```mermaid
flowchart TB
    subgraph InProcess["同进程调用方"]
        KClient["kclient / nah Controller"]
        DirectSQL["直连 SQL 模块（Factory.SQLDB / Factory.DB）"]
    end

    subgraph External["外部工具"]
        CLI["kubectl / k9s / CLI"]
    end

    subgraph Arkin["Arkin 引擎"]
        DL["Direct Loopback（WrapTransport，跳过 TCP/TLS）"]
        HTTPS["127.0.0.1 HTTPS 监听（ECDSA P-256）"]
        API["嵌入式 K8s APIServer"]
        RC["Read Cache（按 Kind 可选写穿缓存）"]
        WB["表级 Watch Ring Buffer（O(1) 扇出）"]
        SQL["索引动态 SQL + 专用 Get + 统一 Compactor"]
    end

    subgraph Storage["存储后端"]
        SQLite["SQLite WAL：Writer (Factory.SQLDB) + Reader 池"]
        PG["PostgreSQL：BIGINT + pgx 连接池 + LISTEN/NOTIFY"]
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

## 快速接入

### 第一步：零业务改动替换

在 `go.mod` 中引入 `github.com/archersmart/arkin`，并将相关包导入指向 `github.com/archersmart/arkin/pkg/...`。无需改动业务逻辑，即可立刻获得索引 SQL、专用 `get`、SQLite 零空闲轮询、WAL 读写池、Direct Loopback 和 Watch 环形缓冲扇出。

### 第二步：按需开启缓存与治理能力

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

如果外部代码直接通过 `Factory.SQLDB` 修改了开启缓存的表，请调用 `factory.Invalidate("ChannelMessage")` 或 `factory.InvalidateAll()`。

---

## 本地开发命令

```bash
make fmt-check      # 检查 gofmt 格式
make build          # 编译全部包
make validate       # 运行 go vet 与 golangci-lint
make test           # 运行全量 SQLite 竞态测试
make bench          # 运行 54-CRD 基准测试
```

---

## 文档导航

- **产品需求文档（PRD）**：[English](docs/PRD.md) | [简体中文](docs/zh-CN/PRD.md)
- **领域词汇表**：[English](GLOSSARY.md) | [简体中文](GLOSSARY.zh-CN.md)
- **架构决策记录（ADR）**：
  - ADR-0001 三层兼容契约：[EN](docs/adr/0001-three-layer-compatibility.md) | [ZH](docs/zh-CN/adr/0001-three-layer-compatibility.md)
  - ADR-0002 按需开启 Read Cache：[EN](docs/adr/0002-opt-in-read-cache-for-direct-sql-safety.md) | [ZH](docs/zh-CN/adr/0002-opt-in-read-cache-for-direct-sql-safety.md)
  - ADR-0003 默认启用 Direct Loopback：[EN](docs/adr/0003-direct-loopback-via-wrap-transport.md) | [ZH](docs/zh-CN/adr/0003-direct-loopback-via-wrap-transport.md)
  - ADR-0004 SQLite 写池复用与 WAL 读池：[EN](docs/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md) | [ZH](docs/zh-CN/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)
