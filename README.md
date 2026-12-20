# Arkin

**Arkin** 是基于 [`kinm`](https://github.com/obot-platform/kinm) 深度重构的高性能嵌入式 Kubernetes 风格资源存储与 API 控制面（`github.com/archersmart/arkin`）。

它面向像 **Archer** 这样拥有数十个 CRD、同时覆盖**桌面端单进程 SQLite** 与**云端单/多副本 PostgreSQL** 的生产应用，在不引入任何 Breaking Changes 的前提下，将空闲功耗、读吞吐、Watch 延迟、启动速度、存储效率与数据一致性全面推向数量级跃升。

---

## 核心特性

- **三层零破坏兼容（Drop-In Replacement）**
  - **Go API 兼容**：100% 保留 `pkg/db`、`pkg/server`、`pkg/apigroup`、`pkg/stores`、`pkg/strategy`、`pkg/types` 公开签名与 `Factory.DB` / `Factory.SQLDB` 字段。
  - **磁盘与直连 SQL 兼容**：现有 SQLite / PostgreSQL 数据库无损升级；完整保留小写 Kind 表名、核心列及最新行语义，兼容外部模块直连 `Factory.SQLDB` 的查询与迁移。
  - **K8s 协议兼容**：100% 兼容 `client-go`、`controller-runtime`、`nah`、`kubectl` 与 `k9s`。
- **双后端一等公民（SQLite + PostgreSQL）**
  - **SQLite（桌面端主力）**：彻底消除空闲 Watch 轮询风暴（0 QPS）；Writer 复用 `Factory.SQLDB` + 文件型 WAL 独立只读 Reader Pool；`ConnMaxLifetime(0)` 保护页缓存与内存库。
  - **PostgreSQL（云端多副本）**：`BIGINT` 64 位版本主键、`LISTEN/NOTIFY` 携带 `originID` 消除自唤醒、跨副本变更 O(1) 拉取并本地环形缓冲扇出。
- **数量级性能架构**
  - **索引与查询重构**：新增 `(namespace, name, id DESC)` 索引、专用单行 `get` 路径、动态 `WHERE` 消除 `OR $N IS NULL` 全表扫描。
  - **Direct Loopback**：通过 `WrapTransport` 默认启用同进程直连（跳过本地 TCP/TLS），同时完整保留 `127.0.0.1` HTTPS 监听与 `Loopback` 凭证。
  - **表级 Watch Ring Buffer**：N 路同表 **Watch Stream** 共享 1 份内存事件扇出，消除 O(N) 数据库查询与重复 JSON 反序列化。
  - **按 Kind 可选 Read Cache**：默认零脏读直读 SQL；单进程下 1 行配置开启 Write-Through 内存 **Read Cache** 与显式 `Invalidate` 钩子，热读直达微秒级。
- **工程级可靠性与低膨胀**
  - 修复原版 `kinm` 全部 P0 缺陷（空表压缩后 **Revision Number** 归零、Watch 漏报 `410 Gone`、漏检 `rows.Err()`、`!=` 字段选择器失效、Watch 通道阻塞泄漏、`Strategy.Destroy` 误关共享连接池）。
  - 过期 `created=1` 历史行自动清空 `value`（零 schema 变更省 ~50% 磁盘），统一 Compaction 调度器跳过无变化表，启动不再重复 `DROP/CREATE INDEX`。

---

## 目标性能对比（对标基线 `kinm 2231aa14b6a7`，54-CRD 模型）

| 维度 | 基线 `kinm` | `arkin` 默认模式（零改动替换） | `arkin` 满血模式（`WithReadCache` + `Direct Loopback`） |
| :--- | :--- | :--- | :--- |
| 54 Kind 全量 Watch 空闲 60s（SQLite） | ~54 QPS 持续轮询 | **0 QPS（>100×）** | **0 QPS（>100×）** |
| 同进程 **Watch Stream** 端到端 P99 延迟 | 2ms–2000ms | **< 1ms** | **< 1ms** |
| 10 路同表并发 Watch 数据库查询放大 | 10× | **1×（10× 降低）** | **1×（10× 降低）** |
| 10,000 对象点查 `Get` P99 | 全表扫 + 窗口排序 + TLS | **≥ 30× 提升** | **≥ 150× 提升** |
| 1,000 对象命名空间 `List` P99 | 全表扫 + 窗口排序 + TLS | **≥ 20× 提升** | **≥ 100× 提升** |
| 54 Kind 冷启动（SQLite + 证书 + OpenAPI） | 全量删建索引 + RSA-2048 | **耗时降低 ≥ 80%（≥ 5×）** | **耗时降低 ≥ 80%（≥ 5×）** |
| 持续更新表 Compaction 后体积 | 永久保留双份 JSON `value` | **体积降低 ≥ 45%** | **体积降低 ≥ 45%** |
| 80/20 混合读写吞吐（SQLite WAL） | 单连接串行 + 双次全表 Get | **≥ 10× 提升** | **≥ 15×+ 提升** |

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
        DL["Direct Loopback（WrapTransport，跳过 TCP/TLS）"]
        HTTPS["127.0.0.1 HTTPS Listener（ECDSA 证书）"]
        API["Embedded K8s APIServer（可裁剪 OpenAPI v2）"]
        RC["Read Cache（按 Kind 可选 Write-Through + Invalidate）"]
        WB["表级 Watch Ring Buffer（O(1) 扇出，零空闲轮询）"]
        SQL["动态索引 SQL 引擎 + 专用 Get + 统一 Compaction 调度器"]
    end

    subgraph Storage["双后端一等公民"]
        SQLite["SQLite WAL：Writer (Factory.SQLDB) + Reader Pool"]
        PG["PostgreSQL：BIGINT + pgx 池 + LISTEN/NOTIFY（去自唤醒）"]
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

## 接入方式（规划）

### 阶段一：零代码改动平滑替换（Day 1）

在 `archer/go.mod` 中通过 `replace` 或切换导入路径接入 `arkin`，即可立即获得索引重构、专用 `get`、SQLite 零空闲轮询、WAL 读写分离、Direct Loopback、Watch 环形缓冲扇出与全部 P0 缺陷修复：

```go
// go.mod（零代码验证阶段）
replace github.com/obot-platform/kinm => github.com/archersmart/arkin v0.1.0
```

### 阶段二：按需开启满血读缓存（Day 2，Additive API）

在单进程 SQLite 部署中，按 Kind 开启 **Read Cache**（排除由外部直连 SQL 直接修改的表，或在直连写后调用 `factory.Invalidate`）：

```go
factory, err := db.NewFactory(scheme, dsn,
    db.WithReadCache(db.ReadCacheOptions{
        ExcludeKinds: []string{"ChannelMessage", "ResourceEvent"},
    }),
)
```

---

## 项目文档

- [产品需求文档（PRD）](docs/PRD.md)：完整的背景分析、三层兼容契约、Phase 1/Phase 2 需求拆解、量化验收门禁与里程碑规划。
- [领域词汇表（GLOSSARY）](GLOSSARY.md)：`Resource`、`Revision`、`Revision Watermark`、`Watch Stream` 等核心领域概念的统一定义。
- 架构决策记录（ADRs）：
  - [ADR-0001：三层零破坏兼容契约](docs/adr/0001-three-layer-kinm-compatibility.md)
  - [ADR-0002：默认安全直读与增量开启 Read Cache](docs/adr/0002-opt-in-read-cache-for-direct-sql-safety.md)
  - [ADR-0003：通过 `WrapTransport` 默认启用 Direct Loopback](docs/adr/0003-direct-loopback-via-wrap-transport.md)
  - [ADR-0004：SQLite Writer 复用 `Factory.SQLDB` 与文件型 WAL 独立只读连接池](docs/adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)

---

## 状态说明

当前仓库处于 **文档与架构设计冻结阶段（Phase 0）**，已完成领域建模、ADR 决策与 PRD 规格定义，待评审确认后启动 Phase 1 核心引擎代码实现与基准验证套件建设。
