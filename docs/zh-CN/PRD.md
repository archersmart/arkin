[English](../PRD.md) | [简体中文](PRD.md)

# Arkin 产品需求文档（PRD）

- **项目名称**：`arkin`（`github.com/archersmart/arkin`）
- **文档状态**：Implemented & Verified（Phase 1 + Phase 2 已在 `feat/arkin-prd` 完成并通过 Gates 1–5 全量验收）
- **对标基线**：`github.com/obot-platform/kinm v0.0.0-20260903173654-2231aa14b6a7`
- **首要上游客户**：`archer`（54 个 CRD Kind，桌面端 SQLite WAL 单进程为主，云端 PostgreSQL 单/多副本扩展）
- **关联文档**：[README.zh-CN.md](../../README.zh-CN.md) · [GLOSSARY.zh-CN.md](../../GLOSSARY.zh-CN.md) · [ADRs](adr/)

---

## 1. 背景与问题陈述

`archer` 采用嵌入式 `kinm` 作为 Kubernetes 风格资源存储与本地 API 控制面，支撑 54 个核心 **Resource** 类型（4 个集群级、50 个命名空间级）及 `/status` 子资源。随着业务规模扩大与高频资源（`ChannelMessage`、`ResourceEvent`、`Session`、`SteeringRequest`、`ExecutionReceipt` 等）引入，原版 `kinm` 暴露出以下结构性瓶颈与缺陷：

1. **SQLite 空闲轮询风暴**：`kinm` 在 SQLite 下关闭跨进程监听器（`listener = nil`），但 `watchPollDelay()` 将其误判为 Postgres 断连降级，所有 54 张表的 **Watch Stream** 每 2 秒无抖动集中轮询并触发二次 `tablemeta` 查询，在单一连接上造成 ~50–100+ QPS 的无意义空转。
2. **全表扫描与高放大读路径**：缺少 `(namespace, name, id DESC)` 索引；`list.sql` 使用 `OR $N IS NULL` / `OR $N = 0` 使 SQLite 与 Postgres 索引失效；单对象 `Get` 直接复用带窗口函数的 `List` 查询，且每次写入触发两次 `Get`。同时每路同进程请求都要穿越本地 TLS + TCP Loopback + 多重 JSON 编解码。
3. **严重数据一致性与资源泄漏缺陷**：
   - 空表压缩后 `MAX(id)` 归零，下一次写入复用 `id = 1`，导致高 **Revision Number** 的 **Watch Stream** 永久失明；
   - `Watch` 路径的 `410 Gone` 判断错误比较了 `meta.ListID < meta.CompactionID` 而非 `rev < meta.CompactionID`；空结果历史 `List` 跳过 `getTableMeta()` 同样漏报 `410 Gone`；
   - `doList` 未检查 `rows.Err()`，中途错误静默返回截断列表；
   - `FieldSelector` 忽略 `!=` 运算符将其下推为 `=` 导致恒返回空集；
   - `streamWatch` 向无缓冲通道发送事件无 `ctx.Done()` 保护易死锁泄漏；`Strategy.Destroy()` 误关闭共享 `Factory.SQLDB`；Bookmark 发送 `Object: nil`。
4. **存储膨胀、连接池风险与冷启动缓慢**：
   - Compaction 为维护 `UNIQUE (name, namespace, created)` 永久保留每个存活对象的初始 `created = 1` 行及其完整 JSON `value`（长期 2× 存储膨胀），且每 15 分钟对所有 54 张表无条件写事务；
   - SQLite 被设置了 `ConnMaxLifetime(3m)`，周期性重建唯一连接清空页缓存并危及 `:memory:` 库；`MaxOpenConns(1)` 使 WAL 下并发读全部排队；
   - 每次启动对全部表执行 `DROP INDEX` + `CREATE INDEX`、54 次重复建 `compaction` 表、SQLite 试跑必错的 Postgres `information_schema` 查询，且生成 RSA-2048 证书与双版本 OpenAPI；
   - Tracing 关闭状态下每次 DB 操作仍竞争全局 `os.Getenv` 锁并急切分配属性切片。
5. **迫使业务层堆叠大量绕过代码**：由于缺乏声明式字段索引、高效游标排序、快速物理回收与严格 `/status` 隔离，`archer` 不得不手写 22 个自定义部分索引、直连 `SQLDB` 的读写与物理清理代码，以及 90 行 `/status` 类型开关。

---

## 2. 产品目标与非目标（Goals & Non-Goals）

### 2.1 产品目标

1. **100% 满足 `archer` 现有全部功能且零 Breaking Changes**：在 Go API、磁盘数据库与直连 SQL 表契约、K8s 线协议三层实现平滑无缝替代。
2. **核心路径数量级性能跃升（最高 100×+）**：以真实 54-CRD 压测对标原版 `kinm`，在不牺牲持久化安全（不关闭 WAL/fsync）的前提下：
   - 空闲开销与 Watch 效率提升 **≥100×**；
   - 读路径（`Get` / `List`）提升 **30×–200×**；
   - 写吞吐、冷启动速度与磁盘空间效率提升 **5×–20×**（磁盘减半）。
3. **SQLite 与 PostgreSQL 双后端一等公民**：桌面端单进程 SQLite 与云端单/多副本 PostgreSQL 均按各自最优拓扑实现深度调优。
4. **消除 P0 可靠性隐患并规划渐进式能力升级**：先稳态替代，再以 Additive 可选能力逐步吸收 `archer` 的自定义 SQL 绕过层。

### 2.2 明确非目标（Non-Goals）

- **不合并 `nah`**：不内置控制器路由、Reconciler 框架、声明式 Apply 或选主逻辑，保持与 `nah` 和标准 `client-go` 清晰解耦。
- **不提供跨 Kind 多对象分布式事务**：保持 Kubernetes 单 **Resource** 原子语义，不演化为通用关系型 ORM 或分布式事务中间件。
- **不内置业务层 RBAC / 多租户逻辑**：继续保持轻量认证/鉴权扩展点，业务权限由上层服务掌控。
- **不以牺牲持久化换取跑分**：禁止默认关闭 SQLite 持久性安全机制（如 `synchronous=OFF`）或跳过冲突检查。

---

## 3. 三层零破坏兼容性契约（硬约束）

详见 [ADR-0001](adr/0001-three-layer-kinm-compatibility.md)。

### 3.1 Go 包与导出 API 契约

必须 100% 保持以下 6 个公开包的既有导出类型、函数签名与核心行为兼容：

| 包路径 | 核心契约要求 |
| :--- | :--- |
| `pkg/db` | `NewFactory(scheme, dsn, ...FactoryOption)`（通过可变参数扩展，不破坏原有 2 参调用）、`Factory.DB` (`*gorm.DB`)、`Factory.SQLDB` (`*sql.DB`)、`Factory.NewDBStrategy(obj)`、`Factory.Close()`、`Factory.Check(req)` 健康检查 |
| `pkg/server` | `DefaultOpts()`、`Config`、`New(cfg)`、`Handler(ctx)`、`Loopback *rest.Config`（完整保留 `Host`、`BearerToken`、`CAData`） |
| `pkg/apigroup` | `ForStores(...)` |
| `pkg/stores` | `NewComplete(...)`、`NewStatus(...)` |
| `pkg/strategy` | `CompleteStrategy`、`NewTable`、`NewCreate` 及全部验证/钩子接口（`Getter`/`Lister`/`Validator`/`ValidateUpdater`/`PrepareForCreator`/`PrepareForUpdater`/`StatusUpdater` 等） |
| `pkg/types` | `Object`、`ObjectList`、`NamespaceScoper` 等 |

### 3.2 磁盘数据库与直连 SQL 表契约

- 既有 SQLite（`glebarez/sqlite` 无 CGO 驱动）与 PostgreSQL 数据库文件可直接被 `arkin` 打开并自动完成幂等增量迁移，**零数据丢失、无需离线导出导入**。
- 保留小写 Kind 表名（如 `channelmessage`、`resourceevent`、`user`、`secret`）与全部既有核心列（`id`, `name`, `namespace`, `previous_id`, `uid`, `created`, `deleted`, `value` 及 `FieldNames()` 投影列）及其追加最新行查询语义。
- 保留对 `Factory.SQLDB` 的直接可控性（兼容 `archer` 的故障注入测试：`SetMaxOpenConns(1)`、`PRAGMA query_only = ON`、`Close()`）。

### 3.3 Kubernetes 线协议与工具链契约

- 100% 兼容 `client-go`、`controller-runtime`、`nah`、`kubectl`、`k9s` 的 CRUD、`/status`、`List`（`Limit`/`Continue`/`ResourceVersion`/`LabelSelector`/`FieldSelector`）、`Watch`（含 `Bookmark` 与 `410 Gone`）、`SelfSubjectAccessReview` 与 `Table` 响应格式。
- 始终在配置的监听地址（如 `127.0.0.1:<port>`）提供真实 HTTPS 服务，不受同进程 **Direct Loopback** 影响。

---

## 4. 总体架构设计

### 4.1 拓扑自适应运行模型

| 运行维度 | 单进程 SQLite（桌面端默认） | 单/多副本 PostgreSQL（云端） |
| :--- | :--- | :--- |
| 连接池策略 | Writer 复用 `Factory.SQLDB`（`MaxOpenConns(1)`、`ConnMaxLifetime(0)`、`_txlock=immediate`）；文件型 WAL 自动启用独立只读 Reader Pool（默认 4 连接）；`:memory:` 退化为单连接（[ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)） | `pgx` 原生连接池 + `BIGINT` 64 位主键 + 独立 `LISTEN/NOTIFY` 连接 |
| Watch 唤醒机制 | 写路径同步推入表级 **Watch Ring Buffer** 扇出，**完全关闭 2s 空闲轮询** | `pg_notify` 携带本进程 `originID` 去自唤醒；异进程变更每表仅做 1 次 `listafter` 注入本地环形缓冲再扇出 + 低频带抖动兜底 |
| 读路径缓存 | 默认直读优化 SQL（100% 兼容外部直连 SQL）；通过 `WithReadCache` 按 Kind 开启强一致 Write-Through **Read Cache**（[ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)） | 默认直读优化 SQL；单副本可选开启 **Read Cache**，多副本默认走 DB 读确保跨实例强一致 |
| 同进程传输 | 通过 `Loopback.WrapTransport` 默认启用 **Direct Loopback** 并严格隔离调用方 `context.Value`（[ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md)） | 同左，同时外部客户端继续走真实 HTTPS |

### 4.2 核心组件分层

1. **Embedded API Plane (`pkg/server`, `pkg/apigroup`, `pkg/stores`)**：封装 K8s apiserver、ECDSA P-256 高速证书生成、可裁剪 OpenAPI v2 配置与 **Direct Loopback** 传输适配器。
2. **Strategy & Cache Plane (`pkg/strategy`, `pkg/db` 策略层)**：统一管理 **Watch Ring Buffer**（表级内存环形事件缓冲）、可选 **Read Cache**（按 Kind 写穿缓存 + 代次保护 + `Invalidate`）、缓存元数据/作用域能力与严格 `/status` 隔离。
3. **Storage & SQL Engine (`pkg/db`, `pkg/db/statements`)**：方言感知（SQLite/Postgres）的动态 SQL 构建器、预编译语句缓存、专用单行 `get.sql`、幂等增量迁移器、双池调度器及 `Factory` 级统一 Compaction/Retention 调度器。

---

## 5. Phase 1 详细需求（Drop-In 全兼容 + 核心引擎 100× 重构）

### 5.1 P0 正确性与稳定性修复

| ID | 需求项 | 验收行为 |
| :--- | :--- | :--- |
| **F1-01** | 单调递增的 **Revision Number** 与 **Revision Watermark** | 即使整张表对象被全部删除并压缩清空，下一次 `Create` 的 **Revision Number** 严格大于历史 `compaction.id`（不归零）；`compaction.id` 永不回退；Postgres 幂等升级 `id`/`previous_id`/`compaction.id` 为 `BIGINT`。 |
| **F1-02** | 修正 `410 Gone` 水位校验 | `Watch`（`after=true`）与历史 `List` 均按 `rev < meta.CompactionID` 判断过期；空结果历史查询先拉取 `tablemeta` 再做水位判断。 |
| **F1-03** | 完备流读取错误检查 | `doList` 迭代完成后检查 `rows.Err()`，绝不静默返回截断结果集。 |
| **F1-04** | 修复 `FieldSelector` 运算符语义 | 仅将 `=` / `==` 下推为等值 SQL 过滤；`!=` 正确翻译为 NULL 安全的不等条件，不再误返回空集。 |
| **F1-05** | 消除 Watch 死锁与资源泄漏 | `streamWatch` 使用带缓冲通道并在所有发送分支监听 `<-ctx.Done()`；`ProgressNotify || AllowWatchBookmarks` 均发送合法强类型 Bookmark 对象而非 `nil`；反序列化错误直接终止流并上报。 |
| **F1-06** | 修复共享连接池与重复注册生命周期 | `Strategy.Destroy()` 不关闭共享 `Factory.SQLDB`（改由 `Factory.Close()` 统一释放）；同一 Kind 多次调用 `NewDBStrategy` 幂等复用表状态、环形缓冲、Read Cache 与 Compaction 注册。 |
| **F1-07** | 修复服务关闭与启动边角缺陷 | `Handler(ctx)` 监听 `ctx.Done()` 与启动失败通道不死锁；`Run()` 正常关闭返回 `http.ErrServerClosed` 不 `Fatalf`；`Listener.Close()` 清理所有 pending debounce 定时器；`Delete` 正确传递 `rest.BeforeDelete`/Finalizer 的 `deletedImmediately`。 |

### 5.2 SQL 存储引擎与索引重构

- **F1-08 复合主索引与窗口对齐**：每张资源表自动创建 `idx_<table>_ns_name_id ON "<table>" (namespace, name, id DESC)`，窗口函数 `PARTITION BY` 对齐为 `(namespace, name)`。
- **F1-09 专用单行 `Get` 路径**：`get.sql`（`WHERE namespace = $1 AND name = $2 ORDER BY id DESC LIMIT 1`），Go 侧判 `deleted == 0`，免事务/子查询/窗口排序/404 二次查询。
- **F1-10 动态 SQL 谓词、预编译缓存与自适应 `listiter`**：动态省略未使用 `WHERE` 谓词、`LIMIT` 参数化、按表缓存 `*sql.Stmt`、选择性过滤下指数增长批大小。
- **F1-11 SQLite WAL 读写分离连接池**：落地 [ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)，采用 `BEGIN IMMEDIATE`（`_txlock=immediate`）与可配 `WithSQLitePragmas`（`BusyTimeout`、`CacheSizeKB`、`TempStoreMemory`、受校验的 `Synchronous`）。

### 5.3 Watch 扇出与零空闲轮询

- **F1-12 消除 SQLite 空闲轮询风暴**：单进程 SQLite 下关闭 2s 轮询，仅依赖内存广播、Bookmark 与 `ctx.Done()` 驱动。
- **F1-13 表级 Watch Ring Buffer**：默认容量 1024，仅在写入成功提交后推送事件并 O(1) 扇出给所有同表订阅者（0 额外 DB 查询、0 重复反序列化），慢消费者透明降级 DB `listafter`；Postgres 通过 `originID` 去自唤醒并做单飞 O(1) 拉取扇出。

### 5.4 Compaction 瘦身与调度重构

- **F1-14 消除 2× JSON 存储膨胀**：Compaction 对跨越 **Revision Watermark** 且非最新的历史 `created = 1` 行执行 `UPDATE ... SET value = ''`，零 schema 变更省 ~50% 磁盘。
- **F1-15 跳过无变化表与统一调度器**：通过命名状态机（`compactionClean`/`compactionNeedsCompact`/`compactionNeedsWatermark`）跳过空闲表写事务；合并为 `Factory` 级单调度器轮询压缩，批次间短让出并支持 Postgres advisory lock。

### 5.5 冷启动、热路径分配与传输加速

- **F1-16 幂等增量启动迁移**：`compaction` 表仅在 `NewFactory` 建一次；SQLite 查 `PRAGMA table_info`/`sqlite_master`、Postgres 查 `pg_indexes`/`information_schema`，跳过无变化 DDL；SQLite 启动迁移包入单事务。
- **F1-17 快速证书与可裁剪 OpenAPI**：默认 ECDSA P-256 证书 + 可选 `Config.DisableOpenAPIV2`。
- **F1-18 Direct Loopback 默认加速**：落地 [ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md)，隔离调用方 `context.Value`，支持 `DisableDirectLoopback`。
- **F1-19 可选内存 Read Cache**：落地 [ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)，提供 `WithReadCache`、有界代次并发保护、历史 `rev > 0` 回源 DB 与 `Factory.Invalidate`/`InvalidateAll`。
- **F1-20 热路径零无效分配**：原子缓存 `KINM_TRACE_LEVEL` + `Enabled()` 守卫、缓存 `NamespaceScoped()`、`[]byte` 扫描、修复无变更 `Update` 去重、短路 `glogrus.Trace`、移除 `lib/pq`。

---

## 6. Phase 2 增量演进需求

1. **F2-01 声明式投影字段索引与键集游标查询**：`WithFieldIndexes`/`Factory.EnsureFieldIndexes` 支持单列/复合/排序方向/部分索引（`WHERE deleted = 0`），`Strategy.QueryByFields` 支持 `AfterRevision`/`AfterValue` 键集分页与 NULL 安全排序。
2. **F2-02 原生 Retention / TTL 与快速 Tombstone 回收**：`WithRetentionPolicy` 支持独立 `MaxAge`、`TombstoneMaxAge` 与按 `KeyField` 的 `MinKeepPerKey` 保底，纳入统一调度器，Postgres 加表锁，清理后重置 Watch 环并失效 Read Cache。
3. **F2-03 严格 `/status` 隔离策略**：`strategy.WithStrictStatusIsolation` 保留 `Spec`、`Metadata`、`Finalizers`、`DeletionTimestamp`、`OwnerReferences`、`Generation` 并完整透传全部底层可选钩子接口。
4. **F2-04 轻量可观测性指标**：`WithMetrics`、锁无关 `AtomicMetrics`（缓存命中/未命中、Watch 扇出/回退、DB 查询、慢查询、连接池等待、Compaction 回收版本数与字节数）、`WithSlowQueryThreshold` 及 `NewPrometheusCollector`。

---

## 7. 量化性能目标与实测验收门禁

基准对标：`kinm v0.0.0-20260903173654-2231aa14b6a7`（54-CRD Archer 仿真数据集）。

| 门禁 | 验收门槛 | 实测结果 |
| :--- | :--- | :--- |
| **Gate 1：零破坏兼容** | `archer` 零业务改动切换至 `arkin`，现有测试 100% 通过 | **PASS** — `archer` `./pkg/storage/...` 与 `./pkg/controller/...` 全绿 |
| **Gate 2：空闲与 Watch（≥100×）** | SQLite 54 表空闲 **0 QPS**；Watch P99 **< 1ms**；10 路放大 **1×** | **PASS** — 空闲 0 QPS；P99 **16.75 µs**（策略）/ **245.3 µs**（API）；1× 扇出 |
| **Gate 3：读路径（50×–200×）** | 10K `Get` ≥30×（SQL）/ ≥150×（缓存+直连）；1K `List` ≥20× / ≥100× | **PASS** — 10K `Get` **14.9 µs**（SQL）/ **178.2 ns**（缓存）/ **57.3 µs**（API）；1K `List` **211 µs**（缓存） |
| **Gate 4：写、启动与存储** | 冷启动降 ≥80%；Compaction 体积降 ≥45%；80/20 混合 ≥10× | **PASS** — 冷启动 **103.3 ms**；Compaction 体积降 **50.0%**；混合 **40.9k ops/s** |
| **Gate 5：可靠性与零回归** | `-race` 0 竞态；0 goroutine 泄漏；P0 专项回归全覆盖 | **PASS** — 9/9 测试包 `-race` 全绿；压测 goroutine 增量 `+2` |

---

## 8. 风险与应对

| 风险 | 影响 | 缓解策略 |
| :--- | :--- | :--- |
| 外部直连 SQL 写入与内存 **Read Cache** 产生脏读 | 读取陈旧数据或已删除幽灵对象 | 默认关闭 Read Cache（[ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)）；开启时支持 `ExcludeKinds` 与 `Factory.Invalidate` |
| SQLite WAL 双池与测试故障注入交互异常 | `PRAGMA query_only` / `SQLDB.Close` 行为漂移 | Writer 严格复用 `Factory.SQLDB`（[ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)），并通过 Gate 1 实测 |
| **Direct Loopback** 上下文泄漏或流式 Watch 死锁 | 调用方 `context.Value` 越界泄漏或断连阻塞 | 服务端使用独立 `context.Background()` + `context.AfterFunc` 桥接取消，`io.Pipe` 双向关闭 |
| 纯 Go SQLite 驱动限制（`glebarez/sqlite` 无 CGO） | 不可引入 CGO 或重复注册 `modernc.org/sqlite` | 复用与 `archer` 一致的无 CGO 驱动栈并通过 Gate 1 验证 |

---

## 9. 里程碑规划

- **M0（已完成）**：架构设计收敛、中英文领域词表、4 组中英文 ADR、双语 `README` 与 `PRD`。
- **M1（已完成）**：`kinm` 基线导入、F1-01~F1-07 全部 P0 修复与 Gate 1 零改动兼容验证。
- **M2（已完成）**：索引与动态 SQL 重构、SQLite WAL 双池与 `BEGIN IMMEDIATE`、零空闲轮询、Watch Ring Buffer、Postgres 去自唤醒、Compaction 瘦身与统一调度器、冷启动与零分配优化。
- **M3（已完成）**：Direct Loopback、按 Kind 可选 Read Cache 与 `Invalidate`、54-CRD 基准套件与 5 大门禁全量验收。
- **M4（已完成）**：Phase 2 增量能力（`F2-01`–`F2-04`）与双轴 Code Review 全量修复。
