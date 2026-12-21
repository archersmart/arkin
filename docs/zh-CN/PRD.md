[English](../PRD.md) | **简体中文**

# Arkin 产品需求文档（PRD）

- **项目名称**：`arkin`（`github.com/archersmart/arkin`）
- **当前状态**：已完成并验证（Phase 1 与 Phase 2 全部落地，Gates 1–5 全部通过）
- **首要上游应用**：`archer`（54 个 CRD Kind，覆盖桌面端 SQLite WAL 与云端 PostgreSQL）
- **关联文档**：[README.zh-CN.md](../../README.zh-CN.md) · [GLOSSARY.zh-CN.md](../../GLOSSARY.zh-CN.md) · [ADRs](adr/)

---

## 1. 背景与问题

`archer` 使用嵌入式 Kubernetes 风格存储引擎管理 54 个 **Resource** 类型（4 个集群级、50 个命名空间级）及 `/status` 子资源。随着高频资源（`ChannelMessage`、`ResourceEvent`、`Session`、`SteeringRequest`、`ExecutionReceipt`）增长，原有基线引擎暴露出五个核心瓶颈：

1. **SQLite 空闲轮询风暴**：单进程 SQLite 没有跨进程监听器。Watch 循环将其误判为断连降级，每 2 秒轮询一次全部 54 张表，空闲时也会在单连接上产生 50–100+ QPS 空转。
2. **全表扫描与读放大**：表上缺少 `(namespace, name, id DESC)` 索引。`list.sql` 中的 `OR $N IS NULL` 与 `OR $N = 0` 使索引失效。单对象 `Get` 复用了带窗口排序的 `List` 事务。同进程调用还要走本地 TCP 和 TLS。
3. **一致性与泄漏缺陷**：
   - 空表压缩后 `MAX(id)` 归零，下一次写入复用 `id = 1`，导致高 **Revision Number** 的 **Watch Stream** 永久失明。
   - Watch 的 `410 Gone` 错误比较了 `meta.ListID < meta.CompactionID` 而非 `rev < meta.CompactionID`。空结果历史 `List` 跳过 `getTableMeta()` 也会漏报 `410 Gone`。
   - `doList` 未检查 `rows.Err()`，中途出错会静默返回截断数据。
   - `FieldSelector` 把 `!=` 下推为 SQL `=`，导致恒返回空集。
   - 无缓冲 Watch 发送缺少 `ctx.Done()` 监听，易导致协程泄漏。`Strategy.Destroy()` 误关闭共享 `Factory.SQLDB`。Bookmark 发送 `Object: nil`。
4. **磁盘膨胀、连接池风险与冷启动慢**：
   - Compaction 永久保留存活对象的初始 `created = 1` 行及其完整 JSON `value`（长期 2× 磁盘占用），并且每 15 分钟对空闲表也写事务。
   - SQLite 在 `MaxOpenConns(1)` 上设置了 `ConnMaxLifetime(3m)`，会周期性清空页缓存并危及 `:memory:` 库。单连接池也让读请求阻塞于写事务。
   - 每次启动都会删建字段索引、执行冗余 DDL、生成 RSA-2048 证书，并无条件构建两套 OpenAPI。
   - Tracing 关闭时每次 DB 调用仍竞争全局 `os.Getenv` 锁并分配属性切片。
5. **业务层绕过沉重**：因缺少声明式字段索引、游标排序、原生 TTL 回收和严格 `/status` 隔离，`archer` 不得不维护 22 个手写 SQL 索引、原生 SQL 读写清理器，以及 90 行 `/status` 类型开关。

---

## 2. 产品目标与非目标

### 2.1 目标

1. **零破坏替换**：在 Go API、磁盘 SQL 表契约和 Kubernetes 线协议三层保持 100% 兼容。
2. **不牺牲持久化的数量级加速**：
   - 空闲与 Watch 效率提升 ≥100×（SQLite 空闲 0 QPS，本地 Watch P99 < 1 ms）。
   - 读路径（`Get` 与 `List`）提升 30×–200×（索引 SQL + Direct Loopback + 可选 Read Cache）。
   - 写吞吐、冷启动与磁盘空间提升 5×–20×（磁盘减少约 50%）。
3. **双后端一等公民**：针对桌面端单进程 SQLite 与云端单/多副本 PostgreSQL 分别做拓扑级优化。
4. **修复全部 P0 缺陷并提供增量扩展**：先稳态替代，再通过 Additive 能力帮业务层卸掉原生 SQL 绕过代码。

### 2.2 非目标

- **不合并控制器框架**：路由、Reconciler、声明式 Apply 和选主继续留在 `nah`。
- **不做跨 Kind 分布式事务**：保持单 **Resource** 的 Kubernetes 原子语义。
- **不内置业务 RBAC 或多租户逻辑**：只保留轻量认证/鉴权扩展点。
- **不靠削弱持久化凑分数**：禁止默认关闭 `synchronous` 或跳过冲突校验。

---

## 3. 三层零破坏兼容契约

详见 [ADR-0001](adr/0001-three-layer-compatibility.md)。

### 3.1 Go 包接口

保持 6 个公开包 100% 兼容：

| 包路径 | 核心契约 |
| :--- | :--- |
| `pkg/db` | `NewFactory(scheme, dsn, ...FactoryOption)`（兼容 2 参调用）、`Factory.DB`、`Factory.SQLDB`、`Factory.NewDBStrategy`、`Factory.Close`、`Factory.Check` |
| `pkg/server` | `DefaultOpts`、`Config`、`New`、`Handler`、`Loopback`（保留 `Host`、`BearerToken`、`CAData`） |
| `pkg/apigroup` | `ForStores` |
| `pkg/stores` | `NewComplete`、`NewStatus` |
| `pkg/strategy` | `CompleteStrategy`、`NewTable`、`NewCreate` 及全部可选校验与生命周期钩子接口 |
| `pkg/types` | `Object`、`ObjectList`、`NamespaceScoper` |

### 3.2 磁盘数据库与直连 SQL 契约

- 既有 SQLite（`glebarez/sqlite`，无 CGO）与 PostgreSQL 数据库可直接原地幂等升级。
- 保留小写 Kind 表名（`channelmessage`、`resourceevent`、`user`、`secret`）和核心列（`id`、`name`、`namespace`、`previous_id`、`uid`、`created`、`deleted`、`value` 及 `FieldNames()`）。
- 保留调用方对 `Factory.SQLDB` 的直接控制能力（兼容 `SetMaxOpenConns(1)`、`PRAGMA query_only = ON` 和 `Close()` 故障注入测试）。

### 3.3 Kubernetes 线协议

- 完整兼容 `client-go`、`controller-runtime`、`nah`、`kubectl` 和 `k9s`。
- 真实 HTTPS 监听（如 `127.0.0.1:<port>`）始终与 **Direct Loopback** 并存。

---

## 4. 架构设计

### 4.1 拓扑自适应模型

| 维度 | 单进程 SQLite（桌面端） | 单/多副本 PostgreSQL（云端） |
| :--- | :--- | :--- |
| 连接池 | Writer 复用 `Factory.SQLDB`（`MaxOpenConns(1)`、`ConnMaxLifetime(0)`、`_txlock=immediate`）。文件型 WAL 启用独立只读池（默认 4 连接）。`:memory:` 共用 `Factory.SQLDB`（[ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)）。 | 原生 `pgx` 连接池、64 位 `BIGINT` 主键与独立 `LISTEN/NOTIFY` 连接。 |
| Watch 唤醒 | 提交写入直接推送到表级 **Watch Ring Buffer**。关闭 2 秒空闲轮询。 | `pg_notify` 携带进程 `originID` 去自唤醒。他副本通知每表只查 1 次 `listafter` 注入环形缓冲，外加带抖动低频兜底。 |
| 读缓存 | 默认关闭确保直连 SQL 安全。通过 `WithReadCache` 与 `Factory.Invalidate` 按需开启（[ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)）。 | 默认关闭。单副本可按需开启。 |
| 本地传输 | 通过 `Loopback.WrapTransport` 默认启用 **Direct Loopback** 并隔离调用方上下文值（[ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md)）。 | 本地调用同样直连。外部客户端走 HTTPS。 |

### 4.2 分层组件

1. **嵌入式 API 层（`pkg/server`、`pkg/apigroup`、`pkg/stores`）**：运行 K8s apiserver，生成 ECDSA P-256 证书，支持 `DisableOpenAPIV2` 与 **Direct Loopback**。
2. **策略与缓存层（`pkg/strategy`、`pkg/db`）**：管理 **Watch Ring Buffer**、可选 **Read Cache**、作用域缓存与严格 `/status` 隔离。
3. **存储与 SQL 引擎（`pkg/db`、`pkg/db/statements`）**：构建方言动态 SQL、缓存预编译语句、运行专用 `get.sql`、执行幂等迁移、调度读写双池以及统一压缩与清理。

---

## 5. Phase 1 需求（零破坏核心引擎）

### 5.1 P0 可靠性修复

| 编号 | 需求项 | 目标行为 |
| :--- | :--- | :--- |
| **F1-01** | 单调递增 **Revision Number** 与 **Revision Watermark** | 空表清空后下一次 `Create` 的版本号严格大于 `compaction.id`。`compaction.id` 永不回退。Postgres 幂等升级 `id`、`previous_id`、`compaction.id` 为 `BIGINT`。 |
| **F1-02** | 准确的 `410 Gone` 校验 | Watch（`after=true`）与历史 `List` 均比较 `rev < meta.CompactionID`。空结果历史查询先取 `tablemeta` 再设 `meta.ListID = rev`。 |
| **F1-03** | 完整行流错误检查 | `doList` 迭代完成后检查 `rows.Err()`，绝不静默返回截断结果。 |
| **F1-04** | 正确的 `FieldSelector` 语义 | 仅把 `=` 和 `==` 下推为等值 SQL。`!=` 翻译为 NULL 安全不等条件。 |
| **F1-05** | 安全的 Watch 流与合法 Bookmark | 使用带缓冲通道并在每次发送时监听 `ctx.Done()`。`ProgressNotify` 或 `AllowWatchBookmarks` 均发送强类型 Bookmark。反序列化报错立即结束流。 |
| **F1-06** | 共享池与策略生命周期 | `Strategy.Destroy()` 绝不关闭共享 `Factory.SQLDB`。`Factory.Close()` 负责释放池。重复调用 `NewDBStrategy` 共享表状态、环形缓冲、Read Cache 与压缩注册。 |
| **F1-07** | 优雅关闭与边界修复 | `Handler(ctx)` 响应取消与启动失败不死锁。`Run()` 正常退出忽略 `http.ErrServerClosed`。`Listener.Close()` 停止防抖定时器。`Delete` 正确传递 `rest.BeforeDelete` 与 Finalizer 状态。 |

### 5.2 SQL 引擎与索引

- **F1-08 复合索引**：新增 `idx_<table>_ns_name_id (namespace, name, id DESC)`，对齐 `PARTITION BY namespace, name ORDER BY id DESC`。
- **F1-09 专用 `Get`**：新增 `get.sql`（`WHERE namespace = $1 AND name = $2 ORDER BY id DESC LIMIT 1`），Go 侧判 `deleted == 0`，免事务、免窗口排序、404 免查 `tablemeta`。
- **F1-10 动态 SQL 与预编译缓存**：省略空 `WHERE` 条件、参数化 `LIMIT`、缓存 `*sql.Stmt`，并在选择性过滤下指数扩大 `listiter` 批次。
- **F1-11 SQLite WAL 双池与 Pragmas**：落地 [ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)，启用 `BEGIN IMMEDIATE` 与 `WithSQLitePragmas`。

### 5.3 Watch 扇出与 Compaction

- **F1-12 消除 SQLite 空闲轮询**：单进程 SQLite 关闭 2 秒轮询。
- **F1-13 表级 Watch Ring Buffer**：仅在提交成功后推入固定容量环形缓冲（默认 1024）实现 O(1) 扇出，慢消费者自动回源 DB。Postgres 附带 `originID` 去自唤醒并做单飞 O(1) 拉取。
- **F1-14 清空历史 JSON 膨胀**：压缩时对已过水位的历史 `created = 1` 行执行 `value = ''`，保留唯一约束同时省 ~50% 空间。
- **F1-15 统一调度器**：空闲表 0 写事务直接跳过。合并为单 `Factory` 轮询调度器，批次间短让出并支持 Postgres advisory lock。

### 5.4 冷启动、传输、缓存与热路径

- **F1-16 幂等启动迁移**：`compaction` 表仅在 `NewFactory` 建一次。查 `PRAGMA table_info`/`sqlite_master` 与 `pg_indexes` 跳过无变化 DDL。SQLite 启动 DDL 包入单事务。
- **F1-17 快速证书与可选 OpenAPI v2**：默认 ECDSA P-256 证书，支持 `Config.DisableOpenAPIV2`。
- **F1-18 Direct Loopback**：落地 [ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md)，隔离调用方上下文值，提供 `DisableDirectLoopback`。
- **F1-19 可选 Read Cache**：落地 [ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)，提供 `WithReadCache`、有界代次并发保护、历史查询直连 DB 与 `Factory.Invalidate`。
- **F1-20 零浪费热路径**：原子缓存追踪级别并加 `Enabled()` 守卫。缓存 `NamespaceScoped()`。`record.value` 直接扫 `[]byte`。修复无变更 `Update` 去重。短路 `glogrus.Trace` 并移除 `lib/pq`。

---

## 6. Phase 2 增量能力

1. **F2-01 声明式投影字段索引与游标查询**：`WithFieldIndexes` 与 `Factory.EnsureFieldIndexes` 支持单列、复合、排序与部分索引（`WHERE deleted = 0`）。`Strategy.QueryByFields` 支持 `AfterRevision`/`AfterValue` 键集分页与 NULL 安全排序。
2. **F2-02 原生 Retention 与墓碑回收**：`WithRetentionPolicy` 支持独立 `MaxAge`、`TombstoneMaxAge` 与按 `KeyField` 的 `MinKeepPerKey` 保底，纳入统一调度器，Postgres 加表锁，清理后重置 Watch 环并失效 Read Cache。
3. **F2-03 严格 `/status` 隔离**：`strategy.WithStrictStatusIsolation` 在 `UpdateStatus` 时保留 `Spec`、元数据、Finalizer 与全部底层可选钩子接口。
4. **F2-04 轻量可观测性**：提供 `WithMetrics`、锁无关 `AtomicMetrics`、`WithSlowQueryThreshold` 与 `NewPrometheusCollector`。

---

## 7. 验收门禁与实测结果

在 54-CRD Archer 仿真数据集上完成实测：

| 门禁 | 验收标准 | 实测结果 |
| :--- | :--- | :--- |
| **Gate 1：零改动兼容** | `archer` 零业务改动接入，现有测试 100% 通过 | **PASS** — `archer` `./pkg/storage/...` 与 `./pkg/controller/...` 全绿 |
| **Gate 2：空闲与 Watch** | SQLite 空闲 0 QPS，Watch P99 < 1 ms，10 路放大 1× | **PASS** — 空闲 0 QPS，P99 **16.75 µs**（策略）/ **245.3 µs**（API），1× 扇出 |
| **Gate 3：读路径** | 10K `Get` ≥30× SQL / ≥150× 缓存，1K `List` ≥20× / ≥100× | **PASS** — 10K `Get` **14.9 µs**（SQL）/ **178.2 ns**（缓存）/ **57.3 µs**（API），1K `List` **211 µs**（缓存） |
| **Gate 4：写、启动与存储** | 冷启动降 ≥80%，压缩省 ≥45%，80/20 混合 ≥10× | **PASS** — 冷启动 **103.3 ms**，压缩减少 **50.0%**，混合 **40.9k ops/s** |
| **Gate 5：可靠性** | 0 竞态，0 协程泄漏，P0 回归全覆盖 | **PASS** — 9/9 包 `-race` 全绿，压测协程增量 `+2` |

---

## 8. 风险与应对

| 风险 | 影响 | 缓解策略 |
| :--- | :--- | :--- |
| 外部直连 SQL 写入与 **Read Cache** 冲突 | 读取陈旧或已删除对象 | 默认关闭缓存（[ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)），提供 `ExcludeKinds` 与 `Factory.Invalidate`。 |
| SQLite 双池影响故障注入测试 | `PRAGMA query_only` 或 `Close` 行为偏移 | Writer 复用 `Factory.SQLDB`（[ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)），已通过 Gate 1 验证。 |
| **Direct Loopback** 上下文泄漏或管道死锁 | 调用方锁状态越界或协程挂起 | 服务端使用独立 `context.Background()` + `context.AfterFunc` 桥接取消，配合 `io.Pipe` 双向关闭。 |
| 纯 Go SQLite 驱动约束（`glebarez/sqlite`） | 不可引入 CGO 或重复注册 `modernc.org/sqlite` | 复用与 `archer` 一致的无 CGO 驱动栈，已通过 Gate 1 验证。 |

---

## 9. 里程碑

- **M0（已完成）**：架构对齐、双语词汇表、4 组 ADR、双语 `README` 与 `PRD`。
- **M1（已完成）**：基线底座、P0 修复（`F1-01`–`F1-07`）与 Gate 1 兼容验证。
- **M2（已完成）**：索引动态 SQL、SQLite WAL 双池与 `BEGIN IMMEDIATE`、零空闲轮询、Watch Ring Buffer、Postgres `originID` 去重、统一压缩瘦身与快速启动。
- **M3（已完成）**：Direct Loopback、可选 Read Cache 与 `Invalidate`、54-CRD 基准套件与 Gates 1–5 验证。
- **M4（已完成）**：Phase 2 增量能力（`F2-01`–`F2-04`）与双轴代码评审修复。
