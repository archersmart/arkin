# Arkin 产品需求文档（PRD）

- **项目名称**：`arkin`（`github.com/archersmart/arkin`）
- **文档状态**：Draft（设计收敛完成，待进入 Phase 1 实现）
- **对标基线**：`github.com/obot-platform/kinm v0.0.0-20260903173654-2231aa14b6a7`
- **首要上游客户**：`archer`（54 个 CRD Kind，桌面端 SQLite WAL 单进程为主，云端 PostgreSQL 单/多副本扩展）
- **关联文档**：[README.md](../README.md) · [GLOSSARY.md](../GLOSSARY.md) · [ADRs](adr/)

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
   - 每次启动对全部表执行 `DROP INDEX` + `CREATE INDEX`、60 次重复建 `compaction` 表、SQLite 试跑必错的 Postgres `information_schema` 查询，且生成 RSA-2048 证书与双版本 OpenAPI；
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
| `pkg/db` | `NewFactory(scheme, dsn, ...Option)`（通过可变参数扩展，不破坏原有 2 参调用）、`Factory.DB` (`*gorm.DB`)、`Factory.SQLDB` (`*sql.DB`)、`Factory.NewDBStrategy(obj)`、`Factory.Close()`、`Factory.Check(req)` 健康检查 |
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
| 连接池策略 | Writer 复用 `Factory.SQLDB`（`MaxOpenConns(1)`, `ConnMaxLifetime(0)`）；文件型 WAL 自动启用独立只读 Reader Pool（4–8 连接）；`:memory:` 退化为单连接（[ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)） | `pgx` 原生连接池 + `BIGINT` 64 位主键 + 独立 `LISTEN/NOTIFY` 连接 |
| Watch 唤醒机制 | 写路径同步推入表级 **Watch Ring Buffer** 扇出，**完全关闭 2s 空闲轮询** | `pg_notify` 携带本进程 `originID` 去自唤醒；异进程变更每表仅做 1 次 `listafter` 注入本地环形缓冲再扇出 + 低频带抖动兜底 |
| 读路径缓存 | 默认直读优化 SQL（100% 兼容外部直连 SQL）；通过 `WithReadCache` 按 Kind 开启强一致 Write-Through **Read Cache**（[ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)） | 默认直读优化 SQL；单副本可选开启 **Read Cache**，多副本默认走 DB 读确保跨实例强一致 |
| 同进程传输 | 通过 `Loopback.WrapTransport` 默认启用 **Direct Loopback**（[ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md)） | 同左，同时外部客户端继续走真实 HTTPS |

### 4.2 核心组件分层

1. **Embedded API Plane (`pkg/server`, `pkg/apigroup`, `pkg/stores`)**：封装 K8s apiserver、ECDSA 高速证书生成、可裁剪 OpenAPI v2 配置与 **Direct Loopback** 传输适配器。
2. **Strategy & Cache Plane (`pkg/strategy`, `pkg/db` 策略层)**：统一管理 **Watch Ring Buffer**（表级内存环形事件缓冲）、可选 **Read Cache**（按 Kind 写穿缓存 + `Invalidate`）、以及缓存后的元数据/GVK/NamespaceScoped 能力。
3. **Storage & SQL Engine (`pkg/db`, `pkg/db/statements`)**：方言感知（SQLite/Postgres）的动态 SQL 构建器、预编译语句缓存、专用单行 `get`、幂等增量迁移器、双池调度器及 `Factory` 级统一 Compaction 调度器。

---

## 5. Phase 1 详细需求（Drop-In 全兼容 + 核心引擎 100× 重构）

### 5.1 P0 正确性与稳定性修复（必须 100% 覆盖回归测试）

| ID | 需求项 | 验收行为 |
| :--- | :--- | :--- |
| **F1-01** | 单调递增的 **Revision Number** 与 **Revision Watermark** | 即使整张表对象被全部删除并压缩清空，下一次 `Create` 的 **Revision Number** 必须严格大于历史 `compaction.id`（不归零）；`compaction.id` 永不回退；Postgres 列升级为 `BIGINT`。 |
| **F1-02** | 修正 `410 Gone` 水位校验 | `Watch`（`after=true`）与历史 `List` 均按 `rev < meta.CompactionID` 判断过期；空结果历史查询必须先拉取 `tablemeta` 再做水位判断。 |
| **F1-03** | 完备流读取错误检查 | `doList` 迭代完成后必须检查 `rows.Err()`，绝不静默返回截断结果集。 |
| **F1-04** | 修复 `FieldSelector` 运算符语义 | 仅将 `=` / `==` 下推为等值 SQL 过滤；`!=` 正确翻译为不等条件（或交由谓词层过滤），不得误返回空集。 |
| **F1-05** | 消除 Watch 死锁与资源泄漏 | `streamWatch` 使用带缓冲通道并在所有发送分支监听 `<-ctx.Done()`；Bookmark 携带合法同类型空对象（附最新 `ResourceVersion`）而非 `nil`；反序列化错误直接终止流并上报而非喂给 `Predicate.Matches`。 |
| **F1-06** | 修复共享连接池与重复注册生命周期 | `Strategy.Destroy()` 仅取消自身上下文与注册项，**不再关闭共享 `Factory.SQLDB`**（改由 `Factory.Close()` 统一释放）；同一 Kind 多次调用 `NewDBStrategy` 幂等复用表级迁移与 Compaction 注册，避免重复 goroutine。 |
| **F1-07** | 修复服务关闭与启动边角缺陷 | `Handler(ctx)` 监听 `ctx.Done()` 与启动失败通道不永久死锁；`Run()` 正常关闭返回 `http.ErrServerClosed` 时不 `Fatalf`；`Listener.Close()` 清理所有 pending debounce 定时器；`Delete` 正确传递 `deletedImmediately`（含 Finalizer 场景）。 |

### 5.2 SQL 存储引擎与索引重构

- **F1-08 复合主索引与窗口对齐**：每张资源表自动创建 `CREATE INDEX IF NOT EXISTS idx_<table>_ns_name_id ON "<table>" (namespace, name, id DESC)`，并将窗口函数 `PARTITION BY` 改为 `(namespace, name)` 以利用索引顺序消除文件排序。
- **F1-09 专用单行 `Get` 路径**：新增 `get.sql`（`WHERE namespace = $1 AND name = $2 ORDER BY id DESC LIMIT 1`），无只读事务、无子查询、无窗口函数、404 无二次 `tablemeta` 查询；写路径复用该路径大幅缩短写锁持有时间。
- **F1-10 动态 SQL 谓词与预编译缓存**：按实际非空过滤条件动态生成 `WHERE` 子句，彻底消除 `OR $N IS NULL` 与 `OR $N = 0`；将 `LIMIT` 改为参数化绑定并缓存每表 `*sql.Stmt`（同时修复 `listiter` 在小 `Limit` + 高选择性过滤下的 N+1 事务风暴，改为自适应批大小）。
- **F1-11 SQLite WAL 读写分离连接池**：落地 [ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)，并支持合理 WAL pragmas（`busy_timeout`、`cache_size`、`temp_store=MEMORY`、`synchronous=NORMAL` 可配，默认安全持久化）。

### 5.3 Watch 扇出与零空闲轮询

- **F1-12 消除 SQLite 空闲轮询风暴**：单进程 SQLite 下关闭 2s 轮询，仅依赖内存广播与可选 Bookmark 定时器驱动。
- **F1-13 表级 Watch Ring Buffer**：每张表维护固定容量（可配，默认如 1024 事件）的内存环形事件缓冲。
  - 单进程写路径提交成功后（**仅 `err == nil` 且确有新 **Revision** 写入时**）直接推送已构造事件并唤醒所有订阅者，N 路订阅实现 **0 DB 查询、0 重复反序列化**；
  - 慢消费者落后超出缓冲容量时透明降级到 DB `listafter` 回补；
  - Postgres 多副本模式下，通过 `NOTIFY` payload 附带 `originID` 消除自唤醒；异进程通知到达后每表仅做 1 次 `listafter` 注入本地环形缓冲并扇出给本进程所有订阅者（DB 放大比 O(N) → O(1)）。

### 5.4 Compaction 瘦身与调度重构

- **F1-14 消除 2× JSON 存储膨胀**：Compaction 时对所有已跨越 **Revision Watermark** 且非最新版本的历史 `created = 1` 行执行 `UPDATE ... SET value = ''`（保留唯一约束所需元数据列，彻底释放历史 JSON 体积，零 schema 变更降低磁盘占用 ~50%）。
- **F1-15 跳过无变化表与统一调度器**：维护每表脏标记/`lastCompactedID`，无写入的表完全跳过 Compaction 与 `UpdateCompactionSQL()` 写事务；将 54 个独立 goroutine 合并为 `Factory` 级统一轮询调度器，批次间短让出避免阻塞 SQLite 写连接；Postgres 支持可选 advisory lock 避免多副本同时压缩同一张表。

### 5.5 冷启动、热路径分配与传输加速

- **F1-16 幂等增量启动迁移**：`compaction` 表仅在 `NewFactory` 创建一次；SQLite 通过 `PRAGMA table_info` / `sqlite_master` 检查列与索引定义，仅在确实变更时执行 DDL（彻底停止每次启动 `DROP INDEX` + `CREATE INDEX`）；SQLite 启动迁移合并进单个事务。
- **F1-17 快速证书与可裁剪 OpenAPI**：默认自签证书改用 **ECDSA P-256**（比 RSA-2048 快 20–50×）；`server.Config` 新增可选 `DisableOpenAPIV2`（默认保持兼容，调用方可一键关闭省 10–30MB 堆与启动 CPU）。
- **F1-18 Direct Loopback 默认加速**：落地 [ADR-0003](adr/0003-direct-loopback-via-wrap-transport.md)，通过 `Loopback.WrapTransport` 实现支持 unary 与 streaming `Watch` 的进程内直连通道，同时保留 `DisableDirectLoopback` 开关。
- **F1-19 可选内存 Read Cache**：落地 [ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)，提供 `WithReadCache(ReadCacheOptions)`（按 Kind 包含/排除、内存上限、写穿更新、历史 RV 自动回源 DB）与 `Factory.Invalidate(kind)` / `Factory.InvalidateAll()`。
- **F1-20 热路径零无效分配**：
  - 缓存 `KINM_TRACE_LEVEL` 到原子变量，在构造 `[]attribute.KeyValue` 与 `gvk.String()` 前检查 `Enabled()`；
  - `db.Strategy` 实现 `NamespaceScoper`，消除过滤 `List`/`Watch` 中逐条 `DeepCopyObject()`；
  - `record.value` 直接扫描为 `[]byte` 消除 `string → []byte` 整文档拷贝；
  - 修复 `doUpdate` 先改 `Generation` 导致无变化去重失效的问题，使无变更 `Update` 不写冗余 **Revision**；
  - `glogrus.Trace` 在非 Trace 且非慢查询/非错误时短路跳过堆栈采样；移除冗余的 `lib/pq` 依赖（统一用 `pgx/v5`）。

---

## 6. Phase 2 增量演进需求（面向 Archer 卸掉自定义 SQL 绕过层）

Phase 2 所有能力均为 **Additive 可选扩展**，不影响 Phase 1 兼容性：

1. **F2-01 声明式投影字段索引（Declarative Projection Field Indexes）**：允许注册 Kind 时声明单列、复合及部分索引（如 `(namespace, workspace_uid, regarding_kind, id DESC) WHERE deleted = 0`），并支持按 **Projection Field** 进行高效排序（`DESC`/`ASC`）与键集游标分页，逐步替代 `archer` 中 `channelreceipts` 与 `resourceevents` 的 22 个手写索引和原生 SQL 读取器。
2. **F2-02 原生 Retention / TTL 与快速 Tombstone 回收**：支持按 Kind 配置最大保留时间、单键保底条数（如 `ResourceEvent` 单对象保底 20 条）或快速物理回收窗口，替代手工 `DELETE FROM` reaper。
3. **F2-03 可选严格 `/status` 隔离策略（Strict Status Isolation）**：通过策略选项启用原生 `/status` 隔离，自动保留既有 `Spec`、`Metadata`、`DeletionTimestamp` 与 `Finalizers` 仅写入 `Status`，替代 `archer` `registry.go` 中 90 行手工类型开关。
4. **F2-04 可观测性指标暴露**：提供轻量 Prometheus/OpenTelemetry 指标（缓存命中率、Watch 扇出率、慢查询、Compaction 回收量、读写池等待耗时），默认零开销关闭。

---

## 7. 量化性能目标与验收门禁（Phase 1）

所有性能基准测试均以 `kinm v0.0.0-20260903173654-2231aa14b6a7` 为 1× 基线，在相同硬件与 **54-CRD Archer 仿真数据集**下通过可复现的 `go test -bench` 与压测套件验收。

| 门禁 | 检验项 | 验收门槛 |
| :--- | :--- | :--- |
| **Gate 1：零破坏兼容** | `archer` 通过 `go.mod` `replace` 零业务代码改动接入 `arkin` | `archer` 现有 SQLite 与 PostgreSQL 测试套件、旧库无损升级测试 **100% 通过** |
| **Gate 2：空闲与 Watch（≥100×）** | 54 Kind 全量挂载 Watch 空闲 60s（SQLite）；单进程 Watch 延迟；10 路同表 Watch 放大 | 空闲后台 SQL 查询 **0 QPS**（基线 ~54 QPS）；Watch P99 **< 1ms**；10 路 Watch DB 查询放大 **1×**（基线 10×） |
| **Gate 3：读路径（50×–200×）** | 单表 10,000 对象 `Get` P99；1,000 对象命名空间 `List` P99 | `Get` P99 提升 **≥30×（默认 SQL 模式）** / **≥150×（Read Cache + Direct Loopback）**；`List` P99 提升 **≥20×（SQL）** / **≥100×（缓存+直连）** |
| **Gate 4：写、启动与存储（5×–20×）** | 54 Kind 冷启动耗时；持续更新表 Compaction 后体积；80/20 混合读写吞吐 | 冷启动耗时降低 **≥80%（≥5×）**；Compaction 后库体积降低 **≥45%**；80/20 混合吞吐提升 **≥10×** |
| **Gate 5：可靠性与零回归** | `-race` 检测、10 分钟稳定性压测、P0 专项回归 | `-race` **0 竞态**；10 分钟压测 **0 goroutine 泄漏**；F1-01 至 F1-07 全部 P0 缺陷具备自动化回归测试 |

---

## 8. 风险与应对

| 风险 | 影响 | 缓解策略 |
| :--- | :--- | :--- |
| 外部直连 SQL 写入与内存 **Read Cache** 产生脏读 | 读取陈旧数据或已删除幽灵对象 | 默认关闭 Read Cache（[ADR-0002](adr/0002-opt-in-read-cache-for-direct-sql-safety.md)）；开启时支持 `ExcludeKinds` 与 `Factory.Invalidate`；文档明确标注直连 SQL 写入表的配置规范 |
| SQLite WAL 双池与测试故障注入交互异常 | 既有故障注入测试（`PRAGMA query_only` / `SQLDB.Close`）行为漂移 | Writer 严格复用 `Factory.SQLDB`（[ADR-0004](adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md)），`:memory:` 自动退化单池，并在 Gate 1 中直接运行 `archer` 故障注入测试验证 |
| **Direct Loopback** 的流式 `Watch` 取消或背压处理不当 | Watch 断开死锁或事件缓冲延迟 | 使用无缓冲/有界 `io.Pipe` + `http.Flusher` + 双向 `ctx.Done()` 传播，并用高并发断连压测覆盖 |
| 老版本 SQLite/Postgres 存量库平滑升级锁表 | 首次升级耗时或阻塞线上请求 | 索引创建使用 `IF NOT EXISTS`；Postgres 大表 `BIGINT` / 索引升级提供安全在线迁移指引与非阻塞选项 |
| 纯 Go SQLite 驱动限制（`glebarez/sqlite` 无 CGO） | 不可引入 `mattn/go-sqlite3` 或重复注册 `modernc.org/sqlite` 驱动 | 严守无 CGO 约束，复用与 `archer` 一致的 `glebarez/sqlite` 驱动版本并在 CI 中验证无驱动注册冲突 |

---

## 9. 里程碑规划

- **M0（当前已完成）**：架构设计收敛、领域词表（`GLOSSARY.md`）、4 篇核心 ADR、产品 `README.md` 与 `docs/PRD.md`。
- **M1（基线与兼容底座）**：导入 `kinm` 基线骨架、建立 54-CRD 基准测试套件（采集基线数据）、完成 F1-01~F1-07 全部 P0 修复并跑通 `archer` Gate 1 零改动兼容验证。
- **M2（存储与 Watch 引擎重构）**：落地索引重构、专用 `get.sql`、动态 SQL、SQLite WAL 读写池、零空闲轮询、表级 Watch Ring Buffer、Postgres 去自唤醒、Compaction 瘦身与统一调度器、冷启动优化与零分配 Tracing。
- **M3（Direct Loopback 与 Read Cache）**：落地 `WrapTransport` 进程内直连、按 Kind 可选 **Read Cache** 与 `Invalidate` API，完成 5 大门禁全量验收并发布 `v0.1.0`。
- **M4（Phase 2 增量能力）**：落地声明式投影字段索引、原生 Retention/TTL、严格 `/status` 隔离与可观测性指标，协同 `archer` 渐进卸掉自定义 SQL 绕过层。
