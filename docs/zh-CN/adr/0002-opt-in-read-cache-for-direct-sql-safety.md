---
status: accepted
---

[English](../../adr/0002-opt-in-read-cache-for-direct-sql-safety.md) | [简体中文](0002-opt-in-read-cache-for-direct-sql-safety.md)

# 默认安全直读与增量开启 Read Cache（Opt-In Read Cache for Direct-SQL Safety）

`arkin` 在默认配置下不开启跨请求的内存 **Read Cache**（`Get`/`List` 直接走优化后的索引 SQL，仅默认启用无脏读风险的 **Watch Stream** 内存环形缓冲扇出），而是提供显式可选的 `WithReadCache` 策略（支持按 Kind 排除或白名单，并提供 `Factory.Invalidate` 主动失效钩子）。

## Considered Options

- **单进程 SQLite 默认对全部 Kind 开启内存 Read Cache**：开箱即可把所有 `Get`/`List` 压至微秒级，但 `archer` 生产路径（`channelreceipts` 原地 gzip 归档与物理清理、`resourceevents` 物理清理）及多个单元测试会直接通过 `Factory.SQLDB` 执行 `UPDATE`/`DELETE`，绕过 `arkin` 写路径，必然导致内存缓存返回脏数据或已删除的幽灵对象。
- **通过 SQLite Trigger / Hook 自动拦截外部 SQL 写入并失效缓存**：纯 Go 驱动（`glebarez/sqlite` / `modernc.org/sqlite`）下维护表级触发器或 SQL 代理层会侵入原表 DDL、增加写路径延迟与排障复杂度，且无法覆盖所有跨连接与测试篡改模式。
- **默认零脏读直读 + 增量按 Kind 开启 Read Cache（已采纳）**：Day-1 零业务改动接入即可获得索引重构、专用 `get`、零空闲轮询、WAL 读池、Direct Loopback 和 Watch 扇出等安全红利；接入方只需 1 行配置排除直连 SQL 写入的表（或在直连写后调用 `Invalidate`），即可为其余 50+ 个 Kind 释放 100×–200× 的内存读吞吐。

## Consequences

- 零业务改动替换 `kinm` 时绝对不会因为外部直连 SQL 产生缓存一致性 Bug。
- 开启 **Read Cache** 仅适用于单进程拓扑或明确受控的写入路径；历史精确版本查询（指定 **Revision Number** 的 `List`）始终回源存储层，确保版本视图与 `410 Gone` 语义严格正确。
