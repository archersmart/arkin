---
status: accepted
---

[English](../../adr/0002-opt-in-read-cache-for-direct-sql-safety.md) | **简体中文**

# 默认安全直读与按需开启 Read Cache

Arkin 默认关闭跨请求内存 **Read Cache**。`Get` 与 `List` 默认直读索引优化后的 SQL 引擎，同时默认开启零脏读风险的 **Watch Stream** 环形缓冲扇出。调用方可通过 `WithReadCache` 按 Kind 开启缓存，并用 `Factory.Invalidate` 主动失效。

## 备选方案

- **在 SQLite 下默认全表开启 Read Cache**：所有读请求立刻变快，但上游生产代码与测试会直接通过 `Factory.SQLDB` 执行 `UPDATE` 和 `DELETE`。绕过引擎的写入会导致缓存返回陈旧数据或已删除对象。
- **用 SQLite 触发器或钩子自动拦截外部写入**：纯 Go SQLite 驱动（`glebarez/sqlite`）下维护触发器会侵入表结构，拉慢写入并增加排障成本，且无法覆盖所有跨连接场景。
- **默认安全直读 + 按 Kind 可选 Read Cache（已采纳）**：零代码接入即可获得索引 SQL、专用 `get`、零空闲轮询、WAL 读池、Direct Loopback 与 Watch 扇出，绝无脏读。调用方只需 1 行配置开启 `WithReadCache` 并排除直连 SQL 写入的表（或在写入后调 `Invalidate`），即可解锁亚微秒热读。

## 影响

- 零业务改动接入不会因为外部直连 SQL 产生缓存一致性问题。
- **Read Cache** 仅适用于单进程或写入受控拓扑。指定 **Revision Number** 的历史 `List` 查询始终绕过缓存直查存储，保证历史视图与 `410 Gone` 语义准确。
