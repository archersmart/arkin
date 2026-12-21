---
status: accepted
---

[English](../../adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md) | [简体中文](0004-sqlite-writer-reuse-and-wal-reader-pool.md)

# SQLite Writer 复用 `Factory.SQLDB` 与文件型 WAL 独立只读连接池

在 SQLite 后端下，`arkin` 固定将对外暴露的 `Factory.SQLDB` 作为唯一的 **Writer 连接池**（`MaxOpenConns(1)`、`ConnMaxLifetime(0)`、`_txlock=immediate`），仅对启用 WAL 模式的文件型数据库额外创建独立的只读 **Reader 连接池**（`mode=ro` / `PRAGMA query_only=ON`，默认 4 连接）；`:memory:` 数据库自动退化为读写共用 `Factory.SQLDB`。

## Considered Options

- **保持单一连接池（`MaxOpenConns(1)`）**：所有并发 `Get`/`List`/`Watch` 读取全部排队等待写事务与后台 Compaction，高并发下读尾延迟恶化严重。
- **为 `arkin` 内部另建私有 Writer 连接池，与 `Factory.SQLDB` 分离**：会破坏 `archer` 现有故障注入测试（测试直接对 `Factory.SQLDB` 执行 `SetMaxOpenConns(1)`、`PRAGMA query_only = ON` 和 `Close()` 来模拟只读或断库），同时在 SQLite 上引入两个连接池竞争写锁的风险。
- **Writer 复用 `Factory.SQLDB` + 文件型 WAL 独立 Reader Pool（已采纳）**：写路径 100% 尊重调用方对 `Factory.SQLDB` 的配置与故障注入；WAL 下并发读走只读池不阻塞于写入或 Compaction；`ConnMaxLifetime(0)` 避免每 3 分钟重建唯一连接导致页缓存清空或内存库丢失。

## Consequences

- `Factory.Close()` 负责同时关闭 Writer 与 Reader 连接池，且 `Strategy.Destroy()` 不得关闭共享连接池（修复原版 `kinm` 单个策略销毁拖垮全部 54 张表的缺陷）。
- 写事务在 SQLite 上采用 `BEGIN IMMEDIATE`（`_txlock=immediate`）配合可配置 WAL pragmas（`busy_timeout`、`cache_size`、`temp_store=MEMORY`、受校验的 `synchronous`），消除并发升级写锁触发的 `SQLITE_BUSY` 立即失败。
- 当调用方需要严格单连接行为时，可通过 `WithDisableReaderPool()` 显式关闭只读池。
