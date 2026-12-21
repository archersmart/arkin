---
status: accepted
---

[English](../../adr/0004-sqlite-writer-reuse-and-wal-reader-pool.md) | **简体中文**

# SQLite Writer 复用 `Factory.SQLDB` 与 WAL 独立只读池

在 SQLite 下，Arkin 固定将 `Factory.SQLDB` 作为唯一 Writer 连接池（`MaxOpenConns(1)`、`ConnMaxLifetime(0)`、`_txlock=immediate`）。对于文件型 WAL 数据库，Arkin 自动开启独立的只读 Reader 连接池（`mode=ro`、`PRAGMA query_only=ON`，默认 4 连接）。内存库（`:memory:`）自动退化为共享 `Factory.SQLDB`。

## 备选方案

- **只保留单一连接池（`MaxOpenConns(1)`）**：所有并发 `Get`、`List` 和 `Watch` 读取都要等待写事务与后台压缩，高并发下读尾延迟严重恶化。
- **内部另建独立 Writer 连接池**：上游故障注入测试会直接对 `Factory.SQLDB` 执行 `SetMaxOpenConns(1)`、`PRAGMA query_only = ON` 和 `Close()`。私有写池会破坏这些测试，并增加写锁争抢。
- **Writer 复用 `Factory.SQLDB` + 文件型 WAL 独立 Reader 池（已采纳）**：写路径完全遵守调用方对 `Factory.SQLDB` 的设置与故障注入。WAL 下并发读不再被写或压缩阻塞。`ConnMaxLifetime(0)` 避免连接重建清空页缓存或销毁内存库。

## 影响

- `Factory.Close()` 统一关闭 Writer 与 Reader 连接池。`Strategy.Destroy()` 绝不关闭共享池。
- SQLite 写事务使用 `BEGIN IMMEDIATE`（`_txlock=immediate`）配合可配置 WAL pragmas（`busy_timeout`、`cache_size`、`temp_store=MEMORY`、受校验的 `synchronous`），消除锁升级导致的 `SQLITE_BUSY` 报错。
- 需要严格单连接行为时，可传入 `WithDisableReaderPool()` 关闭只读池。
