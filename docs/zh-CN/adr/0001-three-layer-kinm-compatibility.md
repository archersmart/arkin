---
status: accepted
---

[English](../../adr/0001-three-layer-kinm-compatibility.md) | [简体中文](0001-three-layer-kinm-compatibility.md)

# 三层零破坏兼容契约（Three-Layer `kinm` Compatibility）

`arkin` 将在 Go 包接口、磁盘数据库与直连 SQL 表契约、以及 Kubernetes 线协议三个层面保持与 `kinm`（基线 `2231aa14b6a7`）100% 兼容，所有新能力均以增量可选（Additive）接口提供，以便 `archer` 在零业务代码改动的前提下完成平滑替换。

## Considered Options

- **仅保留 K8s 线协议，重写全新表结构与 Go API**：能彻底摆脱追加历史表的历史包袱（例如拆分为当前态表与变更日志表），但会直接破坏 `archer` 现有 54 个 Kind 的接入代码、已落盘用户 SQLite 数据文件以及 `channelreceipts`、`resourceevents`、`local_credentials` 等直连 `Factory.SQLDB`/`Factory.DB` 的查询与迁移逻辑。
- **保留 Go API 与 K8s 协议，但改造底层表结构**：仍会破坏 `archer` 的直连 SQL 读取、物理清理、离线凭证恢复与单测固件，需要同步大规模改造上游产品。
- **三层全兼容 + 增量能力演进（已采纳）**：保留 6 个公开包签名、`Factory.DB`/`Factory.SQLDB` 暴露、小写 Kind 表名与核心列语义，通过新增索引、专用 `get` 路径、动态 SQL、清空历史 `created=1` 行 `value`、Watch 环形缓冲、Direct Loopback 及可选 Read Cache 在不破坏契约的前提下实现数量级性能跃升。

## Consequences

- `archer` 仅需切换 6 个 `kinm` 包导入路径至 `github.com/archersmart/arkin`（零业务代码修改），即可全量通过现有 SQLite/Postgres 测试与老库无损升级。
- 表结构变更仅允许严格向后兼容的增量调整（如新增索引、Postgres 主键升 `BIGINT`、清空已过期非最新行的 `value`），不得删除或重命名既有核心列。
- 原版 `kinm` 的明确缺陷（空表 **Revision Number** 归零、Watch 漏报 `410 Gone`、漏检 `rows.Err()`、`!=` 选择器失效）按 Bug 修复处理，不视为破坏性变更。
