---
status: accepted
---

[English](../../adr/0001-three-layer-compatibility.md) | **简体中文**

# 三层零破坏兼容契约

Arkin 在三个层面保持 100% 兼容：Go 包接口、磁盘与直连 SQL 表契约、Kubernetes 线协议。所有新能力都以增量可选接口提供，确保 `archer` 等上游应用零业务代码改动即可接入。

## 备选方案

- **只保留 K8s 线协议，重写表结构与 Go API**：把当前态与历史拆表很清爽，但会破坏现有 SQLite 数据文件、54 个资源注册代码以及直连 `Factory.SQLDB`/`Factory.DB` 的业务模块（`channelreceipts`、`resourceevents`、`local_credentials`）。
- **保留 Go API 与线协议，但改动底层表结构**：依然会破坏直连 SQL 读取、物理清理、离线凭证恢复和测试固件，迫使上游大规模改造。
- **三层全兼容 + 增量可选演进（已采纳）**：保留 6 个公开包签名、`Factory.DB`/`Factory.SQLDB`、小写表名和核心列语义。通过复合索引、专用 `get` 查询、动态 SQL、压缩清空历史 `value`、Watch 环形缓冲、Direct Loopback 与可选 Read Cache 实现数量级加速。

## 影响

- 上游只需将导入路径切换为 `github.com/archersmart/arkin`，无需修改业务逻辑。既有 SQLite 与 PostgreSQL 库可直接原地升级。
- 表结构变更必须严格向后兼容。禁止删除或重命名既有核心列。
- 修复基线中的明确缺陷（空表 **Revision Number** 归零、Watch 漏报 `410 Gone`、漏检 `rows.Err()`、`!=` 选择器失效）属于缺陷修复，不视为破坏性变更。
