[English](GLOSSARY.md) | **简体中文**

# Arkin 领域词汇表

Arkin 是嵌入式 Kubernetes 风格资源存储引擎与 API 服务。它同时支持桌面端 SQLite 与云端 PostgreSQL，提供高读吞吐、零空闲轮询与强一致保障。

## 规范术语

**Resource（受管资源）**：
按 Group-Version-Kind、Namespace 和 Name 唯一标识的 Kubernetes 风格对象。
_避免使用_：Entity、Item、Record

**Revision（资源版本）**：
记录 **Resource** 单次状态变更的不可变追加条目。每条 **Revision** 都有唯一的 **Revision Number**。
_避免使用_：Row、Snapshot、Version

**Revision Number（版本号）**：
在单个 **Resource** 表中严格递增的序号。客户端用它作为一致读取和 **Watch Stream** 续传的游标。
_避免使用_：ID、Sequence、Version Number

**Revision Watermark（压缩水位）**：
已完成历史压缩的最高 **Revision Number**。早于该水位的历史读取或 **Watch Stream** 都会返回 `410 Gone`。
_避免使用_：Compaction ID、Floor、GC Cursor

**Tombstone（墓碑版本）**：
标记 **Resource** 已删除的终态 **Revision**。它在跨越 **Revision Watermark** 被物理删除前，对活跃 **Watch Stream** 保持可见。
_避免使用_：Delete Marker、Soft-Delete Row

**Watch Stream（变更流）**：
从指定 **Revision Number** 起，向客户端按序推送实时 **Resource** 变更的订阅流。
_避免使用_：Listener、Subscription、Poll Loop

**Projection Field（投影字段）**：
从 **Resource** 提取并随 **Revision** 存盘的可查询属性，用于索引过滤与排序。
_避免使用_：Extra Column、Field Name

**Read Cache（读缓存）**：
单进程模式下维护的 **Resource** 内存当前态视图。经由引擎提交的写入会立即同步更新，保证写后立即可读。
_避免使用_：Informer Cache、Memory Store

**Direct Loopback（进程内直连）**：
跳过本地 TCP 与 TLS 加解密，把同进程请求直接投递到嵌入式 API 处理器的通道。
_避免使用_：In-Memory HTTP、Fake Client
