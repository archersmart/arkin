[English](GLOSSARY.md) | [简体中文](GLOSSARY.zh-CN.md)

# Arkin 领域词汇表

Arkin 是面向本地桌面端与云端部署的嵌入式 Kubernetes 风格资源存储与 API 控制面。它在完整保留与 `kinm` 线协议、数据表契约及 Go 包接口兼容的前提下，为读吞吐、Watch 效率、启动速度与系统可靠性提供数量级提升。

## 规范术语

**Resource（受管资源）**：
按 Group-Version-Kind、Namespace 与 Name 唯一标识的 Kubernetes 风格领域对象。
_避免使用_：Entity、Item、Record

**Revision（资源版本）**：
表示 **Resource** 单次状态变更的不可变追加条目，并被分配单调递增的 **Revision Number**。
_避免使用_：Row、Snapshot、Version

**Revision Number（版本号）**：
在单个 **Resource** 集合内对每条 **Revision** 严格定序的单调递增标识，同时作为一致性读取与 **Watch Stream** 续传游标。
_避免使用_：ID、Sequence、Version Number

**Revision Watermark（压缩水位）**：
已完成历史压缩回收的最高 **Revision Number** 界线；任何早于该界线的历史查询或 **Watch Stream** 订阅都必须返回 `410 Gone`。
_避免使用_：Compaction ID、Floor、GC Cursor

**Tombstone（墓碑版本）**：
记录 **Resource** 已被删除这一终态事实的 **Revision**；在跨越 **Revision Watermark** 被物理清除前，仍对活跃 **Watch Stream** 消费者可见。
_避免使用_：Delete Marker、Soft-Delete Row

**Watch Stream（变更流）**：
从指定 **Revision Number** 起，向消费者按序投递实时 **Resource** 变更事件的订阅通道。
_避免使用_：Listener、Subscription、Poll Loop

**Projection Field（投影字段）**：
从 **Resource** 中提取并随 **Revision** 持久化到存储层、用于索引过滤与排序的可查询属性。
_避免使用_：Extra Column、Field Name

**Read Cache（读缓存）**：
在单进程拓扑下维护的 **Resource** 内存当前态视图，对经由引擎写入的变更提供写穿（Write-Through）强一致保证。
_避免使用_：Informer Cache、Memory Store

**Direct Loopback（进程内直连）**：
跳过本地 TCP 套接字与 TLS 加解密、将同进程请求直接投递到嵌入式 API 处理器的传输通道。
_避免使用_：In-Memory HTTP、Fake Client
