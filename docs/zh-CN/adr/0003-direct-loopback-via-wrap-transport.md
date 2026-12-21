---
status: accepted
---

[English](../../adr/0003-direct-loopback-via-wrap-transport.md) | **简体中文**

# 通过 `WrapTransport` 默认启用 Direct Loopback

Arkin 默认在 `Server.Loopback` 上通过 `Loopback.WrapTransport` 启用 **Direct Loopback**。同进程请求（包括流式 **Watch Stream**）直接投递给嵌入式 API 处理器，跳过本地 TCP 与 TLS 开销。真实的 `127.0.0.1` HTTPS 监听端口以及 `Host`、`BearerToken`、`CAData` 完整保留。需要走真实网络栈时，可设置 `DisableDirectLoopback`。

## 备选方案

- **直接设置 `Loopback.Transport` 并清空 `TLSClientConfig`**：`client-go` 禁止同时设置这两项。清空 `CAData` 会破坏 kubeconfig 生成和 TLS 校验逻辑。
- **默认关闭直连，另提供新客户端构造函数**：虽然安全，但零代码接入的调用方（`kclient.NewWithWatch(Loopback)`、`nah.NewRouter(Loopback)`、`rest.HTTPClientFor(Loopback)`）无法开箱受益。
- **通过 `WrapTransport` 默认启用并保留 HTTPS 与凭证（已采纳）**：`rest.HTTPClientFor` 原生执行 `WrapTransport` 且不与 `TLSClientConfig` 冲突。外部 `kubectl` 与 `k9s` 继续访问真实 HTTPS 端口。

## 影响

- 同进程内所有 `kclient`、`nah` 与 `rest.HTTPClientFor(Loopback)` 调用自动跳过 TCP 与 TLS。
- 为保持与真实 HTTP 边界一致，**Direct Loopback** 隔离服务端 Handler 与调用方 `context.Value`，同时通过 `context.AfterFunc` 传递取消与超时信号。
- 流式 Watch 使用 `io.Pipe`、`http.Flusher` 与 `http.CloseNotifier` 实现双向取消，关闭或取消时绝不泄漏协程。
- 网络与 TLS 集成测试可设置 `DisableDirectLoopback: true` 切回真实回环 HTTPS。
