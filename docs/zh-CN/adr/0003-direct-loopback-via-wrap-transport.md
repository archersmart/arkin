---
status: accepted
---

[English](../../adr/0003-direct-loopback-via-wrap-transport.md) | [简体中文](0003-direct-loopback-via-wrap-transport.md)

# 通过 `WrapTransport` 默认启用进程内直连（Direct Loopback via `WrapTransport`）

`arkin` 默认通过设置 `Loopback.WrapTransport` 将同进程内基于 `Loopback *rest.Config` 发起的请求（含流式 **Watch Stream**）直接投递到嵌入式 APIServer 的 `http.Handler`，跳过本地 TCP 套接字与 TLS 加解密，同时完整保留 `127.0.0.1` 真实 HTTPS 监听端口以及 `Loopback` 上的 `Host`、`BearerToken`、`CAData` 字段，并提供 `DisableDirectLoopback` 开关按需切回网络栈。

## Considered Options

- **直接设置 `Loopback.Transport` 并清空 `TLSClientConfig`**：`client-go` 禁止同时设置 `Transport` 与 `TLSClientConfig`；清空 `CAData` 等凭证会破坏从 `Loopback` 派生 kubeconfig 或读取 TLS 配置的调用方。
- **默认关闭进程内直连，仅暴露新客户端构造函数**：虽然安全，但无法让零业务改动接入的 `archer`（`kclient.NewWithWatch(Loopback)`、`nah.NewRouter(Loopback)`、`rest.HTTPClientFor(Loopback)`）开箱即享零 TCP/TLS 往返收益。
- **使用 `WrapTransport` 默认启用 + 保留完整 HTTPS 与凭证（已采纳）**：`rest.HTTPClientFor` 原生调用 `WrapTransport` 且不与 `TLSClientConfig` 冲突；调用方读取 `Loopback.Host`、`BearerToken` 和用外部 `k9s`/`kubectl` 访问真实 HTTPS 端口均不受影响。

## Consequences

- 同进程内所有 `kclient`、`nah` informer 与原生 `rest.HTTPClientFor(Loopback)` 调用均自动获得进程内直连加速。
- 为保持与真实网络 HTTP 边界一致，**Direct Loopback** 严格隔离调用方 `context.Value` 不泄漏至服务端 Handler，同时通过 `context.AfterFunc` 即时桥接取消与超时信号。
- 流式 `Watch` 通过 `io.Pipe`、`http.Flusher` 与 `http.CloseNotifier` 实现双向取消传播，避免响应缓冲导致事件延迟或关闭死锁。
- 面向真实网络栈/TLS 证书校验的集成测试可通过 `DisableDirectLoopback: true` 显式走回真实回环 HTTPS。
