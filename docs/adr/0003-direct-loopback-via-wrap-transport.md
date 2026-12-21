---
status: accepted
---

[English](0003-direct-loopback-via-wrap-transport.md) | [简体中文](../zh-CN/adr/0003-direct-loopback-via-wrap-transport.md)

# Direct Loopback by Default via `WrapTransport`

`arkin` enables **Direct Loopback** by default on `Server.Loopback` (`*rest.Config`) via `Loopback.WrapTransport`, dispatching same-process requests (including streaming **Watch Stream** responses) directly to the embedded APIServer `http.Handler` without local TCP or TLS overhead, while keeping the real `127.0.0.1` HTTPS listener and `Host`/`BearerToken`/`CAData` intact, and offering `DisableDirectLoopback` to force network loopback.

## Considered Options

- **Set `Loopback.Transport` directly and clear `TLSClientConfig`**: `client-go` forbids setting both `Transport` and `TLSClientConfig`; clearing `CAData` breaks callers that derive kubeconfigs or inspect TLS fields on `Loopback`.
- **Disable Direct Loopback by default and introduce a separate client constructor**: Safe, but prevents zero-code-change adopters (`kclient.NewWithWatch(Loopback)`, `nah.NewRouter(Loopback)`, `rest.HTTPClientFor(Loopback)`) from benefiting out of the box.
- **Enable by default via `WrapTransport` while preserving HTTPS and credentials (chosen)**: `rest.HTTPClientFor` natively invokes `WrapTransport` without conflicting with `TLSClientConfig`, keeping `Loopback.Host`, `BearerToken`, `CAData`, and external `kubectl`/`k9s` access working identically.

## Consequences

- All same-process `kclient`, `nah` informer, and `rest.HTTPClientFor(Loopback)` traffic automatically bypasses loopback TCP/TLS.
- To preserve real HTTP boundary semantics, **Direct Loopback** isolates the server handler's `context.Context` values from caller `context.Value` entries while bridging cancellation and deadlines via `context.AfterFunc`.
- Streaming `Watch` uses `io.Pipe`, `http.Flusher`, and `http.CloseNotifier` with bidirectional cancellation so closing the response body or cancelling the request never deadlocks or leaks goroutines.
- Network/TLS integration tests can set `DisableDirectLoopback: true` to exercise real loopback HTTPS.
