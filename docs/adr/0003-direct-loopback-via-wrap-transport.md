---
status: accepted
---

**English** | [简体中文](../zh-CN/adr/0003-direct-loopback-via-wrap-transport.md)

# Direct Loopback by Default via `WrapTransport`

Arkin enables **Direct Loopback** by default on `Server.Loopback` through `Loopback.WrapTransport`. Same-process calls, including streaming **Watch Stream** requests, go straight to the embedded API handler without TCP or TLS overhead. The live `127.0.0.1` HTTPS listener and `Host`, `BearerToken`, and `CAData` stay intact. Callers can set `DisableDirectLoopback` to force real network loopback.

## Considered Options

- **Set `Loopback.Transport` directly and clear `TLSClientConfig`**: `client-go` rejects configs that set both fields. Clearing `CAData` breaks callers that build kubeconfigs or inspect TLS settings.
- **Disable Direct Loopback by default and add a new client helper**: Safe, but zero-code adopters (`kclient.NewWithWatch(Loopback)`, `nah.NewRouter(Loopback)`, `rest.HTTPClientFor(Loopback)`) miss the speedup.
- **Enable via `WrapTransport` while keeping HTTPS and credentials (chosen)**: `rest.HTTPClientFor` calls `WrapTransport` natively without touching `TLSClientConfig`. External tools like `kubectl` and `k9s` keep using the real HTTPS port.

## Consequences

- Same-process `kclient`, `nah`, and `rest.HTTPClientFor(Loopback)` traffic skips TCP and TLS automatically.
- **Direct Loopback** isolates server handler context values from caller `context.Value` entries to match real HTTP boundaries. Cancellation and deadlines still propagate via `context.AfterFunc`.
- Streaming Watch uses `io.Pipe`, `http.Flusher`, and `http.CloseNotifier` with bidirectional cancel so closing or cancelling never leaks goroutines.
- Network and TLS tests can set `DisableDirectLoopback: true` to exercise real loopback HTTPS.
