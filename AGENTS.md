# Arkin — Agent Guide

## 1. Overview and Map

- **What this repo does**: Embedded Kubernetes-style resource storage engine and API server (`github.com/archersmart/arkin`). Built for desktop SQLite WAL and cloud PostgreSQL with dozens of CRDs.
- **Stack**: Go 1.26.4, `k8s.io/apiserver` v0.36.2, `gorm.io/gorm`, `glebarez/sqlite` (pure-Go, no CGO), `jackc/pgx/v5`.
- **Key directories**:
  - `pkg/db/`: Storage factory, SQLite WAL writer/reader pools, dynamic SQL engine (`pkg/db/statements/`), per-table Watch Ring Buffer, unified compactor and retention scheduler, opt-in Read Cache, declarative field indexes, and metrics.
  - `pkg/server/`: Embedded K8s APIServer lifecycle, ECDSA P-256 self-signed certificates, and **Direct Loopback** (`WrapTransport`).
  - `pkg/strategy/`, `pkg/stores/`, `pkg/apigroup/`, `pkg/types/`: Public REST storage, adapter, and strict `/status` isolation boundaries.
  - `pkg/bench/`: 54-CRD benchmark and Gate 2–5 verification suite.
  - `docs/`: English-default `PRD.md`, `adr/` (ADRs), `agents/` (skill configs), and `zh-CN/` Simplified Chinese mirrors.

## 2. Verification Commands

```bash
# Required before handoff
make fmt-check
make build
make validate
make test

# Optional / scoped checks
# go test -race -count=1 ./pkg/db/...                                    # fast targeted loop
# make bench                                                             # 54-CRD benchmarks
# make test-postgres                                                     # requires local Postgres
```

## 3. Invariants and Guardrails

- **Three-layer compatibility (ADR-0001)**: Never break exported signatures in the 6 public packages (`pkg/db`, `pkg/server`, `pkg/apigroup`, `pkg/stores`, `pkg/strategy`, `pkg/types`). Keep existing SQLite/Postgres table and column contracts (`id`, `name`, `namespace`, `previous_id`, `uid`, `created`, `deleted`, `value`, `FieldNames()`) and Kubernetes wire behavior intact. Make all new features additive.
- **Direct-SQL safety (ADR-0002)**: Keep **Read Cache** disabled by default. Historical `List` queries (`rev > 0`) must always bypass Read Cache and read from storage.
- **Direct Loopback boundary (ADR-0003)**: Keep `Loopback.Host`, `BearerToken`, `CAData`, and the live `127.0.0.1` HTTPS listener intact. Isolate caller `context.Value` entries from server handlers while bridging cancellation and deadlines.
- **SQLite pool and pure-Go driver contract (ADR-0004)**: Keep `Factory.SQLDB` as the sole SQLite Writer pool (`MaxOpenConns(1)`, `ConnMaxLifetime(0)`, `_txlock=immediate`). Never add CGO SQLite drivers (`mattn/go-sqlite3`) or duplicate `modernc.org/sqlite` registration. Never close shared `Factory.SQLDB` in `Strategy.Destroy()`.
- **No greenwashing or leaks**: Never weaken assertions, skip failing tests, disable SQLite durability (`synchronous=OFF`), or commit secrets.

## 4. Local Conventions and Known Pitfalls

- **Code and docs language**: Write code, comments, tests, and commits in English. Keep root and `docs/` files in English by default, and sync `README.zh-CN.md`, `GLOSSARY.zh-CN.md`, and `docs/zh-CN/` when public docs change.
- **Domain vocabulary**: Follow `GLOSSARY.md` (`Resource`, `Revision`, `Revision Number`, `Revision Watermark`, `Tombstone`, `Watch Stream`, `Projection Field`, `Read Cache`, `Direct Loopback`) in new public APIs, tests, and logs.
- **Known pitfalls**:
  - Never filter `deleted = 0` in `pkg/db/statements/get.sql` `WHERE`. That resurrects older revisions of deleted resources. Check `deleted == 0` in Go on the highest-`id` row.
  - Never let `Revision Number` or `compaction.id` drop when a table empties. Always take `MAX`/`GREATEST` with `compaction.id`.
  - Never pass `req.Context()` directly into `handler.ServeHTTP` inside `Direct Loopback`. That leaks caller locks and values across the HTTP boundary.
  - Always check the cache generation under lock before filling bounded `ReadCache` misses. That prevents overwriting concurrent writes or resurrecting deletes.

## 5. Working Agreement (tea-stack)

1. Match process weight to risk. Move fast on small clear edits. Run `write-plan` before multi-file (3+ files), public API, or schema changes. Use `debug` for bugs or flaky tests.
2. Run all required Section 2 verification commands before handoff. Cite exact `path:line` or command output for claims. Report any check that could not run.
3. Run `review-code` and `feature-ready` in a fresh session or independent `code-reviewer` sub-agent. Same-context self-review never counts as `Pass` or `Ready`.
4. Ask before irreversible actions, public API or schema breaks, or unauthorized `git commit`/`git push`.

## Agent skills

### Issue tracker

Issues and specs live in GitHub Issues for `archersmart/arkin` via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout (`GLOSSARY.md` and `docs/adr/` at the repo root). See `docs/agents/domain.md`.
