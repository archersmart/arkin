# Arkin — Agent Guide

## 1. Overview and Map

- **What this repo does**: Embedded Kubernetes-style resource storage engine and API plane (`github.com/archersmart/arkin`), evolved from `kinm` with zero breaking changes for `archer` (54+ CRDs across desktop SQLite WAL and cloud PostgreSQL).
- **Stack**: Go 1.26.4, `k8s.io/apiserver` v0.36.2, `gorm.io/gorm`, `glebarez/sqlite` (pure-Go, no CGO), `jackc/pgx/v5`.
- **Key directories**:
  - `pkg/db/`: Storage factory, SQLite WAL writer/reader pools, dynamic indexed SQL engine (`pkg/db/statements/`), per-table Watch Ring Buffer, unified compactor/retention scheduler, opt-in Read Cache, declarative field indexes, and metrics.
  - `pkg/server/`: Embedded K8s APIServer lifecycle, ECDSA P-256 self-signed cert generation, and **Direct Loopback** (`WrapTransport`).
  - `pkg/strategy/`, `pkg/stores/`, `pkg/apigroup/`, `pkg/types/`: Public `kinm`-compatible REST storage, adapter, and strict `/status` isolation boundaries.
  - `pkg/bench/`: 54-CRD Archer-profile benchmark and Gate 2–5 verification suite.
  - `docs/`: English-default `PRD.md`, `adr/` (ADRs), `agents/` (skill configs), and `zh-CN/` Simplified Chinese mirrors.

## 2. Verification Commands

```bash
# Required before handoff
go build ./...
go vet ./...
go test -race -count=1 ./...

# Optional / scoped checks
# go test -race -count=1 ./pkg/db/...                                    # targeted fast loop
# go test -bench=. -benchmem -benchtime=200ms ./pkg/bench/...            # 54-CRD benchmarks
# KINM_TEST_DB=postgres go test -race -count=1 ./pkg/db/...              # Postgres integration
```

## 3. Invariants and Guardrails

- **Three-layer `kinm` compatibility (ADR-0001)**: Never break exported signatures across the 6 public packages (`pkg/db`, `pkg/server`, `pkg/apigroup`, `pkg/stores`, `pkg/strategy`, `pkg/types`), existing SQLite/Postgres table/column contracts (`id`, `name`, `namespace`, `previous_id`, `uid`, `created`, `deleted`, `value`, `FieldNames()`), or Kubernetes wire compatibility. All new capabilities must be additive.
- **Direct-SQL safety (ADR-0002)**: Keep **Read Cache** disabled by default; historical `List` queries (`rev > 0`) must always bypass Read Cache to storage for exact point-in-time and `410 Gone` semantics.
- **Direct Loopback boundary (ADR-0003)**: Preserve `Loopback.Host`, `BearerToken`, `CAData`, and the live `127.0.0.1` HTTPS listener; isolate caller `context.Value` entries from server handlers while bridging cancellation/deadlines.
- **SQLite pool & pure-Go driver contract (ADR-0004)**: `Factory.SQLDB` must remain the sole SQLite Writer pool (`MaxOpenConns(1)`, `ConnMaxLifetime(0)`, `_txlock=immediate`); never introduce CGO SQLite drivers (`mattn/go-sqlite3`) or duplicate `modernc.org/sqlite` driver registration; never close shared `Factory.SQLDB` from `Strategy.Destroy()`.
- **No greenwashing or leaks**: Never weaken assertions, skip failing tests, disable SQLite durability (`synchronous=OFF`), or commit secrets/credentials.

## 4. Local Conventions and Known Pitfalls

- **Code & docs language**: Write code, comments, tests, and commits in English. Keep root/default docs (`README.md`, `GLOSSARY.md`, `docs/PRD.md`, `docs/adr/`) in English and sync `README.zh-CN.md`, `GLOSSARY.zh-CN.md`, `docs/zh-CN/` when public docs change.
- **Domain vocabulary**: Follow `GLOSSARY.md` (`Resource`, `Revision`, `Revision Number`, `Revision Watermark`, `Tombstone`, `Watch Stream`, `Projection Field`, `Read Cache`, `Direct Loopback`) for new public APIs, tests, and logs.
- **Known pitfalls**:
  - `pkg/db/statements/get.sql` must NEVER filter `deleted = 0` in SQL `WHERE` (that resurrects prior revisions of deleted resources); check `deleted == 0` in Go on the highest-`id` row.
  - Compaction must never let `Revision Number` or `compaction.id` regress when a table empties (`MAX`/`GREATEST` with `compaction.id`).
  - `Direct Loopback` must never pass `req.Context()` directly into `handler.ServeHTTP` (leaks caller locks/values across the HTTP boundary).
  - Bounded `ReadCache` miss population must check cache generation under lock before inserting to prevent overwriting concurrent writes or resurrecting deletes.

## 5. Working Agreement (tea-stack)

1. Keep workflow proportional to risk: move directly on small clear edits; run `write-plan` before multi-file (3+ files), public API, or schema changes; use `debug` for bugs or flaky tests.
2. Run all required Section 2 verification commands before handoff and cite exact `path:line` or command output for claims; report any check that could not run.
3. Run `review-code` and `feature-ready` in a fresh session or independent `code-reviewer` sub-agent—same-context self-review never counts as `Pass` or `Ready`.
4. Confirm with the human before irreversible operations, public API/schema contract changes, or unauthorized `git commit`/`git push`.

## Agent skills

### Issue tracker

Issues and specs are tracked in GitHub Issues for `archersmart/arkin` via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context layout (`GLOSSARY.md` and `docs/adr/` at the repo root). See `docs/agents/domain.md`.
