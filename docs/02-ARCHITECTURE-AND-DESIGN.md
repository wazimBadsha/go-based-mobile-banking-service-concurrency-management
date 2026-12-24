# Architecture & System Design — MobBank Core

## 1. Hexagonal Modular Monolith

Instead of splitting into premature microservices with Kafka and Redis (which burns hackathon time and adds operational fragility), `MobBank Core` uses a **clean modular monolith** with two thin binaries (`cmd/api` and `cmd/batchworker`) sharing domain, service, and adapter packages:

- `internal/domain`: Pure business types, state machine constants, sentinel errors. Zero external imports.
- `internal/ports`: `Store` and `BankingRail` interfaces defining strict hexagonal boundaries.
- `internal/service`: Core orchestration (`TransferService`, `BatchService`) decoupled from HTTP and SQL.
- `internal/resilience`: Reusable `CircuitBreaker` and generic `ExecuteBatch[T, R]` bounded worker pool.
- `internal/adapters`: Swappable `postgres` (`pgx/v5`), `memory` (offline/test), and `downstream` (`MockRail`) implementations.
- `internal/transport/http`: Go 1.22 `net/http` `ServeMux` with `X-Request-ID`, 1 MiB body limit, panic recovery, structured logging, and HTTP status mapping.

## 2. Key Banking Invariants

### A. Monetary Precision
All amounts are stored as `int64` in **paise** (`amount_paise`, where ₹1.00 = 100 paise). Floating-point types (`float64`) are never used for balances or transfers.

### B. Deadlock-Free Concurrency Control (PostgreSQL)
When Account A transfers to Account B at the exact same millisecond Account B transfers to Account A, naive `SELECT ... FOR UPDATE` causes an AB-BA deadlock. Both `CreateTransferTx` and failure reversal in `UpdateTransferStatus` always sort `(from_account_id, to_account_id)` lexicographically and execute:

```sql
SELECT id, balance_paise FROM accounts
WHERE id IN ($1, $2)
ORDER BY id ASC
FOR UPDATE;
```

### C. Concurrent Idempotency Under PostgreSQL `READ COMMITTED`
When 100 identical requests arrive simultaneously with the same `Idempotency-Key`, multiple transactions may pass the initial `SELECT` before any commits. `postgres/store.go` explicitly catches PostgreSQL SQLSTATE `23505` (`UNIQUE` violation on `transfers.idempotency_key`), rolls back the losing transaction, reads the winning committed row, verifies `request_hash`, and returns a clean `200 OK` replay (or `409 Conflict` on payload mismatch).

### D. Transaction State Machine, Reversals & Outbox

```text
PENDING ──► PROCESSING ──► SUCCEEDED
                │
                ├──► FAILED (confirmed rejection / circuit open -> atomic balance reversal + REVERSAL ledger rows)
                │
                └──► UNKNOWN_PENDING_RECON (downstream timeout)
                            │
                            ▼ (reconciliation worker queries authoritative rail)
                     SUCCEEDED or FAILED
```

Outbox events inserted atomically in `CreateTransferTx` are drained by `cmd/batchworker` using `SELECT ... FOR UPDATE SKIP LOCKED`, allowing safe horizontal scaling of worker replicas.

## 3. Architecture Decision Records (ADRs)

| ADR | Decision | Trade-off & Rationale |
| :--- | :--- | :--- |
| ADR-01 | PostgreSQL as source of truth + transactional outbox (`SKIP LOCKED`) | Eliminates dual-write inconsistency between DB and broker; zero Kafka overhead during hackathon. |
| ADR-02 | Go 1.22 standard `net/http` router | Zero third-party routing dependency, fast compilation offline, familiar to every Go reviewer. |
| ADR-03 | Dual `memory` + `postgres` adapters | Guarantees instant `go test -race ./...` and live demo fallback even if Docker/Postgres has issues on venue laptop. |
| ADR-04 | Bounded worker pool (`ExecuteBatch`) | Caps memory and DB connection pressure during bulk batch bursts; prevents goroutine explosion. |
