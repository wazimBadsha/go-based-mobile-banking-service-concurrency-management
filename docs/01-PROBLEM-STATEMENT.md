# Mock Hackathon Problem Statement — MobBank Core

> **Context:** Synthesized directly from the official HDFC Bank NextGen Hackathon (Backend Golang) job description (*Mobile Banking app backend APIs, microservices, batch programs, SQL persistence, CI/CD for SIT/UAT/Prod, Docker, Kubernetes*) and invitation focus areas (*high-concurrency microservices, efficient goroutine pipelines, resilient storage, telemetry, automated testing, low tail latency*).

## 1. Business Scenario

You are building the **Mobile Banking Transfer & Batch Settlement Service** for a high-volume retail bank serving millions of mobile banking users. During peak salary days and festive sales, the service experiences sudden bursts of concurrent mobile transfer requests and scheduled bulk merchant payouts, while downstream core banking rails occasionally exhibit slowness or network timeouts.

## 2. Functional Requirements

1. **Idempotent Real-Time Transfers (`POST /api/v1/transfers`)**
   - Accept `from_account_id`, `to_account_id`, `amount_paise` (positive integer minor units), `currency`, and an `Idempotency-Key` header.
   - Retrying with the **same** `Idempotency-Key` and **same** payload must return the original transfer without debiting twice (even under concurrent racing requests hitting PostgreSQL `UNIQUE` constraints).
   - Reusing the **same** `Idempotency-Key` with a **different** payload must return `409 Conflict`.
   - Concurrent debits must never cause a negative balance (zero unauthorized overdrafts) or database deadlocks.
   - Persist an append-only double-entry `ledger_entries` audit trail (`DEBIT` + `CREDIT`, plus `REVERSAL_CREDIT` / `REVERSAL_DEBIT` on confirmed failure) atomically with balance updates.

2. **Account Balance & Transfer Status Queries**
   - `GET /api/v1/accounts/{id}/balance` — Return current balance and version.
   - `GET /api/v1/transfers/{id}` — Return transfer state (`PENDING`, `PROCESSING`, `SUCCEEDED`, `FAILED`, `UNKNOWN_PENDING_RECON`).

3. **Concurrent Batch Processing & Outbox Worker (`POST /api/v1/batches` + `cmd/batchworker`)**
   - Process bulk payout/transfer requests using a **bounded goroutine worker pool** (never spawning unbounded goroutines per request).
   - Drain transactional `outbox_events` safely using `SELECT ... FOR UPDATE SKIP LOCKED` across worker replicas.

4. **Failure Isolation & Automated Reconciliation**
   - Wrap downstream settlement calls in a **circuit breaker** with tight timeout budgets.
   - When a downstream rail times out after potentially committing, mark the transfer `UNKNOWN_PENDING_RECON` (never blindly `FAILED`).
   - Run a background reconciliation worker that queries the authoritative downstream rail and transitions uncertain transfers to their verified final state.

## 3. Non-Functional Requirements & Acceptance Criteria

| Dimension | Target / Acceptance Gate |
| :--- | :--- |
| Concurrency safety | `go test -race ./...` passes with 0 detected data races |
| Financial correctness | 0 duplicate debits under 100 concurrent identical requests; 0 overdrafts; full reversal on confirmed failure |
| Tail latency (local load) | API p95 < 100 ms, p99 < 250 ms under 50 concurrent VUs (`k6`) |
| Observability | Structured JSON logs (`log/slog`) with `X-Request-ID`, `/metrics` (Prometheus), `/healthz`, `/readyz` |
| Cloud & Release Readiness | Multi-stage `Dockerfile`, `compose.yaml`, K8s manifests, SIT -> UAT -> Prod CI/CD |

## 4. Likely Judging Rubric (Panel Evaluation Lens)

- **Correctness & Financial Invariants (30%):** Idempotency, deadlock-free locking, integer minor-unit arithmetic, compensating reversals, no races.
- **Go Idioms & Concurrency Design (25%):** Bounded worker pools, `context` propagation, graceful shutdown, clean interfaces.
- **Resilience & Failure Handling (20%):** Circuit breaker, timeout-as-unknown state, outbox `SKIP LOCKED`, reconciliation loop.
- **Production Readiness & Testing (15%):** Automated concurrency + HTTP tests, Go benchmarks, load test proof, Docker/CI-CD/K8s.
- **Live Demo & Engineering Communication (10%):** Ability to explain trade-offs clearly under panel questioning.
