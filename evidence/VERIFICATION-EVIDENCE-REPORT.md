# MobBank Core — Production Verification & Execution Evidence Report

**Verified Date (UTC):** 2026-12-24  
**Go Toolchain:** `go1.22.10 linux/amd64`  
**Database Verified:** PostgreSQL 16.4 (`pgx/v5`, live `COPY` ingestion + ACID transactions + `FOR UPDATE SKIP LOCKED`)  
**Browser E2E Framework:** Playwright `1.48.2` (Firefox 131.0 headless)  
**HTTP Load Engine:** Grafana `k6 v0.54.0`

---

## Organized Evidence Directory Index

| Folder | Contents |
| :--- | :--- |
| `evidence/01-go-race-and-coverage/` | Go `-race` unit/HTTP logs, `90.1%` coverage profile & summary, benchmarks, PostgreSQL 16.4 integration log |
| `evidence/02-postgres16-ingestion-and-e2e/` | `16.10 Lakh`-row PostgreSQL `COPY` ingestion report (JSON & MD), post-E2E SQL audit, live `cmd/api` & `cmd/batchworker` logs |
| `evidence/03-playwright-e2e/` | 8 full-page PNG screenshots captured against live seeded PostgreSQL 16.4, HTML report, JSON results, run log |
| `evidence/04-crore-stress-test/` | 5-Crore (50,000,000) transaction / 10-Crore ledger-row zero-drift stress report (JSON & MD) |
| `evidence/05-k6-load-test/` | Live `k6` HTTP load results against both in-memory mode and live 16.10-Lakh-row PostgreSQL 16.4 |

---

## 1. Static Analysis, Race-Detector Suite & Statement Coverage (`evidence/01-go-race-and-coverage/`)

- **Result:** **10/10 PASS** (`0` data races, `0` vet warnings, `1.167s`)
- **Statement Coverage (`./internal/...`):** **90.1%**
- **Microbenchmark (`BenchmarkExecuteTransfer-2`):** **8,037 ns/op**, `4,200 B/op`, `35 allocs/op`
- **Live PostgreSQL 16.4 Integration (`TestPostgres16_LiveBankingInvariants`):** **PASS (`15.85s`, `-race`)** — verified 50-way concurrent SQLSTATE `23505` idempotency race, 40-way bidirectional `ACC-1001 <-> ACC-1002` deadlock prevention, atomic `FAILED` reversals (`REVERSAL_CREDIT`/`REVERSAL_DEBIT`), and `FOR UPDATE SKIP LOCKED` outbox draining.

---

## 2. Live PostgreSQL 16.4 Bulk Seed Ingestion & Live `cmd/batchworker` (`evidence/02-postgres16-ingestion-and-e2e/`)

- **Ingestion Command:** `cmd/seeder -accounts 100000 -transfers 500000 -outbox 10000`
- **Rows Ingested via PostgreSQL Native `COPY`:** **16,10,000 rows** in **27.516s** (**58,512 rows/sec**):
  - **Accounts:** `1,00,003` (₹10,000.02 Crores total system float)
  - **Transfers:** `5,00,000` (₹137.32 Crores historical volume)
  - **Double-Entry Ledger Rows:** `10,00,000` (`Debits == Credits == 137,316,360,560 paise`)
  - **Pending Outbox Events:** `10,000`
- **Post-E2E SQL Audit (with live `cmd/api` + live `cmd/batchworker` running against PostgreSQL 16.4):**
  - **Transfers in DB:** `5,00,004` (`5,00,000` seeded + `4` Playwright E2E)
  - **Ledger Entries in DB:** `10,00,008` (`Debits == Credits == 137,316,905,560 paise`, **0 paise drift**)
  - **Outbox Events Drained (`PROCESSED`) by Live `cmd/batchworker`:** **`800`** (confirmed in `batchworker_live.log`)
  - **Negative Balance Accounts:** **`0`**

---

## 3. End-to-End Playwright Browser Verification Against Live PostgreSQL 16.4 (`evidence/03-playwright-e2e/`)

- **Result:** **8/8 PASS (`11.1s`)** against live `cmd/api` (`STORAGE_MODE=postgres`) + live `cmd/batchworker` backed by the 16.10-Lakh-row PostgreSQL 16.4 database.
- **Captured Full-Page Screenshots (`evidence/03-playwright-e2e/screenshots/`):**
  1. `01-dashboard-initial.png` — `/healthz` (`ALIVE 200`), `/readyz` (`READY 200`), seeded account balances
  2. `02-transfer-created-201.png` — `HTTP 201 Created` (`SUCCEEDED`) + exact paise debit/credit
  3. `03-idempotent-replay-200.png` — `HTTP 200 OK` + `X-Idempotent-Replay: true` + zero double-debit
  4. `04-tampered-conflict-409.png` — `HTTP 409 Conflict` on tampered payload replay
  5. `05-overdraft-rejected-422.png` — `HTTP 422 Unprocessable Entity` on insufficient balance
  6. `06-transfer-lookup.png` — `GET /api/v1/transfers/{id}` returning persisted PostgreSQL record
  7. `07-batch-settlement-ok.png` — `POST /api/v1/batches` (`3/3` concurrent payouts succeeded)
  8. `08-metrics-telemetry.png` — Live Prometheus `/metrics` counters verified

---

## 4. Multi-Crore (5 Crore / 50,000,000 Transactions) Zero-Drift Stress Test (`evidence/04-crore-stress-test/`)

- **Accounts:** `1,00,000` (1 Lakh) | **Workers:** `16` bounded goroutines (2 vCPU)
- **Transactions Executed:** **`5,00,00,000` (5.00 Crore)**
- **Double-Entry Ledger Rows Verified:** **`10,00,00,000` (10.00 Crore)**
- **Monetary Volume Settled:** **₹2,750.06 Crores** (`2,750,060,300,432` paise)
- **Elapsed Time & Throughput:** `5.073s` (**9,856,460 TPS**), `p50 = 334 ns` | `p95 = 605 ns` | `p99 = 876 ns`
- **Memory & Conservation Audit:** Peak Heap `3.87 MB` (`2` GC cycles), **Balance Drift = `0` paise**, **Negative Balances = `0`**, **`invariant_passed = true`**

---

## 5. Live `k6` HTTP Load Tests (`evidence/05-k6-load-test/`)

- **In-Memory Mode (50 VUs × 15s):** **88,888 requests**, **5,923.15 req/sec**, `avg = 8.32 ms`, `p95 = 16.70 ms`, **0.00% errors** (`100%` checks passed).
- **Live PostgreSQL 16.4 Hot-Pair Mode (50 VUs × 15s on 16.10-Lakh-row DB):** **10,878 ACID PostgreSQL transfers**, **722.31 req/sec**, `avg = 68.87 ms`, `med = 54.66 ms`, `p95 = 152.32 ms`, **0 deadlocks** under continuous 50-way `FOR UPDATE` row contention on `ACC-1001 <-> ACC-1002`.
