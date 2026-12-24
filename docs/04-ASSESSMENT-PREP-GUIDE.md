# Gate 1 Assessment Prep & Jan 9 Laptop Readiness Checklist

## 1. Clearing Gate 1: HirePro Online Assessment (Immediate Priority)

Your December 23 registration is under review. Once shortlisted, MyCareernet requires taking the online assessment **immediately** upon receiving the link. Drill **without AI autocomplete** on:

### P0 — Go Concurrency & Runtime
- Goroutines, unbuffered vs. buffered channels, `select` with `time.After` / `ctx.Done()`.
- Bounded worker pool pattern (semaphore channel or fixed worker goroutines + `sync.WaitGroup`).
- Detecting and fixing goroutine leaks (forgotten channel readers, missing `defer cancel()`).
- `sync.Mutex` vs `sync.RWMutex`, `sync/atomic`, and `sync.Once`.
- Go slice backing-array gotchas, map concurrent read/write panics, and interface `nil` pitfalls.

### P0 — SQL & Persistence
- `BEGIN` / `COMMIT` / `ROLLBACK`, `READ COMMITTED` vs `REPEATABLE READ` vs `SERIALIZABLE`.
- Row-level locking (`SELECT ... FOR UPDATE`, `SKIP LOCKED`) and deadlock avoidance.
- Composite index design, `EXPLAIN ANALYZE`, and window functions (`ROW_NUMBER`, `SUM() OVER`).

### P0 — Go Standard Library & REST APIs
- `net/http` handlers, JSON encoding/decoding (`json.NewDecoder`), HTTP status codes, timeouts.
- Clean error wrapping (`fmt.Errorf("%w", err)` and `errors.Is` / `errors.As`).

## 2. Offline-Ready Laptop Checklist (Before January 9, 2027)

Venue Wi-Fi at in-person hackathons can be slow or restricted. Prepare your laptop by **January 8**:

- [ ] **Go 1.22+** installed and verified (`go version`).
- [ ] **Go Module Cache pre-warmed** (`go mod download` for `pgx/v5`, `chi/v5`, `testify`) so builds work offline.
- [ ] **Docker Engine / Docker Desktop** running cleanly with `postgres:16-alpine` and `golang:1.22-alpine` images already pulled locally.
- [ ] **CLI tools installed:** `curl`, `jq`, `psql` (or Docker `psql`), and `k6` (optional for load testing).
- [ ] **Required physical items (from MyCareernet rules):**
  - Laptop + charger + power/display adapters (HDMI/USB-C for presenting).
  - Updated printed resume.
  - Valid graduate degree completion certificate.
  - Valid government-issued photo ID (PAN, Driving License, Passport, or Voter ID).
