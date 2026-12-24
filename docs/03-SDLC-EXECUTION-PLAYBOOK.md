# SDLC Execution Playbook — Live Hackathon & ChatGPT Coding Guide

## 1. How to Use ChatGPT (If AI Assistants Are Permitted on Jan 9)

If organizers confirm AI tools are allowed during the live challenge, use a **strictly spec-driven workflow** so AI accelerates boilerplate without introducing subtle bugs:

1. **Freeze the Contract First (Human-Led):** Read the official problem statement, write down the 3–5 invariants (idempotency, locking, bounded concurrency, failure states), and draft `internal/domain/models.go` + `internal/ports/ports.go` yourself.
2. **Generate One Package at a Time:** Feed ChatGPT the exact `models.go` and `ports.go` interfaces and ask for one focused file at a time (e.g., PostgreSQL store, HTTP handler, or concurrency test). Never ask for an entire repo in one prompt.
3. **Verify Every Generation Immediately:** Run `go vet ./...` and `go test -race ./...` after every single package. Never trust AI-written concurrency code without the Go race detector.
4. **If AI Is Prohibited On-Site:** Rehearse building the 4 core files (`models.go`, `store.go`, `transfer_service.go`, `handler.go`) from scratch twice before Jan 9 so you can write them cleanly from memory.

## 2. Scalable Live-Round Schedule

| Phase | 4-Hour Window | 6-Hour Window | 8-Hour Window | Exit Gate |
| :--- | :--- | :--- | :--- | :--- |
| 1. Requirements & Scope Freeze | 20 min | 30 min | 40 min | Written invariants + API endpoints |
| 2. Domain, Schema & Ports | 25 min | 35 min | 45 min | `001_init.sql`, `models.go`, `ports.go` compile |
| 3. Core Service + Storage | 75 min | 110 min | 150 min | Idempotent transfer + locking working |
| 4. Batch Pool + Resilience | 45 min | 70 min | 95 min | Worker pool + circuit breaker + recon + outbox |
| 5. Tests, Race & Load Proof | 45 min | 65 min | 90 min | `go test -race ./...` + `k6` output captured |
| 6. Docker, Docs & Rehearsal | 30 min | 50 min | 60 min | `README.md`, `Dockerfile`, 5-min demo ready |

## 3. Mandatory Quality Gates Before Submission

- [ ] `go vet ./...` passes with 0 warnings.
- [ ] `go test -v -race ./...` passes 100% (including idempotency, overdraft, failure reversal, timeout reconciliation, circuit breaker, worker pool, and HTTP API tests).
- [ ] Graceful shutdown (`SIGINT`/`SIGTERM`) drains in-flight requests cleanly.
- [ ] `/healthz`, `/readyz`, and `/metrics` return valid responses.
- [ ] Zero hardcoded production secrets or real customer PII anywhere in the repo.
- [ ] `README.md` has copy-pasteable run and test commands that work on a fresh terminal.

## 4. 5-Minute Panel Presentation & Live Demo Script

1. **Minute 0–1 (Problem & Architecture):** Show the 1-diagram architecture. Emphasize why you chose a hexagonal modular monolith + PostgreSQL outbox (`SKIP LOCKED`) over over-engineered infrastructure.
2. **Minute 1–2 (Live Happy Path + Idempotency Proof):** Send a transfer with `Idempotency-Key: demo-1` -> `201 Created`. Re-send exact same request -> `200 OK` (`X-Idempotent-Replay: true`). Re-send with modified amount -> `409 Conflict`.
3. **Minute 2–3 (Concurrency & Race Safety):** Run `go test -v -race ./...` live, highlighting `TestIdempotency_100ConcurrentIdenticalRequests`, `TestConcurrentDebits_NoOverdraft`, and `TestDownstreamFailure_ReversesBalance`.
4. **Minute 3–4 (Failure Injection & Reconciliation):** Show `TestDownstreamTimeout_MarksUnknownAndReconciles` (or run API with `RAIL_TIMEOUT_RATE=1.0`), explaining why timeouts become `UNKNOWN_PENDING_RECON` and auto-reconcile rather than double-debiting.
5. **Minute 4–5 (Cloud & CI/CD Readiness):** Briefly show `GET /metrics`, `Dockerfile`, K8s probes/HPA, and the SIT -> UAT -> Prod CI/CD pipeline, then open for Q&A.
