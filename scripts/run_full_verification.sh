#!/usr/bin/env bash
set -euo pipefail

# MobBank Core — One-Command Full Production Verification Pipeline
# Runs: Go vet/race/coverage -> Live PostgreSQL 16 Bulk Ingestion (16.1 Lakh rows) ->
#       Live cmd/api + cmd/batchworker -> Playwright E2E (8 scenarios) ->
#       Post-E2E SQL Audit -> Live PostgreSQL 16 k6 Load Test -> 5-Crore Stress Test

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

export PATH="$HOME/sdk/go/bin:$HOME/.local/bin:$PATH"

rm -rf evidence/01-go-race-and-coverage \
       evidence/02-postgres16-ingestion-and-e2e \
       evidence/03-playwright-e2e \
       evidence/04-crore-stress-test \
       evidence/05-k6-load-test \
       evidence/go-tests \
       evidence/load-test \
       evidence/playwright \
       evidence/stress-test

mkdir -p evidence/01-go-race-and-coverage \
         evidence/02-postgres16-ingestion-and-e2e \
         evidence/03-playwright-e2e/screenshots \
         evidence/04-crore-stress-test \
         evidence/05-k6-load-test \
         /tmp/mobbank-bin

echo "=== [1/6] Building all 5 Go binaries ==="
go mod tidy
go vet ./...
go build -o /tmp/mobbank-bin/mobbank-api ./cmd/api
go build -o /tmp/mobbank-bin/mobbank-batchworker ./cmd/batchworker
go build -o /tmp/mobbank-bin/mobbank-stresstest ./cmd/stresstest
go build -o /tmp/mobbank-bin/mobbank-seeder ./cmd/seeder
go build -o /tmp/mobbank-bin/mobbank-pgdev ./cmd/pgdev

echo "=== [2/6] Running Go -race unit/HTTP tests, coverage, benchmarks & Postgres 16 integration ==="
go test -v -race -coverpkg=./internal/... -coverprofile=evidence/01-go-race-and-coverage/coverage.out ./tests/... | tee evidence/01-go-race-and-coverage/unit_race_test.log
go tool cover -func=evidence/01-go-race-and-coverage/coverage.out > evidence/01-go-race-and-coverage/coverage_summary.txt
go test -bench=. -benchmem ./tests/... | tee evidence/01-go-race-and-coverage/benchmarks.log
go test -v -race -tags=integration -coverpkg=./internal/... -coverprofile=evidence/01-go-race-and-coverage/pg_coverage.out ./tests -run TestPostgres16_LiveBankingInvariants | tee evidence/01-go-race-and-coverage/postgres16_integration.log

echo "=== [3/6] Booting Live PostgreSQL 16 & Ingesting 16.10 Lakh Rows (1L Accounts + 5L Transfers + 10L Ledger + 10K Outbox) ==="
READY_FILE="/tmp/mobbank-pgdev.ready"
rm -f "$READY_FILE"
/tmp/mobbank-bin/mobbank-pgdev -port 54340 -migration migrations/001_init.sql -ready-file "$READY_FILE" > evidence/02-postgres16-ingestion-and-e2e/postgres16_server.log 2>&1 &
PG_PID=$!

API_PID=""
BW_PID=""
cleanup() {
  [ -n "$API_PID" ] && kill "$API_PID" 2>/dev/null || true
  [ -n "$BW_PID" ] && kill "$BW_PID" 2>/dev/null || true
  [ -n "$PG_PID" ] && kill "$PG_PID" 2>/dev/null || true
  wait "$API_PID" "$BW_PID" "$PG_PID" 2>/dev/null || true
}
trap cleanup EXIT

for i in $(seq 1 60); do
  if [ -f "$READY_FILE" ]; then break; fi
  sleep 0.5
done
DATABASE_URL="$(cat "$READY_FILE")"
export DATABASE_URL

/tmp/mobbank-bin/mobbank-seeder \
  -db "$DATABASE_URL" \
  -accounts 100000 \
  -transfers 500000 \
  -outbox 10000 \
  -export-seeds seeds \
  -out evidence/02-postgres16-ingestion-and-e2e

echo "=== [4/6] Starting Live cmd/api + cmd/batchworker against Seeded PostgreSQL 16 ==="
PORT=18080 STORAGE_MODE=postgres DATABASE_URL="$DATABASE_URL" /tmp/mobbank-bin/mobbank-api > evidence/02-postgres16-ingestion-and-e2e/api_live.log 2>&1 &
API_PID=$!

STORAGE_MODE=postgres DATABASE_URL="$DATABASE_URL" /tmp/mobbank-bin/mobbank-batchworker > evidence/02-postgres16-ingestion-and-e2e/batchworker_live.log 2>&1 &
BW_PID=$!

for i in $(seq 1 40); do
  if curl -fsS http://127.0.0.1:18080/readyz >/dev/null 2>&1; then
    echo "Live PostgreSQL-backed cmd/api ready on :18080"
    break
  fi
  sleep 0.25
done

echo "=== [5/6] Running Playwright E2E (8 Scenarios) & Live k6 Load Test against Seeded PostgreSQL 16 ==="
(cd e2e && BASE_URL=http://127.0.0.1:18080 npx playwright test) | tee evidence/03-playwright-e2e/playwright_run.log

# Give cmd/batchworker 3 seconds to actively drain pending outbox_events via FOR UPDATE SKIP LOCKED
sleep 3

# Post-E2E SQL Audit on live PostgreSQL 16
/tmp/mobbank-bin/mobbank-seeder -db "$DATABASE_URL" -audit-only -out evidence/02-postgres16-ingestion-and-e2e

# Run k6 load test against LIVE PostgreSQL 16 API
k6 run -e BASE_URL=http://127.0.0.1:18080 --summary-export=evidence/05-k6-load-test/k6_postgres16_summary.json tests/load/transfer_load.js | tee evidence/05-k6-load-test/k6_postgres16_output.txt

echo "=== [6/6] Running 5-Crore (50,000,000) Transaction / 10-Crore Ledger-Row Zero-Drift Stress Test ==="
/tmp/mobbank-bin/mobbank-stresstest -tx 50000000 -accounts 100000 -workers 16 -out evidence/04-crore-stress-test

echo "=== ALL 6 VERIFICATION STAGES COMPLETE ==="
