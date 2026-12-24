.PHONY: tidy vet test test-pg bench seed pgdev stress e2e load build-all verify-all docker-up docker-down

tidy:
	go mod tidy

vet:
	go vet ./...

test:
	go test -v -race -coverpkg=./internal/... -coverprofile=evidence/01-go-race-and-coverage/coverage.out ./tests/...

test-pg:
	go test -v -race -tags=integration ./tests -run TestPostgres16_LiveBankingInvariants

bench:
	go test -bench=. -benchmem ./tests/...

pgdev:
	go run ./cmd/pgdev -port 54340 -migration migrations/001_init.sql

seed:
	go run ./cmd/seeder -db "$(DATABASE_URL)" -accounts 100000 -transfers 500000 -outbox 10000 -export-seeds seeds -out evidence/02-postgres16-ingestion-and-e2e

stress:
	go run ./cmd/stresstest -tx 50000000 -accounts 100000 -workers 16 -out evidence/04-crore-stress-test

e2e:
	cd e2e && npx playwright test

load:
	k6 run tests/load/transfer_load.js

build-all:
	go build -o bin/mobbank-api ./cmd/api
	go build -o bin/mobbank-batchworker ./cmd/batchworker
	go build -o bin/mobbank-stresstest ./cmd/stresstest
	go build -o bin/mobbank-seeder ./cmd/seeder
	go build -o bin/mobbank-pgdev ./cmd/pgdev

verify-all:
	bash scripts/run_full_verification.sh

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down -v
