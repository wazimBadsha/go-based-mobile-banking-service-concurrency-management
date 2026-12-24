//go:build integration

package tests

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/badhusha/mobbank-core/internal/adapters/downstream"
	"github.com/badhusha/mobbank-core/internal/adapters/postgres"
	"github.com/badhusha/mobbank-core/internal/domain"
	"github.com/badhusha/mobbank-core/internal/resilience"
	"github.com/badhusha/mobbank-core/internal/service"
	"github.com/badhusha/mobbank-core/internal/telemetry"
)

func setupLivePostgres(t *testing.T) (*postgres.Store, *pgxpool.Pool) {
	t.Helper()
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		runtimePath := filepath.Join(os.TempDir(), fmt.Sprintf("mobbank-pg-%d", time.Now().UnixNano()))
		pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
			Version(embeddedpostgres.V16).
			Port(54339).
			Database("mobbank").
			Username("postgres").
			Password("postgres").
			RuntimePath(runtimePath).
			StartTimeout(45 * time.Second))
		if err := pg.Start(); err != nil {
			t.Fatalf("failed to start embedded PostgreSQL 16: %v", err)
		}
		t.Cleanup(func() {
			_ = pg.Stop()
			_ = os.RemoveAll(runtimePath)
		})
		dbURL = "postgres://postgres:postgres@127.0.0.1:54339/mobbank?sslmode=disable"
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	t.Cleanup(pool.Close)

	migrationSQL, err := os.ReadFile(filepath.Join("..", "migrations", "001_init.sql"))
	if err != nil {
		t.Fatalf("failed reading 001_init.sql: %v", err)
	}
	if _, err := pool.Exec(ctx, string(migrationSQL)); err != nil {
		t.Fatalf("failed executing migration 001_init.sql: %v", err)
	}

	store, err := postgres.NewStore(ctx, dbURL)
	if err != nil {
		t.Fatalf("postgres.NewStore failed: %v", err)
	}
	t.Cleanup(store.Close)
	return store, pool
}

func TestPostgres16_LiveBankingInvariants(t *testing.T) {
	store, pool := setupLivePostgres(t)
	ctx := context.Background()

	// 1. Concurrent 23505 Idempotency Race (50 simultaneous identical requests)
	rail := downstream.NewMockRail(2*time.Millisecond, 0, 0)
	svc := service.NewTransferService(store, rail, resilience.NewCircuitBreaker(10, time.Second), telemetry.NewMetrics())

	const goroutines = 50
	var wg sync.WaitGroup
	var createdCount, replayCount, errCount atomic.Int32
	ids := make([]string, goroutines)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tr, isReplay, err := svc.ExecuteTransfer(ctx, domain.TransferRequest{
				IdempotencyKey: "pg-race-key-001",
				FromAccountID:  "ACC-1001",
				ToAccountID:    "ACC-1002",
				AmountPaise:    500_000,
				Currency:       "INR",
			})
			if err != nil {
				errCount.Add(1)
				return
			}
			ids[idx] = tr.ID
			if isReplay {
				replayCount.Add(1)
			} else {
				createdCount.Add(1)
			}
		}(i)
	}
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("expected 0 errors in 50-way Postgres 23505 race, got %d", errCount.Load())
	}
	if createdCount.Load() != 1 || replayCount.Load() != goroutines-1 {
		t.Fatalf("expected 1 created and %d replays, got created=%d replay=%d", goroutines-1, createdCount.Load(), replayCount.Load())
	}
	for i := 1; i < goroutines; i++ {
		if ids[i] != ids[0] {
			t.Fatalf("mismatched transfer ID across replays: %s vs %s", ids[i], ids[0])
		}
	}

	// Verify exact balance after 50-way race (only debited ONCE)
	acc1, err := store.GetAccount(ctx, "ACC-1001")
	if err != nil || acc1.BalancePaise != 9_500_000 {
		t.Fatalf("expected ACC-1001 balance 9500000 after single debit, got %d (err=%v)", acc1.BalancePaise, err)
	}

	// 2. Tampered Payload Replay returns ErrIdempotencyConflict
	_, _, err = svc.ExecuteTransfer(ctx, domain.TransferRequest{
		IdempotencyKey: "pg-race-key-001",
		FromAccountID:  "ACC-1001",
		ToAccountID:    "ACC-1002",
		AmountPaise:    999_999,
		Currency:       "INR",
	})
	if err != domain.ErrIdempotencyConflict {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// 3. Bidirectional Deadlock Prevention (40 concurrent AB & BA transfers)
	var bwg sync.WaitGroup
	var bidirErrs atomic.Int32
	for i := 0; i < 20; i++ {
		bwg.Add(2)
		go func(n int) {
			defer bwg.Done()
			_, _, e := svc.ExecuteTransfer(ctx, domain.TransferRequest{
				IdempotencyKey: fmt.Sprintf("pg-ab-%d", n),
				FromAccountID:  "ACC-1001",
				ToAccountID:    "ACC-1002",
				AmountPaise:    10_000,
				Currency:       "INR",
			})
			if e != nil {
				bidirErrs.Add(1)
			}
		}(i)
		go func(n int) {
			defer bwg.Done()
			_, _, e := svc.ExecuteTransfer(ctx, domain.TransferRequest{
				IdempotencyKey: fmt.Sprintf("pg-ba-%d", n),
				FromAccountID:  "ACC-1002",
				ToAccountID:    "ACC-1001",
				AmountPaise:    10_000,
				Currency:       "INR",
			})
			if e != nil {
				bidirErrs.Add(1)
			}
		}(i)
	}
	bwg.Wait()
	if bidirErrs.Load() != 0 {
		t.Fatalf("bidirectional Postgres transfers had %d errors (possible deadlock)", bidirErrs.Load())
	}

	// 4. Downstream Failure -> Atomic Compensating Reversal + Ledger Entries
	failRail := downstream.NewMockRail(1*time.Millisecond, 0, 1.0)
	failSvc := service.NewTransferService(store, failRail, resilience.NewCircuitBreaker(10, time.Second), telemetry.NewMetrics())

	beforeAcc1, _ := store.GetAccount(ctx, "ACC-1001")
	trFail, _, err := failSvc.ExecuteTransfer(ctx, domain.TransferRequest{
		IdempotencyKey: "pg-fail-reversal-001",
		FromAccountID:  "ACC-1001",
		ToAccountID:    "ACC-1002",
		AmountPaise:    250_000,
		Currency:       "INR",
	})
	if err != nil {
		t.Fatalf("expected handled FAILED transfer, got err=%v", err)
	}
	if trFail.Status != domain.StatusFailed {
		t.Fatalf("expected FAILED status, got %s", trFail.Status)
	}
	afterAcc1, _ := store.GetAccount(ctx, "ACC-1001")
	if afterAcc1.BalancePaise != beforeAcc1.BalancePaise {
		t.Fatalf("atomic Postgres reversal failed: before=%d after=%d", beforeAcc1.BalancePaise, afterAcc1.BalancePaise)
	}

	var revCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM ledger_entries WHERE transfer_id = $1 AND entry_type IN ('REVERSAL_CREDIT','REVERSAL_DEBIT')`, trFail.ID).Scan(&revCount); err != nil {
		t.Fatalf("failed querying reversal ledger entries: %v", err)
	}
	if revCount != 2 {
		t.Fatalf("expected 2 compensating reversal ledger entries in PostgreSQL, got %d", revCount)
	}

	// 5. Outbox FOR UPDATE SKIP LOCKED Draining
	dispatched, err := store.ProcessPendingOutbox(ctx, 100, func(_ context.Context, _ domain.OutboxEvent) error {
		return nil
	})
	if err != nil {
		t.Fatalf("ProcessPendingOutbox failed: %v", err)
	}
	if dispatched == 0 {
		t.Fatalf("expected outbox events to be drained, got 0")
	}

	var processedOutbox int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE status = 'PROCESSED'`).Scan(&processedOutbox)
	if processedOutbox < dispatched {
		t.Fatalf("expected >= %d PROCESSED outbox rows, got %d", dispatched, processedOutbox)
	}
}
