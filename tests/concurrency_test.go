package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/badhusha/mobbank-core/internal/adapters/downstream"
	"github.com/badhusha/mobbank-core/internal/adapters/memory"
	"github.com/badhusha/mobbank-core/internal/domain"
	"github.com/badhusha/mobbank-core/internal/resilience"
	"github.com/badhusha/mobbank-core/internal/service"
	"github.com/badhusha/mobbank-core/internal/telemetry"
	httptransport "github.com/badhusha/mobbank-core/internal/transport/http"
)

func newTestTransferService(timeoutRate, failureRate float64) (*memory.Store, *service.TransferService, *telemetry.Metrics) {
	store := memory.NewStore()
	rail := downstream.NewMockRail(1*time.Millisecond, timeoutRate, failureRate)
	breaker := resilience.NewCircuitBreaker(3, 50*time.Millisecond)
	metrics := telemetry.NewMetrics()
	return store, service.NewTransferService(store, rail, breaker, metrics), metrics
}

func TestIdempotency_100ConcurrentIdenticalRequests(t *testing.T) {
	store, svc, _ := newTestTransferService(0, 0)
	const workers = 100

	var wg sync.WaitGroup
	wg.Add(workers)
	ids := make(chan string, workers)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			tr, _, err := svc.ExecuteTransfer(context.Background(), domain.TransferRequest{
				IdempotencyKey: "idem-concurrent-001",
				FromAccountID:  "ACC-1001",
				ToAccountID:    "ACC-1002",
				AmountPaise:    50000,
				Currency:       "INR",
			})
			if err != nil {
				t.Errorf("unexpected error: %v", err)
				return
			}
			ids <- tr.ID
		}()
	}
	wg.Wait()
	close(ids)

	uniqueIDs := make(map[string]struct{})
	for id := range ids {
		uniqueIDs[id] = struct{}{}
	}
	if len(uniqueIDs) != 1 {
		t.Fatalf("expected 1 logical transfer, got %d", len(uniqueIDs))
	}

	acc, _ := store.GetAccount(context.Background(), "ACC-1001")
	if acc.BalancePaise != 10000000-50000 {
		t.Fatalf("expected balance %d, got %d", 10000000-50000, acc.BalancePaise)
	}
}

func TestIdempotency_PayloadMismatchRejected(t *testing.T) {
	_, svc, _ := newTestTransferService(0, 0)

	_, _, err := svc.ExecuteTransfer(context.Background(), domain.TransferRequest{
		IdempotencyKey: "idem-mismatch-001",
		FromAccountID:  "ACC-1001",
		ToAccountID:    "ACC-1002",
		AmountPaise:    10000,
		Currency:       "INR",
	})
	if err != nil {
		t.Fatalf("first transfer failed: %v", err)
	}

	_, _, err = svc.ExecuteTransfer(context.Background(), domain.TransferRequest{
		IdempotencyKey: "idem-mismatch-001",
		FromAccountID:  "ACC-1001",
		ToAccountID:    "ACC-1002",
		AmountPaise:    99999,
		Currency:       "INR",
	})
	if !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}
}

func TestConcurrentDebits_NoOverdraft(t *testing.T) {
	store, svc, _ := newTestTransferService(0, 0)
	store.SetAccount(&domain.Account{
		ID:           "ACC-LOW",
		HolderName:   "Low Balance Test",
		Currency:     "INR",
		BalancePaise: 100000,
		Version:      1,
	})

	const attempts = 50
	var succeeded atomic.Int32
	var wg sync.WaitGroup
	wg.Add(attempts)

	for i := 0; i < attempts; i++ {
		i := i
		go func() {
			defer wg.Done()
			_, _, err := svc.ExecuteTransfer(context.Background(), domain.TransferRequest{
				IdempotencyKey: fmt.Sprintf("debit-%d", i),
				FromAccountID:  "ACC-LOW",
				ToAccountID:    "ACC-1002",
				AmountPaise:    10000,
				Currency:       "INR",
			})
			if err == nil {
				succeeded.Add(1)
			}
		}()
	}
	wg.Wait()

	if succeeded.Load() != 10 {
		t.Fatalf("expected exactly 10 successful debits, got %d", succeeded.Load())
	}
	acc, _ := store.GetAccount(context.Background(), "ACC-LOW")
	if acc.BalancePaise != 0 {
		t.Fatalf("expected final balance 0 (no overdraft), got %d", acc.BalancePaise)
	}
}

func TestDownstreamTimeout_MarksUnknownAndReconciles(t *testing.T) {
	_, svc, _ := newTestTransferService(1.0, 0.0)

	tr, _, err := svc.ExecuteTransfer(context.Background(), domain.TransferRequest{
		IdempotencyKey: "idem-timeout-001",
		FromAccountID:  "ACC-1001",
		ToAccountID:    "ACC-1002",
		AmountPaise:    25000,
		Currency:       "INR",
	})
	if err != nil {
		t.Fatalf("unexpected error on timeout handling: %v", err)
	}
	if tr.Status != domain.StatusUnknownPendingRecon {
		t.Fatalf("expected UNKNOWN_PENDING_RECON, got %s", tr.Status)
	}

	resolved, err := svc.ReconcileUnknown(context.Background(), 10)
	if err != nil || resolved != 1 {
		t.Fatalf("expected 1 reconciled transfer, got %d (err=%v)", resolved, err)
	}

	updated, _ := svc.GetTransfer(context.Background(), tr.ID)
	if updated.Status != domain.StatusSucceeded {
		t.Fatalf("expected SUCCEEDED after reconciliation, got %s", updated.Status)
	}
}

func TestDownstreamFailure_ReversesBalance(t *testing.T) {
	store, svc, _ := newTestTransferService(0.0, 1.0) // 100% downstream rejection

	tr, _, err := svc.ExecuteTransfer(context.Background(), domain.TransferRequest{
		IdempotencyKey: "idem-fail-rev-001",
		FromAccountID:  "ACC-1001",
		ToAccountID:    "ACC-1002",
		AmountPaise:    75000,
		Currency:       "INR",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tr.Status != domain.StatusFailed {
		t.Fatalf("expected FAILED, got %s", tr.Status)
	}
	fromAcc, _ := store.GetAccount(context.Background(), "ACC-1001")
	if fromAcc.BalancePaise != 10000000 {
		t.Fatalf("expected full balance restoration %d, got %d", 10000000, fromAcc.BalancePaise)
	}
}

func TestCircuitBreaker_OpensAndRecovers(t *testing.T) {
	cb := resilience.NewCircuitBreaker(2, 30*time.Millisecond)
	boom := errors.New("downstream error")

	_ = cb.Execute(context.Background(), func(context.Context) error { return boom })
	_ = cb.Execute(context.Background(), func(context.Context) error { return boom })
	if cb.State() != resilience.StateOpen {
		t.Fatalf("expected OPEN state, got %s", cb.State())
	}

	err := cb.Execute(context.Background(), func(context.Context) error { return nil })
	if !errors.Is(err, domain.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen while open, got %v", err)
	}

	time.Sleep(40 * time.Millisecond)
	if cb.State() != resilience.StateHalfOpen {
		t.Fatalf("expected HALF_OPEN after reset timeout, got %s", cb.State())
	}
	if err := cb.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("expected half-open probe to succeed, got %v", err)
	}
	if cb.State() != resilience.StateClosed {
		t.Fatalf("expected CLOSED after successful probe, got %s", cb.State())
	}
}

func TestBoundedWorkerPool_RespectsMaxWorkers(t *testing.T) {
	const maxWorkers = 5
	var active atomic.Int32
	var peak atomic.Int32

	jobs := make([]int, 50)
	for i := range jobs {
		jobs[i] = i
	}

	results := resilience.ExecuteBatch(context.Background(), maxWorkers, jobs, func(_ context.Context, v int) int {
		cur := active.Add(1)
		for {
			p := peak.Load()
			if cur <= p || peak.CompareAndSwap(p, cur) {
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
		active.Add(-1)
		return v * 2
	})

	if len(results) != len(jobs) {
		t.Fatalf("expected %d results, got %d", len(jobs), len(results))
	}
	if peak.Load() > maxWorkers {
		t.Fatalf("worker pool exceeded bound: peak=%d max=%d", peak.Load(), maxWorkers)
	}
}

func TestHTTPAPI_EndToEndIdempotencyAndOutbox(t *testing.T) {
	store, svc, metrics := newTestTransferService(0, 0)
	batchSvc := service.NewBatchService(svc, metrics, 4)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := httptest.NewServer(httptransport.NewHandler(store, svc, batchSvc, metrics, logger))
	defer srv.Close()

	body := []byte(`{"from_account_id":"ACC-1001","to_account_id":"ACC-1002","amount_paise":1000,"currency":"INR"}`)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/transfers", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "http-idem-001")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /transfers failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d", resp.StatusCode)
	}
	if resp.Header.Get("X-Request-ID") == "" {
		t.Fatalf("expected X-Request-ID header to be set")
	}

	// Replay with same key & payload -> 200 OK
	req2, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/transfers", bytes.NewReader(body))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Idempotency-Key", "http-idem-001")
	resp2, _ := http.DefaultClient.Do(req2)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || resp2.Header.Get("X-Idempotent-Replay") != "true" {
		t.Fatalf("expected 200 OK replay, got status=%d replay=%q", resp2.StatusCode, resp2.Header.Get("X-Idempotent-Replay"))
	}

	// Replay with different amount -> 409 Conflict
	badBody := []byte(`{"from_account_id":"ACC-1001","to_account_id":"ACC-1002","amount_paise":2000,"currency":"INR"}`)
	req3, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/v1/transfers", bytes.NewReader(badBody))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("Idempotency-Key", "http-idem-001")
	resp3, _ := http.DefaultClient.Do(req3)
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 Conflict, got %d", resp3.StatusCode)
	}

	// Verify outbox draining
	dispatched, err := svc.DrainOutbox(context.Background(), 10, func(_ context.Context, ev domain.OutboxEvent) error {
		var payload map[string]any
		return json.Unmarshal(ev.Payload, &payload)
	})
	if err != nil || dispatched != 1 {
		t.Fatalf("expected 1 outbox event dispatched, got %d (err=%v)", dispatched, err)
	}
}

func BenchmarkExecuteTransfer(b *testing.B) {
	store := memory.NewStore()
	store.SetAccount(&domain.Account{ID: "ACC-BENCH-1", Currency: "INR", BalancePaise: 1_000_000_000_000})
	store.SetAccount(&domain.Account{ID: "ACC-BENCH-2", Currency: "INR", BalancePaise: 0})
	rail := downstream.NewMockRail(0, 0, 0)
	svc := service.NewTransferService(store, rail, resilience.NewCircuitBreaker(5, time.Second), telemetry.NewMetrics())

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, err := svc.ExecuteTransfer(context.Background(), domain.TransferRequest{
			IdempotencyKey: fmt.Sprintf("bench-%d", i),
			FromAccountID:  "ACC-BENCH-1",
			ToAccountID:    "ACC-BENCH-2",
			AmountPaise:    100,
			Currency:       "INR",
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}
