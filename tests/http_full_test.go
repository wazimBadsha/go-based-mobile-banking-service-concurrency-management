package tests

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

func newTestServer(t *testing.T, timeoutRate, failureRate float64) (*httptest.Server, *memory.Store) {
	t.Helper()
	store := memory.NewStore()
	rail := downstream.NewMockRail(1*time.Millisecond, timeoutRate, failureRate)
	breaker := resilience.NewCircuitBreaker(3, 50*time.Millisecond)
	metrics := telemetry.NewMetrics()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	transferSvc := service.NewTransferService(store, rail, breaker, metrics)
	batchSvc := service.NewBatchService(transferSvc, metrics, 8)
	handler := httptransport.NewHandler(store, transferSvc, batchSvc, metrics, logger)
	ts := httptest.NewServer(handler)
	t.Cleanup(ts.Close)
	return ts, store
}

func TestHTTPAPI_AllEndpointsAndErrorStatuses(t *testing.T) {
	ts, _ := newTestServer(t, 0, 0)

	// 1. Health & Readiness probes
	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s expected 200, got %d", path, resp.StatusCode)
		}
		_ = resp.Body.Close()
	}

	// 2. Dashboard UI
	resp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatalf("GET / failed: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(bodyBytes), "MobBank Core") {
		t.Fatalf("GET / expected dashboard HTML, got status=%d", resp.StatusCode)
	}

	// 3. Unknown route returns 404
	resp404, _ := http.Get(ts.URL + "/does-not-exist")
	if resp404.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown route, got %d", resp404.StatusCode)
	}
	_ = resp404.Body.Close()

	// 4. Get Balance (valid + 404)
	balResp, _ := http.Get(ts.URL + "/api/v1/accounts/ACC-1001/balance")
	if balResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for ACC-1001 balance, got %d", balResp.StatusCode)
	}
	_ = balResp.Body.Close()

	bal404, _ := http.Get(ts.URL + "/api/v1/accounts/ACC-9999/balance")
	if bal404.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for missing account, got %d", bal404.StatusCode)
	}
	_ = bal404.Body.Close()

	// 5. Invalid JSON (400), Same account (400), Missing idempotency (400), Overdraft (422), Unknown account (404)
	cases := []struct {
		name       string
		key        string
		payload    string
		wantStatus int
	}{
		{"invalid_json", "k-bad-json", `{bad`, http.StatusBadRequest},
		{"missing_key", "", `{"from_account_id":"ACC-1001","to_account_id":"ACC-1002","amount_paise":100,"currency":"INR"}`, http.StatusBadRequest},
		{"same_account", "k-same", `{"from_account_id":"ACC-1001","to_account_id":"ACC-1001","amount_paise":100,"currency":"INR"}`, http.StatusBadRequest},
		{"zero_amount", "k-zero", `{"from_account_id":"ACC-1001","to_account_id":"ACC-1002","amount_paise":0,"currency":"INR"}`, http.StatusBadRequest},
		{"unknown_account", "k-unk", `{"from_account_id":"ACC-9999","to_account_id":"ACC-1002","amount_paise":100,"currency":"INR"}`, http.StatusNotFound},
		{"overdraft", "k-over", `{"from_account_id":"ACC-1003","to_account_id":"ACC-1002","amount_paise":999999999999,"currency":"INR"}`, http.StatusUnprocessableEntity},
	}
	for _, tc := range cases {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/transfers", bytes.NewBufferString(tc.payload))
		req.Header.Set("Content-Type", "application/json")
		if tc.key != "" {
			req.Header.Set("Idempotency-Key", tc.key)
		}
		r, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s failed: %v", tc.name, err)
		}
		if r.StatusCode != tc.wantStatus {
			t.Fatalf("%s: want %d, got %d", tc.name, tc.wantStatus, r.StatusCode)
		}
		_ = r.Body.Close()
	}

	// 6. Create valid transfer + Lookup GET /api/v1/transfers/{id} + Missing transfer 404
	validReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/transfers",
		bytes.NewBufferString(`{"from_account_id":"ACC-1001","to_account_id":"ACC-1002","amount_paise":25000,"currency":"INR"}`))
	validReq.Header.Set("Content-Type", "application/json")
	validReq.Header.Set("Idempotency-Key", "k-valid-lookup-1")
	validResp, err := http.DefaultClient.Do(validReq)
	if err != nil || validResp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 Created, got err=%v status=%v", err, validResp)
	}
	var created domain.Transfer
	_ = json.NewDecoder(validResp.Body).Decode(&created)
	_ = validResp.Body.Close()

	getResp, err := http.Get(ts.URL + "/api/v1/transfers/" + created.ID)
	if err != nil || getResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on GET transfer, got err=%v status=%v", err, getResp)
	}
	_ = getResp.Body.Close()

	get404, _ := http.Get(ts.URL + "/api/v1/transfers/TXN-NONEXISTENT")
	if get404.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown transfer, got %d", get404.StatusCode)
	}
	_ = get404.Body.Close()

	// 7. Batch endpoint (valid + invalid empty items)
	badBatch, _ := http.Post(ts.URL+"/api/v1/batches", "application/json", bytes.NewBufferString(`{"items":[]}`))
	if badBatch.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty batch, got %d", badBatch.StatusCode)
	}
	_ = badBatch.Body.Close()

	batchPayload := `{"items":[
		{"idempotency_key":"b-1","from_account_id":"ACC-1001","to_account_id":"ACC-1002","amount_paise":1000,"currency":"INR"},
		{"idempotency_key":"b-2","from_account_id":"ACC-1002","to_account_id":"ACC-1003","amount_paise":2000,"currency":"INR"}
	]}`
	batchResp, err := http.Post(ts.URL+"/api/v1/batches", "application/json", bytes.NewBufferString(batchPayload))
	if err != nil || batchResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for valid batch, got err=%v status=%v", err, batchResp)
	}
	var summary domain.BatchSummary
	_ = json.NewDecoder(batchResp.Body).Decode(&summary)
	_ = batchResp.Body.Close()
	if summary.TotalItems != 2 || summary.SucceededCount != 2 {
		t.Fatalf("expected 2/2 batch succeeded, got %+v", summary)
	}

	// 8. Prometheus /metrics
	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil || mResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got err=%v", err)
	}
	mBody, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	if !strings.Contains(string(mBody), "mobbank_transfers_total") || !strings.Contains(string(mBody), "mobbank_batch_items_processed_total 2") {
		t.Fatalf("unexpected metrics payload:\n%s", string(mBody))
	}
}

func TestBidirectionalTransfers_NoDeadlockZeroDrift(t *testing.T) {
	ts, _ := newTestServer(t, 0, 0)

	const pairs = 50
	var wg sync.WaitGroup
	for i := 0; i < pairs; i++ {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			payload := `{"from_account_id":"ACC-1001","to_account_id":"ACC-1002","amount_paise":1000,"currency":"INR"}`
			req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/transfers", bytes.NewBufferString(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "bidir-ab-"+string(rune('A'+idx%26))+"-"+time.Now().Format("150405.000000000"))
			r, err := http.DefaultClient.Do(req)
			if err == nil {
				_ = r.Body.Close()
			}
		}(i)
		go func(idx int) {
			defer wg.Done()
			payload := `{"from_account_id":"ACC-1002","to_account_id":"ACC-1001","amount_paise":1000,"currency":"INR"}`
			req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/transfers", bytes.NewBufferString(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "bidir-ba-"+string(rune('A'+idx%26))+"-"+time.Now().Format("150405.000000000"))
			r, err := http.DefaultClient.Do(req)
			if err == nil {
				_ = r.Body.Close()
			}
		}(i)
	}
	wg.Wait()

	var a1, a2 domain.Account
	r1, _ := http.Get(ts.URL + "/api/v1/accounts/ACC-1001/balance")
	_ = json.NewDecoder(r1.Body).Decode(&a1)
	_ = r1.Body.Close()
	r2, _ := http.Get(ts.URL + "/api/v1/accounts/ACC-1002/balance")
	_ = json.NewDecoder(r2.Body).Decode(&a2)
	_ = r2.Body.Close()

	// Seeded: ACC-1001 = 10,000,000 + ACC-1002 = 5,000,000 = 15,000,000 paise
	if a1.BalancePaise+a2.BalancePaise != 15_000_000 {
		t.Fatalf("conservation of money violated: %d + %d != 15000000", a1.BalancePaise, a2.BalancePaise)
	}
}
