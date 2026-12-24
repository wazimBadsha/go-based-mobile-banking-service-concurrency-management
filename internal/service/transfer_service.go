package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/badhusha/mobbank-core/internal/domain"
	"github.com/badhusha/mobbank-core/internal/ports"
	"github.com/badhusha/mobbank-core/internal/resilience"
	"github.com/badhusha/mobbank-core/internal/telemetry"
)

type TransferService struct {
	store   ports.Store
	rail    ports.BankingRail
	breaker *resilience.CircuitBreaker
	metrics *telemetry.Metrics
}

func NewTransferService(
	store ports.Store,
	rail ports.BankingRail,
	breaker *resilience.CircuitBreaker,
	metrics *telemetry.Metrics,
) *TransferService {
	return &TransferService{
		store:   store,
		rail:    rail,
		breaker: breaker,
		metrics: metrics,
	}
}

func (s *TransferService) ExecuteTransfer(ctx context.Context, req domain.TransferRequest) (*domain.Transfer, bool, error) {
	if req.IdempotencyKey == "" {
		return nil, false, domain.ErrMissingIdempotency
	}
	if req.AmountPaise <= 0 {
		return nil, false, domain.ErrInvalidAmount
	}
	if req.FromAccountID == "" || req.ToAccountID == "" || req.FromAccountID == req.ToAccountID {
		return nil, false, domain.ErrSameAccount
	}
	if req.Currency == "" {
		req.Currency = "INR"
	}

	s.metrics.TransfersTotal.Add(1)

	candidate := &domain.Transfer{
		ID:             newID("TXN"),
		IdempotencyKey: req.IdempotencyKey,
		RequestHash:    hashRequest(req),
		FromAccountID:  req.FromAccountID,
		ToAccountID:    req.ToAccountID,
		AmountPaise:    req.AmountPaise,
		Currency:       req.Currency,
		Status:         domain.StatusPending,
	}

	// Atomic local DB transaction (idempotency + balance reservation + double-entry ledger + outbox)
	saved, isReplay, err := s.store.CreateTransferTx(ctx, candidate)
	if err != nil {
		return nil, false, err
	}
	if isReplay {
		s.metrics.TransfersReplayed.Add(1)
		return saved, true, nil
	}

	// Downstream rail settlement protected by circuit breaker + tight timeout budget
	railCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var railRef string
	settleErr := s.breaker.Execute(railCtx, func(c context.Context) error {
		var callErr error
		railRef, callErr = s.rail.ExecuteSettlement(c, saved)
		return callErr
	})

	switch {
	case settleErr == nil:
		_ = s.store.UpdateTransferStatus(ctx, saved.ID, domain.StatusSucceeded, railRef, "")
		saved.Status = domain.StatusSucceeded
		saved.RailReference = railRef
		s.metrics.TransfersSucceeded.Add(1)
	case errors.Is(settleErr, domain.ErrDownstreamTimeout) || errors.Is(settleErr, context.DeadlineExceeded):
		// CRITICAL BANKING INVARIANT: Never mark a timeout as FAILED blindly; mark UNKNOWN for reconciliation.
		_ = s.store.UpdateTransferStatus(ctx, saved.ID, domain.StatusUnknownPendingRecon, "", "downstream timeout; pending reconciliation")
		saved.Status = domain.StatusUnknownPendingRecon
		saved.FailureReason = "downstream timeout; pending reconciliation"
		s.metrics.TransfersUnknown.Add(1)
	case errors.Is(settleErr, domain.ErrCircuitOpen):
		_ = s.store.UpdateTransferStatus(ctx, saved.ID, domain.StatusFailed, "", "downstream circuit breaker open")
		saved.Status = domain.StatusFailed
		saved.FailureReason = "downstream circuit breaker open"
		s.metrics.CircuitOpenRejects.Add(1)
		s.metrics.TransfersFailed.Add(1)
		return saved, false, domain.ErrCircuitOpen
	default:
		_ = s.store.UpdateTransferStatus(ctx, saved.ID, domain.StatusFailed, "", settleErr.Error())
		saved.Status = domain.StatusFailed
		saved.FailureReason = settleErr.Error()
		s.metrics.TransfersFailed.Add(1)
	}

	return saved, false, nil
}

// ReconcileUnknown queries the authoritative downstream rail for any transfers in UNKNOWN_PENDING_RECON.
func (s *TransferService) ReconcileUnknown(ctx context.Context, limit int) (int, error) {
	unknowns, err := s.store.ListUnknownTransfers(ctx, limit)
	if err != nil {
		return 0, err
	}
	resolved := 0
	for _, t := range unknowns {
		status, ref, qErr := s.rail.QuerySettlementStatus(ctx, t.ID)
		if qErr != nil {
			continue
		}
		if status == domain.StatusSucceeded || status == domain.StatusFailed {
			reason := ""
			if status == domain.StatusFailed {
				reason = "confirmed not settled during reconciliation"
			}
			if uErr := s.store.UpdateTransferStatus(ctx, t.ID, status, ref, reason); uErr == nil {
				resolved++
				s.metrics.ReconResolvedTotal.Add(1)
			}
		}
	}
	return resolved, nil
}

// DrainOutbox dispatches pending transactional outbox events safely using SKIP LOCKED semantics.
func (s *TransferService) DrainOutbox(ctx context.Context, limit int, publisher func(context.Context, domain.OutboxEvent) error) (int, error) {
	count, err := s.store.ProcessPendingOutbox(ctx, limit, publisher)
	if count > 0 {
		s.metrics.OutboxDispatched.Add(int64(count))
	}
	return count, err
}

func (s *TransferService) GetTransfer(ctx context.Context, id string) (*domain.Transfer, error) {
	return s.store.GetTransfer(ctx, id)
}

func (s *TransferService) GetAccount(ctx context.Context, id string) (*domain.Account, error) {
	return s.store.GetAccount(ctx, id)
}

func hashRequest(req domain.TransferRequest) string {
	raw := fmt.Sprintf("%s|%s|%d|%s", req.FromAccountID, req.ToAccountID, req.AmountPaise, req.Currency)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func newID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b))
}
