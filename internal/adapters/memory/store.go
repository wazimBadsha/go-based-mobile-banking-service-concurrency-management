package memory

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/badhusha/mobbank-core/internal/domain"
)

// Store is a thread-safe in-memory implementation of ports.Store for offline demos and race tests.
type Store struct {
	mu            sync.RWMutex
	accounts      map[string]*domain.Account
	transfersByID map[string]*domain.Transfer
	transfersByIK map[string]*domain.Transfer
	ledger        []domain.LedgerEntry
	outbox        []domain.OutboxEvent
	nextLedgerID  int64
	nextOutboxID  int64
}

func NewStore() *Store {
	s := &Store{
		accounts:      make(map[string]*domain.Account),
		transfersByID: make(map[string]*domain.Transfer),
		transfersByIK: make(map[string]*domain.Transfer),
		nextLedgerID:  1,
		nextOutboxID:  1,
	}
	s.SeedDefaults()
	return s
}

func (s *Store) SeedDefaults() {
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accounts["ACC-1001"] = &domain.Account{ID: "ACC-1001", HolderName: "Synthetic Customer A", Currency: "INR", BalancePaise: 10000000, Version: 1, UpdatedAt: now}
	s.accounts["ACC-1002"] = &domain.Account{ID: "ACC-1002", HolderName: "Synthetic Customer B", Currency: "INR", BalancePaise: 5000000, Version: 1, UpdatedAt: now}
	s.accounts["ACC-1003"] = &domain.Account{ID: "ACC-1003", HolderName: "Synthetic Merchant C", Currency: "INR", BalancePaise: 2500000, Version: 1, UpdatedAt: now}
}

func (s *Store) SetAccount(acc *domain.Account) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *acc
	s.accounts[acc.ID] = &cp
}

func (s *Store) Ping(_ context.Context) error { return nil }

func (s *Store) GetAccount(_ context.Context, accountID string) (*domain.Account, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	acc, ok := s.accounts[accountID]
	if !ok {
		return nil, domain.ErrAccountNotFound
	}
	cp := *acc
	return &cp, nil
}

func (s *Store) CreateTransferTx(_ context.Context, t *domain.Transfer) (*domain.Transfer, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Idempotency check with payload hash verification
	if existing, ok := s.transfersByIK[t.IdempotencyKey]; ok {
		if existing.RequestHash != t.RequestHash {
			return nil, false, domain.ErrIdempotencyConflict
		}
		cp := *existing
		return &cp, true, nil
	}

	// 2. Account lookup and invariant checks
	fromAcc, ok := s.accounts[t.FromAccountID]
	if !ok {
		return nil, false, domain.ErrAccountNotFound
	}
	toAcc, ok := s.accounts[t.ToAccountID]
	if !ok {
		return nil, false, domain.ErrAccountNotFound
	}
	if fromAcc.BalancePaise < t.AmountPaise {
		return nil, false, domain.ErrInsufficientFunds
	}

	// 3. Atomic double-entry balance update + outbox event
	now := time.Now().UTC()
	fromAcc.BalancePaise -= t.AmountPaise
	fromAcc.Version++
	fromAcc.UpdatedAt = now

	toAcc.BalancePaise += t.AmountPaise
	toAcc.Version++
	toAcc.UpdatedAt = now

	saved := *t
	saved.Status = domain.StatusProcessing
	saved.CreatedAt = now
	saved.UpdatedAt = now

	s.transfersByID[saved.ID] = &saved
	s.transfersByIK[saved.IdempotencyKey] = &saved

	s.ledger = append(s.ledger,
		domain.LedgerEntry{
			ID:           s.nextLedgerID,
			TransferID:   saved.ID,
			AccountID:    fromAcc.ID,
			EntryType:    domain.EntryDebit,
			AmountPaise:  saved.AmountPaise,
			BalanceAfter: fromAcc.BalancePaise,
			CreatedAt:    now,
		},
		domain.LedgerEntry{
			ID:           s.nextLedgerID + 1,
			TransferID:   saved.ID,
			AccountID:    toAcc.ID,
			EntryType:    domain.EntryCredit,
			AmountPaise:  saved.AmountPaise,
			BalanceAfter: toAcc.BalancePaise,
			CreatedAt:    now,
		},
	)
	s.nextLedgerID += 2

	payload, _ := json.Marshal(map[string]any{
		"transfer_id": saved.ID,
		"amount":      saved.AmountPaise,
		"currency":    saved.Currency,
	})
	s.outbox = append(s.outbox, domain.OutboxEvent{
		ID:          s.nextOutboxID,
		AggregateID: saved.ID,
		EventType:   "TRANSFER_CREATED",
		Payload:     payload,
		Status:      "PENDING",
		CreatedAt:   now,
	})
	s.nextOutboxID++

	cp := saved
	return &cp, false, nil
}

func (s *Store) GetTransfer(_ context.Context, transferID string) (*domain.Transfer, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.transfersByID[transferID]
	if !ok {
		return nil, domain.ErrTransferNotFound
	}
	cp := *t
	return &cp, nil
}

func (s *Store) UpdateTransferStatus(_ context.Context, transferID string, status domain.TransferStatus, railRef, failureReason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.transfersByID[transferID]
	if !ok {
		return domain.ErrTransferNotFound
	}
	now := time.Now().UTC()
	// Compensating reversal when transitioning to confirmed FAILED from a non-FAILED state.
	if status == domain.StatusFailed && t.Status != domain.StatusFailed {
		fromAcc := s.accounts[t.FromAccountID]
		toAcc := s.accounts[t.ToAccountID]
		if fromAcc != nil && toAcc != nil {
			fromAcc.BalancePaise += t.AmountPaise
			fromAcc.Version++
			fromAcc.UpdatedAt = now
			toAcc.BalancePaise -= t.AmountPaise
			toAcc.Version++
			toAcc.UpdatedAt = now
			s.ledger = append(s.ledger,
				domain.LedgerEntry{
					ID:           s.nextLedgerID,
					TransferID:   t.ID,
					AccountID:    fromAcc.ID,
					EntryType:    domain.EntryReversalCredit,
					AmountPaise:  t.AmountPaise,
					BalanceAfter: fromAcc.BalancePaise,
					CreatedAt:    now,
				},
				domain.LedgerEntry{
					ID:           s.nextLedgerID + 1,
					TransferID:   t.ID,
					AccountID:    toAcc.ID,
					EntryType:    domain.EntryReversalDebit,
					AmountPaise:  t.AmountPaise,
					BalanceAfter: toAcc.BalancePaise,
					CreatedAt:    now,
				},
			)
			s.nextLedgerID += 2
		}
	}
	t.Status = status
	if railRef != "" {
		t.RailReference = railRef
	}
	t.FailureReason = failureReason
	t.UpdatedAt = now
	return nil
}

func (s *Store) ListUnknownTransfers(_ context.Context, limit int) ([]*domain.Transfer, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*domain.Transfer
	for _, t := range s.transfersByID {
		if t.Status == domain.StatusUnknownPendingRecon {
			cp := *t
			out = append(out, &cp)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *Store) ProcessPendingOutbox(ctx context.Context, limit int, fn func(context.Context, domain.OutboxEvent) error) (int, error) {
	s.mu.Lock()
	var pending []int
	for i := range s.outbox {
		if s.outbox[i].Status == "PENDING" {
			pending = append(pending, i)
			if limit > 0 && len(pending) >= limit {
				break
			}
		}
	}
	events := make([]domain.OutboxEvent, len(pending))
	for i, idx := range pending {
		events[i] = s.outbox[idx]
	}
	s.mu.Unlock()

	processed := 0
	for i, ev := range events {
		if err := fn(ctx, ev); err == nil {
			s.mu.Lock()
			s.outbox[pending[i]].Status = "PROCESSED"
			s.outbox[pending[i]].Attempts++
			s.mu.Unlock()
			processed++
		}
	}
	return processed, nil
}
