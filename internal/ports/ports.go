package ports

import (
	"context"

	"github.com/badhusha/mobbank-core/internal/domain"
)

// Store defines the persistence boundary (implemented by PostgreSQL and in-memory adapters).
type Store interface {
	Ping(ctx context.Context) error
	GetAccount(ctx context.Context, accountID string) (*domain.Account, error)
	// CreateTransferTx atomically checks idempotency, locks accounts in deterministic order,
	// debits/credits balances, writes double-entry ledger rows, and inserts an outbox event.
	// Returns (transfer, isReplay, error).
	CreateTransferTx(ctx context.Context, transfer *domain.Transfer) (*domain.Transfer, bool, error)
	GetTransfer(ctx context.Context, transferID string) (*domain.Transfer, error)
	// UpdateTransferStatus transitions status atomically; transitioning to FAILED reverses
	// balances and writes compensating ledger entries in the same transaction.
	UpdateTransferStatus(ctx context.Context, transferID string, status domain.TransferStatus, railRef, failureReason string) error
	ListUnknownTransfers(ctx context.Context, limit int) ([]*domain.Transfer, error)
	// ProcessPendingOutbox claims pending outbox events (FOR UPDATE SKIP LOCKED in Postgres)
	// and marks them PROCESSED once fn returns nil.
	ProcessPendingOutbox(ctx context.Context, limit int, fn func(context.Context, domain.OutboxEvent) error) (int, error)
}

// BankingRail represents an external core banking or payment rail (e.g. IMPS/UPI/NEFT).
type BankingRail interface {
	ExecuteSettlement(ctx context.Context, transfer *domain.Transfer) (railRef string, err error)
	QuerySettlementStatus(ctx context.Context, transferID string) (domain.TransferStatus, string, error)
}
