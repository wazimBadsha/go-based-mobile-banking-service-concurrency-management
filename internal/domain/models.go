package domain

import (
	"errors"
	"time"
)

// Domain sentinel errors mapped cleanly to HTTP status codes at the transport layer.
var (
	ErrAccountNotFound     = errors.New("account not found")
	ErrTransferNotFound    = errors.New("transfer not found")
	ErrInsufficientFunds   = errors.New("insufficient funds")
	ErrIdempotencyConflict = errors.New("idempotency key reused with different payload")
	ErrInvalidAmount       = errors.New("amount must be greater than zero")
	ErrSameAccount         = errors.New("source and destination accounts must differ")
	ErrMissingIdempotency  = errors.New("idempotency key is required")
	ErrDownstreamTimeout   = errors.New("downstream banking rail timed out")
	ErrCircuitOpen         = errors.New("downstream circuit breaker is open")
)

type TransferStatus string

const (
	StatusPending             TransferStatus = "PENDING"
	StatusProcessing          TransferStatus = "PROCESSING"
	StatusSucceeded           TransferStatus = "SUCCEEDED"
	StatusFailed              TransferStatus = "FAILED"
	StatusUnknownPendingRecon TransferStatus = "UNKNOWN_PENDING_RECON"
)

type EntryType string

const (
	EntryDebit          EntryType = "DEBIT"
	EntryCredit         EntryType = "CREDIT"
	EntryReversalDebit  EntryType = "REVERSAL_DEBIT"
	EntryReversalCredit EntryType = "REVERSAL_CREDIT"
)

type Account struct {
	ID           string    `json:"id"`
	HolderName   string    `json:"holder_name"`
	Currency     string    `json:"currency"`
	BalancePaise int64     `json:"balance_paise"`
	Version      int64     `json:"version"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type TransferRequest struct {
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	FromAccountID  string `json:"from_account_id"`
	ToAccountID    string `json:"to_account_id"`
	AmountPaise    int64  `json:"amount_paise"`
	Currency       string `json:"currency"`
}

type Transfer struct {
	ID             string         `json:"id"`
	IdempotencyKey string         `json:"idempotency_key"`
	RequestHash    string         `json:"-"`
	FromAccountID  string         `json:"from_account_id"`
	ToAccountID    string         `json:"to_account_id"`
	AmountPaise    int64          `json:"amount_paise"`
	Currency       string         `json:"currency"`
	Status         TransferStatus `json:"status"`
	RailReference  string         `json:"rail_reference,omitempty"`
	FailureReason  string         `json:"failure_reason,omitempty"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
}

type LedgerEntry struct {
	ID           int64     `json:"id"`
	TransferID   string    `json:"transfer_id"`
	AccountID    string    `json:"account_id"`
	EntryType    EntryType `json:"entry_type"`
	AmountPaise  int64     `json:"amount_paise"`
	BalanceAfter int64     `json:"balance_after"`
	CreatedAt    time.Time `json:"created_at"`
}

type OutboxEvent struct {
	ID          int64
	AggregateID string
	EventType   string
	Payload     []byte
	Status      string
	Attempts    int
	CreatedAt   time.Time
}

type BatchItemResult struct {
	IdempotencyKey string         `json:"idempotency_key"`
	TransferID     string         `json:"transfer_id,omitempty"`
	Status         TransferStatus `json:"status"`
	Error          string         `json:"error,omitempty"`
}

type BatchSummary struct {
	BatchID        string            `json:"batch_id"`
	TotalItems     int               `json:"total_items"`
	SucceededCount int               `json:"succeeded_count"`
	FailedCount    int               `json:"failed_count"`
	UnknownCount   int               `json:"unknown_count"`
	DurationMs     int64             `json:"duration_ms"`
	Results        []BatchItemResult `json:"results"`
}
