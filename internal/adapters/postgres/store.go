package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/badhusha/mobbank-core/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store implements ports.Store backed by PostgreSQL using pgxpool.
type Store struct {
	pool *pgxpool.Pool
}

func NewStore(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	cfg.MaxConns = 25
	cfg.MinConns = 5
	cfg.MaxConnIdleTime = 5 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) GetAccount(ctx context.Context, accountID string) (*domain.Account, error) {
	const q = `SELECT id, holder_name, currency, balance_paise, version, updated_at FROM accounts WHERE id = $1`
	var a domain.Account
	err := s.pool.QueryRow(ctx, q, accountID).Scan(
		&a.ID, &a.HolderName, &a.Currency, &a.BalancePaise, &a.Version, &a.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrAccountNotFound
	}
	if err != nil {
		return nil, err
	}
	return &a, nil
}

func (s *Store) getTransferByIdempotencyKey(ctx context.Context, key string) (*domain.Transfer, error) {
	var existing domain.Transfer
	err := s.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, request_hash, from_account_id, to_account_id,
		       amount_paise, currency, status, COALESCE(rail_reference, ''), COALESCE(failure_reason, ''),
		       created_at, updated_at
		FROM transfers WHERE idempotency_key = $1
	`, key).Scan(
		&existing.ID, &existing.IdempotencyKey, &existing.RequestHash,
		&existing.FromAccountID, &existing.ToAccountID, &existing.AmountPaise,
		&existing.Currency, &existing.Status, &existing.RailReference,
		&existing.FailureReason, &existing.CreatedAt, &existing.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &existing, nil
}

// CreateTransferTx locks both accounts in lexicographical ID order to prevent AB-BA deadlocks,
// enforces idempotency (including racing UNIQUE 23505 collisions under READ COMMITTED),
// writes double-entry ledger records, and persists an outbox event atomically inside one SQL transaction.
func (s *Store) CreateTransferTx(ctx context.Context, t *domain.Transfer) (*domain.Transfer, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx)

	// 1. Fast-path idempotency check
	var existing domain.Transfer
	err = tx.QueryRow(ctx, `
		SELECT id, idempotency_key, request_hash, from_account_id, to_account_id,
		       amount_paise, currency, status, COALESCE(rail_reference, ''), COALESCE(failure_reason, ''),
		       created_at, updated_at
		FROM transfers WHERE idempotency_key = $1
	`, t.IdempotencyKey).Scan(
		&existing.ID, &existing.IdempotencyKey, &existing.RequestHash,
		&existing.FromAccountID, &existing.ToAccountID, &existing.AmountPaise,
		&existing.Currency, &existing.Status, &existing.RailReference,
		&existing.FailureReason, &existing.CreatedAt, &existing.UpdatedAt,
	)
	if err == nil {
		if existing.RequestHash != t.RequestHash {
			return nil, false, domain.ErrIdempotencyConflict
		}
		return &existing, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, err
	}

	// 2. Deterministic lock order (prevents AB-BA deadlocks under bidirectional concurrent transfers)
	firstID, secondID := t.FromAccountID, t.ToAccountID
	if firstID > secondID {
		firstID, secondID = secondID, firstID
	}

	rows, err := tx.Query(ctx, `
		SELECT id, balance_paise FROM accounts
		WHERE id IN ($1, $2)
		ORDER BY id ASC
		FOR UPDATE
	`, firstID, secondID)
	if err != nil {
		return nil, false, err
	}
	balances := make(map[string]int64, 2)
	for rows.Next() {
		var id string
		var bal int64
		if err := rows.Scan(&id, &bal); err != nil {
			rows.Close()
			return nil, false, err
		}
		balances[id] = bal
	}
	rows.Close()

	fromBal, okFrom := balances[t.FromAccountID]
	toBal, okTo := balances[t.ToAccountID]
	if !okFrom || !okTo {
		return nil, false, domain.ErrAccountNotFound
	}
	if fromBal < t.AmountPaise {
		return nil, false, domain.ErrInsufficientFunds
	}

	newFromBal := fromBal - t.AmountPaise
	newToBal := toBal + t.AmountPaise

	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance_paise = $1, version = version + 1, updated_at = NOW() WHERE id = $2`, newFromBal, t.FromAccountID); err != nil {
		return nil, false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance_paise = $1, version = version + 1, updated_at = NOW() WHERE id = $2`, newToBal, t.ToAccountID); err != nil {
		return nil, false, err
	}

	now := time.Now().UTC()
	t.Status = domain.StatusProcessing
	t.CreatedAt = now
	t.UpdatedAt = now

	if _, err := tx.Exec(ctx, `
		INSERT INTO transfers (id, idempotency_key, request_hash, from_account_id, to_account_id, amount_paise, currency, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`, t.ID, t.IdempotencyKey, t.RequestHash, t.FromAccountID, t.ToAccountID, t.AmountPaise, t.Currency, t.Status, t.CreatedAt, t.UpdatedAt); err != nil {
		// Handle concurrent racing insert with identical Idempotency-Key (PostgreSQL SQLSTATE 23505)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			_ = tx.Rollback(ctx)
			winner, lookupErr := s.getTransferByIdempotencyKey(ctx, t.IdempotencyKey)
			if lookupErr != nil {
				return nil, false, lookupErr
			}
			if winner.RequestHash != t.RequestHash {
				return nil, false, domain.ErrIdempotencyConflict
			}
			return winner, true, nil
		}
		return nil, false, err
	}

	// Double-entry ledger inserts
	if _, err := tx.Exec(ctx, `
		INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount_paise, balance_after)
		VALUES ($1, $2, 'DEBIT', $3, $4), ($1, $5, 'CREDIT', $3, $6)
	`, t.ID, t.FromAccountID, t.AmountPaise, newFromBal, t.ToAccountID, newToBal); err != nil {
		return nil, false, err
	}

	// Transactional outbox event
	payload, _ := json.Marshal(map[string]any{
		"transfer_id": t.ID,
		"amount":      t.AmountPaise,
		"currency":    t.Currency,
	})
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox_events (aggregate_id, event_type, payload)
		VALUES ($1, 'TRANSFER_CREATED', $2)
	`, t.ID, payload); err != nil {
		return nil, false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, err
	}
	return t, false, nil
}

func (s *Store) GetTransfer(ctx context.Context, transferID string) (*domain.Transfer, error) {
	var t domain.Transfer
	err := s.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, request_hash, from_account_id, to_account_id,
		       amount_paise, currency, status, COALESCE(rail_reference, ''), COALESCE(failure_reason, ''),
		       created_at, updated_at
		FROM transfers WHERE id = $1
	`, transferID).Scan(
		&t.ID, &t.IdempotencyKey, &t.RequestHash,
		&t.FromAccountID, &t.ToAccountID, &t.AmountPaise,
		&t.Currency, &t.Status, &t.RailReference,
		&t.FailureReason, &t.CreatedAt, &t.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrTransferNotFound
	}
	if err != nil {
		return nil, err
	}
	return &t, nil
}

// UpdateTransferStatus transitions status inside a transaction. When moving to FAILED
// from a non-FAILED state, it atomically reverses account balances (in deterministic lock order)
// and appends compensating REVERSAL_CREDIT / REVERSAL_DEBIT ledger entries.
func (s *Store) UpdateTransferStatus(ctx context.Context, transferID string, status domain.TransferStatus, railRef, failureReason string) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var currentStatus domain.TransferStatus
	var fromID, toID string
	var amount int64
	err = tx.QueryRow(ctx, `
		SELECT status, from_account_id, to_account_id, amount_paise
		FROM transfers WHERE id = $1 FOR UPDATE
	`, transferID).Scan(&currentStatus, &fromID, &toID, &amount)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrTransferNotFound
	}
	if err != nil {
		return err
	}

	if status == domain.StatusFailed && currentStatus != domain.StatusFailed {
		firstID, secondID := fromID, toID
		if firstID > secondID {
			firstID, secondID = secondID, firstID
		}
		rows, err := tx.Query(ctx, `
			SELECT id, balance_paise FROM accounts
			WHERE id IN ($1, $2) ORDER BY id ASC FOR UPDATE
		`, firstID, secondID)
		if err != nil {
			return err
		}
		bals := make(map[string]int64, 2)
		for rows.Next() {
			var id string
			var b int64
			if err := rows.Scan(&id, &b); err != nil {
				rows.Close()
				return err
			}
			bals[id] = b
		}
		rows.Close()

		newFrom := bals[fromID] + amount
		newTo := bals[toID] - amount
		if _, err := tx.Exec(ctx, `UPDATE accounts SET balance_paise = $1, version = version + 1, updated_at = NOW() WHERE id = $2`, newFrom, fromID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE accounts SET balance_paise = $1, version = version + 1, updated_at = NOW() WHERE id = $2`, newTo, toID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO ledger_entries (transfer_id, account_id, entry_type, amount_paise, balance_after)
			VALUES ($1, $2, 'REVERSAL_CREDIT', $3, $4), ($1, $5, 'REVERSAL_DEBIT', $3, $6)
		`, transferID, fromID, amount, newFrom, toID, newTo); err != nil {
			return err
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE transfers
		SET status = $2, rail_reference = COALESCE(NULLIF($3, ''), rail_reference), failure_reason = NULLIF($4, ''), updated_at = NOW()
		WHERE id = $1
	`, transferID, status, railRef, failureReason); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (s *Store) ListUnknownTransfers(ctx context.Context, limit int) ([]*domain.Transfer, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, idempotency_key, request_hash, from_account_id, to_account_id,
		       amount_paise, currency, status, COALESCE(rail_reference, ''), COALESCE(failure_reason, ''),
		       created_at, updated_at
		FROM transfers
		WHERE status = 'UNKNOWN_PENDING_RECON'
		ORDER BY created_at ASC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*domain.Transfer
	for rows.Next() {
		var t domain.Transfer
		if err := rows.Scan(
			&t.ID, &t.IdempotencyKey, &t.RequestHash,
			&t.FromAccountID, &t.ToAccountID, &t.AmountPaise,
			&t.Currency, &t.Status, &t.RailReference,
			&t.FailureReason, &t.CreatedAt, &t.UpdatedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, &t)
	}
	return out, rows.Err()
}

// ProcessPendingOutbox uses PostgreSQL FOR UPDATE SKIP LOCKED so multiple batchworker replicas
// can safely drain outbox events concurrently without double-processing.
func (s *Store) ProcessPendingOutbox(ctx context.Context, limit int, fn func(context.Context, domain.OutboxEvent) error) (int, error) {
	if limit <= 0 {
		limit = 50
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, aggregate_id, event_type, payload, status, attempts, created_at
		FROM outbox_events
		WHERE status = 'PENDING' AND next_retry_at <= NOW()
		ORDER BY id ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, limit)
	if err != nil {
		return 0, err
	}
	var events []domain.OutboxEvent
	for rows.Next() {
		var ev domain.OutboxEvent
		if err := rows.Scan(&ev.ID, &ev.AggregateID, &ev.EventType, &ev.Payload, &ev.Status, &ev.Attempts, &ev.CreatedAt); err != nil {
			rows.Close()
			return 0, err
		}
		events = append(events, ev)
	}
	rows.Close()

	processed := 0
	for _, ev := range events {
		if err := fn(ctx, ev); err != nil {
			_, _ = tx.Exec(ctx, `UPDATE outbox_events SET attempts = attempts + 1, next_retry_at = NOW() + INTERVAL '5 seconds' WHERE id = $1`, ev.ID)
			continue
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox_events SET status = 'PROCESSED', attempts = attempts + 1, processed_at = NOW() WHERE id = $1`, ev.ID); err == nil {
			processed++
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return processed, nil
}
