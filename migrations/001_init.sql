-- MobBank Core PostgreSQL Schema
-- All monetary values use BIGINT in minor units (paise: 1 INR = 100 paise) to prevent floating-point rounding bugs.

CREATE TABLE IF NOT EXISTS accounts (
    id              TEXT PRIMARY KEY,
    holder_name     TEXT NOT NULL,
    currency        CHAR(3) NOT NULL DEFAULT 'INR',
    balance_paise   BIGINT NOT NULL CHECK (balance_paise >= 0),
    version         BIGINT NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS transfers (
    id                  TEXT PRIMARY KEY,
    idempotency_key     TEXT NOT NULL UNIQUE,
    request_hash        TEXT NOT NULL,
    from_account_id     TEXT NOT NULL REFERENCES accounts(id),
    to_account_id       TEXT NOT NULL REFERENCES accounts(id),
    amount_paise        BIGINT NOT NULL CHECK (amount_paise > 0),
    currency            CHAR(3) NOT NULL DEFAULT 'INR',
    status              TEXT NOT NULL CHECK (status IN ('PENDING', 'PROCESSING', 'SUCCEEDED', 'FAILED', 'UNKNOWN_PENDING_RECON')),
    rail_reference      TEXT,
    failure_reason      TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (from_account_id <> to_account_id)
);

CREATE INDEX IF NOT EXISTS idx_transfers_status ON transfers(status);
CREATE INDEX IF NOT EXISTS idx_transfers_from_account ON transfers(from_account_id, created_at DESC);

CREATE TABLE IF NOT EXISTS ledger_entries (
    id              BIGSERIAL PRIMARY KEY,
    transfer_id     TEXT NOT NULL REFERENCES transfers(id),
    account_id      TEXT NOT NULL REFERENCES accounts(id),
    entry_type      TEXT NOT NULL CHECK (entry_type IN ('DEBIT', 'CREDIT', 'REVERSAL_DEBIT', 'REVERSAL_CREDIT')),
    amount_paise    BIGINT NOT NULL CHECK (amount_paise > 0),
    balance_after   BIGINT NOT NULL CHECK (balance_after >= 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ledger_account ON ledger_entries(account_id, created_at DESC);

CREATE TABLE IF NOT EXISTS outbox_events (
    id              BIGSERIAL PRIMARY KEY,
    aggregate_id    TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PROCESSED', 'FAILED')),
    attempts        INT NOT NULL DEFAULT 0,
    next_retry_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox_events(status, next_retry_at);

-- Seed synthetic accounts for local development & demo
INSERT INTO accounts (id, holder_name, currency, balance_paise)
VALUES
    ('ACC-1001', 'Synthetic Customer A', 'INR', 10000000), -- INR 100,000.00
    ('ACC-1002', 'Synthetic Customer B', 'INR', 5000000),  -- INR 50,000.00
    ('ACC-1003', 'Synthetic Merchant C', 'INR', 2500000)   -- INR 25,000.00
ON CONFLICT (id) DO NOTHING;
