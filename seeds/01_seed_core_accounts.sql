-- MobBank Core — Reusable SQL Seed File (PostgreSQL 16)
-- Idempotently seeds core demo accounts + 10,000 synthetic accounts via generate_series.
-- For full 1-Lakh+ accounts & 16.1-Lakh+ row ingestion via COPY protocol, run:
--   go run ./cmd/seeder -db "$DATABASE_URL" -accounts 100000 -transfers 500000 -outbox 10000

INSERT INTO accounts (id, holder_name, currency, balance_paise, version, created_at, updated_at)
VALUES
  ('ACC-1001', 'Synthetic Customer A', 'INR', 10000000, 1, NOW(), NOW()),
  ('ACC-1002', 'Synthetic Customer B', 'INR',  5000000, 1, NOW(), NOW()),
  ('ACC-1003', 'Synthetic Merchant C', 'INR',  2500000, 1, NOW(), NOW())
ON CONFLICT (id) DO NOTHING;

INSERT INTO accounts (id, holder_name, currency, balance_paise, version, created_at, updated_at)
SELECT
  'ACC-SQL-' || LPAD(g::text, 6, '0'),
  'Synthetic Enterprise Account ' || LPAD(g::text, 6, '0'),
  'INR',
  100000000,
  1,
  NOW(),
  NOW()
FROM generate_series(1, 10000) AS g
ON CONFLICT (id) DO NOTHING;
