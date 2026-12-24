import { test, expect } from '@playwright/test';
import * as fs from 'fs';
import * as path from 'path';

const SHOT_DIR = path.resolve(__dirname, '../../evidence/03-playwright-e2e/screenshots');

test.beforeAll(() => {
  fs.mkdirSync(SHOT_DIR, { recursive: true });
});

test.describe.serial('MobBank Core — Enterprise End-to-End Verification Suite (Live PostgreSQL 16 + BatchWorker)', () => {
  test('01. Health probes, initial dashboard render, and seeded account balances', async ({ page, request }) => {
    const health = await request.get('/healthz');
    expect(health.status()).toBe(200);
    expect(await health.json()).toEqual({ status: 'alive' });

    const ready = await request.get('/readyz');
    expect(ready.status()).toBe(200);
    expect(await ready.json()).toEqual({ status: 'ready' });

    await page.goto('/');
    await expect(page.getByTestId('health-pill')).toContainText('ALIVE (200)');
    await expect(page.getByTestId('ready-pill')).toContainText('READY (200)');
    await expect(page.getByTestId('bal-paise-ACC-1001')).toContainText('10000000 paise');
    await expect(page.getByTestId('bal-paise-ACC-1002')).toContainText('5000000 paise');
    await expect(page.getByTestId('bal-paise-ACC-1003')).toContainText('2500000 paise');

    await page.screenshot({ path: path.join(SHOT_DIR, '01-dashboard-initial.png'), fullPage: true });
  });

  test('02. Execute idempotent fund transfer (201 Created) and verify exact paise balance update', async ({ page }) => {
    await page.goto('/');
    await page.getByTestId('idem-key').fill('hdfc-pw-pg16-001');
    await page.getByTestId('amount-paise').fill('500000');
    await page.getByTestId('submit-transfer-btn').click();

    await expect(page.getByTestId('http-status-badge')).toHaveText('HTTP 201');
    await expect(page.getByTestId('transfer-json')).toContainText('"status": "SUCCEEDED"');
    await expect(page.getByTestId('bal-paise-ACC-1001')).toContainText('9500000 paise');
    await expect(page.getByTestId('bal-paise-ACC-1002')).toContainText('5500000 paise');

    await page.screenshot({ path: path.join(SHOT_DIR, '02-transfer-created-201.png'), fullPage: true });
  });

  test('03. Identical idempotency replay returns 200 OK with X-Idempotent-Replay and zero double-debit', async ({ page }) => {
    await page.goto('/');
    await page.getByTestId('idem-key').fill('hdfc-pw-pg16-001');
    await page.getByTestId('amount-paise').fill('500000');
    await page.getByTestId('replay-transfer-btn').click();

    await expect(page.getByTestId('http-status-badge')).toHaveText('HTTP 200');
    await expect(page.getByTestId('replay-badge')).toHaveText('X-Idempotent-Replay: true');
    await expect(page.getByTestId('bal-paise-ACC-1001')).toContainText('9500000 paise');
    await expect(page.getByTestId('bal-paise-ACC-1002')).toContainText('5500000 paise');

    await page.screenshot({ path: path.join(SHOT_DIR, '03-idempotent-replay-200.png'), fullPage: true });
  });

  test('04. Tampered payload with reused idempotency key is rejected with 409 Conflict', async ({ page }) => {
    await page.goto('/');
    await page.getByTestId('idem-key').fill('hdfc-pw-pg16-001');
    await page.getByTestId('amount-paise').fill('500000');
    await page.getByTestId('tamper-transfer-btn').click();

    await expect(page.getByTestId('http-status-badge')).toHaveText('HTTP 409');
    await expect(page.getByTestId('transfer-json')).toContainText('idempotency key reused with different payload');

    await page.screenshot({ path: path.join(SHOT_DIR, '04-tampered-conflict-409.png'), fullPage: true });
  });

  test('05. Insufficient balance overdraft attempt is rejected with 422 Unprocessable Entity', async ({ page }) => {
    await page.goto('/');
    await page.getByTestId('overdraft-transfer-btn').click();

    await expect(page.getByTestId('http-status-badge')).toHaveText('HTTP 422');
    await expect(page.getByTestId('transfer-json')).toContainText('insufficient funds');
    await expect(page.getByTestId('bal-paise-ACC-1003')).toContainText('2500000 paise');

    await page.screenshot({ path: path.join(SHOT_DIR, '05-overdraft-rejected-422.png'), fullPage: true });
  });

  test('06. Lookup persisted transfer via GET /api/v1/transfers/{id}', async ({ page }) => {
    await page.goto('/');
    await page.getByTestId('idem-key').fill('hdfc-pw-pg16-001');
    await page.getByTestId('amount-paise').fill('500000');
    await page.getByTestId('replay-transfer-btn').click();

    await expect(page.getByTestId('lookup-id')).not.toHaveValue('');
    await page.getByTestId('lookup-transfer-btn').click();
    await expect(page.getByTestId('lookup-json')).toContainText('HTTP 200');
    await expect(page.getByTestId('lookup-json')).toContainText('"idempotency_key": "hdfc-pw-pg16-001"');

    await page.screenshot({ path: path.join(SHOT_DIR, '06-transfer-lookup.png'), fullPage: true });
  });

  test('07. Execute concurrent bulk batch payout via POST /api/v1/batches', async ({ page }) => {
    await page.goto('/');
    await page.getByTestId('submit-batch-btn').click();

    await expect(page.getByTestId('batch-json')).toContainText('HTTP 200');
    await expect(page.getByTestId('batch-json')).toContainText('"total_items": 3');
    await expect(page.getByTestId('batch-json')).toContainText('"succeeded_count": 3');
    await expect(page.getByTestId('batch-json')).toContainText('"failed_count": 0');

    await page.screenshot({ path: path.join(SHOT_DIR, '07-batch-settlement-ok.png'), fullPage: true });
  });

  test('08. Verify live Prometheus /metrics counters match executed workload', async ({ page }) => {
    await page.goto('/');
    await page.getByTestId('refresh-metrics-btn').click();

    await expect(page.getByTestId('metrics-raw')).toContainText('mobbank_transfers_total');
    await expect(page.getByTestId('metrics-raw')).toContainText('mobbank_transfers_succeeded_total 4');
    await expect(page.getByTestId('metrics-raw')).toContainText('mobbank_transfers_replayed_total 2');
    await expect(page.getByTestId('metrics-raw')).toContainText('mobbank_batch_items_processed_total 3');

    await page.screenshot({ path: path.join(SHOT_DIR, '08-metrics-telemetry.png'), fullPage: true });
  });
});
