import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './tests',
  timeout: 30_000,
  retries: 0,
  workers: 1,
  reporter: [
    ['list'],
    ['html', { outputFolder: '../evidence/03-playwright-e2e/html-report', open: 'never' }],
    ['json', { outputFile: '../evidence/03-playwright-e2e/playwright-results.json' }],
  ],
  use: {
    browserName: 'firefox',
    baseURL: process.env.BASE_URL || 'http://127.0.0.1:18080',
    headless: true,
    viewport: { width: 1360, height: 920 },
    screenshot: 'only-on-failure',
    trace: 'retain-on-failure',
  },
});
