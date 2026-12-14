import { defineConfig } from '@playwright/test';

const baseURL = 'http://127.0.0.1:15173';

export default defineConfig({
  testDir: './e2e',
  outputDir: '../.run/browser-results',
  workers: 1,
  timeout: 60_000,
  expect: { timeout: 15_000 },
  use: {
    baseURL,
    channel: process.env.PLAYWRIGHT_CHANNEL || undefined,
    viewport: { width: 1440, height: 900 },
  },
  webServer: {
    command: 'npm run dev -- --host 127.0.0.1 --port 15173 --strictPort',
    url: baseURL,
  },
});
