import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    environment: 'node',
    // Opening an engine takes seconds on a busy CI machine
    testTimeout: 20_000,
    // Keeps test queries out of the developer's query history
    env: { WVLET_HISTORY: 'off' },
  },
});