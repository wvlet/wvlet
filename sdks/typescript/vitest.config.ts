import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    globals: true,
    environment: 'node',
    // Keeps test queries out of the developer's query history
    env: { WVLET_HISTORY: 'off' },
  },
});