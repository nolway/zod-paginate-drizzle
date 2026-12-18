import { defineConfig } from 'vitest/config';

// Unit tests only. Integration tests need PostgreSQL / MySQL and run through
// `npm run test:integration` (see vitest.integration.config.ts).
export default defineConfig({
  test: {
    include: ['src/**/*.test.ts'],
  },
});
