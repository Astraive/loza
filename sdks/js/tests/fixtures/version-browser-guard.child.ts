/**
 * Bun-only child-process fixture for version-browser-guard.test.ts.
 * The Vitest path mocks node:fs directly in its Node test process instead.
 */
import { afterEach, expect, mock, test } from 'bun:test';

afterEach(() => mock.restore());

test('version module loads when node:fs is unavailable', async () => {
  // Simulate a browser/non-Node runtime where node:fs cannot be loaded.
  mock.module('node:fs', () => ({
    get existsSync() {
      throw new Error('node:fs is unavailable in this environment');
    },
    get readFileSync() {
      throw new Error('node:fs is unavailable in this environment');
    },
  }));

  const { SDK_VERSION } = await import('../../src/config/version.ts');
  expect(SDK_VERSION).toBe('0.4.1');
});

test('version module falls back when metadata is absent', async () => {
  mock.module('node:fs', () => ({
    existsSync: () => false,
    readFileSync: () => {
      throw new Error('readFileSync should not run when metadata is absent');
    },
  }));

  const { SDK_VERSION } = await import('../../src/config/version.ts?metadata-absent');
  expect(SDK_VERSION).toBe('0.4.1');
});

test('version module falls back when metadata has no version', async () => {
  mock.module('node:fs', () => ({
    existsSync: () => true,
    readFileSync: () => 'version:\n',
  }));

  const { SDK_VERSION } = await import('../../src/config/version.ts?metadata-invalid');
  expect(SDK_VERSION).toBe('0.4.1');
});

