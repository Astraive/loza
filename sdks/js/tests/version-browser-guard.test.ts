import { afterEach, mock } from 'bun:test';
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

afterEach(() => mock.restore());

describe('version loading in browser / non-Node environments', () => {
  it('falls back instead of throwing when node:fs is unavailable', async () => {
    if (process.versions.bun) {
      const fixture = fileURLToPath(
        new URL('./fixtures/version-browser-guard.child.ts', import.meta.url),
      );
      const result = spawnSync('bun', ['test', fixture], {
        cwd: fileURLToPath(new URL('..', import.meta.url)),
        encoding: 'utf-8',
      });
      if (result.status !== 0) throw new Error(result.stdout + result.stderr);
      assert.equal(result.status, 0);
      return;
    }


    // Vitest runs under Node, so mock directly rather than starting a Bun-only test fixture.
    mock.module('node:fs', () => ({
      get existsSync() {
        throw new Error('node:fs is unavailable in this environment');
      },
      get readFileSync() {
        throw new Error('node:fs is unavailable in this environment');
      },
    }));
    const { SDK_VERSION } = await import('../src/config/version.ts?browser-no-fs');
    assert.equal(SDK_VERSION, '0.4.1');
  });

  it('falls back when version metadata is missing or invalid', async () => {
    if (process.versions.bun) {
      const fixture = fileURLToPath(
        new URL('./fixtures/version-browser-guard.child.ts', import.meta.url),
      );
      const result = spawnSync('bun', ['test', fixture], {
        cwd: fileURLToPath(new URL('..', import.meta.url)),
        encoding: 'utf-8',
      });
      if (result.status !== 0) throw new Error(result.stdout + result.stderr);
      assert.equal(result.status, 0);
      return;
    }

    mock.module('node:fs', () => ({
      existsSync: () => false,
      readFileSync: () => {
        throw new Error('readFileSync should not run when metadata is absent');
      },
    }));
    const absent = await import('../src/config/version.ts?metadata-absent');
    assert.equal(absent.SDK_VERSION, '0.4.1');

    mock.restore();
    mock.module('node:fs', () => ({
      existsSync: () => true,
      readFileSync: () => 'version:\n',
    }));
    const invalid = await import('../src/config/version.ts?metadata-invalid');
    assert.equal(invalid.SDK_VERSION, '0.4.1');
  });

  it('still reads the real version on the normal Node path', async () => {
    const { SDK_VERSION } = await import('../src/config/version.ts?normal-node-path');
    assert.equal(typeof SDK_VERSION, 'string');
    assert.equal(SDK_VERSION, '0.4.1');
  });
});
