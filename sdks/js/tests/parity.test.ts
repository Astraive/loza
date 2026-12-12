import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';

describe('Public API Parity', () => {
  it('public API source matches stable superset manifest', () => {
    const manifestPath = path.resolve(import.meta.dirname, '../../../spec/docs/sdk-parity-manifest.json');
    const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
    const source = fs.readFileSync(path.resolve(import.meta.dirname, '../src/index.ts'), 'utf8');
    const missing: string[] = [];

    for (const [key, values] of Object.entries(manifest)) {
      if (key === 'excluded_from_sdk' || key === 'sdks' || !Array.isArray(values)) continue;
      for (const value of values) {
        if (!source.includes(String(value))) missing.push(String(value));
      }
    }

    assert.deepEqual(missing, []);
  });
});
