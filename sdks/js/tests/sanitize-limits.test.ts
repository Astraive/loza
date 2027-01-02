import { describe, it } from 'bun:test';
import assert from 'node:assert/strict';
import { Event } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';

describe('sanitizeEvent security limits and edge cases', () => {
  it('enforces maxAttrCount, maxFieldBytes (UTF-8 safe), and maxAttrsDepth on nested values', () => {
    const ev = new Event({ event: 'sanitize.test', service: 'svc' });
    ev.message = 'ééééé'; // 10 UTF-8 bytes
    ev.attrs['a'] = '😀😀😀'; // 12 UTF-8 bytes
    ev.attrs['b'] = 'short';
    ev.attrs['c'] = [1, 'éééé', { deep: { deeper: 'drop' } }];
    const nullProto = Object.create(null);
    nullProto.k = 'ééé';
    ev.attrs['d'] = nullProto;
    ev.attrs['e'] = new Date('2026-01-01T00:00:00Z');
    const cyclic: Record<string, any> = { name: 'loop' };
    cyclic.self = cyclic;
    ev.attrs['f'] = cyclic;
    ev.attrs['too.deep.key.path'] = 'dropped';
    ev.attrs['user.email'] = 'alice@example.com';
    ev.attrs['overflow_attr'] = 'trimmed';

    // Absent sensitive/hash keys should be ignored cleanly.
    ev.sensitiveKeys.add('missing_sensitive');
    ev.hashKeys.add('missing_hash');

    const limited = sanitizeEvent(ev, {
      maxAttrCount: 8,
      maxFieldBytes: 5,
      maxAttrsDepth: 2,
    });

    assert.equal(limited.attrs._truncated, true);
    assert.equal(limited.message, 'éé'); // 4 bytes <= 5, next char would be 6
    assert.equal(limited.attrs['a'], '😀'); // 4 bytes <= 5
    assert.equal(limited.attrs['b'], 'short');
    assert.equal(Array.isArray(limited.attrs['c']), true);
    assert.equal(limited.attrs['c'][0], 1);
    assert.equal(limited.attrs['c'][1], 'éé');
    assert.deepEqual(limited.attrs['c'][2], { deep: {} });
    assert.equal(limited.attrs['d'].k, 'éé');
    assert.equal(limited.attrs['e'] instanceof Date, true);
    assert.equal(limited.attrs['f'].self.name, 'loop');
    assert.equal('too.deep.key.path' in limited.attrs, false);
  });

  it('handles omitted limits and maxAttrsDepth-only limits without truncating strings', () => {
    const ev = new Event({ event: 'sanitize.depth', service: 'svc' });
    ev.attrs['a'] = 'long-string-unchanged';
    ev.attrs['x.y.z'] = 'too-deep';

    const emptyLimits = sanitizeEvent(ev, {});
    assert.equal(emptyLimits.attrs['a'], 'long-string-unchanged');
    assert.equal(emptyLimits.attrs['x.y.z'], 'too-deep');

    const depthOnly = sanitizeEvent(ev, { maxAttrsDepth: 2 });
    assert.equal(depthOnly.attrs['a'], 'long-string-unchanged');
    assert.equal('x.y.z' in depthOnly.attrs, false);
  });
});
