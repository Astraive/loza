import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { createHash, createHmac } from 'node:crypto';
import { Event, HashString, type Attr } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';

function bareSha256(value: unknown): string {
  return createHash('sha256').update(String(value)).digest('hex');
}

function expectedHmac(secret: string, value: unknown): string {
  return createHmac('sha256', secret).update(String(value), 'utf8').digest('hex');
}

function hashAttr(key: string, value: unknown): Attr {
  return { key, kind: 'any', value, hashValue: true };
}

describe('sanitizeEvent hash-key value coercion', () => {
  it('hashes string values using keyed HMAC-SHA256', () => {
    const prev = process.env.LOZA_HASH_SECRET;
    process.env.LOZA_HASH_SECRET = 'test-secret';
    try {
      const event = new Event({ event: 'sanitize' }, 'svc', 'test');
      event.enrich(HashString('email', 'a@example.com'));
      const sanitized = sanitizeEvent(event);
      assert.equal(sanitized.attrs.email, expectedHmac('test-secret', 'a@example.com'));
      assert.notEqual(sanitized.attrs.email, bareSha256('a@example.com'));
      assert.match(sanitized.attrs.email, /^[a-f0-9]{64}$/);
    } finally {
      if (prev === undefined) delete process.env.LOZA_HASH_SECRET;
      else process.env.LOZA_HASH_SECRET = prev;
    }
  });

  it('hashes non-string values instead of emitting them in cleartext', () => {
    const prev = process.env.LOZA_HASH_SECRET;
    process.env.LOZA_HASH_SECRET = 'test-secret';
    try {
      const event = new Event({ event: 'sanitize' }, 'svc', 'test');
      event.enrich(
        hashAttr('number', 123),
        hashAttr('bigint', 9007199254740993n),
        hashAttr('boolean', true),
        hashAttr('object', { card: '4111111111111111' }),
      );
      const sanitized = sanitizeEvent(event);

      for (const [key, value] of Object.entries({
        number: 123,
        bigint: 9007199254740993n,
        boolean: true,
        object: { card: '4111111111111111' },
      })) {
        assert.equal(sanitized.attrs[key], expectedHmac('test-secret', value), `${key} should be hashed`);
        assert.notEqual(sanitized.attrs[key], bareSha256(value), `${key} must not use bare SHA-256`);
        assert.match(sanitized.attrs[key], /^[a-f0-9]{64}$/, `${key} should be a 64-char hex digest`);
      }

      // No cleartext sensitive values leak into any hashed attribute.
      assert.ok(!JSON.stringify(sanitized.attrs).includes('4111111111111111'));
    } finally {
      if (prev === undefined) delete process.env.LOZA_HASH_SECRET;
      else process.env.LOZA_HASH_SECRET = prev;
    }
  });

  it('does not mutate the original event', () => {
    const event = new Event({ event: 'sanitize' }, 'svc', 'test');
    event.enrich(hashAttr('number', 123));
    sanitizeEvent(event);
    assert.equal(event.attrs.number, 123);
  });

  it('enforces sensitiveKeys, droppedKeys, and ignores absent keys', () => {
    const event = new Event({ event: 'sanitize.keys' }, 'svc', 'test');
    event.enrich({ key: 'secret', kind: 'string', value: 'top-secret', sensitive: true });
    event.enrich({ key: 'temp', kind: 'string', value: 'remove-me', drop: true });
    event.sensitiveKeys.add('missing_sensitive');
    event.hashKeys.add('missing_hash');

    const sanitized = sanitizeEvent(event);
    assert.equal(sanitized.attrs.secret, '[REDACTED]');
    assert.equal('temp' in sanitized.attrs, false);
    assert.equal('missing_sensitive' in sanitized.attrs, false);
    assert.equal('missing_hash' in sanitized.attrs, false);
  });

  it('enforces maxAttrCount and sets _truncated when exceeded', () => {
    const event = new Event({ event: 'sanitize.count' }, 'svc', 'test');
    event.enrich(
      { key: 'a', kind: 'string', value: '1' },
      { key: 'b', kind: 'string', value: '2' },
      { key: 'c', kind: 'string', value: '3' },
    );

    const under = sanitizeEvent(event, { maxAttrCount: 5 });
    assert.equal(Object.keys(under.attrs).length, 3);
    assert.equal(under.attrs._truncated, undefined);

    const trimmed = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(trimmed.attrs.a, '1');
    assert.equal(trimmed.attrs.b, '2');
    assert.equal('c' in trimmed.attrs, false);
    assert.equal(trimmed.attrs._truncated, true);
  });

  it('enforces maxFieldBytes (UTF-8 safe) and maxAttrsDepth across nested, array, circular, and non-plain values', () => {
    const event = new Event({ event: 'sanitize.limits', message: 'hello 中中' }, 'svc', 'test');
    const nullProto = Object.create(null);
    nullProto.note = 'abcdef';
    const circular: Record<string, any> = { label: 'abcdef' };
    circular.self = circular;
    const when = new Date('2026-01-01T00:00:00Z');

    event.enrich(
      { key: 'short', kind: 'string', value: 'ok' },
      { key: 'utf8', kind: 'string', value: 'a中😀' },
      { key: 'num', kind: 'int', value: 42 },
      { key: 'nil', kind: 'any', value: null },
      { key: 'arr', kind: 'any', value: ['abcdef', 1, { inner: 'abcdef' }] },
      { key: 'nested', kind: 'any', value: { deep: { tooDeep: 'abcdef' } } },
      { key: 'nullProto', kind: 'any', value: nullProto },
      { key: 'circular', kind: 'any', value: circular },
      { key: 'date', kind: 'any', value: when },
      { key: 'user.bio', kind: 'string', value: 'abcdef' },
      { key: 'deep.dotted.key', kind: 'string', value: 'dropped-by-depth' },
    );

    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4, maxAttrsDepth: 2 });
    assert.equal(sanitized.attrs.short, 'ok');
    assert.equal(sanitized.attrs.utf8, 'a中');
    assert.equal(sanitized.attrs.num, 42);
    assert.equal(sanitized.attrs.nil, null);
    assert.deepEqual(sanitized.attrs.arr, ['abcd', 1, { inner: 'abcd' }]);
    assert.deepEqual(sanitized.attrs.nested, { deep: {} });
    assert.equal(sanitized.attrs.nullProto.note, 'abcd');
    assert.equal(sanitized.attrs.circular.label, 'abcd');
    assert.equal(sanitized.attrs.circular.self.self, sanitized.attrs.circular.self);
    assert.equal(sanitized.attrs.date, when);
    assert.equal(sanitized.attrs['user.bio'], 'abcd');
    assert.equal('deep.dotted.key' in sanitized.attrs, false);
    assert.equal(sanitized.message, 'hell');

    // Depth-only limit (maxFieldBytes = 0) preserves string length while trimming deep objects.
    const depthOnly = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal(depthOnly.attrs.utf8, 'a中😀');
    assert.deepEqual(depthOnly.attrs.nested, { deep: {} });
    assert.equal(depthOnly.message, 'hello 中中');
  });
});
