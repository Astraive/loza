import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { createHash, createHmac } from 'node:crypto';
import { Event, HashString, type Attr } from '../src/core/event.ts';
import { EventView } from '../src/core/event-view.ts';
import { extractError } from '../src/core/errors.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { Logger } from '../src/core/logger.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';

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

  it('enforces maxAttrCount, maxFieldBytes, and maxAttrsDepth limits', () => {
    const event = new Event({ event: 'sanitize.limits', message: 'hello 🚀 world' }, 'svc', 'test');
    const cyclic: Record<string, any> = { label: 'abcdef' };
    cyclic.self = cyclic;
    const when = new Date('2026-01-01T00:00:00Z');
    event.attrs = {
      a: 'short',
      b: 'héllo🚀world',
      c: ['x'.repeat(12), 42, null],
      d: { nested: { deep: 'drop-me' }, keep: '1234567890' },
      e: cyclic,
      f: when,
      'user.email': 'alice@example.com',
      'a.b.c.d': 'too-deep-key',
      extra: 'trimmed-away',
    };

    const countTrimmed = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(countTrimmed.attrs._truncated, true);
    assert.equal(Object.keys(countTrimmed.attrs).length, 3);

    const sanitized = sanitizeEvent(event, {
      maxFieldBytes: 7,
      maxAttrsDepth: 2,
    });
    assert.equal(sanitized.attrs.a, 'short');
    assert.equal(sanitized.attrs.b, 'héllo');
    assert.deepEqual(sanitized.attrs.c, ['xxxxxxx', 42, null]);
    assert.deepEqual(sanitized.attrs.d, { nested: {}, keep: '1234567' });
    assert.equal(sanitized.attrs.e.label, 'abcdef');
    assert.equal(sanitized.attrs.f, when);
    assert.equal(sanitized.attrs['user.email'], 'alice@e');
    assert.equal('a.b.c.d' in sanitized.attrs, false);
    assert.equal(sanitized.message, 'hello ');

    // Depth-only limit (maxFieldBytes = 0) preserves string length while pruning depth.
    const depthOnly = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal(depthOnly.attrs.b, 'héllo🚀world');
    assert.deepEqual(depthOnly.attrs.d.nested, {});
    assert.equal('a.b.c.d' in depthOnly.attrs, false);
  });

  it('drops or rejects oversized events according to security.maxEventBytes', async () => {
    const drops: string[] = [];
    const sinkDrop = new MemorySink();
    const cfgDrop = testConfig('oversized-drop').withSink(sinkDrop);
    cfgDrop.security.maxEventBytes = 32;
    cfgDrop.security.dropOversizedEvents = true;
    cfgDrop.statsHandler = { onDrop: (reason: string) => drops.push(reason) };
    const loggerDrop = new Logger(cfgDrop);
    const evDrop = loggerDrop.startEvent({ event: 'big.drop' });
    evDrop.set('payload', 'x'.repeat(200));
    loggerDrop.finish(evDrop, 'success');
    await loggerDrop.emit(evDrop);
    assert.equal(sinkDrop.getLength(), 0);
    assert.deepEqual(drops, ['oversized_event']);

    const sinkThrow = new MemorySink();
    const cfgThrow = testConfig('oversized-throw').withSink(sinkThrow);
    cfgThrow.security.maxEventBytes = 32;
    cfgThrow.security.dropOversizedEvents = false;
    const loggerThrow = new Logger(cfgThrow);
    const evThrow = loggerThrow.startEvent({ event: 'big.throw' });
    evThrow.set('payload', 'x'.repeat(200));
    loggerThrow.finish(evThrow, 'success');
    await assert.rejects(() => loggerThrow.emit(evThrow), /max_event_bytes/);
    assert.equal(sinkThrow.getLength(), 0);
  });

  it('handles missing sensitive/hash keys, EventView Dates/cycles, and extractError retryable/cause', () => {
    const event = new Event({ event: 'edge.cases' }, 'svc', 'test');
    event.sensitiveKeys.add('missing_sensitive');
    event.hashKeys.add('missing_hash');
    const cyclic: Record<string, any> = { when: new Date('2026-01-01T00:00:00Z') };
    cyclic.self = cyclic;
    event.attrs = { cyclic };
    const sanitized = sanitizeEvent(event, { maxFieldBytes: 0 });
    const view = new EventView(sanitized);
    assert.ok(view.attrs.cyclic.when instanceof Date);
    assert.equal(view.attrs.cyclic.self, view.attrs.cyclic);

    const retryableErr = Object.assign(new Error('retry me'), {
      retryable: true,
      cause: 'upstream_timeout',
    });
    const info1 = extractError(retryableErr);
    assert.equal(info1.retriable, true);
    assert.equal(info1.cause, 'upstream_timeout');

    const nestedErr = Object.assign(new Error('outer'), {
      cause: new Error('inner'),
    });
    assert.equal(extractError(nestedErr).cause, 'inner');
    assert.equal(extractError('raw-string').message, 'raw-string');
  });
});
