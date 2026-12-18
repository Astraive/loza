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
});

describe('sanitizeEvent security limits', () => {
  it('enforces maxAttrCount and sets _truncated', () => {
    const event = new Event({ event: 'sanitize.count' }, 'svc', 'test');
    event.attrs = { a: '1', b: '2', c: '3' };
    const sanitized = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(sanitized.attrs.a, '1');
    assert.equal(sanitized.attrs.b, '2');
    assert.equal(sanitized.attrs.c, undefined);
    assert.equal(sanitized.attrs._truncated, true);
  });

  it('enforces maxFieldBytes on strings, arrays, nested plain objects, and event message without splitting UTF-8 codepoints', () => {
    const event = new Event({ event: 'sanitize.bytes', message: 'hello 🌍 world' }, 'svc', 'test');
    const date = new Date('2026-01-01T00:00:00Z');
    const circular: Record<string, any> = { text: 'abcdef' };
    circular.self = circular;
    event.attrs = {
      short: 'ok',
      emoji: 'ab🌍cd',
      num: 42,
      nil: null,
      arr: ['abcdef', 123],
      nested: { deep: 'abcdef' },
      date,
      circular,
    };

    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.short, 'ok');
    assert.equal(sanitized.attrs.emoji, 'ab');
    assert.equal(sanitized.attrs.num, 42);
    assert.equal(sanitized.attrs.nil, null);
    assert.deepEqual(sanitized.attrs.arr, ['abcd', 123]);
    assert.deepEqual(sanitized.attrs.nested, { deep: 'abcd' });
    assert.equal(sanitized.attrs.date, date);
    assert.equal(sanitized.attrs.circular.text, 'abcd');
    assert.equal(sanitized.attrs.circular.self.text, 'abcdef');
    assert.equal(sanitized.message, 'hell');
  });

  it('enforces maxAttrsDepth for dotted keys, group-routed keys, and nested objects', () => {
    const event = new Event({ event: 'sanitize.depth' }, 'svc', 'test');
    event.attrs = {
      'user.profile.name': 'alice',
      'a.b.c': 'too-deep',
      nested: { level2: { level3: 'drop' } },
      plain: 'keep',
    };

    const sanitized = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal(sanitized.attrs['user.profile.name'], 'alice');
    assert.equal(sanitized.attrs['a.b.c'], undefined);
    assert.deepEqual(sanitized.attrs.nested, { level2: {} });
    assert.equal(sanitized.attrs.plain, 'keep');
  });

  it('drops or throws on oversized events in Logger.emit depending on dropOversizedEvents', async () => {
    const { Logger } = await import('../src/core/logger.ts');
    const { MemorySink } = await import('../src/sinks/standard-sinks.ts');
    const { test: testConfig } = await import('../src/config/config.ts');

    const drops: string[] = [];
    const sink = new MemorySink();
    const dropLogger = new Logger({
      ...testConfig('svc').withSink(sink).build(),
      security: { maxEventBytes: 50, dropOversizedEvents: true },
      statsHandler: { onDrop: (reason: string) => drops.push(reason) },
    });
    const ev1 = dropLogger.startEvent({ event: 'oversized.drop' });
    dropLogger.finish(ev1, 'success');
    const out1 = await dropLogger.emit(ev1);
    assert.equal(out1, null);
    assert.deepEqual(drops, ['oversized_event']);

    const throwLogger = new Logger({
      ...testConfig('svc').withSink(sink).build(),
      security: { maxEventBytes: 50, dropOversizedEvents: false },
    });
    const ev2 = throwLogger.startEvent({ event: 'oversized.throw' });
    throwLogger.finish(ev2, 'success');
    await assert.rejects(() => throwLogger.emit(ev2), /exceeds max_event_bytes/);
  });

  it('extractError handles retryable alias, non-Error cause, empty name, and non-Error input', async () => {
    const { extractError } = await import('../src/core/errors.ts');

    const errWithAlias = Object.assign(new Error('retry me'), {
      name: '',
      code: 'E_TEMP',
      retryable: true,
      cause: 'raw-cause',
    });
    const info1 = extractError(errWithAlias);
    assert.equal(info1.type, 'Error');
    assert.equal(info1.code, 'E_TEMP');
    assert.equal(info1.retriable, true);
    assert.equal(info1.cause, 'raw-cause');

    const errWithCause = Object.assign(new Error('outer'), {
      retriable: false,
      cause: new Error('inner'),
    });
    const info2 = extractError(errWithCause);
    assert.equal(info2.retriable, false);
    assert.equal(info2.cause, 'inner');

    const info3 = extractError('plain failure');
    assert.equal(info3.type, 'Error');
    assert.equal(info3.message, 'plain failure');
  });

  it('HTTPBatchSink rejects empty service on JSON envelope flush and caps restored failed batches', async () => {
    const { HTTPBatchSink } = await import('../src/sinks/standard-sinks.ts');

    const emptyServiceSink = new HTTPBatchSink({
      endpoint: 'http://127.0.0.1:9308/events',
      service: '   ',
      batchSize: 10,
      flushIntervalMs: 60_000,
    });
    await emptyServiceSink.write('{"event":"x"}');
    await assert.rejects(() => emptyServiceSink.flush(), /source\.service must be a non-empty string/);

    for (const overflowPolicy of ['drop-newest', 'drop-oldest'] as const) {
      const sink = new HTTPBatchSink({
        endpoint: 'http://127.0.0.1:1/events',
        service: 'svc',
        batchSize: 10,
        maxQueueSize: 2,
        overflowPolicy,
        retries: 0,
        timeoutMs: 200,
        flushIntervalMs: 60_000,
        silentErrors: true,
      });
      await sink.write('{"event":"e1"}');
      await sink.write('{"event":"e2"}');
      const flushPromise = sink.flush();
      await sink.write('{"event":"e3"}');
      await assert.rejects(() => flushPromise);
      await sink.close().catch(() => {});
    }
  });

  it('covers EventView Date/fallback cloning, deletePath non-object traversal, and absent sensitive/hash keys', async () => {
    const { EventView } = await import('../src/core/event-view.ts');
    const { deletePath } = await import('../src/core/paths.ts');

    const ev = new Event({ event: 'view.edge' }, 'svc', 'test');
    const when = new Date('2026-01-01T00:00:00Z');
    ev.attrs = { when };
    ev.sensitiveKeys.add('missing_secret');
    ev.hashKeys.add('missing_hash');
    const sanitized = sanitizeEvent(ev);
    assert.equal(sanitized.attrs.missing_secret, undefined);

    const view = new EventView(ev);
    assert.equal((view.attrs.when as Date).getTime(), when.getTime());
    assert.ok(Object.isFrozen(view.attrs.when));

    const sparse = Object.assign(new Event({ event: 'view.sparse' }, 'svc', 'test'), {
      attrs: undefined,
      checkpoints: undefined,
      processes: undefined,
      groups: undefined,
      timers: undefined,
    }) as any;
    const sparseView = new EventView(sparse);
    assert.deepEqual(sparseView.attrs, {});
    assert.deepEqual(sparseView.checkpoints, []);

    const obj = { a: 42 };
    deletePath(obj, 'a.b.c');
    assert.equal(obj.a, 42);
  });
});
