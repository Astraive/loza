import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { SecurityLimiter } from '../src/config/security.ts';
import { Event } from '../src/core/event.ts';
import { extractError } from '../src/core/errors.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { Logger } from '../src/core/logger.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';

describe('SecurityLimiter UTF-8 byte limits', () => {
  it('measures maxFieldBytes in UTF-8 bytes, not UTF-16 code units', () => {
    const limiter = new SecurityLimiter({ maxFieldBytes: 3 });

    // ASCII: code-unit length and byte length agree (unchanged behavior).
    assert.equal(limiter.isFieldOversized('123'), false);
    assert.equal(limiter.isFieldOversized('1234'), true);

    // 3-byte BMP chars: 2 code units but 6 UTF-8 bytes — over the 3-byte cap.
    assert.equal(limiter.isFieldOversized('中'), false); // exactly 3 bytes: at the cap
    assert.equal(limiter.isFieldOversized('中中'), true); // 2 units, 6 bytes

    // 4-byte astral chars (emoji): 2 code units (surrogate pair) but 4 bytes.
    assert.equal(limiter.isFieldOversized('😀'), true);
  });

  it('measures maxEventBytes in UTF-8 bytes when deciding to drop', () => {
    const limiter = new SecurityLimiter({ maxEventBytes: 3 });

    assert.equal(limiter.shouldDrop('123', 0), false);
    assert.equal(limiter.shouldDrop('1234', 0), true);

    // 6 bytes but only 2 UTF-16 code units: must be dropped.
    assert.equal(limiter.shouldDrop('中中', 0), true);

    // A 4-byte emoji is a 2-code-unit surrogate pair: must be dropped.
    assert.equal(limiter.shouldDrop('😀', 0), true);

    // attrCount is still evaluated independently of byte size.
    assert.equal(limiter.shouldDrop('1', 1), false);
  });

  it('enforces the default maxEventBytes cap against multibyte payloads', () => {
    const limiter = new SecurityLimiter(); // maxEventBytes = 262144
    // 100_000 code units but 300_000 UTF-8 bytes: over the default cap.
    assert.equal(limiter.shouldDrop('中'.repeat(100_000), 0), true);
    // Well under the cap even in bytes: must not be dropped.
    assert.equal(limiter.shouldDrop('中'.repeat(10), 0), false);
  });
});

describe('sanitizeEvent security limits', () => {
  it('enforces maxAttrCount, maxFieldBytes, and maxAttrsDepth across strings, arrays, objects, and circular refs', () => {
    const ev = new Event('test', 'svc');
    ev.message = '中中中';
    ev.attrs = {
      a: '中中',
      b: 'ok',
      c: 'dropped-by-count',
    };
    const countTrimmed = sanitizeEvent(ev, { maxAttrCount: 2, maxFieldBytes: 4 });
    assert.equal(countTrimmed.attrs._truncated, true);
    assert.equal(countTrimmed.attrs.a, '中');
    assert.equal(countTrimmed.attrs.b, 'ok');
    assert.equal('c' in countTrimmed.attrs, false);
    assert.equal(countTrimmed.message, '中');

    const complex = new Event('test', 'svc');
    const circular: Record<string, any> = { name: 'abcdef' };
    circular.self = circular;
    const dateVal = new Date('2026-01-01T00:00:00Z');
    complex.attrs = {
      'user.id': 'u123456',
      'deep.a.b.c': 'too-deep',
      nested: { inner: { leaf: 'value' }, ok: '123456' },
      arr: ['123456', 42, null, dateVal],
      circ: circular,
      nullProto: Object.assign(Object.create(null), { k: '123456' }),
    };

    const limited = sanitizeEvent(complex, { maxFieldBytes: 4, maxAttrsDepth: 2 });
    assert.equal(limited.attrs['user.id'], 'u123');
    assert.equal('deep.a.b.c' in limited.attrs, false);
    assert.deepEqual(limited.attrs.nested, { inner: {}, ok: '1234' });
    assert.deepEqual(limited.attrs.arr, ['1234', 42, null, dateVal]);
    assert.equal(limited.attrs.circ.name, 'abcd');
    assert.equal(limited.attrs.circ.self.self, limited.attrs.circ.self);
    assert.equal(limited.attrs.nullProto.k, '1234');

    // maxAttrsDepth only (maxFieldBytes = 0) preserves string length while enforcing depth
    const depthOnly = sanitizeEvent(complex, { maxAttrsDepth: 2 });
    assert.equal(depthOnly.attrs['user.id'], 'u123456');
    assert.equal('deep.a.b.c' in depthOnly.attrs, false);

    // Under-limit maxAttrCount without field/depth limits, plus absent sensitive/hash keys
    const underLimit = new Event('test', 'svc');
    underLimit.attrs = { keep: 'ok' };
    underLimit.sensitiveKeys.add('missing_secret');
    underLimit.hashKeys.add('missing_hash');
    const kept = sanitizeEvent(underLimit, { maxAttrCount: 5 });
    assert.equal(kept.attrs.keep, 'ok');
    assert.equal('_truncated' in kept.attrs, false);
  });

  it('handles Logger maxEventBytes drop and error paths', async () => {
    const dropped: string[] = [];
    const dropSink = new MemorySink();
    const dropCfg = testConfig('svc')
      .withSink(dropSink)
      .withStatsHandler({
        onDrop: (reason: string) => dropped.push(reason),
      });
    dropCfg.security = { ...dropCfg.security, maxEventBytes: 64, dropOversizedEvents: true };
    const dropLogger = new Logger(dropCfg);
    const dropCtx = dropLogger.startEvent({ name: 'big.event' });
    dropLogger.enrich(dropCtx, { key: 'payload', value: 'x'.repeat(200) });
    dropLogger.finish(dropCtx, 'success');
    const res = await dropLogger.emit(dropCtx);
    assert.equal(res, null);
    assert.equal(dropSink.events.length, 0);
    assert.deepEqual(dropped, ['oversized_event']);

    const errors: unknown[] = [];
    const errSink = new MemorySink();
    const errCfg = testConfig('svc')
      .withSink(errSink)
      .withStatsHandler({
        onError: (err: unknown) => errors.push(err),
      });
    errCfg.security = { ...errCfg.security, maxEventBytes: 64, dropOversizedEvents: false };
    const errLogger = new Logger(errCfg);
    const errCtx = errLogger.startEvent({ name: 'big.event' });
    errLogger.enrich(errCtx, { key: 'payload', value: 'x'.repeat(200) });
    errLogger.finish(errCtx, 'success');
    await assert.rejects(() => errLogger.emit(errCtx), /exceeds max_event_bytes/);
    assert.equal(errors.length, 1);
  });

  it('extractError handles retryable alias, non-Error cause, and empty error name', () => {
    const err = Object.assign(new Error('transient failure'), {
      name: '',
      retryable: true,
      cause: 'upstream timeout',
    });
    const info = extractError(err);
    assert.equal(info.type, 'Error');
    assert.equal(info.retriable, true);
    assert.equal(info.cause, 'upstream timeout');
  });
});
