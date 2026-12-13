import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { SecurityLimiter } from '../src/config/security.ts';
import { Event } from '../src/core/event.ts';
import { DeliveryError, extractError, normalizeErrorInfo, truncateErrorStack } from '../src/core/errors.ts';
import { Logger } from '../src/core/logger.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { MemorySink, OtlpSink } from '../src/sinks/standard-sinks.ts';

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

  it('enforces sanitizeEvent maxFieldBytes, maxAttrCount, and maxAttrsDepth limits', () => {
    const ev = new Event({ service: 'svc', event: 'test', kind: 'event', message: 'hello world' });
    const cyclic: Record<string, any> = { keep: 'abcde' };
    cyclic.self = cyclic;
    const when = new Date('2026-01-01T00:00:00Z');
    ev.attrs = {
      short: 'ok',
      long: '中中中',
      arr: ['abcdef', 42, null],
      nested: { level2: { level3: 'deep' } },
      'a.b.c': 'too-deep-dotted',
      'user.name': 'alice-long-name',
      date: when,
      cyclic,
    };

    const sanitized = sanitizeEvent(ev, { maxFieldBytes: 4, maxAttrsDepth: 2 });
    assert.equal(sanitized.attrs.short, 'ok');
    assert.equal(sanitized.attrs.long, '中');
    assert.deepEqual(sanitized.attrs.arr, ['abcd', 42, null]);
    assert.deepEqual(sanitized.attrs.nested, { level2: {} });
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs['user.name'], 'alic');
    assert.equal(sanitized.attrs.date, when);
    assert.equal(sanitized.message, 'hell');

    const countTrimmed = sanitizeEvent(ev, { maxAttrCount: 2 });
    assert.equal(countTrimmed.attrs._truncated, true);
    assert.equal(Object.keys(countTrimmed.attrs).length, 3);

    const depthOnly = sanitizeEvent(ev, { maxAttrsDepth: 2 });
    assert.equal(depthOnly.attrs.long, '中中中');

    // Cover sensitive/hash/drop key branches (present + absent) and null-prototype objects.
    const ev2 = new Event({ service: 'svc', event: 'test', kind: 'event' });
    const nullProto = Object.create(null);
    nullProto.k = 'abcdef';
    ev2.attrs = { secret: 's', hashed: 'h', dropped: 'd', nullProto };
    ev2.sensitiveKeys.add('secret');
    ev2.sensitiveKeys.add('missing_secret');
    ev2.hashKeys.add('hashed');
    ev2.hashKeys.add('missing_hashed');
    ev2.droppedKeys.add('dropped');
    const s2 = sanitizeEvent(ev2, { maxFieldBytes: 3 });
    assert.equal(s2.attrs.secret, '[RE');
    assert.equal('dropped' in s2.attrs, false);
    assert.equal(s2.attrs.nullProto.k, 'abc');
    assert.ok(sanitizeEvent(ev2, {}));
  });

  it('extracts and normalizes error metadata variants', () => {
    const legacyErr: any = new Error('boom');
    legacyErr.name = '';
    legacyErr.code = 'E_TEMP';
    legacyErr.retryable = true;
    legacyErr.cause = 'root cause string';
    const extracted = extractError(legacyErr);
    assert.equal(extracted.type, 'Error');
    assert.equal(extracted.code, 'E_TEMP');
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'root cause string');

    const nonErr = extractError('plain failure');
    assert.equal(nonErr.type, 'Error');
    assert.equal(nonErr.message, 'plain failure');

    const norm = normalizeErrorInfo({
      type: 'CustomError',
      message: 'failed',
      code: 'E_FAIL',
      cause: 'inner',
      stack: 'line1\nline2',
      ...({ retryable: false } as any),
    });
    assert.equal(norm.retriable, false);
    assert.equal(norm.code, 'E_FAIL');
    assert.equal(norm.cause, 'inner');
    assert.equal(norm.stack, 'line1\nline2');

    assert.equal(truncateErrorStack(undefined), undefined);
    const bareDelivery = new DeliveryError('plain delivery');
    assert.equal(bareDelivery.cause, undefined);
    const noStackErr = new Error('no stack');
    noStackErr.stack = undefined;
    assert.equal(extractError(noStackErr).stack, undefined);
    assert.equal(normalizeErrorInfo({ type: 'E', message: 'm' }).stack, undefined);
    assert.equal(new OtlpSink().name(), 'otlp');
  });

  it('enforces Logger maxEventBytes drop and throw modes and non-Error sink failures', async () => {
    const droppedReasons: string[] = [];
    const sink = new MemorySink();
    const dropLogger = new Logger({
      service: 'svc',
      sink,
      security: { maxEventBytes: 64, dropOversizedEvents: true },
      statsHandler: { onDrop: (reason: string) => droppedReasons.push(reason) },
    });
    const ev1 = dropLogger.startEvent({ event: 'oversized.drop', kind: 'event' });
    dropLogger.finish(ev1, 'success');
    const res = await dropLogger.emit(ev1);
    assert.equal(res, null);
    assert.deepEqual(droppedReasons, ['oversized_event']);
    assert.equal(sink.events.length, 0);

    const throwLogger = new Logger({
      service: 'svc',
      sink,
      security: { maxEventBytes: 64, dropOversizedEvents: false },
    });
    const ev2 = throwLogger.startEvent({ event: 'oversized.throw', kind: 'event' });
    throwLogger.finish(ev2, 'success');
    await assert.rejects(() => throwLogger.emit(ev2), /exceeds max_event_bytes/);

    const failLogger = new Logger({
      service: 'svc',
      sink: { name: () => 'fail', write: () => { throw 'raw-string-error'; } },
    });
    const ev3 = failLogger.startEvent({ event: 'sink.fail', kind: 'event' });
    failLogger.finish(ev3, 'success');
    await assert.rejects(() => failLogger.emit(ev3), /sink write failed: raw-string-error/);
  });
});
