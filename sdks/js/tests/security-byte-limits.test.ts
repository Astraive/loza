import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { SecurityLimiter } from '../src/config/security.ts';
import { Event } from '../src/core/event.ts';
import { Logger } from '../src/core/logger.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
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
  it('enforces maxAttrCount, maxFieldBytes, and maxAttrsDepth without mutating the source event', () => {
    const ev = new Event({ event: 'sec.limits', service: 'svc', message: 'hello中🚀world' }, 'svc', 'test');
    ev.attrs = {
      a: 'short',
      b: '中🚀abc',
      c: 42,
      d: null,
      arr: ['中🚀abc', 7],
      nested: { deep: { tooDeep: 'x' } },
      'user.email': 'alice@example.com',
      'x.y.z.w': 'dropped-by-depth',
      when: new Date('2027-01-01T00:00:00Z'),
    };

    const limited = sanitizeEvent(ev, {
      maxFieldBytes: 5,
      maxAttrsDepth: 2,
    });

    assert.equal(limited.attrs.a, 'short');
    assert.equal(limited.attrs.b, '中');
    assert.equal(limited.attrs.c, 42);
    assert.equal(limited.attrs.d, null);
    assert.deepEqual(limited.attrs.arr, ['中', 7]);
    assert.deepEqual(limited.attrs.nested, { deep: {} });
    assert.equal(limited.attrs['user.email'], 'alice');
    assert.equal('x.y.z.w' in limited.attrs, false);
    assert.ok(limited.attrs.when instanceof Date);
    assert.equal(limited.message, 'hello');
    // Original event is untouched.
    assert.equal(ev.message, 'hello中🚀world');

    // Enforce maxAttrCount truncation and under-limit pass-through.
    const countLimited = sanitizeEvent(ev, { maxAttrCount: 2 });
    assert.equal(countLimited.attrs._truncated, true);
    assert.equal(Object.keys(countLimited.attrs).length, 3); // 2 kept + _truncated

    const underCount = sanitizeEvent(ev, { maxAttrCount: 100 });
    assert.equal(underCount.attrs._truncated, undefined);

    // Missing sensitive/hash keys, maxFieldBytes=0 with maxAttrsDepth, and empty message.
    const evSparse = new Event({ event: 'sec.sparse', service: 'svc' }, 'svc', 'test');
    evSparse.sensitiveKeys.add('absent_sensitive');
    evSparse.hashKeys.add('absent_hash');
    evSparse.attrs = { text: 'untouched' };
    const sparseDepthOnly = sanitizeEvent(evSparse, { maxAttrsDepth: 2 });
    assert.equal(sparseDepthOnly.attrs.text, 'untouched');
    const sparseBytesEmptyMsg = sanitizeEvent(evSparse, { maxFieldBytes: 5 });
    assert.equal(sparseBytesEmptyMsg.attrs.text, 'untou');
    assert.equal(sparseBytesEmptyMsg.message, '');

    // Circular object references are handled safely without infinite recursion.
    const circ: Record<string, any> = { label: 'loop' };
    circ.self = circ;
    const evCirc = new Event({ event: 'sec.circ', service: 'svc' }, 'svc', 'test');
    evCirc.attrs = { circ };
    const sanitizedCirc = sanitizeEvent(evCirc, { maxAttrsDepth: 4 });
    assert.equal(sanitizedCirc.attrs.circ.label, 'loop');
    assert.equal(sanitizedCirc.attrs.circ.self.label, 'loop');
  });

  it('drops or rejects oversized events in Logger.emit according to dropOversizedEvents', async () => {
    const drops: string[] = [];
    const sinkDrop = new MemorySink();
    const dropLogger = new Logger({
      service: 'svc',
      sink: sinkDrop,
      security: { maxEventBytes: 32, dropOversizedEvents: true },
      statsHandler: { onDrop: (reason: string) => drops.push(reason) },
    });
    const ev1 = dropLogger.startEvent({ event: 'oversized.drop' });
    ev1.finish('success');
    await dropLogger.emit(ev1);
    assert.equal(sinkDrop.getLength(), 0);
    assert.deepEqual(drops, ['oversized_event']);

    const sinkReject = new MemorySink();
    const rejectLogger = new Logger({
      service: 'svc',
      sink: sinkReject,
      security: { maxEventBytes: 32, dropOversizedEvents: false },
    });
    const ev2 = rejectLogger.startEvent({ event: 'oversized.reject' });
    ev2.finish('success');
    await assert.rejects(() => rejectLogger.emit(ev2), /exceeds max_event_bytes/);
    assert.equal(sinkReject.getLength(), 0);
  });
});
