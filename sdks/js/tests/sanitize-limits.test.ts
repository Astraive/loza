import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { DeliveryError, extractError, normalizeErrorInfo, truncateErrorStack } from '../src/core/errors.ts';
import { Event, HashString, SensitiveString } from '../src/core/event.ts';
import { Logger } from '../src/core/logger.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';

describe('sanitizeEvent limits and value traversal', () => {
  it('enforces maxAttrCount and marks trimmed attrs with _truncated', () => {
    const event = new Event({ event: 'limit.count' }, 'svc', 'test');
    event.set('a', '1');
    event.set('b', '2');
    event.set('c', '3');

    const sanitized = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(sanitized.attrs.a, '1');
    assert.equal(sanitized.attrs.b, '2');
    assert.equal('c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs._truncated, true);
  });

  it('truncates UTF-8 strings and message without splitting multibyte codepoints', () => {
    const event = new Event({ event: 'limit.bytes', message: 'hello 😀 world' }, 'svc', 'test');
    event.set('emoji', 'a😀b');
    event.set('short', 'ok');

    // 'a' (1 byte) + '😀' (4 bytes) = 5 bytes; maxFieldBytes=4 must keep only 'a'
    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.emoji, 'a');
    assert.equal(sanitized.attrs.short, 'ok');
    assert.equal(sanitized.message, 'hell');

    // Exact boundary keeps full emoji
    const exact = sanitizeEvent(event, { maxFieldBytes: 5 });
    assert.equal(exact.attrs.emoji, 'a😀');
  });

  it('enforces maxAttrsDepth for dotted keys, group-routed keys, and nested objects', () => {
    const event = new Event({ event: 'limit.depth' }, 'svc', 'test');
    event.set('a.b.c', 'too-deep');
    event.set('user.profile', 'group-routed');
    event.set('nested', { level2: { level3: 'drop-me' } });

    const nullProto = Object.create(null) as Record<string, unknown>;
    nullProto.leaf = 'abcdefgh';
    event.set('nullProto', nullProto);

    const sanitized = sanitizeEvent(event, { maxAttrsDepth: 2, maxFieldBytes: 5 });
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs['user.profile'], 'group');
    assert.deepEqual(sanitized.attrs.nested, { level2: {} });
    assert.deepEqual(sanitized.attrs.nullProto, { leaf: 'abcde' });
  });

  it('handles arrays, non-plain objects, primitives, and cyclic references safely', () => {
    const event = new Event({ event: 'limit.complex' }, 'svc', 'test');
    const cyclicObj: Record<string, unknown> = { label: 'abcdef' };
    cyclicObj.self = cyclicObj;

    const cyclicArr: unknown[] = ['abcdef', 42, null];
    cyclicArr.push(cyclicArr);

    const now = new Date('2026-01-01T00:00:00Z');
    event.set('cyclicObj', cyclicObj);
    event.set('cyclicArr', cyclicArr);
    event.set('date', now);
    event.set('num', 123);

    // maxFieldBytes = 0 with maxAttrsDepth > 0 exercises the string no-truncation branch
    const depthOnly = sanitizeEvent(event, { maxAttrsDepth: 5 });
    assert.equal((depthOnly.attrs.cyclicObj as Record<string, unknown>).label, 'abcdef');
    assert.equal(depthOnly.attrs.date, now);
    assert.equal(depthOnly.attrs.num, 123);

    // maxFieldBytes > 0 truncates strings inside arrays and objects while preserving cycles
    const bounded = sanitizeEvent(event, { maxFieldBytes: 3, maxAttrsDepth: 5 });
    const outObj = bounded.attrs.cyclicObj as Record<string, unknown>;
    assert.equal(outObj.label, 'abc');
    const selfRef = outObj.self as Record<string, unknown>;
    assert.equal(selfRef.self, selfRef);

    const outArr = bounded.attrs.cyclicArr as unknown[];
    assert.equal(outArr[0], 'abc');
    assert.equal(outArr[1], 42);
    assert.equal(outArr[2], null);
    const selfArr = outArr[3] as unknown[];
    assert.equal(selfArr[3], selfArr);
  });

  it('handles empty limits object and missing sensitive/hash keys', () => {
    const event = new Event({ event: 'limit.empty' }, 'svc', 'test');
    event.enrich(SensitiveString('secret', 's1'), HashString('email', 'a@b.com'));
    delete event.attrs.secret;
    delete event.attrs.email;

    const sanitized = sanitizeEvent(event, {});
    assert.equal('secret' in sanitized.attrs, false);
    assert.equal('email' in sanitized.attrs, false);
  });
});

describe('error helpers edge cases', () => {
  it('covers undefined stack, DeliveryError without options, and legacy retryable/cause', () => {
    assert.equal(truncateErrorStack(undefined), undefined);

    const deliveryErr = new DeliveryError('write failed');
    assert.equal(deliveryErr.name, 'DeliveryError');
    assert.equal(deliveryErr.cause, undefined);

    const normalized = normalizeErrorInfo({ type: 'CustomError', message: 'boom' });
    assert.deepEqual(normalized, { type: 'CustomError', message: 'boom' });

    const err = new Error('legacy') as Error & { retryable?: boolean; cause?: unknown };
    err.retryable = true;
    err.cause = 'non-error-cause';
    err.stack = undefined;
    const extracted = extractError(err);
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'non-error-cause');
    assert.equal(extracted.stack, undefined);
  });
});

describe('logger oversized event and failure edge cases', () => {
  it('drops oversized events when dropOversizedEvents is true and throws when false', async () => {
    const dropped: string[] = [];
    const sink = new MemorySink();
    const dropLogger = new Logger({
      service: 'svc',
      sink,
      statsHandler: {
        onDrop: (reason: string) => dropped.push(reason),
      },
      security: {
        redactByDefault: false,
        allowPII: true,
        maxEventBytes: 32,
        dropOversizedEvents: true,
        maxFieldBytes: 0,
        maxAttrCount: 0,
        maxAttrsDepth: 0,
        strictMode: false,
      },
    });

    const ev = dropLogger.startEvent({ event: 'oversized.drop', message: 'x'.repeat(100) });
    ev.finish('success');
    const result = await dropLogger.emit(ev);
    assert.equal(result, null);
    assert.deepEqual(dropped, ['oversized_event']);

    const throwLogger = new Logger({
      service: 'svc',
      sink,
      security: {
        redactByDefault: false,
        allowPII: true,
        maxEventBytes: 32,
        dropOversizedEvents: false,
        maxFieldBytes: 0,
        maxAttrCount: 0,
        maxAttrsDepth: 0,
        strictMode: false,
      },
    });

    const ev2 = throwLogger.startEvent({ event: 'oversized.throw', message: 'y'.repeat(100) });
    ev2.finish('success');
    await assert.rejects(() => throwLogger.emit(ev2), /exceeds max_event_bytes/);
  });

  it('handles non-Error sink failures and already-finished events in runEvent/run', async () => {
    const failingSink = {
      name: () => 'fail',
      write: async () => {
        throw 'raw-string-error';
      },
      flush: async () => {},
      close: async () => {},
    };
    const logger = new Logger({ service: 'svc', sink: failingSink });
    const ev = logger.startEvent({ event: 'sink.fail' });
    ev.finish('success');
    await assert.rejects(() => logger.emit(ev), /raw-string-error/);

    const sink = new MemorySink();
    const okLogger = new Logger({ service: 'svc', sink });
    await assert.rejects(
      () =>
        okLogger.runEvent({ event: 'already.finished.runEvent' }, (ctx) => {
          ctx.finish('error');
          throw new Error('after-finish');
        }),
      /after-finish/,
    );

    const manual = okLogger.startEvent({ event: 'already.finished.run' });
    await assert.rejects(
      () =>
        okLogger.run(manual, (ctx) => {
          ctx.finish('error');
          throw new Error('after-finish-run');
        }),
      /after-finish-run/,
    );
  });
});

describe('fastify middleware edge cases', () => {
  it('handles empty URL, 5xx error outcome, and duplicate settle calls', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'svc', sink });
    const hook = lozaFastifyPlugin({ service: 'svc', logger });

    const req = { method: 'GET', url: '', headers: {}, ip: '127.0.0.1' };
    const reply = {
      statusCode: 503,
      // biome-ignore lint/suspicious/noThenProperty: Fastify reply is intentionally thenable
      then(onFulfilled: () => void, onRejected: (err: Error) => void) {
        onFulfilled();
        // Second invocation hits the `if (settled) return;` guard
        onRejected(new Error('late-error'));
      },
    };

    hook(req, reply);
    await new Promise((r) => setTimeout(r, 10));

    assert.equal(sink.events.length, 1);
    const parsed = JSON.parse(sink.events[0]);
    assert.equal(parsed.outcome, 'error');
    assert.equal(parsed.attrs?.status_code ?? parsed.status_code, 503);
  });
});
