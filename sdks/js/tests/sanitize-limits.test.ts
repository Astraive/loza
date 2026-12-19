import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event, HashString, SensitiveString, String as AttrString } from '../src/core/event.ts';
import { EventView } from '../src/core/event-view.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import {
  DeliveryError,
  extractError,
  normalizeErrorInfo,
  truncateErrorStack,
} from '../src/core/errors.ts';
import { Logger, run as runDefault, configure } from '../src/core/logger.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';

describe('sanitizeEvent security limits and edge cases', () => {
  it('enforces maxAttrCount and marks _truncated', () => {
    const event = new Event({ event: 'limit.attrs' }, 'svc', 'test');
    event.set('a', 1);
    event.set('b', 2);
    event.set('c', 3);

    const sanitized = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(sanitized.attrs.a, 1);
    assert.equal(sanitized.attrs.b, 2);
    assert.equal('c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs._truncated, true);
    // Original event is untouched.
    assert.equal(event.attrs.c, 3);
  });

  it('truncates UTF-8 strings and message without splitting multibyte codepoints', () => {
    const event = new Event({ event: 'limit.bytes', message: 'héllo😀world' }, 'svc', 'test');
    // '中' is 3 bytes, '😀' is 4 bytes
    event.set('cjk', '中中中');
    event.set('emoji', 'a😀b');
    event.set('arr', ['中中', 42, { nested: '😀😀' }]);

    const sanitized = sanitizeEvent(event, { maxFieldBytes: 5 });
    assert.equal(sanitized.attrs.cjk, '中'); // 3 bytes; second '中' would be 6 > 5
    assert.equal(sanitized.attrs.emoji, 'a😀'); // 1 + 4 = 5 bytes
    assert.deepEqual(sanitized.attrs.arr, ['中', 42, { nested: '😀' }]);
    assert.equal(sanitized.message, 'héll'); // 'h'(1)+'é'(2)+'l'(1)+'l'(1) = 5 bytes
  });

  it('handles maxAttrsDepth for dotted keys, group-routed keys, plain objects, null-proto, non-plain objects, and cycles', () => {
    const event = new Event({ event: 'limit.depth' }, 'svc', 'test');
    const nullProto = Object.create(null);
    nullProto.inner = { tooDeep: 'x' };

    const cyclicObj: Record<string, unknown> = { label: 'loop' };
    cyclicObj.self = cyclicObj;

    const cyclicArr: unknown[] = ['item'];
    cyclicArr.push(cyclicArr);

    const when = new Date('2026-01-01T00:00:00.000Z');

    event.set('a.b.c', 'dropped-dotted-key');
    event.set('user.email', 'alice@example.com'); // group-routed -> keyDepth = 1
    event.set('nested', { level2: { level3: 'cut' } });
    event.set('nullProto', nullProto);
    event.set('dateVal', when);
    event.set('cyclicObj', cyclicObj);
    event.set('cyclicArr', cyclicArr);

    const sanitized = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs['user.email'], 'alice@example.com');
    assert.deepEqual(sanitized.attrs.nested, { level2: {} });
    assert.deepEqual(sanitized.attrs.nullProto, { inner: {} });
    assert.equal(sanitized.attrs.dateVal, when);
    assert.equal(sanitized.attrs.cyclicObj.label, 'loop');
    assert.equal(sanitized.attrs.cyclicObj.self.label, 'loop');
    assert.equal(sanitized.attrs.cyclicObj.self.self, sanitized.attrs.cyclicObj.self);
    assert.equal(sanitized.attrs.cyclicArr[0], 'item');
    assert.equal(sanitized.attrs.cyclicArr[1][0], 'item');
    assert.equal(sanitized.attrs.cyclicArr[1][1], sanitized.attrs.cyclicArr[1]);
  });

  it('handles empty limits, maxFieldBytes-only without depth cap, and deleted sensitive/hash keys', () => {
    const event = new Event({ event: 'limit.noop' }, 'svc', 'test');
    event.enrich(SensitiveString('secret', 's1'), HashString('email', 'a@b.com'));
    event.delete('secret');
    event.delete('email');
    event.set('deep', { a: { b: 'ok' } });

    const noopSanitized = sanitizeEvent(event, {});
    assert.deepEqual(noopSanitized.attrs.deep, { a: { b: 'ok' } });
    assert.equal('secret' in noopSanitized.attrs, false);
    assert.equal('email' in noopSanitized.attrs, false);

    const bytesOnly = sanitizeEvent(event, { maxFieldBytes: 100 });
    assert.deepEqual(bytesOnly.attrs.deep, { a: { b: 'ok' } });
  });
});

describe('Error helpers and EventView edge cases', () => {
  it('covers truncateErrorStack, DeliveryError without options, normalizeErrorInfo without stack, and extractError fallbacks', () => {
    assert.equal(truncateErrorStack(undefined), undefined);

    const deliveryErr = new DeliveryError('plain failure');
    assert.equal(deliveryErr.cause, undefined);

    const normalized = normalizeErrorInfo({ type: 'CustomError', message: 'boom' });
    assert.equal(normalized.stack, undefined);

    const err = new Error('transient') as Error & {
      retryable?: boolean;
      cause?: unknown;
    };
    err.retryable = true;
    err.cause = 'upstream-timeout';
    err.stack = undefined;

    const extracted = extractError(err);
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'upstream-timeout');
    assert.equal(extracted.stack, undefined);
  });

  it('preserves and freezes Date instances in EventView', () => {
    const event = new Event({ event: 'view.date' }, 'svc', 'test');
    const originalDate = new Date('2026-06-01T12:00:00.000Z');
    event.set('createdAt', originalDate);

    const view = new EventView(event);
    assert.ok(view.attrs.createdAt instanceof Date);
    assert.equal(view.attrs.createdAt.getTime(), originalDate.getTime());
    assert.notEqual(view.attrs.createdAt, originalDate);
    assert.equal(Object.isFrozen(view.attrs.createdAt), true);
  });
});

describe('Logger security limits and callback error branches', () => {
  it('drops oversized events when dropOversizedEvents is true and throws when false', async () => {
    const droppedReasons: string[] = [];
    const sink = new MemorySink();
    const droppingLogger = new Logger({
      ...testConfig(),
      sink,
      statsHandler: {
        onDrop: (reason: string) => droppedReasons.push(reason),
      },
      security: {
        maxEventBytes: 64,
        dropOversizedEvents: true,
      },
    });

    const ev1 = droppingLogger.startEvent({ event: 'oversized.drop' });
    ev1.enrich(AttrString('payload', 'x'.repeat(200)));
    ev1.finish('success');
    const res1 = await droppingLogger.emit(ev1);
    assert.equal(res1, null);
    assert.deepEqual(droppedReasons, ['oversized_event']);
    assert.equal(sink.events.length, 0);

    const throwingLogger = new Logger({
      ...testConfig(),
      sink,
      security: {
        maxEventBytes: 64,
        dropOversizedEvents: false,
      },
    });
    const ev2 = throwingLogger.startEvent({ event: 'oversized.throw' });
    ev2.enrich(AttrString('payload', 'x'.repeat(200)));
    ev2.finish('success');
    await assert.rejects(() => throwingLogger.emit(ev2), /exceeds max_event_bytes/);
  });

  it('wraps non-Error sink failures and respects already-finished events in runEvent/run', async () => {
    const failingLogger = new Logger({
      ...testConfig(),
      sink: {
        async write() {
          throw 'string-sink-failure';
        },
        async flush() {},
        async close() {},
      },
    });
    const ev = failingLogger.startEvent({ event: 'sink.nonerror' });
    ev.finish('success');
    await assert.rejects(() => failingLogger.emit(ev), /string-sink-failure/);

    const okSink = new MemorySink();
    const okLogger = new Logger({
      ...testConfig(),
      sink: okSink,
      redactor: payload => payload,
      security: { allowPII: true, redactByDefault: false },
    });

    await assert.rejects(
      () =>
        okLogger.runEvent({ event: 'runEvent.prefinished' }, ctx => {
          ctx.finish('partial');
          throw new Error('after-finish');
        }),
      /after-finish/,
    );

    const evRun = okLogger.startEvent({ event: 'run.prefinished' });
    await assert.rejects(
      () =>
        okLogger.run(evRun, ctx => {
          ctx.finish('partial');
          throw new Error('run-after-finish');
        }),
      /run-after-finish/,
    );

    configure({ ...testConfig(), sink: okSink });
    const evDefault = okLogger.startEvent({ event: 'default.prefinished' });
    await assert.rejects(
      () =>
        runDefault(evDefault, () => {
          evDefault.finish('partial');
          throw new Error('default-after-finish');
        }),
      /default-after-finish/,
    );
  });

  it('records error outcome for 5xx responses and empty URL in Fastify plugin', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ ...testConfig(), sink });
    const onRequest = lozaFastifyPlugin({ logger, service: 'fastify-svc' });

    const req: Record<string, unknown> = { method: 'POST' };
    let resolveReply!: () => void;
    const reply = Object.assign(
      new Promise<void>(resolve => {
        resolveReply = resolve;
      }),
      { statusCode: 503 },
    );

    onRequest(req, reply, () => {});
    resolveReply();
    await new Promise(resolve => setTimeout(resolve, 10));

    assert.equal(sink.events.length, 1);
    const parsed = JSON.parse(sink.events[0]);
    assert.equal(parsed.outcome, 'error');
    assert.equal(parsed.http?.path ?? parsed.path ?? '', '');
  });
});
