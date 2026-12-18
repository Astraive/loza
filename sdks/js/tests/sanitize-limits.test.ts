import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event, Any, String as AttrString } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import {
  DeliveryError,
  extractError,
  normalizeErrorInfo,
  truncateErrorStack,
} from '../src/core/errors.ts';
import { EventView } from '../src/core/event-view.ts';
import { Logger } from '../src/core/logger.ts';
import { test as testConfig } from '../src/config/config.ts';
import { configure } from '../src/loza.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';
import { lozaKoaMiddleware } from '../src/middleware/koa.ts';
import { lozaHonoMiddleware } from '../src/middleware/hono.ts';

describe('sanitizeEvent security limits and edge cases', () => {
  it('enforces maxAttrCount and marks event as _truncated', () => {
    const event = new Event({ event: 'limit.count' }, 'svc', 'test');
    event.enrich(
      AttrString('a', '1'),
      AttrString('b', '2'),
      AttrString('c', '3'),
      AttrString('d', '4'),
    );

    const sanitized = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(sanitized.attrs.a, '1');
    assert.equal(sanitized.attrs.b, '2');
    assert.equal('c' in sanitized.attrs, false);
    assert.equal('d' in sanitized.attrs, false);
    assert.equal(sanitized.attrs._truncated, true);
    // Original event must remain untouched.
    assert.equal(event.attrs.d, '4');
  });

  it('truncates UTF-8 strings and message without splitting multi-byte codepoints', () => {
    const event = new Event({ event: 'limit.bytes', message: 'hello 🚀 world' }, 'svc', 'test');
    event.enrich(
      AttrString('ascii', 'abcdefghij'),
      AttrString('emoji', 'a🚀b'),
      Any('nullVal', null),
      Any('numVal', 42),
    );

    // 'a' (1 byte) + '🚀' (4 bytes) = 5 bytes; maxFieldBytes=4 should stop before '🚀'.
    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.ascii, 'abcd');
    assert.equal(sanitized.attrs.emoji, 'a');
    assert.equal(sanitized.attrs.nullVal, null);
    assert.equal(sanitized.attrs.numVal, 42);
    assert.equal(sanitized.message, 'hell');

    // Exact boundary keeps full multi-byte codepoint.
    const exact = sanitizeEvent(event, { maxFieldBytes: 5 });
    assert.equal(exact.attrs.emoji, 'a🚀');
  });

  it('enforces maxAttrsDepth on dotted keys, nested plain objects, null-proto objects, arrays, circular refs, and non-plain objects', () => {
    const nullProto = Object.create(null) as Record<string, unknown>;
    nullProto.inner = 'abcdef';

    const circularObj: Record<string, unknown> = { label: 'abcdef' };
    circularObj.self = circularObj;

    const circularArr: unknown[] = ['abcdef'];
    circularArr.push(circularArr);

    const createdAt = new Date('2026-01-01T00:00:00.000Z');

    const event = new Event({ event: 'limit.depth' }, 'svc', 'test');
    event.enrich(
      AttrString('a.b.c', 'too-deep-dotted'),
      AttrString('user.profile.bio', 'group-routed-kept'),
      Any('nested', { lvl2: { lvl3: 'dropped-at-depth' }, text: 'abcdef' }),
      Any('nullProto', nullProto),
      Any('circularObj', circularObj),
      Any('circularArr', circularArr),
      Any('createdAt', createdAt),
    );

    const sanitized = sanitizeEvent(event, { maxFieldBytes: 3, maxAttrsDepth: 2 });
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs['user.profile.bio'], 'gro');
    assert.equal(sanitized.attrs.nested.text, 'abc');
    assert.deepEqual(sanitized.attrs.nested.lvl2, {});
    assert.equal(sanitized.attrs.nullProto.inner, 'abc');
    assert.equal(sanitized.attrs.circularObj.label, 'abc');
    assert.equal(sanitized.attrs.circularArr[0], 'abc');
    assert.equal(sanitized.attrs.createdAt, createdAt);
  });

  it('handles empty limits, depth-only limits, and missing sensitive/hash keys', () => {
    const event = new Event({ event: 'limit.noop' }, 'svc', 'test');
    event.enrich(AttrString('keep', 'unchanged-string'));
    event.sensitiveKeys.add('missing_sensitive');
    event.hashKeys.add('missing_hash');

    const withEmptyLimits = sanitizeEvent(event, {});
    assert.equal(withEmptyLimits.attrs.keep, 'unchanged-string');
    assert.equal('missing_sensitive' in withEmptyLimits.attrs, false);
    assert.equal('missing_hash' in withEmptyLimits.attrs, false);

    const withDepthOnly = sanitizeEvent(event, { maxAttrsDepth: 3 });
    assert.equal(withDepthOnly.attrs.keep, 'unchanged-string');
  });
});

describe('error and EventView boundary branches', () => {
  it('covers truncateErrorStack, DeliveryError, normalizeErrorInfo, and extractError edge cases', () => {
    assert.equal(truncateErrorStack(undefined), undefined);

    const deliveryErr = new DeliveryError('sink failed');
    assert.equal(deliveryErr.name, 'DeliveryError');
    assert.equal(deliveryErr.cause, undefined);

    const normalized = normalizeErrorInfo({ type: 'CustomError', message: 'oops' });
    assert.deepEqual(normalized, { type: 'CustomError', message: 'oops' });

    const err = new Error('boom') as Error & { retryable?: boolean; cause?: unknown };
    err.retryable = true;
    err.cause = 'non-error-cause';
    err.stack = undefined;
    const extracted = extractError(err);
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'non-error-cause');
    assert.equal(extracted.stack, undefined);
  });

  it('clones and freezes Date values in EventView', () => {
    const dt = new Date('2026-06-01T12:00:00.000Z');
    const event = new Event({ event: 'view.date' }, 'svc', 'test');
    event.enrich(Any('when', dt));

    const view = new EventView(event);
    assert.ok(view.attrs.when instanceof Date);
    assert.equal(view.attrs.when.getTime(), dt.getTime());
    assert.notEqual(view.attrs.when, dt);
    assert.equal(Object.isFrozen(view.attrs.when), true);
  });
});

describe('Fastify middleware boundary branches', () => {
  it('handles missing URL, 500 error outcome, and duplicate reply settlement', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'fastify-svc', sink });
    const hook = lozaFastifyPlugin({ service: 'fastify-svc', logger });

    const callbacks: Array<() => void> = [];
    const reply = {
      statusCode: 500,
      then(onFulfilled: () => void) {
        callbacks.push(onFulfilled);
      },
    };

    const req: Record<string, any> = { method: 'GET', url: '' };
    hook(req, reply, () => {});
    assert.equal(callbacks.length, 1);
    // Invoke settlement callback twice to exercise idempotent settle guard.
    callbacks[0]();
    callbacks[0]();
    await new Promise(resolve => setTimeout(resolve, 10));

    assert.equal(sink.events.length, 1);
    assert.equal(req.lozaEvent.outcome, 'error');
    assert.equal(req.lozaEvent.path, '');
  });

  it('covers Koa and Hono 500 error outcomes and empty route fallbacks', async () => {
    const koaSink = new MemorySink();
    configure(testConfig('koa-err-svc').withSink(koaSink));
    await lozaKoaMiddleware({ service: 'koa-err-svc' })(
      { method: 'GET', path: '', headers: {}, socket: {}, status: 503 },
      async () => {},
    );
    assert.equal(koaSink.events.length, 1);

    const honoSink = new MemorySink();
    configure(testConfig('hono-err-svc').withSink(honoSink));
    await lozaHonoMiddleware({ service: 'hono-err-svc' })(
      {
        req: { method: 'GET', path: '', routePath: '', ip: '', header: () => '' },
        res: { status: 502 },
      },
      async () => {},
    );
    assert.equal(honoSink.events.length, 1);
  });
});

describe('Logger maxEventBytes security enforcement', () => {
  it('drops oversized events and invokes onDrop when dropOversizedEvents is true', async () => {
    const dropped: string[] = [];
    const sink = new MemorySink();
    const logger = new Logger({
      service: 'limit-svc',
      sink,
      statsHandler: {
        onDrop(reason: string) {
          dropped.push(reason);
        },
      },
      security: {
        redactByDefault: false,
        allowPII: true,
        maxEventBytes: 32,
        maxFieldBytes: 0,
        maxAttrCount: 0,
        maxAttrsDepth: 0,
        dropOversizedEvents: true,
      },
    });

    const ev = logger.startEvent({ event: 'oversized.drop', message: 'x'.repeat(128) });
    logger.finish(ev, 'success');
    const encoded = await logger.emit(ev);
    assert.equal(encoded, null);
    assert.deepEqual(dropped, ['oversized_event']);
    assert.equal(sink.events.length, 0);
  });

  it('throws when event exceeds maxEventBytes and dropOversizedEvents is false', async () => {
    const sink = new MemorySink();
    const logger = new Logger({
      service: 'limit-svc',
      sink,
      security: {
        redactByDefault: false,
        allowPII: true,
        maxEventBytes: 32,
        maxFieldBytes: 0,
        maxAttrCount: 0,
        maxAttrsDepth: 0,
        dropOversizedEvents: false,
      },
    });

    const ev = logger.startEvent({ event: 'oversized.throw', message: 'x'.repeat(128) });
    logger.finish(ev, 'success');
    await assert.rejects(() => logger.emit(ev), /event exceeds max_event_bytes/);
    assert.equal(sink.events.length, 0);
  });
});
