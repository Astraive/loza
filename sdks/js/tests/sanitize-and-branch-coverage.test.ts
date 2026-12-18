import { describe, it } from 'bun:test';
import assert from 'node:assert/strict';
import { Event } from '../src/core/event.ts';
import { EventView } from '../src/core/event-view.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import {
  DeliveryError,
  MAX_ERROR_STACK_LENGTH,
  extractError,
  normalizeErrorInfo,
  truncateErrorStack,
} from '../src/core/errors.ts';
import { DefaultSchema } from '../src/core/schema.ts';
import { Logger } from '../src/core/logger.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';

describe('sanitizeEvent limits and value traversal', () => {
  it('enforces maxAttrCount, maxFieldBytes, maxAttrsDepth, arrays, circular refs, and non-plain objects', () => {
    const ev = new Event({ event: 'sanitize.test', service: 'svc' });
    ev.message = 'héllo 🌍 world';
    ev.attrs.keep_short = 'ok';
    ev.attrs.long_utf8 = 'a🚀b🚀c';
    ev.attrs.num = 42;
    ev.attrs.nil = null;
    ev.attrs.date = new Date('2026-01-01T00:00:00Z');
    ev.attrs.arr = ['a🚀b🚀c', 7, { nested: 'a🚀b🚀c' }];
    ev.attrs.null_proto = Object.assign(Object.create(null), { k: 'a🚀b🚀c' });
    ev.attrs['user.email'] = 'alice@example.com';
    ev.attrs['a.b.c'] = 'too-deep';

    const circ: Record<string, any> = { name: 'loop' };
    circ.self = circ;
    ev.attrs.circular = circ;

    ev.sensitiveKeys.add('missing_sensitive');
    ev.hashKeys.add('missing_hash');
    ev.droppedKeys.add('num');

    // Enforce maxFieldBytes + maxAttrsDepth without maxAttrCount
    const sanitized = sanitizeEvent(ev, { maxFieldBytes: 6, maxAttrsDepth: 2 });
    assert.equal(sanitized.message, 'héllo');
    assert.equal(sanitized.attrs.long_utf8, 'a🚀b');
    assert.equal(sanitized.attrs.keep_short, 'ok');
    assert.equal(sanitized.attrs.num, undefined);
    assert.equal(sanitized.attrs.nil, null);
    assert.ok(sanitized.attrs.date instanceof Date);
    assert.equal(sanitized.attrs.arr[0], 'a🚀b');
    assert.equal(sanitized.attrs.arr[1], 7);
    assert.deepEqual(sanitized.attrs.arr[2], { nested: 'a🚀b' });
    assert.equal(sanitized.attrs.null_proto.k, 'a🚀b');
    assert.equal(sanitized.attrs['user.email'], 'alice@');
    assert.equal(sanitized.attrs['a.b.c'], undefined);
    assert.equal(sanitized.attrs.circular.self.self, sanitized.attrs.circular.self);

    // Depth limit hits nested plain object directly (with maxFieldBytes omitted)
    const deep = new Event({ event: 'deep', service: 'svc' });
    deep.attrs.label = 'kept-without-truncation';
    deep.attrs.obj = { level2: { level3: 'cut' } };
    const deepSanitized = sanitizeEvent(deep, { maxAttrsDepth: 2 });
    assert.equal(deepSanitized.attrs.label, 'kept-without-truncation');
    assert.deepEqual(deepSanitized.attrs.obj, { level2: {} });

    // Circular reference when depth is unbounded (maxFieldBytes only)
    const circOnly = new Event({ event: 'circ', service: 'svc' });
    const cObj: Record<string, any> = { text: '1234567890' };
    cObj.self = cObj;
    circOnly.attrs.c = cObj;
    const circSanitized = sanitizeEvent(circOnly, { maxFieldBytes: 4 });
    assert.equal(circSanitized.attrs.c.text, '1234');
    assert.equal(circSanitized.attrs.c.self.self, circSanitized.attrs.c.self);

    // Enforce maxAttrCount trimming and non-exceeding path
    const many = new Event({ event: 'many', service: 'svc' });
    many.attrs.k1 = 'v1';
    many.attrs.k2 = 'v2';
    many.attrs.k3 = 'v3';
    const trimmed = sanitizeEvent(many, { maxAttrCount: 2 });
    assert.equal(trimmed.attrs.k1, 'v1');
    assert.equal(trimmed.attrs.k2, 'v2');
    assert.equal(trimmed.attrs.k3, undefined);
    assert.equal(trimmed.attrs._truncated, true);

    const underCap = sanitizeEvent(many, { maxAttrCount: 5 });
    assert.equal(underCap.attrs.k3, 'v3');
    assert.equal(underCap.attrs._truncated, undefined);

    // Limits object with all zeroes is a no-op
    const unchanged = sanitizeEvent(many, {});
    assert.equal(unchanged.attrs.k3, 'v3');
    assert.equal(unchanged.attrs._truncated, undefined);
  });
});

describe('errors helpers branch coverage', () => {
  it('handles truncateErrorStack, normalizeErrorInfo, DeliveryError, and extractError edge cases', () => {
    assert.equal(truncateErrorStack(undefined), undefined);
    assert.equal(truncateErrorStack('short'), 'short');
    const longStack = 'x'.repeat(MAX_ERROR_STACK_LENGTH + 50);
    assert.equal(truncateErrorStack(longStack)?.length, MAX_ERROR_STACK_LENGTH);

    const norm = normalizeErrorInfo({
      type: 'CustomErr',
      message: 'failed',
      code: 'E_FAIL',
      cause: 'root',
      stack: longStack,
      ...({ retryable: true } as any),
    });
    assert.equal(norm.code, 'E_FAIL');
    assert.equal(norm.retriable, true);
    assert.equal(norm.cause, 'root');
    assert.equal(norm.stack?.length, MAX_ERROR_STACK_LENGTH);

    const minimalNorm = normalizeErrorInfo({ type: 'Minimal', message: 'ok' });
    assert.equal(minimalNorm.stack, undefined);
    assert.equal(minimalNorm.code, undefined);

    const errWithRetryable: any = new Error('boom');
    errWithRetryable.name = '';
    errWithRetryable.code = 'E_RETRY';
    errWithRetryable.retryable = true;
    errWithRetryable.cause = new Error('inner');
    const extracted = extractError(errWithRetryable);
    assert.equal(extracted.type, 'Error');
    assert.equal(extracted.code, 'E_RETRY');
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'inner');

    const errStringCause: any = new Error('boom2');
    errStringCause.retriable = false;
    errStringCause.cause = 'string-cause';
    errStringCause.stack = undefined;
    const extracted2 = extractError(errStringCause);
    assert.equal(extracted2.retriable, false);
    assert.equal(extracted2.cause, 'string-cause');
    assert.equal(extracted2.stack, undefined);

    assert.deepEqual(extractError('plain-error'), { type: 'Error', message: 'plain-error' });

    const d1 = new DeliveryError('no cause');
    assert.equal(d1.cause, undefined);
    const d2 = new DeliveryError('with cause', { cause: 'net' });
    assert.equal(d2.cause, 'net');
  });
});

describe('DefaultSchema http attr fallback and Fastify middleware edge cases', () => {
  it('promotes http.* attrs to top-level HTTP fields when view fields are unset', () => {
    const ev = new Event({ event: 'http.req', service: 'svc' });
    ev.attrs['http.method'] = 'PATCH';
    ev.attrs['http.path'] = '/items/9';
    ev.attrs['http.route'] = '/items/:id';
    ev.attrs['http.status_code'] = 202;

    const encoded = new DefaultSchema().encode(new EventView(ev));
    assert.equal(encoded.method, 'PATCH');
    assert.equal(encoded.path, '/items/9');
    assert.equal(encoded.route, '/items/:id');
    assert.equal(encoded.status_code, 202);
    assert.deepEqual(encoded.http, {
      method: 'PATCH',
      path: '/items/9',
      route: '/items/:id',
      status_code: 202,
    });
  });

  it('handles 5xx responses, rejected replies, and missing optional Fastify fields', async () => {
    const sink = new MemorySink();
    const logger = new Logger(testConfig('fastify-edge').withSink(sink));
    const hook = lozaFastifyPlugin({ service: 'fastify-edge', logger });

    // 500 response without url or done callback
    const reply500: any = Object.assign(Promise.resolve(), { statusCode: 500 });
    hook({ method: 'GET' }, reply500);
    await new Promise((r) => setImmediate(r));

    // Rejected reply
    const replyErr: any = Object.assign(Promise.reject(new Error('handler boom')), { statusCode: 500 });
    hook({ method: 'POST', url: '/fail', socket: { remoteAddress: '127.0.0.1' } }, replyErr);
    await new Promise((r) => setImmediate(r));

    assert.equal(sink.getLength(), 2);
    const ev1 = JSON.parse(sink.getEvents()[0]!);
    const ev2 = JSON.parse(sink.getEvents()[1]!);
    assert.equal(ev1.outcome, 'error');
    assert.equal(ev2.outcome, 'error');
    assert.equal(ev2.error.message, 'handler boom');

    // Default options constructor and reply without .then
    const defaultHook = lozaFastifyPlugin();
    let doneCalled = false;
    defaultHook({ method: 'HEAD', url: '/ping' }, {}, () => {
      doneCalled = true;
    });
    assert.equal(doneCalled, true);
  });
});
