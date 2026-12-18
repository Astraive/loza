import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import {
  DeliveryError,
  extractError,
  normalizeErrorInfo,
  truncateErrorStack,
  MAX_ERROR_STACK_LENGTH,
} from '../src/core/errors.ts';
import { EventView } from '../src/core/event-view.ts';
import { Logger } from '../src/core/logger.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';

describe('sanitizeEvent limits and value traversal', () => {
  it('trims attributes when maxAttrCount is exceeded and sets _truncated', () => {
    const ev = new Event({ service: 'svc', event: 'op' });
    ev.attrs = { a: '1', b: '2', c: '3', d: '4' };

    const sanitized = sanitizeEvent(ev, { maxAttrCount: 2 });
    assert.equal(sanitized.attrs.a, '1');
    assert.equal(sanitized.attrs.b, '2');
    assert.equal('c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs._truncated, true);
    // Original event is untouched.
    assert.equal(Object.keys(ev.attrs).length, 4);

    // Under maxAttrCount leaves attrs untrimmed.
    const untrimmed = sanitizeEvent(ev, { maxAttrCount: 10 });
    assert.equal(untrimmed.attrs._truncated, undefined);
    assert.equal(Object.keys(untrimmed.attrs).length, 4);
  });

  it('truncates UTF-8 strings in attrs, arrays, nested objects, and message without splitting codepoints', () => {
    const ev = new Event({ service: 'svc', event: 'op', message: 'hello 中😀 world' });
    const nullProto = Object.assign(Object.create(null), { note: '😀😀' });
    const when = new Date('2026-01-01T00:00:00.000Z');
    ev.attrs = {
      ascii: 'abcdef',
      short: 'ok',
      utf8: '中中',
      emoji: '😀x',
      num: 42,
      nil: null,
      list: ['abcdef', 123, null],
      nested: { deep: '中😀', count: 1 },
      nullProto,
      dateObj: when,
    };

    const sanitized = sanitizeEvent(ev, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.ascii, 'abcd');
    assert.equal(sanitized.attrs.short, 'ok');
    assert.equal(sanitized.attrs.utf8, '中');
    assert.equal(sanitized.attrs.emoji, '😀');
    assert.equal(sanitized.attrs.num, 42);
    assert.equal(sanitized.attrs.nil, null);
    assert.deepEqual(sanitized.attrs.list, ['abcd', 123, null]);
    assert.equal(sanitized.attrs.nested.deep, '中');
    assert.equal(sanitized.attrs.nested.count, 1);
    assert.equal(sanitized.attrs.nullProto.note, '😀');
    assert.equal(sanitized.attrs.dateObj, when);
    assert.equal(sanitized.message, 'hell');
  });

  it('enforces maxAttrsDepth for dotted keys, group-routed prefixes, and nested objects', () => {
    const ev = new Event({ service: 'svc', event: 'op' });
    ev.attrs = {
      'user.id': 'u-1',
      'a.b.c': 'too-deep',
      top: { level2: { level3: 'collapsed' }, leaf: 'keep' },
    };

    const sanitized = sanitizeEvent(ev, { maxAttrsDepth: 2 });
    assert.equal(sanitized.attrs['user.id'], 'u-1');
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs.top.leaf, 'keep');
    assert.deepEqual(sanitized.attrs.top.level2, {});
  });

  it('handles circular object and array references safely', () => {
    const ev = new Event({ service: 'svc', event: 'op' });
    const cyclicObj: Record<string, any> = { name: 'abcdef' };
    cyclicObj.self = cyclicObj;
    const cyclicArr: any[] = ['abcdef'];
    cyclicArr.push(cyclicArr);
    ev.attrs = { cyclicObj, cyclicArr };

    const sanitized = sanitizeEvent(ev, { maxFieldBytes: 3 });
    assert.equal(sanitized.attrs.cyclicObj.name, 'abc');
    assert.equal(sanitized.attrs.cyclicObj.self.self, sanitized.attrs.cyclicObj.self);
    assert.equal(sanitized.attrs.cyclicArr[0], 'abc');
    assert.equal(sanitized.attrs.cyclicArr[1][1], sanitized.attrs.cyclicArr[1]);
  });

  it('ignores non-positive limits without modifying values', () => {
    const ev = new Event({ service: 'svc', event: 'op', message: 'unchanged' });
    ev.attrs = { key: 'value' };
    ev.sensitiveKeys.add('absent_sensitive');
    ev.hashKeys.add('absent_hash');
    const sanitized = sanitizeEvent(ev, { maxAttrCount: 0, maxFieldBytes: 0, maxAttrsDepth: 0 });
    assert.equal(sanitized.attrs.key, 'value');
    assert.equal(sanitized.message, 'unchanged');
  });
});

describe('errors and EventView edge cases', () => {
  it('handles truncateErrorStack, normalizeErrorInfo, and extractError edge cases', () => {
    assert.equal(truncateErrorStack(undefined), undefined);
    const longStack = 'x'.repeat(MAX_ERROR_STACK_LENGTH + 10);
    assert.equal(truncateErrorStack(longStack)?.length, MAX_ERROR_STACK_LENGTH);

    const deliveryErr = new DeliveryError('sink failed');
    assert.equal(deliveryErr.cause, undefined);

    const noStackNormalized = normalizeErrorInfo({ type: 'E', message: 'm' });
    assert.equal(noStackNormalized.stack, undefined);

    const normalized = normalizeErrorInfo({
      type: 'CustomError',
      message: 'boom',
      code: '',
      cause: '',
      retryable: true,
      stack: longStack,
    } as any);
    assert.equal(normalized.code, undefined);
    assert.equal(normalized.cause, undefined);
    assert.equal(normalized.retriable, true);
    assert.equal(normalized.stack?.length, MAX_ERROR_STACK_LENGTH);

    const errWithLegacyRetryable = Object.assign(new Error('fail'), {
      name: '',
      code: 'E_TIMEOUT',
      retryable: true,
      cause: 'root-cause-string',
      stack: undefined,
    });
    const extracted = extractError(errWithLegacyRetryable);
    assert.equal(extracted.type, 'Error');
    assert.equal(extracted.code, 'E_TIMEOUT');
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'root-cause-string');
    assert.equal(extracted.stack, undefined);

    const errWithErrorCause = Object.assign(new Error('outer'), {
      retriable: false,
      cause: new Error('inner'),
    });
    const extracted2 = extractError(errWithErrorCause);
    assert.equal(extracted2.retriable, false);
    assert.equal(extracted2.cause, 'inner');
  });

  it('preserves Date values and nullish collections in EventView', () => {
    const ev = new Event({ service: 'svc', event: 'op' });
    const d = new Date('2026-06-01T00:00:00.000Z');
    ev.attrs = { at: d };
    const view = new EventView(ev);
    assert.ok(view.attrs.at instanceof Date);
    assert.equal(view.attrs.at.getTime(), d.getTime());
    assert.equal(Object.isFrozen(view.attrs.at), true);

    const sparse = new Event({ service: 'svc', event: 'sparse' });
    (sparse as any).attrs = undefined;
    (sparse as any).checkpoints = undefined;
    (sparse as any).processes = undefined;
    (sparse as any).groups = undefined;
    (sparse as any).timers = undefined;
    const sparseView = new EventView(sparse);
    assert.deepEqual(sparseView.attrs, {});
    assert.deepEqual(sparseView.checkpoints, []);
  });
});

describe('Fastify plugin edge cases', () => {
  it('records 5xx as error, handles rejected replies, and falls back for missing request fields', async () => {
    const sink = new MemorySink();
    const logger = new Logger(testConfig('fastify-edge').withSink(sink));
    const hook = lozaFastifyPlugin({ service: 'fastify-edge', logger });

    // 500 response without routeOptions, url, headers, ip, or done callback.
    let resolve500!: () => void;
    const reply500: any = Object.assign(
      new Promise<void>((res) => {
        resolve500 = res;
      }),
      { statusCode: 500 },
    );
    hook({ method: 'GET', socket: { remoteAddress: '127.0.0.1' } }, reply500);
    resolve500();
    await new Promise((r) => setImmediate(r));

    // Rejected reply promise.
    let rejectReply!: (err: Error) => void;
    const replyErr: any = new Promise<void>((_, rej) => {
      rejectReply = rej;
    });
    hook({ method: 'POST', url: '/fail?secret=1' }, replyErr);
    rejectReply(new Error('upstream failed'));
    await new Promise((r) => setImmediate(r));

    // Duplicate settlement from a thenable emits only once.
    const doubleReply: any = {
      statusCode: 200,
      then(onFulfilled: () => void) {
        onFulfilled();
        onFulfilled();
      },
    };
    hook({ method: 'GET', url: '/double' }, doubleReply);
    await new Promise((r) => setImmediate(r));

    assert.equal(sink.getLength(), 3);
    const first = JSON.parse(sink.getEvents()[0]!);
    const second = JSON.parse(sink.getEvents()[1]!);
    assert.equal(first.outcome, 'error');
    assert.equal(second.outcome, 'error');
    assert.equal(second.error.message, 'upstream failed');
  });
});
