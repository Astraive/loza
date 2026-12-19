import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event, HashString, SensitiveString } from '../src/core/event.ts';
import { EventView } from '../src/core/event-view.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import {
  DeliveryError,
  extractError,
  normalizeErrorInfo,
  truncateErrorStack,
} from '../src/core/errors.ts';
import { configure } from '../src/loza.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { lozaKoaMiddleware } from '../src/middleware/koa.ts';
import { lozaHonoMiddleware } from '../src/middleware/hono.ts';

describe('sanitizeEvent security limits and value traversal', () => {
  it('enforces maxAttrCount by trimming excess attributes and setting _truncated', () => {
    const event = new Event({ event: 'limits.count' }, 'svc', 'test');
    event.set('a', '1');
    event.set('b', '2');
    event.set('c', '3');

    const sanitized = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(sanitized.attrs.a, '1');
    assert.equal(sanitized.attrs.b, '2');
    assert.equal('c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs._truncated, true);
  });

  it('truncates strings and message by UTF-8 byte length without splitting codepoints', () => {
    const event = new Event({ event: 'limits.bytes', message: '中中中' }, 'svc', 'test');
    event.set('ascii', 'abcdef');
    event.set('emoji', '😀😀');
    event.set('short', 'ok');
    event.set('arr', ['中中', 42, null]);

    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.ascii, 'abcd');
    assert.equal(sanitized.attrs.emoji, '😀');
    assert.equal(sanitized.attrs.short, 'ok');
    assert.deepEqual(sanitized.attrs.arr, ['中', 42, null]);
    assert.equal(sanitized.message, '中');
  });

  it('enforces maxAttrsDepth across dotted keys, nested plain objects, null-proto objects, arrays, non-plain objects, and cycles', () => {
    const event = new Event({ event: 'limits.depth' }, 'svc', 'test');
    const nullProto = Object.create(null);
    nullProto.inner = 'keep-me';
    const cyclic: Record<string, any> = { name: 'root' };
    cyclic.self = cyclic;
    const when = new Date('2026-01-01T00:00:00Z');

    event.set('a.b.c', 'too-deep-dotted');
    event.set('user.profile', 'group-routed-depth-1');
    event.set('nested', { level2: { level3: 'pruned' } });
    event.set('nullProto', nullProto);
    event.set('cyclic', cyclic);
    event.set('date', when);
    event.set('plainStr', 'unchanged-when-no-byte-limit');

    const sanitized = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs['user.profile'], 'group-routed-depth-1');
    assert.deepEqual(sanitized.attrs.nested, { level2: {} });
    assert.equal(sanitized.attrs.nullProto.inner, 'keep-me');
    assert.equal(sanitized.attrs.cyclic.name, 'root');
    assert.equal(sanitized.attrs.date, when);
    assert.equal(sanitized.attrs.plainStr, 'unchanged-when-no-byte-limit');
  });

  it('handles empty limits object and deleted sensitive/hash keys safely', () => {
    const event = new Event({ event: 'limits.empty' }, 'svc', 'test');
    event.enrich(SensitiveString('secret', 's1'), HashString('email', 'a@b.com'));
    event.delete('secret');
    event.delete('email');

    const sanitized = sanitizeEvent(event, {});
    assert.equal('secret' in sanitized.attrs, false);
    assert.equal('email' in sanitized.attrs, false);
  });
});

describe('error helpers edge cases', () => {
  it('handles undefined stack, DeliveryError without cause, legacy retryable, and string causes', () => {
    assert.equal(truncateErrorStack(undefined), undefined);

    const noCause = new DeliveryError('failed');
    assert.equal(noCause.cause, undefined);

    const normalized = normalizeErrorInfo({ type: 'Custom', message: 'boom' });
    assert.equal(normalized.stack, undefined);

    const err = new Error('transient') as Error & { retryable?: boolean; cause?: unknown };
    err.retryable = true;
    err.cause = 'upstream timeout';
    err.stack = undefined;
    const extracted = extractError(err);
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'upstream timeout');
    assert.equal(extracted.stack, undefined);
  });
});

describe('EventView and middleware 5xx edge cases', () => {
  it('preserves Date values and handles missing attrs/checkpoints on EventView', () => {
    const event = new Event({ event: 'view.date' }, 'svc', 'test');
    const when = new Date('2026-06-01T00:00:00Z');
    event.set('created', when);

    const view = new EventView(event);
    assert.ok(view.attrs.created instanceof Date);
    assert.equal(view.attrs.created.getTime(), when.getTime());

    const partial = new EventView({ ...event, attrs: undefined, checkpoints: undefined } as any);
    assert.deepEqual(partial.attrs, {});
    assert.deepEqual(partial.checkpoints, []);
  });

  it('records error outcome for 5xx responses in Koa and Hono middleware', async () => {
    const koaSink = new MemorySink();
    configure(testConfig('koa-5xx').withSink(koaSink));
    const koaMw = lozaKoaMiddleware({ service: 'koa-5xx' });
    const koaCtx: any = { method: 'GET', path: '', status: 500, headers: {}, ip: '' };
    await koaMw(koaCtx, async () => {
      koaCtx.status = 502;
    });
    assert.equal(JSON.parse(koaSink.getEvents()[0]!).outcome, 'error');

    const honoSink = new MemorySink();
    configure(testConfig('hono-5xx').withSink(honoSink));
    const honoMw = lozaHonoMiddleware({ service: 'hono-5xx' });
    const honoCtx: any = {
      req: { method: 'GET', path: '', header: () => '' },
      res: { status: 503 },
    };
    await honoMw(honoCtx, async () => {});
    assert.equal(JSON.parse(honoSink.getEvents()[0]!).outcome, 'error');
  });
});
