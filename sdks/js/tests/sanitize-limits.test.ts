import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event } from '../src/core/event.ts';
import { EventView } from '../src/core/event-view.ts';
import { Logger } from '../src/core/logger.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';

describe('sanitizeEvent limits', () => {
  it('enforces maxAttrCount and marks _truncated', () => {
    const ev = new Event({ event: 'limit.count', service: 'svc' }, 'svc', 'test');
    ev.attrs = { a: 1, b: 2, c: 3 };

    const trimmed = sanitizeEvent(ev, { maxAttrCount: 2 });
    assert.deepEqual(trimmed.attrs, { a: 1, b: 2, _truncated: true });

    const untouched = sanitizeEvent(ev, { maxAttrCount: 5 });
    assert.deepEqual(untouched.attrs, { a: 1, b: 2, c: 3 });
  });

  it('truncates UTF-8 strings and message at maxFieldBytes without splitting codepoints', () => {
    const ev = new Event({ event: 'limit.bytes', service: 'svc' }, 'svc', 'test');
    ev.message = 'ééé'; // 6 UTF-8 bytes
    ev.attrs = {
      short: 'ok',
      exact: 'ab',
      multi: 'a🚀b', // 1 + 4 + 1 = 6 bytes
      num: 42,
      nil: null,
      list: ['hello world', 7],
      date: new Date(0),
    };

    const out = sanitizeEvent(ev, { maxFieldBytes: 4 });
    assert.equal(out.message, 'éé');
    assert.equal(out.attrs.short, 'ok');
    assert.equal(out.attrs.exact, 'ab');
    assert.equal(out.attrs.multi, 'a');
    assert.equal(out.attrs.num, 42);
    assert.equal(out.attrs.nil, null);
    assert.deepEqual(out.attrs.list, ['hell', 7]);
    assert.ok(out.attrs.date instanceof Date);
  });

  it('enforces maxAttrsDepth for nested plain objects, dotted keys, and group-routed prefixes', () => {
    const ev = new Event({ event: 'limit.depth', service: 'svc' }, 'svc', 'test');
    const nullProto = Object.assign(Object.create(null), { leaf: 'hello world' });
    ev.attrs = {
      'user.profile.id': 'u_1', // group-routed prefix -> depth 1
      'a.b.c': 'dropped',       // dotted key depth 3 > maxAttrsDepth 2
      nested: { inner: { tooDeep: 'x' }, keep: 'val' },
      nullProto,
    };

    const out = sanitizeEvent(ev, { maxAttrsDepth: 2 });
    assert.equal(out.attrs['user.profile.id'], 'u_1');
    assert.equal('a.b.c' in out.attrs, false);
    assert.deepEqual(out.attrs.nested, { inner: {}, keep: 'val' });
    assert.deepEqual(out.attrs.nullProto, { leaf: 'hello world' });
  });

  it('handles cyclic objects and arrays safely during sanitization', () => {
    const ev = new Event({ event: 'limit.cycle', service: 'svc' }, 'svc', 'test');
    const cyclicObj: Record<string, any> = { name: 'abcdef' };
    cyclicObj.self = cyclicObj;
    const cyclicArr: any[] = ['abcdef'];
    cyclicArr.push(cyclicArr);
    ev.attrs = { cyclicObj, cyclicArr };

    const out = sanitizeEvent(ev, { maxFieldBytes: 3 });
    assert.equal(out.attrs.cyclicObj.name, 'abc');
    assert.ok(out.attrs.cyclicObj.self !== undefined);
    assert.equal(out.attrs.cyclicArr[0], 'abc');
    assert.ok(Array.isArray(out.attrs.cyclicArr[1]));
  });

  it('supports empty limits object without altering attrs', () => {
    const ev = new Event({ event: 'limit.none', service: 'svc' }, 'svc', 'test');
    ev.attrs = { k: 'v' };
    ev.sensitiveKeys.add('missing_sensitive');
    ev.hashKeys.add('missing_hash');
    const out = sanitizeEvent(ev, {});
    assert.deepEqual(out.attrs, { k: 'v' });
  });

  it('enforces maxEventBytes in Logger.emit for both drop and throw modes', async () => {
    const dropped: string[] = [];
    const sink = new MemorySink();
    const dropLogger = new Logger({
      service: 'svc',
      sink,
      security: { maxEventBytes: 64, dropOversizedEvents: true },
      statsHandler: { onDrop: (reason: string) => dropped.push(reason) } as any,
    });
    const ev1 = dropLogger.startEvent({ event: 'oversized.drop' });
    ev1.attrs = { payload: 'x'.repeat(200), when: new Date(0) };
    const res = await dropLogger.emit(ev1);
    assert.equal(res, null);
    assert.deepEqual(dropped, ['oversized_event']);
    assert.equal(sink.getLength(), 0);
    await dropLogger.shutdown();

    const throwLogger = new Logger({
      service: 'svc',
      sink,
      security: { maxEventBytes: 64, dropOversizedEvents: false },
    });
    const ev2 = throwLogger.startEvent({ event: 'oversized.throw' });
    ev2.attrs = { payload: 'x'.repeat(200) };
    await assert.rejects(() => throwLogger.emit(ev2), /exceeds max_event_bytes/);
    await throwLogger.shutdown();
  });

  it('promotes http.* attrs to top-level HTTP fields in structured schema', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'svc', sink });
    const ev = logger.startEvent({ event: 'http.attrs.only' });
    ev.attrs = {
      'http.method': 'POST',
      'http.path': '/items',
      'http.route': '/items/:id',
      'http.status_code': 201,
    };
    await logger.emit(ev);
    const parsed = JSON.parse(sink.getEvents()[0]);
    assert.equal(parsed.method, 'POST');
    assert.equal(parsed.path, '/items');
    assert.equal(parsed.route, '/items/:id');
    assert.equal(parsed.status_code, 201);
    assert.equal(parsed.http.method, 'POST');
    await logger.shutdown();
  });

  it('covers Fastify hook 5xx outcome, rejected reply, and fallback request fields', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'svc', sink });
    const hook = lozaFastifyPlugin({ service: 'svc', logger });

    // 5xx response without url/done
    const reply500: any = Object.assign(Promise.resolve(), { statusCode: 503 });
    hook({ method: 'GET', socket: { remoteAddress: '127.0.0.1' } }, reply500);
    await new Promise((r) => setTimeout(r, 10));

    // Rejected reply
    const replyErr: any = Object.assign(Promise.reject(new Error('boom')), { statusCode: 500 });
    hook({ method: 'POST', url: '/fail?secret=1' }, replyErr);
    await new Promise((r) => setTimeout(r, 10));

    const events = sink.getEvents().map((raw) => JSON.parse(raw));
    assert.equal(events.length, 2);
    assert.equal(events[0].outcome, 'error');
    assert.equal(events[0].status_code ?? events[0].attrs?.status_code, 503);
    assert.equal(events[1].outcome, 'error');

    // Default options & event-view fallback branches
    const defaultHook = lozaFastifyPlugin();
    defaultHook({ method: 'GET', url: '/' }, null);

    const sparse = new Event({ event: 'sparse', service: 'svc' }, 'svc', 'test');
    (sparse as any).attrs = undefined;
    (sparse as any).checkpoints = undefined;
    (sparse as any).processes = undefined;
    (sparse as any).groups = undefined;
    (sparse as any).timers = undefined;
    const view = new EventView(sparse);
    assert.deepEqual(view.attrs, {});
    assert.deepEqual(view.checkpoints, []);
    await logger.shutdown();
  });
});
