import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event, String as AttrString, Int as AttrInt, SensitiveString, HashString } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { DefaultSchema } from '../src/core/schema.ts';
import { EventView } from '../src/core/event-view.ts';
import { extractError } from '../src/core/errors.ts';
import { Logger } from '../src/core/logger.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';

describe('sanitizeEvent security limits', () => {
  it('enforces maxAttrCount and marks _truncated without mutating the original event', () => {
    const event = new Event({ event: 'limit.count' }, 'svc', 'test');
    event.enrich(
      AttrString('a', '1'),
      AttrString('b', '2'),
      AttrString('c', '3'),
    );

    const sanitized = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(sanitized.attrs.a, '1');
    assert.equal(sanitized.attrs.b, '2');
    assert.equal('c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs._truncated, true);
    assert.equal(Object.keys(event.attrs).length, 3);

    const withinLimit = sanitizeEvent(event, { maxAttrCount: 5 });
    assert.equal('_truncated' in withinLimit.attrs, false);
    assert.equal(Object.keys(withinLimit.attrs).length, 3);
  });

  it('truncates UTF-8 strings and event.message to maxFieldBytes without splitting codepoints', () => {
    const event = new Event({ event: 'limit.bytes', message: 'héllo😀world' }, 'svc', 'test');
    event.attrs.short = 'ok';
    event.attrs.emoji = 'a😀b'; // 1 + 4 + 1 = 6 bytes
    event.attrs.arr = ['a😀b', 42, null];
    event.attrs.nested = { text: 'a😀b' };
    event.attrs.date = new Date('2027-01-02T00:00:00Z');

    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.short, 'ok');
    assert.equal(sanitized.attrs.emoji, 'a');
    assert.deepEqual(sanitized.attrs.arr, ['a', 42, null]);
    assert.deepEqual(sanitized.attrs.nested, { text: 'a' });
    assert.ok(sanitized.attrs.date instanceof Date);
    assert.equal(sanitized.message, 'hél'); // 'h'(1) + 'é'(2) + 'l'(1) = 4 bytes
  });

  it('enforces maxAttrsDepth for dotted keys, group prefixes, nested plain objects, and cycles', () => {
    const event = new Event({ event: 'limit.depth' }, 'svc', 'test');
    event.attrs['user.profile.name'] = 'alice'; // group-routed prefix -> depth 1
    event.attrs['a.b.c'] = 'too-deep'; // depth 3 > 2 -> dropped
    event.attrs.obj = { level2: { level3: 'cut' } };

    const cyclic: Record<string, any> = { label: 'loop' };
    cyclic.self = cyclic;
    event.attrs.cyclic = cyclic;

    const cyclicArr: any[] = ['item'];
    cyclicArr.push(cyclicArr);
    event.attrs.cyclicArr = cyclicArr;

    const sanitized = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal(sanitized.attrs['user.profile.name'], 'alice');
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.deepEqual(sanitized.attrs.obj, { level2: {} });
    assert.equal(sanitized.attrs.cyclic.label, 'loop');
    assert.equal(sanitized.attrs.cyclic.self.label, 'loop');
    assert.equal(sanitized.attrs.cyclic.self.self, sanitized.attrs.cyclic.self);
    assert.equal(sanitized.attrs.cyclicArr[0], 'item');
    assert.equal(sanitized.attrs.cyclicArr[1][0], 'item');
    assert.equal(sanitized.attrs.cyclicArr[1][1], sanitized.attrs.cyclicArr[1]);
  });

  it('handles zero or omitted limits as no-ops and covers missing sensitive/hash keys and null-prototype objects', () => {
    const event = new Event({ event: 'limit.noop', message: 'hello' }, 'svc', 'test');
    event.enrich(SensitiveString('secret', 's'), HashString('tok', 't'));
    delete event.attrs.secret;
    delete event.attrs.tok;
    const nullProto = Object.create(null);
    nullProto.val = 'abcdef';
    event.attrs.nullProto = nullProto;
    event.attrs.k = 'value';

    const noop = sanitizeEvent(event, { maxAttrCount: 0, maxFieldBytes: 0, maxAttrsDepth: 0 });
    assert.equal(noop.attrs.k, 'value');
    assert.equal(noop.message, 'hello');

    const truncated = sanitizeEvent(event, { maxFieldBytes: 3 });
    assert.equal(truncated.attrs.nullProto.val, 'abc');
  });

  it('enforces logger maxEventBytes with dropOversizedEvents true and false', async () => {
    const droppedReasons: string[] = [];
    const sinkDrop = new MemorySink();
    const dropCfg = testConfig('oversized-drop').withSink(sinkDrop);
    dropCfg.security = { ...dropCfg.security, maxEventBytes: 50, dropOversizedEvents: true };
    dropCfg.statsHandler = { onDrop: (reason: string) => droppedReasons.push(reason) };
    const dropLogger = new Logger(dropCfg);
    const ev1 = dropLogger.startEvent({ event: 'big.drop', message: 'x'.repeat(200) });
    dropLogger.finish(ev1, 'success');
    await dropLogger.emit(ev1);
    assert.deepEqual(droppedReasons, ['oversized_event']);
    assert.equal(sinkDrop.getLength(), 0);

    const sinkThrow = new MemorySink();
    const throwCfg = testConfig('oversized-throw').withSink(sinkThrow);
    throwCfg.security = { ...throwCfg.security, maxEventBytes: 50, dropOversizedEvents: false };
    const throwLogger = new Logger(throwCfg);
    const ev2 = throwLogger.startEvent({ event: 'big.throw', message: 'x'.repeat(200) });
    throwLogger.finish(ev2, 'success');
    await assert.rejects(() => throwLogger.emit(ev2), /event exceeds max_event_bytes/);
    assert.equal(sinkThrow.getLength(), 0);
  });

  it('promotes http.* attrs to top-level fields in DefaultSchema and extracts retryable alias in extractError', () => {
    const event = new Event({ event: 'http.attrs.only' }, 'svc', 'test');
    event.enrich(
      AttrString('http.method', 'POST'),
      AttrString('http.path', '/items'),
      AttrString('http.route', '/items/:id'),
      AttrInt('http.status_code', 201),
    );
    const encoded = new DefaultSchema().encode(new EventView(event));
    assert.equal(encoded.method, 'POST');
    assert.equal(encoded.path, '/items');
    assert.equal(encoded.route, '/items/:id');
    assert.equal(encoded.status_code, 201);
    assert.equal(encoded.http.method, 'POST');

    const err = Object.assign(new Error('retry me'), { retryable: true, cause: 'string-cause' });
    err.name = '';
    const info = extractError(err);
    assert.equal(info.type, 'Error');
    assert.equal(info.retriable, true);
    assert.equal(info.cause, 'string-cause');
    assert.equal(extractError('plain-error').message, 'plain-error');
  });
});
