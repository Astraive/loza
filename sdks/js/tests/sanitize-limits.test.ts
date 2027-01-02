import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event, String as AttrString, Int as AttrInt } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { DeliveryError, extractError, normalizeErrorInfo, truncateErrorStack } from '../src/core/errors.ts';
import { DefaultSchema } from '../src/core/schema.ts';
import { EventView } from '../src/core/event-view.ts';
import { Logger } from '../src/core/logger.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';

describe('sanitizeEvent security limits', () => {
  it('enforces maxFieldBytes with UTF-8 codepoint-safe truncation on attrs and message', () => {
    const ev = new Event({ event: 'sanitize.bytes', service: 'svc' });
    ev.message = 'hello 世界 😀';
    ev.enrich(
      AttrString('short', 'abc'),
      AttrString('ascii', 'abcdefghij'),
      AttrString('cjk', '中中中'),
      AttrString('emoji', '😀😀'),
      AttrInt('count', 42),
    );
    ev.attrs['nullable'] = null;
    ev.attrs['arr'] = ['abcdef', 123, null];
    ev.attrs['date'] = new Date('2026-01-01T00:00:00.000Z');
    const nullProto = Object.create(null);
    nullProto.note = 'abcdef';
    ev.attrs['nullProto'] = nullProto;

    const sanitized = sanitizeEvent(ev, { maxFieldBytes: 5 });

    assert.equal(sanitized.attrs['short'], 'abc');
    assert.equal(sanitized.attrs['ascii'], 'abcde');
    // '中' is 3 UTF-8 bytes; two would be 6 > 5, so only one fits.
    assert.equal(sanitized.attrs['cjk'], '中');
    // '😀' is 4 UTF-8 bytes; two would be 8 > 5, so only one fits.
    assert.equal(sanitized.attrs['emoji'], '😀');
    assert.equal(sanitized.attrs['count'], 42);
    assert.equal(sanitized.attrs['nullable'], null);
    assert.deepEqual(sanitized.attrs['arr'], ['abcde', 123, null]);
    assert.ok(sanitized.attrs['date'] instanceof Date);
    assert.equal(sanitized.attrs['nullProto'].note, 'abcde');
    assert.equal(sanitized.message, 'hello');
    // Original event must not be mutated.
    assert.equal(ev.attrs['ascii'], 'abcdefghij');
    assert.equal(ev.message, 'hello 世界 😀');
  });

  it('enforces maxAttrCount and sets _truncated when exceeded', () => {
    const ev = new Event({ event: 'sanitize.count', service: 'svc' });
    ev.enrich(
      AttrString('a', '1'),
      AttrString('b', '2'),
      AttrString('c', '3'),
    );

    const under = sanitizeEvent(ev, { maxAttrCount: 5 });
    assert.equal(Object.keys(under.attrs).length, 3);
    assert.equal('_truncated' in under.attrs, false);

    const trimmed = sanitizeEvent(ev, { maxAttrCount: 2 });
    assert.equal(trimmed.attrs['a'], '1');
    assert.equal(trimmed.attrs['b'], '2');
    assert.equal('c' in trimmed.attrs, false);
    assert.equal(trimmed.attrs['_truncated'], true);
  });

  it('enforces maxAttrsDepth for dotted keys, group prefixes, nested objects, and circular refs', () => {
    const ev = new Event({ event: 'sanitize.depth', service: 'svc' });
    ev.attrs['user.profile'] = { name: 'alice', nested: { deep: 'drop-me' } };
    ev.attrs['a.b.c'] = 'too-deep';
    ev.attrs['a.b'] = 'ok';

    const circularObj: Record<string, any> = { label: 'loop' };
    circularObj.self = circularObj;
    ev.attrs['circular'] = circularObj;

    const circularArr: any[] = ['x'];
    circularArr.push(circularArr);
    ev.attrs['circularArr'] = circularArr;

    const sanitized = sanitizeEvent(ev, { maxAttrsDepth: 2 });
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.equal(sanitized.attrs['a.b'], 'ok');
    // Group-routed key starts at depth 1; nested object at depth 2 is capped to {}.
    assert.equal(sanitized.attrs['user.profile'].name, 'alice');
    assert.deepEqual(sanitized.attrs['user.profile'].nested, {});
    assert.equal(sanitized.attrs['circular'].label, 'loop');
    assert.ok(Array.isArray(sanitized.attrs['circularArr']));
  });

  it('leaves values untouched when limits are zero or omitted', () => {
    const ev = new Event({ event: 'sanitize.zero', service: 'svc' });
    ev.message = 'full message';
    ev.enrich(AttrString('text', 'untouched'));

    const s1 = sanitizeEvent(ev, { maxFieldBytes: 0, maxAttrCount: 0, maxAttrsDepth: 0 });
    assert.equal(s1.attrs['text'], 'untouched');
    assert.equal(s1.message, 'full message');

    const s2 = sanitizeEvent(ev, { maxAttrsDepth: 3 });
    assert.equal(s2.attrs['text'], 'untouched');
    assert.equal(s2.message, 'full message');

    // Sensitive and hash keys absent from attrs should be safely ignored.
    ev.sensitiveKeys.add('missing.secret');
    ev.hashKeys.add('missing.hash');
    const s3 = sanitizeEvent(ev, {});
    assert.equal('missing.secret' in s3.attrs, false);
    assert.equal('missing.hash' in s3.attrs, false);
  });
});

describe('error normalization and schema/middleware edge branches', () => {
  it('covers extractError, normalizeErrorInfo, truncateErrorStack, and DeliveryError branches', () => {
    assert.equal(truncateErrorStack(undefined), undefined);

    const noCause = new DeliveryError('failed');
    assert.equal(noCause.cause, undefined);
    const withCause = new DeliveryError('failed', { cause: 'io' });
    assert.equal(withCause.cause, 'io');

    const legacyErr = Object.assign(new Error('boom'), {
      name: '',
      retryable: true,
      cause: 'string-cause',
      stack: undefined,
    });
    const extracted = extractError(legacyErr);
    assert.equal(extracted.type, 'Error');
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'string-cause');
    assert.equal(extracted.stack, undefined);

    const nonErr = extractError('plain failure');
    assert.deepEqual(nonErr, { type: 'Error', message: 'plain failure' });

    const normalized = normalizeErrorInfo({
      type: 'Custom',
      message: 'msg',
      code: '',
      cause: '',
      ...({ retryable: false } as any),
    });
    assert.equal(normalized.retriable, false);
    assert.equal('code' in normalized, false);
    assert.equal('cause' in normalized, false);
  });

  it('promotes http.* attrs to top-level fields in DefaultSchema when event params are absent', () => {
    const ev = new Event({ event: 'http.fallback', service: 'svc' });
    ev.enrich(
      AttrString('http.method', 'POST'),
      AttrString('http.path', '/items'),
      AttrString('http.route', '/items/:id'),
      AttrInt('http.status_code', 202),
    );
    const encoded = new DefaultSchema().encode(new EventView(ev)) as Record<string, any>;
    assert.equal(encoded.method, 'POST');
    assert.equal(encoded.path, '/items');
    assert.equal(encoded.route, '/items/:id');
    assert.equal(encoded.status_code, 202);
    assert.equal(encoded.http.method, 'POST');
  });

  it('covers Fastify middleware error, 5xx outcome, and minimal request/reply paths', async () => {
    const sink = new MemorySink();
    const logger = new Logger(testConfig('fastify-edge').withSink(sink));
    const hook = lozaFastifyPlugin({ service: 'fastify-edge', logger });

    // 5xx response without routeOptions/url/headers/done
    let resolve500!: () => void;
    const reply500: any = Object.assign(
      new Promise<void>((res) => { resolve500 = res; }),
      { statusCode: 503 },
    );
    hook({ method: 'GET', socket: { remoteAddress: '127.0.0.1' } }, reply500);
    resolve500();
    await new Promise((r) => setImmediate(r));

    // Rejected reply triggers finishError
    let rejectReply!: (err: Error) => void;
    const replyErr: any = Object.assign(
      new Promise<void>((_, rej) => { rejectReply = rej; }),
      { statusCode: 500 },
    );
    hook({ method: 'POST', url: '/fail?secret=1' }, replyErr);
    rejectReply(new Error('downstream crash'));
    await new Promise((r) => setImmediate(r));

    assert.equal(sink.getLength(), 2);
    const first = JSON.parse(sink.getEvents()[0]!);
    assert.equal(first.outcome, 'error');
    const second = JSON.parse(sink.getEvents()[1]!);
    assert.equal(second.outcome, 'error');
    assert.equal(second.error.message, 'downstream crash');
  });
});
