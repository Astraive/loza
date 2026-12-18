import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event, Any, SensitiveString, HashString } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import {
  DeliveryError,
  extractError,
  normalizeErrorInfo,
  truncateErrorStack,
} from '../src/core/errors.ts';
import { EventView } from '../src/core/event-view.ts';
import { DefaultSchema } from '../src/core/schema.ts';

describe('sanitizeEvent limits and value handling', () => {
  it('enforces maxFieldBytes on strings, arrays, nested plain objects, and message without splitting UTF-8 codepoints', () => {
    const event = new Event({ event: 'limit.bytes', message: 'hello 🚀 world' }, 'svc', 'test');
    const createdAt = new Date('2026-01-01T00:00:00Z');
    const cyclicObj: Record<string, unknown> = { label: 'abcdef' };
    cyclicObj.self = cyclicObj;
    const cyclicArr: unknown[] = ['abcdef'];
    cyclicArr.push(cyclicArr);

    event.enrich(
      Any('short', 'ok'),
      Any('utf8', 'ab🚀cd'),
      Any('arr', ['123456', 42, null]),
      Any('nested', { inner: '123456', num: 7 }),
      Any('non_plain', createdAt),
      Any('cyclic_obj', cyclicObj),
      Any('cyclic_arr', cyclicArr),
      Any('null_proto', Object.assign(Object.create(null), { k: '123456' })),
    );

    // 4 bytes fits "ab" (2 bytes) but not "🚀" (4 bytes), so it truncates cleanly to "ab".
    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.short, 'ok');
    assert.equal(sanitized.attrs.utf8, 'ab');
    assert.deepEqual(sanitized.attrs.arr, ['1234', 42, null]);
    assert.deepEqual(sanitized.attrs.nested, { inner: '1234', num: 7 });
    assert.equal(sanitized.attrs.non_plain, createdAt);
    assert.equal(sanitized.attrs.cyclic_obj.label, 'abcd');
    assert.equal(sanitized.attrs.cyclic_obj.self.self, sanitized.attrs.cyclic_obj.self);
    assert.equal(sanitized.attrs.cyclic_arr[0], 'abcd');
    assert.equal(sanitized.attrs.cyclic_arr[1][1], sanitized.attrs.cyclic_arr[1]);
    assert.equal(sanitized.attrs.null_proto.k, '1234');
    assert.equal(sanitized.message, 'hell');
  });

  it('enforces maxAttrCount by trimming excess attributes and setting _truncated', () => {
    const event = new Event({ event: 'limit.count' }, 'svc', 'test');
    event.enrich(Any('a', 1), Any('b', 2), Any('c', 3));

    const trimmed = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(trimmed.attrs.a, 1);
    assert.equal(trimmed.attrs.b, 2);
    assert.equal('c' in trimmed.attrs, false);
    assert.equal(trimmed.attrs._truncated, true);

    const untrimmed = sanitizeEvent(event, { maxAttrCount: 10 });
    assert.equal(untrimmed.attrs.c, 3);
    assert.equal('_truncated' in untrimmed.attrs, false);
  });

  it('enforces maxAttrsDepth for dotted keys, group-routed keys, and nested plain objects', () => {
    const event = new Event({ event: 'limit.depth' }, 'svc', 'test');
    event.enrich(
      Any('a.b.c', 'too-deep-dotted'),
      Any('user.profile', { role: 'admin', deep: { x: 1 } }),
      Any('shallow', { level2: { level3: 'cut' } }),
      Any('plain_str', 'keep-me'),
    );

    const sanitized = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.deepEqual(sanitized.attrs['user.profile'], { role: 'admin', deep: {} });
    assert.deepEqual(sanitized.attrs.shallow, { level2: {} });
    assert.equal(sanitized.attrs.plain_str, 'keep-me');
  });

  it('handles sensitive, hash, and dropped keys even when absent from attrs, and no-op empty limits', () => {
    const event = new Event({ event: 'limit.noop' }, 'svc', 'test');
    event.enrich(
      SensitiveString('secret', 's3cr3t'),
      HashString('token', 'tok'),
      Any('discard', 'bye'),
    );
    event.droppedKeys.add('discard');
    delete event.attrs.secret;
    delete event.attrs.token;

    const sanitized = sanitizeEvent(event, {});
    assert.equal('secret' in sanitized.attrs, false);
    assert.equal('token' in sanitized.attrs, false);
    assert.equal('discard' in sanitized.attrs, false);
  });
});

describe('error helpers and EventView snapshot edge cases', () => {
  it('handles DeliveryError cause, truncateErrorStack(undefined), retryable alias, and non-Error causes', () => {
    const noCause = new DeliveryError('failed');
    assert.equal(noCause.cause, undefined);
    const withCause = new DeliveryError('failed', { cause: 'disk full' });
    assert.equal(withCause.cause, 'disk full');

    assert.equal(truncateErrorStack(undefined), undefined);

    const legacyErr = Object.assign(new Error('timeout'), {
      name: '',
      retryable: true,
      cause: 503,
    });
    legacyErr.stack = undefined;
    const extracted = extractError(legacyErr);
    assert.equal(extracted.type, 'Error');
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, '503');
    assert.equal(extracted.stack, undefined);

    const normalized = normalizeErrorInfo({
      type: 'TimeoutError',
      message: 'timed out',
      code: '',
      cause: '',
      retryable: false,
    } as any);
    assert.equal(normalized.code, undefined);
    assert.equal(normalized.cause, undefined);
    assert.equal(normalized.retriable, false);
  });

  it('EventView deeply freezes Date values without mutating the source event', () => {
    const event = new Event({ event: 'view.date' }, 'svc', 'test');
    const dt = new Date('2026-05-01T12:00:00Z');
    event.enrich(Any('when', dt));
    const view = new EventView(event);
    assert.ok(view.attrs.when instanceof Date);
    assert.equal(view.attrs.when.getTime(), dt.getTime());
    assert.equal(Object.isFrozen(view.attrs.when), true);
  });

  it('DefaultSchema promotes http.* attributes to top-level HTTP fields when event params are unset', () => {
    const event = new Event({ event: 'http.attr_fallback' }, 'svc', 'test');
    event.enrich(
      Any('http.method', 'PATCH'),
      Any('http.path', '/items/9'),
      Any('http.route', '/items/:id'),
      Any('http.status_code', 204),
    );
    const encoded = new DefaultSchema().encode(new EventView(event));
    assert.equal(encoded.method, 'PATCH');
    assert.equal(encoded.path, '/items/9');
    assert.equal(encoded.route, '/items/:id');
    assert.equal(encoded.status_code, 204);
    assert.deepEqual(encoded.http, {
      method: 'PATCH',
      path: '/items/9',
      route: '/items/:id',
      status_code: 204,
    });
  });
});
