import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event, SensitiveString, HashString, String as AttrString, Int as AttrInt } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { EventView } from '../src/core/event-view.ts';
import { DefaultSchema } from '../src/core/schema.ts';
import { injectHeaders } from '../src/core/trace-context.ts';
import {
  extractError,
  normalizeErrorInfo,
  truncateErrorStack,
  MAX_ERROR_STACK_LENGTH,
} from '../src/core/errors.ts';

describe('sanitizeEvent limits and value traversal', () => {
  it('enforces maxAttrCount and marks trimmed attrs with _truncated', () => {
    const event = new Event({ event: 'limit.count' }, 'svc', 'test');
    event.enrich(
      AttrString('a', '1'),
      AttrString('b', '2'),
      AttrString('c', '3'),
    );

    const trimmed = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(trimmed.attrs._truncated, true);
    assert.equal(Object.keys(trimmed.attrs).filter(k => k !== '_truncated').length, 2);

    const untrimmed = sanitizeEvent(event, { maxAttrCount: 5 });
    assert.equal(untrimmed.attrs._truncated, undefined);
    assert.equal(Object.keys(untrimmed.attrs).length, 3);
  });

  it('truncates UTF-8 strings and message without splitting multibyte codepoints', () => {
    const event = new Event({ event: 'limit.bytes', message: 'hello 🚀 world' }, 'svc', 'test');
    event.enrich(
      AttrString('short', 'ok'),
      AttrString('emoji', 'a🚀b'),
      { key: 'nested', kind: 'any', value: { arr: ['hello🚀', 42, null, new Date('2026-01-01T00:00:00Z')] } },
    );

    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.short, 'ok');
    // 'a' (1 byte) + '🚀' (4 bytes) > 4 bytes, so only 'a' fits
    assert.equal(sanitized.attrs.emoji, 'a');
    assert.equal(sanitized.attrs.nested.arr[0], 'hell');
    assert.equal(sanitized.attrs.nested.arr[1], 42);
    assert.equal(sanitized.attrs.nested.arr[2], null);
    assert.ok(sanitized.attrs.nested.arr[3] instanceof Date);
    assert.equal(sanitized.message, 'hell');
  });

  it('enforces maxAttrsDepth for nested objects, dotted keys, group prefixes, and cycles', () => {
    const event = new Event({ event: 'limit.depth' }, 'svc', 'test');
    const cyclic: Record<string, any> = { leaf: 'v' };
    cyclic.self = cyclic;

    const nullProto = Object.create(null);
    nullProto.inner = 'val';

    event.enrich(
      AttrString('user.email', 'u@example.com'),
      AttrString('deep.a.b.c', 'drop-me'),
      { key: 'obj', kind: 'any', value: { l2: { l3: 'too-deep' } } },
      { key: 'cyc', kind: 'any', value: cyclic },
      { key: 'np', kind: 'any', value: nullProto },
    );

    const sanitized = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal(sanitized.attrs['user.email'], 'u@example.com');
    assert.equal('deep.a.b.c' in sanitized.attrs, false);
    assert.deepEqual(sanitized.attrs.obj, { l2: {} });
    assert.equal(sanitized.attrs.np.inner, 'val');
    assert.ok(sanitized.attrs.cyc);
  });

  it('handles sensitive, hash, and dropped keys cleanly even when absent', () => {
    const event = new Event({ event: 'limit.keys' }, 'svc', 'test');
    event.enrich(
      SensitiveString('secret', 's1'),
      HashString('token', 't1'),
      AttrString('drop_me', 'gone'),
    );
    event.droppedKeys.add('drop_me');
    event.sensitiveKeys.add('missing_sensitive');
    event.hashKeys.add('missing_hash');

    const sanitized = sanitizeEvent(event, {});
    assert.equal(sanitized.attrs.secret, '[REDACTED]');
    assert.notEqual(sanitized.attrs.token, 't1');
    assert.equal('drop_me' in sanitized.attrs, false);
    assert.equal('missing_sensitive' in sanitized.attrs, false);
    assert.equal('missing_hash' in sanitized.attrs, false);
  });
});

describe('errors and EventView edge branches', () => {
  it('normalizes legacy retryable, cause, code, and oversized stacks', () => {
    const longStack = 'x'.repeat(MAX_ERROR_STACK_LENGTH + 50);
    assert.equal(truncateErrorStack(undefined), undefined);
    assert.equal(truncateErrorStack(longStack)?.length, MAX_ERROR_STACK_LENGTH);

    const norm = normalizeErrorInfo({
      type: 'CustomError',
      message: 'boom',
      code: 'E_FAIL',
      cause: 'root cause',
      stack: longStack,
      ...({ retryable: true } as any),
    });
    assert.equal(norm.code, 'E_FAIL');
    assert.equal(norm.retriable, true);
    assert.equal(norm.cause, 'root cause');
    assert.equal(norm.stack?.length, MAX_ERROR_STACK_LENGTH);

    const errWithRetryable = Object.assign(new Error('retry me'), {
      code: 'E_TMP',
      retryable: true,
      cause: 'string-cause',
    });
    errWithRetryable.name = '';
    const extracted = extractError(errWithRetryable);
    assert.equal(extracted.type, 'Error');
    assert.equal(extracted.code, 'E_TMP');
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'string-cause');

    const errWithErrorCause = Object.assign(new Error('outer'), {
      cause: new Error('inner'),
    });
    delete errWithErrorCause.stack;
    const extracted2 = extractError(errWithErrorCause);
    assert.equal(extracted2.cause, 'inner');
    assert.equal(extracted2.stack, undefined);

    assert.deepEqual(extractError('plain-error'), { type: 'Error', message: 'plain-error' });
  });

  it('EventView freezeClone preserves Date values and cyclic references', () => {
    const event = new Event({ event: 'view.edge' }, 'svc', 'test');
    const cyclic: Record<string, any> = { when: new Date('2026-06-01T00:00:00Z') };
    cyclic.self = cyclic;
    event.enrich({ key: 'payload', kind: 'any', value: cyclic });

    const view = new EventView(event);
    assert.ok(view.attrs.payload.when instanceof Date);
    assert.equal(Object.isFrozen(view.attrs.payload.when), true);
    assert.equal(view.attrs.payload.self, view.attrs.payload);
  });

  it('DefaultSchema promotes http.* attrs to top-level fields and injectHeaders handles fallbacks', () => {
    const event = new Event({ event: 'http.attrs' }, 'svc', 'test');
    event.enrich(
      AttrString('http.method', 'PATCH'),
      AttrString('http.path', '/items/7'),
      AttrString('http.route', '/items/:id'),
      AttrInt('http.status_code', 202),
    );
    const encoded = new DefaultSchema().encode(new EventView(event));
    assert.equal(encoded.method, 'PATCH');
    assert.equal(encoded.path, '/items/7');
    assert.equal(encoded.route, '/items/:id');
    assert.equal(encoded.status_code, 202);

    const h1: Record<string, string> = {};
    assert.deepEqual(injectHeaders(h1, null), {});
    const h2: Record<string, string> = {};
    injectHeaders(h2, { traceId: 'legacy-non-w3c-id', tracestate: 'vendor=1' });
    assert.equal(h2['x-trace-id'], 'legacy-non-w3c-id');
    assert.equal(h2['tracestate'], 'vendor=1');
  });
});
