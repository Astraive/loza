import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event, Int, SensitiveString, String as StringAttr, Any, type Attr } from '../src/core/event.ts';
import { EventView } from '../src/core/event-view.ts';
import {
  DeliveryError,
  MAX_ERROR_STACK_LENGTH,
  extractError,
  normalizeErrorInfo,
  truncateErrorStack,
} from '../src/core/errors.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { DefaultSchema } from '../src/core/schema.ts';
import { deletePath, getPath } from '../src/core/paths.ts';
import { extractHeaders, injectHeaders } from '../src/core/trace-context.ts';

describe('sanitizeEvent limits, redaction, and value traversal', () => {
  it('handles sensitive, hash, and dropped keys including absent keys', () => {
    const event = new Event({ event: 'sanitize.keys', message: 'hello' }, 'svc', 'test');
    const dropAttr: Attr = { key: 'discard', kind: 'string', value: 'bye', drop: true };
    const missingSensitive: Attr = { key: 'missing_sensitive', kind: 'string', value: 'x', sensitive: true };
    const missingHash: Attr = { key: 'missing_hash', kind: 'string', value: 'y', hashValue: true };
    event.enrich(SensitiveString('secret', 'top-secret'), dropAttr, missingSensitive, missingHash);
    delete event.attrs.missing_sensitive;
    delete event.attrs.missing_hash;

    const sanitized = sanitizeEvent(event);
    assert.equal(sanitized.attrs.secret, '[REDACTED]');
    assert.equal('discard' in sanitized.attrs, false);
    assert.equal('missing_sensitive' in sanitized.attrs, false);
    assert.equal('missing_hash' in sanitized.attrs, false);
  });

  it('enforces maxAttrCount and leaves smaller attr maps untrimmed', () => {
    const small = new Event({ event: 'sanitize.small' }, 'svc', 'test');
    small.enrich(StringAttr('a', '1'), StringAttr('b', '2'));
    const smallOut = sanitizeEvent(small, { maxAttrCount: 5 });
    assert.equal(smallOut.attrs._truncated, undefined);
    assert.equal(Object.keys(smallOut.attrs).length, 2);

    const big = new Event({ event: 'sanitize.big' }, 'svc', 'test');
    big.enrich(StringAttr('a', '1'), StringAttr('b', '2'), StringAttr('c', '3'));
    const bigOut = sanitizeEvent(big, { maxAttrCount: 2 });
    assert.equal(bigOut.attrs._truncated, true);
    assert.equal(bigOut.attrs.a, '1');
    assert.equal(bigOut.attrs.b, '2');
    assert.equal('c' in bigOut.attrs, false);

    // Empty limits object exercises default ?? 0 fallbacks without mutating attrs.
    const untouched = sanitizeEvent(small, {});
    assert.equal(untouched.attrs.a, '1');
  });

  it('enforces maxFieldBytes (UTF-8 safe) and maxAttrsDepth across values, arrays, objects, dates, and cycles', () => {
    const event = new Event({ event: 'sanitize.limits', message: 'a中😀z' }, 'svc', 'test');
    const nullProto = Object.assign(Object.create(null), { inner: 'abcdef' });
    const cyclicObj: Record<string, any> = { label: 'cyclic-value' };
    cyclicObj.self = cyclicObj;
    const cyclicArr: any[] = ['long-item'];
    cyclicArr.push(cyclicArr);
    const createdAt = new Date('2026-01-01T00:00:00Z');

    event.enrich(
      StringAttr('short', 'ok'),
      StringAttr('multibyte', 'a中😀'),
      StringAttr('user.bio', '123456789'),
      StringAttr('a.b.c', 'too-deep-key'),
      Any('primitive_null', null),
      Any('primitive_num', 42),
      Any('date_val', createdAt),
      Any('null_proto', nullProto),
      Any('nested', { level2: { level3: 'trimmed' } }),
      Any('arr', ['abcdef', 10, null]),
      Any('cyclic_obj', cyclicObj),
      Any('cyclic_arr', cyclicArr),
    );

    const out = sanitizeEvent(event, { maxFieldBytes: 4, maxAttrsDepth: 2 });
    assert.equal(out.message, 'a中');
    assert.equal(out.attrs.short, 'ok');
    assert.equal(out.attrs.multibyte, 'a中');
    assert.equal(out.attrs['user.bio'], '1234');
    assert.equal('a.b.c' in out.attrs, false);
    assert.equal(out.attrs.primitive_null, null);
    assert.equal(out.attrs.primitive_num, 42);
    assert.equal(out.attrs.date_val, createdAt);
    assert.equal(out.attrs.null_proto.inner, 'abcd');
    assert.deepEqual(out.attrs.nested, { level2: {} });
    assert.deepEqual(out.attrs.arr, ['abcd', 10, null]);
    assert.equal(out.attrs.cyclic_obj.label, 'cycl');
    assert.equal(out.attrs.cyclic_arr[0], 'long');

    // Depth-only limit (maxFieldBytes = 0) leaves strings untruncated and skips message truncation.
    const depthOnly = new Event({ event: 'sanitize.depth' }, 'svc', 'test');
    depthOnly.enrich(StringAttr('text', 'untruncated'), Any('deep', { child: { grand: 'x' } }));
    const depthOut = sanitizeEvent(depthOnly, { maxAttrsDepth: 2 });
    assert.equal(depthOut.attrs.text, 'untruncated');
    assert.deepEqual(depthOut.attrs.deep, { child: {} });
  });
});

describe('DefaultSchema http group fallback promotion', () => {
  it('promotes http.method, http.path, http.route, and http.status_code from attrs when event params are unset', () => {
    const event = new Event({ event: 'http.attr.fallback' }, 'svc', 'test');
    event.enrich(
      StringAttr('http.method', 'POST'),
      StringAttr('http.path', '/v1/orders'),
      StringAttr('http.route', '/v1/orders/:id'),
      Int('http.status_code', 201),
    );
    const encoded = new DefaultSchema().encode(new EventView(event));
    assert.equal(encoded.method, 'POST');
    assert.equal(encoded.path, '/v1/orders');
    assert.equal(encoded.route, '/v1/orders/:id');
    assert.equal(encoded.status_code, 201);
    assert.equal(encoded.http.method, 'POST');
    assert.equal(encoded.http.path, '/v1/orders');
    assert.equal(encoded.http.route, '/v1/orders/:id');
    assert.equal(encoded.http.status_code, 201);
  });
});

describe('errors helpers and EventView freezeClone edge cases', () => {
  it('covers truncateErrorStack, DeliveryError, normalizeErrorInfo, and extractError branches', () => {
    assert.equal(truncateErrorStack(undefined), undefined);
    const oversized = 'x'.repeat(MAX_ERROR_STACK_LENGTH + 20);
    assert.equal(truncateErrorStack(oversized)?.length, MAX_ERROR_STACK_LENGTH);

    const noCause = new DeliveryError('failed');
    assert.equal(noCause.cause, undefined);
    const withCause = new DeliveryError('failed', { cause: 'timeout' });
    assert.equal(withCause.cause, 'timeout');

    const normalized = normalizeErrorInfo({
      type: 'CustomErr',
      message: 'boom',
      code: 'E_BOOM',
      cause: 'root',
      stack: 'line1',
      ...({ retryable: true } as any),
    });
    assert.equal(normalized.code, 'E_BOOM');
    assert.equal(normalized.retriable, true);
    assert.equal(normalized.cause, 'root');
    assert.equal(normalized.stack, 'line1');

    const legacyErr = new Error('legacy') as Error & {
      code?: string;
      retryable?: boolean;
      cause?: unknown;
    };
    legacyErr.name = '';
    legacyErr.code = 'E_LEGACY';
    legacyErr.retryable = true;
    legacyErr.cause = 'string-cause';
    legacyErr.stack = undefined;
    const extractedLegacy = extractError(legacyErr);
    assert.equal(extractedLegacy.type, 'Error');
    assert.equal(extractedLegacy.code, 'E_LEGACY');
    assert.equal(extractedLegacy.retriable, true);
    assert.equal(extractedLegacy.cause, 'string-cause');
    assert.equal(extractedLegacy.stack, undefined);

    const errWithErrorCause = new Error('outer') as Error & { cause?: unknown };
    errWithErrorCause.cause = new Error('inner');
    assert.equal(extractError(errWithErrorCause).cause, 'inner');

    const extractedNonError = extractError('plain-failure');
    assert.deepEqual(extractedNonError, { type: 'Error', message: 'plain-failure' });
  });

  it('freezes Date values and handles cyclic references in EventView', () => {
    const event = new Event({ event: 'view.edge' }, 'svc', 'test');
    const when = new Date('2026-02-03T04:05:06Z');
    const cyclic: Record<string, any> = { name: 'node' };
    cyclic.self = cyclic;
    event.enrich(Any('when', when), Any('cyclic', cyclic));

    const view = new EventView(event);
    assert.ok(view.attrs.when instanceof Date);
    assert.equal(view.attrs.when.getTime(), when.getTime());
    assert.notEqual(view.attrs.when, when);
    assert.equal(Object.isFrozen(view.attrs.when), true);
    assert.equal(view.attrs.cyclic.self, view.attrs.cyclic);
  });

  it('covers deletePath non-object traversal and trace-context header edge cases', () => {
    const obj: Record<string, any> = { a: 'scalar', b: { c: 1 } };
    deletePath(obj, 'a.b.c');
    assert.equal(obj.a, 'scalar');
    deletePath(obj, 'b.c');
    assert.equal(getPath(obj, 'b.c'), undefined);
    assert.equal(getPath(obj, 'a.b'), undefined);

    const extractedArr = extractHeaders({ 'x-request-id': ['req-from-array'] });
    assert.equal(extractedArr.requestId, 'req-from-array');
    assert.equal(extractedArr.hasTraceparent, false);

    const outEmpty = injectHeaders({}, {});
    assert.deepEqual(outEmpty, {});

    const outReqOnly = injectHeaders({}, { requestId: 'req-only' });
    assert.deepEqual(outReqOnly, { 'x-request-id': 'req-only' });

    const outNull = injectHeaders({}, null);
    assert.deepEqual(outNull, {});
  });
});
