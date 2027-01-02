import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Event, Any, String as AttrString, SensitiveString, HashString } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';

describe('sanitizeEvent limits and value traversal', () => {
  it('enforces maxAttrCount and sets _truncated when exceeded', () => {
    const event = new Event({ event: 'limit.count' }, 'svc', 'test');
    event.enrich(
      AttrString('a', '1'),
      AttrString('b', '2'),
      AttrString('c', '3'),
    );

    const sanitized = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(sanitized.attrs._truncated, true);
    assert.equal(Object.keys(sanitized.attrs).length, 3);
    assert.equal(sanitized.attrs.a, '1');
    assert.equal(sanitized.attrs.b, '2');
    assert.equal(sanitized.attrs.c, undefined);
  });

  it('truncates UTF-8 strings and message at maxFieldBytes without splitting codepoints', () => {
    const event = new Event({ event: 'limit.bytes', message: 'hello 😀 world' }, 'svc', 'test');
    event.enrich(
      AttrString('short', 'ok'),
      AttrString('emoji', 'a😀b'), // 'a' (1) + '😀' (4) + 'b' (1) = 6 bytes
      Any('nested', {
        text: 'abcdef',
        list: ['123456', 42, null, true],
      }),
    );

    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.short, 'ok');
    // 'a' (1 byte) fits; adding '😀' (4 bytes) would be 5 > 4, so it stops at 'a'.
    assert.equal(sanitized.attrs.emoji, 'a');
    assert.equal(sanitized.attrs.nested.text, 'abcd');
    assert.deepEqual(sanitized.attrs.nested.list, ['1234', 42, null, true]);
    assert.equal(sanitized.message, 'hell');
  });

  it('enforces maxAttrsDepth for dotted keys, nested plain objects, null-proto objects, and preserves group prefixes', () => {
    const nullProto = Object.create(null);
    nullProto.leaf = 'value';
    const createdAt = new Date('2027-01-02T00:00:00.000Z');

    const event = new Event({ event: 'limit.depth' }, 'svc', 'test');
    event.enrich(
      AttrString('user.id', 'u-1'),
      AttrString('deep.a.b', 'drop-me'),
      Any('box', { level2: { level3: 'too-deep' } }),
      Any('null_proto', nullProto),
      Any('opaque_date', createdAt),
    );

    const sanitized = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal(sanitized.attrs['user.id'], 'u-1');
    assert.equal(sanitized.attrs['deep.a.b'], undefined);
    assert.deepEqual(sanitized.attrs.box, { level2: {} });
    assert.deepEqual(sanitized.attrs.null_proto, { leaf: 'value' });
    assert.equal(sanitized.attrs.opaque_date, createdAt);
  });

  it('handles cyclic objects and arrays, empty limits, and absent sensitive/hash keys', () => {
    const cyclicObj: Record<string, any> = { name: 'root' };
    cyclicObj.self = cyclicObj;
    const cyclicArr: any[] = ['item'];
    cyclicArr.push(cyclicArr);

    const event = new Event({ event: 'limit.cyclic' }, 'svc', 'test');
    event.enrich(
      Any('obj', cyclicObj),
      Any('arr', cyclicArr),
      SensitiveString('secret', 's1'),
      HashString('token', 't1'),
    );
    // Register keys that are not present in attrs to cover key-absent branches.
    event.sensitiveKeys.add('missing_sensitive');
    event.hashKeys.add('missing_hash');

    const withEmptyLimits = sanitizeEvent(event, {});
    assert.equal(withEmptyLimits.attrs.secret, '[REDACTED]');
    assert.notEqual(withEmptyLimits.attrs.token, 't1');

    const withDepthLimit = sanitizeEvent(event, { maxAttrsDepth: 5 });
    assert.equal(withDepthLimit.attrs.obj.name, 'root');
    assert.equal(withDepthLimit.attrs.obj.self.name, 'root');
    assert.equal(withDepthLimit.attrs.obj.self.self, withDepthLimit.attrs.obj.self);
    assert.equal(withDepthLimit.attrs.arr[0], 'item');
    assert.equal(withDepthLimit.attrs.arr[1][0], 'item');
    assert.equal(withDepthLimit.attrs.arr[1][1], withDepthLimit.attrs.arr[1]);
  });
});
