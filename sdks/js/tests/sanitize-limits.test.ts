import { describe, it } from 'bun:test';
import assert from 'node:assert/strict';
import { Event, String as AttrString, SensitiveString, HashString } from '../src/core/event.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';

describe('sanitizeEvent limits and value sanitization', () => {
  it('enforces maxAttrCount and marks _truncated when exceeded', () => {
    const ev = new Event({ event: 'limits.count' }, 'svc', 'test');
    ev.enrich(AttrString('a', '1'), AttrString('b', '2'), AttrString('c', '3'));

    const untouched = sanitizeEvent(ev, { maxAttrCount: 3 });
    assert.equal(Object.keys(untouched.attrs).length, 3);
    assert.equal(untouched.attrs._truncated, undefined);

    const trimmed = sanitizeEvent(ev, { maxAttrCount: 2 });
    assert.equal(trimmed.attrs.a, '1');
    assert.equal(trimmed.attrs.b, '2');
    assert.equal(trimmed.attrs.c, undefined);
    assert.equal(trimmed.attrs._truncated, true);
  });

  it('truncates UTF-8 strings without splitting codepoints and truncates event message', () => {
    const ev = new Event({ event: 'limits.bytes', message: 'hello 😀 world' }, 'svc', 'test');
    ev.enrich(
      AttrString('short', 'ok'),
      AttrString('emoji', 'a😀b'),
    );

    const sanitized = sanitizeEvent(ev, { maxFieldBytes: 4 });
    assert.equal(sanitized.attrs.short, 'ok');
    assert.equal(sanitized.attrs.emoji, 'a');
    assert.equal(sanitized.message, 'hell');

    const exactEmoji = sanitizeEvent(ev, { maxFieldBytes: 5 });
    assert.equal(exactEmoji.attrs.emoji, 'a😀');
  });

  it('enforces maxAttrsDepth for dotted keys, group-routed keys, nested objects, arrays, null-proto objects, non-plain objects, and cycles', () => {
    const ev = new Event({ event: 'limits.depth' }, 'svc', 'test');
    const nullProto = Object.create(null);
    nullProto.text = 'long-string-value';
    const cyclic: Record<string, any> = { label: 'loop-value' };
    cyclic.self = cyclic;
    const dateVal = new Date('2026-01-01T00:00:00Z');

    ev.attrs = {
      'user.email': 'alice@example.com',
      'deep.nested.key': 'dropped',
      'shallow.key': 'kept',
      nested: { inner: { tooDeep: 'gone' }, ok: 'abcdef' },
      arr: ['abcdef', 42, null, { nestedInArr: 'xyz' }],
      nullProto,
      cyclic,
      created: dateVal,
      count: 7,
      empty: null,
    };

    const depthOnly = sanitizeEvent(ev, { maxAttrsDepth: 2 });
    assert.equal(depthOnly.attrs['user.email'], 'alice@example.com');
    assert.equal(depthOnly.attrs['deep.nested.key'], undefined);
    assert.equal(depthOnly.attrs['shallow.key'], 'kept');
    assert.deepEqual(depthOnly.attrs.nested.inner, {});
    assert.equal(depthOnly.attrs.nested.ok, 'abcdef');
    assert.equal(depthOnly.attrs.arr[0], 'abcdef');
    assert.equal(depthOnly.attrs.arr[1], 42);
    assert.equal(depthOnly.attrs.arr[2], null);
    assert.equal(depthOnly.attrs.nullProto.text, 'long-string-value');
    assert.equal(depthOnly.attrs.created, dateVal);
    assert.equal(depthOnly.attrs.count, 7);
    assert.equal(depthOnly.attrs.empty, null);
    // Cyclic reference hits the WeakSet cycle guard before recursing infinitely.
    assert.equal(depthOnly.attrs.cyclic.self.label, 'loop-value');
    assert.equal(depthOnly.attrs.cyclic.self.self, depthOnly.attrs.cyclic.self);

    // With maxFieldBytes + higher depth limit, strings are truncated while cycle guard still holds.
    const withCycleGuard = sanitizeEvent(ev, { maxFieldBytes: 4, maxAttrsDepth: 10 });
    assert.equal(withCycleGuard.attrs.cyclic.label, 'loop');
    assert.equal(withCycleGuard.attrs.cyclic.self.self, withCycleGuard.attrs.cyclic.self);
    assert.equal(withCycleGuard.attrs.nullProto.text, 'long');
    assert.equal(withCycleGuard.attrs.arr[0], 'abcd');
  });

  it('handles empty limits object and sensitive/hash keys missing from attrs', () => {
    const ev = new Event({ event: 'limits.empty' }, 'svc', 'test');
    ev.enrich(
      SensitiveString('secret', 'shh'),
      HashString('token', 'tok'),
      AttrString('dropMe', 'bye'),
    );
    ev.droppedKeys.add('dropMe');
    // Remove keys before sanitize so sensitiveKeys/hashKeys contain absent keys.
    delete ev.attrs.secret;
    delete ev.attrs.token;

    const sanitized = sanitizeEvent(ev, {});
    assert.equal(sanitized.attrs.secret, undefined);
    assert.equal(sanitized.attrs.token, undefined);
    assert.equal(sanitized.attrs.dropMe, undefined);
  });
});
