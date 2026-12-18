import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { SecurityLimiter } from '../src/config/security.ts';
import { test as testConfig } from '../src/config/config.ts';
import { Event, String as AttrString } from '../src/core/event.ts';
import { Logger } from '../src/core/logger.ts';
import { sanitizeEvent } from '../src/core/sanitize.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';

describe('SecurityLimiter UTF-8 byte limits', () => {
  it('measures maxFieldBytes in UTF-8 bytes, not UTF-16 code units', () => {
    const limiter = new SecurityLimiter({ maxFieldBytes: 3 });

    // ASCII: code-unit length and byte length agree (unchanged behavior).
    assert.equal(limiter.isFieldOversized('123'), false);
    assert.equal(limiter.isFieldOversized('1234'), true);

    // 3-byte BMP chars: 2 code units but 6 UTF-8 bytes — over the 3-byte cap.
    assert.equal(limiter.isFieldOversized('中'), false); // exactly 3 bytes: at the cap
    assert.equal(limiter.isFieldOversized('中中'), true); // 2 units, 6 bytes

    // 4-byte astral chars (emoji): 2 code units (surrogate pair) but 4 bytes.
    assert.equal(limiter.isFieldOversized('😀'), true);
  });

  it('measures maxEventBytes in UTF-8 bytes when deciding to drop', () => {
    const limiter = new SecurityLimiter({ maxEventBytes: 3 });

    assert.equal(limiter.shouldDrop('123', 0), false);
    assert.equal(limiter.shouldDrop('1234', 0), true);

    // 6 bytes but only 2 UTF-16 code units: must be dropped.
    assert.equal(limiter.shouldDrop('中中', 0), true);

    // A 4-byte emoji is a 2-code-unit surrogate pair: must be dropped.
    assert.equal(limiter.shouldDrop('😀', 0), true);

    // attrCount is still evaluated independently of byte size.
    assert.equal(limiter.shouldDrop('1', 1), false);
  });

  it('enforces the default maxEventBytes cap against multibyte payloads', () => {
    const limiter = new SecurityLimiter(); // maxEventBytes = 262144
    // 100_000 code units but 300_000 UTF-8 bytes: over the default cap.
    assert.equal(limiter.shouldDrop('中'.repeat(100_000), 0), true);
    // Well under the cap even in bytes: must not be dropped.
    assert.equal(limiter.shouldDrop('中'.repeat(10), 0), false);
  });
});

describe('sanitizeEvent security limits', () => {
  it('enforces maxAttrCount and marks trimmed events as _truncated', () => {
    const event = new Event({ event: 'limit.count' }, 'svc', 'test');
    event.enrich(
      AttrString('a', '1'),
      AttrString('b', '2'),
      AttrString('c', '3'),
    );

    const trimmed = sanitizeEvent(event, { maxAttrCount: 2 });
    assert.equal(trimmed.attrs._truncated, true);
    assert.equal(Object.keys(trimmed.attrs).length, 3); // 2 kept + _truncated

    const untouched = sanitizeEvent(event, { maxAttrCount: 5 });
    assert.equal(untouched.attrs._truncated, undefined);
    assert.equal(Object.keys(untouched.attrs).length, 3);
  });

  it('enforces maxFieldBytes with UTF-8 safe truncation on strings, arrays, nested objects, and message', () => {
    const event = new Event({ event: 'limit.bytes', message: 'a😀bc' }, 'svc', 'test');
    const nullProto = Object.create(null);
    nullProto.note = '中中';
    const circular: Record<string, any> = { label: 'abcdef' };
    circular.self = circular;
    const dateVal = new Date('2026-01-01T00:00:00.000Z');

    event.attrs.short = 'ok';
    event.attrs.utf8 = '中中';
    event.attrs.num = 42;
    event.attrs.nil = null;
    event.attrs.list = ['abcdef', 7];
    event.attrs.nullProto = nullProto;
    event.attrs.circular = circular;
    event.attrs.dateVal = dateVal;

    const sanitized = sanitizeEvent(event, { maxFieldBytes: 4 });
    assert.equal(sanitized.message, 'a'); // 'a' (1 byte) + '😀' (4 bytes) > 4
    assert.equal(sanitized.attrs.short, 'ok');
    assert.equal(sanitized.attrs.utf8, '中'); // 3 bytes <= 4, second '中' would be 6
    assert.equal(sanitized.attrs.num, 42);
    assert.equal(sanitized.attrs.nil, null);
    assert.deepEqual(sanitized.attrs.list, ['abcd', 7]);
    assert.equal(sanitized.attrs.nullProto.note, '中');
    assert.equal(sanitized.attrs.circular.label, 'abcd');
    assert.equal(sanitized.attrs.circular.self.self, sanitized.attrs.circular.self);
    assert.ok(sanitized.attrs.dateVal instanceof Date);
    assert.equal(sanitized.attrs.dateVal.toISOString(), dateVal.toISOString());
  });

  it('enforces maxAttrsDepth for dotted keys, group-routed keys, and nested plain objects', () => {
    const event = new Event({ event: 'limit.depth' }, 'svc', 'test');
    event.attrs['user.profile.name'] = 'alice'; // group-routed -> depth 1
    event.attrs['a.b.c'] = 'too-deep'; // depth 3 > 2 -> dropped
    event.attrs.nested = { level2: { level3: 'cut' } };

    const sanitized = sanitizeEvent(event, { maxAttrsDepth: 2 });
    assert.equal(sanitized.attrs['user.profile.name'], 'alice');
    assert.equal('a.b.c' in sanitized.attrs, false);
    assert.deepEqual(sanitized.attrs.nested, { level2: {} });
  });

  it('drops or rejects oversized serialized events in Logger according to dropOversizedEvents', async () => {
    const droppedReasons: string[] = [];
    const dropSink = new MemorySink();
    const dropCfg = testConfig('oversized-drop').withSink(dropSink);
    dropCfg.security.maxEventBytes = 64;
    dropCfg.security.dropOversizedEvents = true;
    dropCfg.statsHandler = { onDrop: (reason: string) => droppedReasons.push(reason) };

    const dropLogger = new Logger(dropCfg);
    const ev1 = dropLogger.startEvent({ event: 'big.drop' });
    dropLogger.enrich(ev1, AttrString('payload', 'x'.repeat(200)));
    const droppedRes = await dropLogger.emit(ev1);
    assert.equal(droppedRes, null);
    assert.equal(dropSink.getLength(), 0);
    assert.deepEqual(droppedReasons, ['oversized_event']);

    const throwSink = new MemorySink();
    const throwCfg = testConfig('oversized-throw').withSink(throwSink);
    throwCfg.security.maxEventBytes = 64;
    throwCfg.security.dropOversizedEvents = false;

    const throwLogger = new Logger(throwCfg);
    const ev2 = throwLogger.startEvent({ event: 'big.throw' });
    throwLogger.enrich(ev2, AttrString('payload', 'x'.repeat(200)));
    await assert.rejects(() => throwLogger.emit(ev2), /exceeds max_event_bytes/);
    assert.equal(throwSink.getLength(), 0);
  });
});
