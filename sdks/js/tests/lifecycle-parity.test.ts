import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as loza from '../src/index.ts';
import {
  DeliveryError,
  EventClosedError,
  EventAlreadyFinishedError,
  EventValidationError,
  LozaError,
} from '../src/core/errors.ts';
import { setClock, resetClock, CANONICAL_OUTCOMES } from '../src/core/event.ts';
import { setUUIDGenerator, resetUUIDGenerator } from '../src/core/uuidv7.ts';
import type { Sink } from '../src/sinks/sink.ts';

const UUIDV7_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

afterEach(() => {
  resetClock();
  resetUUIDGenerator();
});

describe('lifecycle parity contract', () => {
  it('generates monotonic RFC 9562 UUIDv7 event_id and supports custom generator hook', () => {
    const logger = loza.createLoza({ service: 'parity-js', sink: new loza.MemorySink() });
    let prev = '';
    for (let i = 0; i < 64; i++) {
      const ev = logger.startEvent({ event: 'id.test' });
      assert.match(ev.eventId, UUIDV7_RE, `event_id must be RFC 9562 UUIDv7, got ${ev.eventId}`);
      if (prev) {
        assert.ok(ev.eventId > prev, `event_id must be strictly monotonic: ${ev.eventId} <= ${prev}`);
      }
      prev = ev.eventId;
    }

    setUUIDGenerator(() => '018f7f3a-0000-7000-8000-000000000042');
    const customEv = logger.startEvent({ event: 'id.custom' });
    assert.equal(customEv.eventId, '018f7f3a-0000-7000-8000-000000000042');
  });

  it('serializes duration_ms including zero duration when finished', async () => {
    setClock(() => 1_700_000_000_000);
    const sink = new loza.MemorySink();
    const logger = loza.createLoza({ service: 'parity-js', sink });

    const ev = logger.startEvent({ event: 'zero.duration' });
    ev.finish('success');
    const encoded = await logger.emit(ev);
    assert.ok(encoded, 'expected encoded payload');
    const payload = JSON.parse(encoded);
    assert.equal(Object.prototype.hasOwnProperty.call(payload, 'duration_ms'), true);
    assert.equal(payload.duration_ms, 0);
  });

  it('enforces post-finish immutability and double-finish error', () => {
    const logger = loza.createLoza({ service: 'parity-js', sink: new loza.MemorySink() });
    const ev = logger.startEvent({ event: 'immut.test' });
    ev.finish('success');

    assert.throws(() => ev.enrich(loza.string('k', 'v')), EventClosedError);
    assert.throws(() => ev.set('k', 'v'), EventClosedError);
    assert.throws(() => ev.merge({ k: 'v' }), EventClosedError);
    assert.throws(() => ev.delete('k'), EventClosedError);
    assert.throws(() => ev.checkpoint('cp'), EventClosedError);
    assert.throws(() => ev.startProcess('step'), EventClosedError);
    assert.throws(() => ev.startTimer('timer'), EventClosedError);
    assert.throws(() => ev.startGroup('group'), EventClosedError);
    assert.throws(() => ev.finish('error'), EventAlreadyFinishedError);
    assert.throws(() => ev.finishError(new Error('boom')), EventAlreadyFinishedError);
  });

  it('validates canonical outcomes in finish and uses canonical outcome in drop', async () => {
    const sink = new loza.MemorySink();
    const logger = loza.createLoza({ service: 'parity-js', sink });

    for (const outcome of CANONICAL_OUTCOMES) {
      const ev = logger.startEvent({ event: 'outcome.valid' });
      ev.finish(outcome);
      assert.equal(ev.outcome, outcome);
    }

    for (const invalid of ['', 'ok', 'failed', 'dropped', 'SUCCESS']) {
      const ev = logger.startEvent({ event: 'outcome.invalid' });
      assert.throws(() => ev.finish(invalid), EventValidationError);
      assert.equal(ev.state, 'created');
    }

    const dropped = logger.startEvent({ event: 'drop.helper' });
    const encoded = await logger.drop(dropped, 'capacity');
    assert.ok(encoded);
    const payload = JSON.parse(encoded);
    assert.equal(payload.outcome, 'abandoned');
    assert.equal(payload.attrs.drop_reason, 'capacity');
  });

  it('supports idempotent re-emit and throws EventClosedError after delivery failure', async () => {
    const sink = new loza.MemorySink();
    const logger = loza.createLoza({ service: 'parity-js', sink });

    const ev = logger.startEvent({ event: 'reemit.ok' });
    ev.finish('success');
    const first = await logger.emit(ev);
    assert.ok(first);
    const second = await logger.emit(ev);
    assert.equal(second, null);
    assert.equal(sink.getLength(), 1);

    const failingSink: Sink = {
      write: async () => {
        throw new Error('sink down');
      },
      flush: async () => {},
      close: async () => {},
    };
    const failLogger = loza.createLoza({ service: 'parity-js', sink: failingSink });
    const failedEv = failLogger.startEvent({ event: 'reemit.fail' });
    failedEv.finish('success');
    await assert.rejects(() => failLogger.emit(failedEv), DeliveryError);
    assert.equal(failedEv.state, 'delivery_failed');
    await assert.rejects(() => failLogger.emit(failedEv), EventClosedError);
  });

  it('enforces idempotent shutdown, bounded timeout, and post-shutdown rejection', async () => {
    let closeCalls = 0;
    let drainCalls = 0;
    const countingSink: Sink = {
      write: async () => {},
      flush: async () => {},
      drain: async () => {
        drainCalls++;
      },
      close: async () => {
        closeCalls++;
      },
    };
    const logger = loza.createLoza({ service: 'parity-js', sink: countingSink });
    await logger.shutdown();
    await logger.shutdown();
    assert.equal(drainCalls, 1);
    assert.equal(closeCalls, 1);

    const postEv = logger.startEvent({ event: 'post.shutdown' });
    postEv.finish('success');
    await assert.rejects(() => logger.emit(postEv), LozaError);
    assert.equal(postEv.state, 'delivery_failed');

    const slowSink: Sink = {
      write: async () => {},
      flush: async () => new Promise((resolve) => setTimeout(resolve, 250)),
      close: async () => {},
    };
    const slowLogger = loza.createLoza({ service: 'parity-js', sink: slowSink });
    await assert.rejects(() => slowLogger.shutdown(20), LozaError);
  });
});
