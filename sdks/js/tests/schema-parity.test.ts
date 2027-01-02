import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Logger } from '../src/core/logger.ts';
import { Int, String as StringAttr } from '../src/core/event.ts';
import { memorySink } from '../src/sinks/standard-sinks.ts';

describe('Schema parity', () => {
  it('emits parent_span_id and independent top-level release', async () => {
    const sink = memorySink();
    const logger = new Logger({
      service: 'checkout',
      version: '2.1.0',
      release: 'rel-2026-04-12',
      environment: 'test',
      sink,
    });
    const ev = logger.startEvent({
      event: 'order.created',
      traceId: '0123456789abcdef0123456789abcdef',
      spanId: 'abcdef0123456789',
      parentId: '1122334455667788',
    });
    ev.finish('success');
    await logger.emit(ev);

    const parsed = JSON.parse(sink.events[0]);
    assert.equal(parsed.parent_span_id, '1122334455667788');
    assert.equal('parent_id' in parsed, false);
    assert.equal(parsed.version, '2.1.0');
    assert.equal(parsed.release, 'rel-2026-04-12');
  });

  it('nests custom process attrs and emits structured process errors', async () => {
    const sink = memorySink();
    const logger = new Logger({ service: 'checkout', environment: 'test', sink });
    const ev = logger.startEvent({ event: 'order.process' });

    const p1 = ev.startProcess('db.query');
    p1.finish(Int('status_code', 200), StringAttr('table', 'orders'));

    const p2 = ev.startProcess('payment.charge');
    p2.finishError(new Error('card declined'), StringAttr('provider', 'stripe'));

    const p3 = ev.startProcess('noop');
    p3.finish();

    ev.finish('success');
    await logger.emit(ev);

    const parsed = JSON.parse(sink.events[0]);
    assert.equal(parsed.processes.length, 3);

    assert.equal(parsed.processes[0].status_code, 200);
    assert.equal('table' in parsed.processes[0], false);
    assert.deepEqual(parsed.processes[0].attrs, { table: 'orders' });

    assert.equal(parsed.processes[1].outcome, 'error');
    assert.equal(parsed.processes[1].error.message, 'card declined');
    assert.equal('error_message' in parsed.processes[1], false);
    assert.deepEqual(parsed.processes[1].attrs, { provider: 'stripe' });

    assert.equal('attrs' in parsed.processes[2], false);
  });

  it('keeps error.retriable tri-state', async () => {
    const sink = memorySink();
    const logger = new Logger({ service: 'checkout', environment: 'test', sink });

    const e1 = logger.startEvent({ event: 'err.unset' });
    e1.finishError(new Error('unset'));
    await logger.emit(e1);

    const errTrue = Object.assign(new Error('retry'), { retriable: true });
    const e2 = logger.startEvent({ event: 'err.true' });
    e2.finishError(errTrue);
    await logger.emit(e2);

    const errFalse = Object.assign(new Error('noretry'), { retriable: false });
    const e3 = logger.startEvent({ event: 'err.false' });
    e3.finishError(errFalse);
    await logger.emit(e3);

    const p1 = JSON.parse(sink.events[0]);
    const p2 = JSON.parse(sink.events[1]);
    const p3 = JSON.parse(sink.events[2]);

    assert.equal('retriable' in p1.error, false);
    assert.equal(p2.error.retriable, true);
    assert.equal(p3.error.retriable, false);
  });
});
