import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Logger } from '../src/core/logger.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { String as AttrString } from '../src/core/event.ts';

describe('Duplicate Policy', () => {
  it('preserves canonical field ownership when attrs collide with canonical keys', async () => {
    const sink = new MemorySink();
    const logger = new Logger({
      service: 'checkout',
      sink,
      duplicatePolicy: 'canonical_wins',
    });
    const ctx = logger.startEvent({ event: 'order.placed', kind: 'event' });
    logger.enrich(ctx, AttrString('service', 'spoofed-service'), AttrString('order.id', 'ord_1'));
    logger.finish(ctx, 'success');
    await logger.emit(ctx);

    const payload = JSON.parse(sink.getEvents()[0]);
    assert.equal(payload.service, 'checkout');
    assert.equal(payload.event, 'order.placed');
  });
});
