import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  ALLOWED_KINDS,
  ALLOWED_LEVELS,
  isCanonical,
} from '../src/generated/spec-contract.ts';
import { Logger } from '../src/core/logger.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { String as AttrString } from '../src/core/event.ts';

describe('Canonical Fields', () => {
  it('recognizes all core canonical fields', () => {
    const coreFields = ['event_id', 'timestamp', 'service', 'event', 'kind', 'level', 'outcome'];
    for (const field of coreFields) {
      assert.ok(isCanonical(field), `missing canonical field: ${field}`);
    }
  });

  it('emits canonical top-level fields with allowed kind and level', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'checkout', sink });
    const ctx = logger.startEvent({ event: 'payment.completed', kind: 'event', level: 'info' });
    logger.enrich(ctx, AttrString('currency', 'USD'));
    logger.finish(ctx, 'success');
    await logger.emit(ctx);

    const payload = JSON.parse(sink.getEvents()[0]);
    assert.equal(payload.service, 'checkout');
    assert.equal(payload.event, 'payment.completed');
    assert.ok(ALLOWED_KINDS.has(payload.kind));
    assert.ok(ALLOWED_LEVELS.has(payload.level));
  });
});
