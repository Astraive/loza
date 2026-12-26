import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  DeliveryError,
  EventAlreadyFinishedError,
  EventClosedError,
  MAX_ERROR_STACK_LENGTH,
  MemorySink,
  Retryable,
} from '../src/index.ts';
import { extractError, normalizeErrorInfo, truncateErrorStack } from '../src/core/errors.ts';
import { Logger, configure, reset, run } from '../src/core/logger.ts';

describe('Error conformance', () => {
  it('finishError sets level=error, captures canonical fields with retriable, and truncates stack to 16384', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'checkout', sink });
    const ctx = logger.startEvent({ event: 'payment.charge', kind: 'event' });

    const err = Object.assign(new Error('payment gateway timeout'), {
      code: 'PAYMENT_TIMEOUT',
      retriable: true,
      cause: new Error('tcp connect timeout'),
      stack: 'frame\n'.repeat(4000), // 24000 chars > 16384
    });

    ctx.finishError(err, Retryable(true));

    // Closed/already-finished event must reject finishError without mutating error or level.
    assert.throws(() => ctx.finishError(new Error('overwrite')), EventAlreadyFinishedError);
    assert.equal(ctx.error?.message, 'payment gateway timeout');

    await logger.emit(ctx);

    // Emitted event must reject finishError with EventClosedError without mutating error.
    assert.throws(() => ctx.finishError(new Error('after emit')), EventClosedError);
    assert.equal(ctx.error?.message, 'payment gateway timeout');

    const payload = JSON.parse(sink.getEvents()[0]);
    assert.equal(payload.level, 'error');
    assert.equal(payload.outcome, 'error');
    assert.equal(payload.error.type, 'Error');
    assert.equal(payload.error.message, 'payment gateway timeout');
    assert.equal(payload.error.code, 'PAYMENT_TIMEOUT');
    assert.equal(payload.error.retriable, true);
    assert.equal('retryable' in payload.error, false);
    assert.equal(payload.error.cause, 'tcp connect timeout');
    assert.equal(payload.error.stack.length, MAX_ERROR_STACK_LENGTH);
  });

  it('propagates DeliveryError on synchronous sink failure and notifies statsHandler', async () => {
    const deliveryFailures: unknown[] = [];
    const errors: unknown[] = [];
    const logger = new Logger({
      service: 'checkout',
      sink: {
        name: () => 'failing',
        write() {
          throw new Error('disk full');
        },
        flush() {},
        close() {},
      },
      statsHandler: {
        onEmit() {},
        onDrop() {},
        onError(err: unknown) {
          errors.push(err);
        },
        onDeliveryFailed(_ev: unknown, err: unknown) {
          deliveryFailures.push(err);
        },
      } as any,
    });

    const ctx = logger.startEvent({ event: 'payment.charge' });
    ctx.finish('success');

    await assert.rejects(
      () => logger.emit(ctx),
      (err: unknown) => err instanceof DeliveryError && /disk full/.test(err.message),
    );
    assert.equal(ctx.getEventState(), 'delivery_failed');
    assert.equal(deliveryFailures.length, 1);
    assert.equal(errors.length, 1);
  });

  it('runEvent, Logger.run, and top-level run emit error event and re-throw original user exception', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'checkout', sink });
    const boom1 = new Error('user callback failed 1');
    const boom2 = new Error('user callback failed 2');
    const boom3 = new Error('user callback failed 3');

    await assert.rejects(
      () => logger.runEvent({ event: 'job.one' }, () => { throw boom1; }),
      err => err === boom1,
    );

    const ctx2 = logger.startEvent({ event: 'job.two' });
    await assert.rejects(
      () => logger.run(ctx2, () => { throw boom2; }),
      err => err === boom2,
    );

    configure(logger.getConfig());
    try {
      const ctx3 = logger.startEvent({ event: 'job.three' });
      await assert.rejects(
        () => run(ctx3, () => { throw boom3; }),
        err => err === boom3,
      );
    } finally {
      await reset();
    }

    assert.equal(sink.getLength(), 3);
    for (const raw of sink.getEvents()) {
      const payload = JSON.parse(raw);
      assert.equal(payload.level, 'error');
      assert.equal(payload.outcome, 'error');
      assert.ok(payload.error.message.startsWith('user callback failed'));
    }
  });

  it('transitions event to terminal failed_validation when sampler throws', async () => {
    const errors: unknown[] = [];
    const sink = new MemorySink();
    const logger = new Logger({
      service: 'checkout',
      sink,
      sampler() {
        throw new Error('sampler panic');
      },
      statsHandler: {
        onEmit() {},
        onDrop() {},
        onError(err: unknown) {
          errors.push(err);
        },
      } as any,
    });

    const ctx = logger.startEvent({ event: 'sampled.event' });
    ctx.finish('success');

    await assert.rejects(() => logger.emit(ctx), /sampler panic/);
    assert.equal(ctx.getEventState(), 'failed_validation');
    assert.equal(sink.getLength(), 0);
    assert.equal(errors.length, 1);
  });

  it('normalizes and extracts legacy retryable, non-Error causes, and undefined stacks', () => {
    assert.equal(truncateErrorStack(undefined), undefined);
    assert.equal(truncateErrorStack('short'), 'short');

    const plainDelivery = new DeliveryError('no cause');
    assert.equal(plainDelivery.cause, undefined);

    const normalized = normalizeErrorInfo({
      type: 'CustomError',
      message: 'boom',
      retryable: true,
    } as any);
    assert.equal(normalized.retriable, true);
    assert.equal(normalized.code, undefined);

    const errWithLegacy = Object.assign(new Error('legacy'), {
      name: '',
      retryable: false,
      cause: 'string-cause',
    });
    errWithLegacy.stack = undefined;
    const extracted = extractError(errWithLegacy);
    assert.equal(extracted.type, 'Error');
    assert.equal(extracted.retriable, false);
    assert.equal(extracted.cause, 'string-cause');
    assert.equal(extracted.stack, undefined);

    const fromPrimitive = extractError('raw failure');
    assert.deepEqual(fromPrimitive, { type: 'Error', message: 'raw failure' });
  });
});
