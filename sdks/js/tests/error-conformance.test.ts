import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  ConfigBuilder,
  DeliveryError,
  EventAlreadyFinishedError,
  EventClosedError,
  MAX_ERROR_STACK_LENGTH,
  MemorySink,
  Retryable,
  WithErrorExtractor,
  WithIncludeErrorStack,
  defaultConfig,
  extractError,
} from '../src/index.ts';
import { truncateErrorStack } from '../src/core/errors.ts';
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

  it('truncates multi-byte CJK and emoji stacks to <= 16384 UTF-8 bytes without splitting surrogate pairs', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'checkout', sink });
    const ctx = logger.startEvent({ event: 'payment.charge', kind: 'event' });

    const err = Object.assign(new Error('multibyte failure'), {
      stack: 'フレーム🚀\n'.repeat(4000),
    });
    logger.finishError(ctx, err);
    await logger.emit(ctx);

    const payload = JSON.parse(sink.getEvents()[0]);
    const stack: string = payload.error.stack;
    const byteLen = Buffer.byteLength(stack, 'utf8');
    assert.ok(byteLen > 0 && byteLen <= MAX_ERROR_STACK_LENGTH, `expected UTF-8 bytes <= 16384, got ${byteLen}`);
    // Verify no unpaired UTF-16 surrogates remain.
    for (let i = 0; i < stack.length; i++) {
      const code = stack.charCodeAt(i);
      if (code >= 0xd800 && code <= 0xdbff) {
        assert.ok(i + 1 < stack.length, 'trailing high surrogate');
        const next = stack.charCodeAt(i + 1);
        assert.ok(next >= 0xdc00 && next <= 0xdfff, 'unpaired high surrogate');
        i++;
      } else {
        assert.ok(!(code >= 0xdc00 && code <= 0xdfff), 'unpaired low surrogate');
      }
    }
  });

  it('supports includeErrorStack=false opt-out and custom errorExtractor normalization', async () => {
    const sinkOff = new MemorySink();
    const loggerOff = new Logger({ service: 'checkout', sink: sinkOff, includeErrorStack: false });
    const ctxOff = loggerOff.startEvent({ event: 'payment.charge' });
    loggerOff.finishError(ctxOff, new Error('no stack'));
    await loggerOff.emit(ctxOff);
    const payloadOff = JSON.parse(sinkOff.getEvents()[0]);
    assert.equal('stack' in payloadOff.error, false);

    const sinkCustom = new MemorySink();
    const loggerCustom = new Logger({
      service: 'checkout',
      sink: sinkCustom,
      errorExtractor: (err: unknown) => ({
        type: 'CustomExtracted',
        message: err instanceof Error ? err.message : String(err),
        code: 'CUSTOM_CODE',
        retryable: true,
        stack: 'フレーム🚀\n'.repeat(4000),
      } as any),
    });
    const ctxCustom = loggerCustom.startEvent({ event: 'payment.charge' });
    loggerCustom.finishError(ctxCustom, new Error('custom boom'));
    await loggerCustom.emit(ctxCustom);
    const payloadCustom = JSON.parse(sinkCustom.getEvents()[0]);
    assert.equal(payloadCustom.error.type, 'CustomExtracted');
    assert.equal(payloadCustom.error.code, 'CUSTOM_CODE');
    assert.equal(payloadCustom.error.retriable, true);
    assert.equal('retryable' in payloadCustom.error, false);
    const customBytes = Buffer.byteLength(payloadCustom.error.stack, 'utf8');
    assert.ok(customBytes > 0 && customBytes <= MAX_ERROR_STACK_LENGTH);
  });

  it('covers 2-byte UTF-8 truncation, retryable alias, and WithIncludeErrorStack/WithErrorExtractor options', () => {
    assert.equal(truncateErrorStack(undefined), undefined);

    // 2-byte UTF-8 code points (U+00E9 'é')
    const twoByteStack = 'é'.repeat(10000);
    const truncated = truncateErrorStack(twoByteStack)!;
    assert.equal(Buffer.byteLength(truncated, 'utf8'), MAX_ERROR_STACK_LENGTH);

    // Non-overflowing string that bypasses the fast-path length*3 check
    const exactAscii = 'a'.repeat(8000);
    assert.equal(truncateErrorStack(exactAscii), exactAscii);

    // DeliveryError without cause options
    const bareDeliveryErr = new DeliveryError('plain delivery failure');
    assert.equal(bareDeliveryErr.cause, undefined);

    // Error with legacy `retryable` boolean alias and non-Error cause
    const retryableErr = Object.assign(new Error('transient'), {
      retryable: true,
      cause: 'upstream string cause',
    });
    const extracted = extractError(retryableErr);
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'upstream string cause');

    // Config option helpers and ConfigBuilder fluent methods
    const extractor = (e: unknown) => ({ type: 'Opt', message: String(e), cause: 'custom cause', stack: 'custom stack' });
    const cfg = WithErrorExtractor(extractor)(WithIncludeErrorStack(false)(defaultConfig('svc')));
    assert.equal(cfg.includeErrorStack, false);
    assert.equal(cfg.errorExtractor, extractor);

    const builderCfg = new ConfigBuilder('svc').withIncludeErrorStack(false).withErrorExtractor(extractor);
    assert.equal(builderCfg.includeErrorStack, false);
    assert.equal(builderCfg.errorExtractor, extractor);

    // Custom extractor with includeErrorStack=false strips stack while preserving cause
    const sink = new MemorySink();
    const logger = new Logger({ service: 'svc', sink, includeErrorStack: false, errorExtractor: extractor });
    const ctx = logger.startEvent({ event: 'opt.error' });
    logger.finishError(ctx, new Error('boom'));
    assert.equal(ctx.error?.cause, 'custom cause');
    assert.equal(ctx.error?.stack, undefined);
  });
});
