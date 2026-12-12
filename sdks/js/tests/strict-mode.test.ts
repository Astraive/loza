import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Logger } from '../src/core/logger.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import type { StatsHandler } from '../src/sinks/standard-sinks.ts';
import { String as AttrString } from '../src/core/event.ts';
import { EventValidationError } from '../src/core/errors.ts';
import {
  dev,
  fromEnv,
  production,
  validateConfig,
  withOptions,
  WithStrictMode,
  defaultConfig,
} from '../src/config/config.ts';

describe('strictMode collision handling', () => {
  it('warn (default) preserves canonical field, drops colliding attr, and logs warning', async () => {
    const sink = new MemorySink();
    const warnings: string[] = [];
    const origWarn = console.warn;
    console.warn = (...args: unknown[]) => warnings.push(args.map(String).join(' '));
    try {
      const logger = new Logger({ service: 'payments', sink, strictMode: 'warn' });
      const ctx = logger.startEvent({ event: 'payment.processed', traceId: 'trace-canonical' });
      logger.enrich(
        ctx,
        AttrString('service', 'spoofed-service'),
        AttrString('trace_id', 'spoofed-trace'),
        AttrString('http.method', 'POST'),
        AttrString('user.id', 'u-42'),
        AttrString('custom_tag', 'ok'),
      );
      logger.finish(ctx, 'success');
      await logger.emit(ctx);

      assert.equal(sink.getEvents().length, 1);
      const payload = JSON.parse(sink.getEvents()[0]);
      assert.equal(payload.service, 'payments');
      assert.equal(payload.trace_id, 'trace-canonical');
      assert.equal(payload.http?.method, 'POST');
      assert.equal(payload.user?.id, 'u-42');
      assert.equal(payload.attrs?.custom_tag, 'ok');
      assert.equal(payload.attrs?.service, undefined);
      assert.equal(payload.attrs?.trace_id, undefined);
      assert.ok(warnings.some(w => w.includes('service')), 'expected warning for colliding service attr');
    } finally {
      console.warn = origWarn;
    }
  });

  it('enforce rejects colliding canonical attr, calls StatsHandler.onError, and does not emit', async () => {
    const sink = new MemorySink();
    const errors: unknown[] = [];
    const statsHandler: StatsHandler = {
      onError(err) { errors.push(err); },
    };
    const logger = new Logger({ service: 'payments', sink, strictMode: 'enforce', statsHandler });
    const ctx = logger.startEvent({ event: 'payment.processed' });
    logger.enrich(ctx, AttrString('service', 'spoofed'));
    logger.finish(ctx, 'success');

    await assert.rejects(
      () => logger.emit(ctx),
      (err: unknown) => err instanceof EventValidationError && err.message.includes('duplicate field: service'),
    );
    assert.equal(sink.getEvents().length, 0);
    assert.equal(errors.length, 1);
  });

  it('enforce allows nested canonical objects like http.method and user.id', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'payments', sink, strictMode: 'enforce' });
    const ctx = logger.startEvent({ event: 'http.request' });
    logger.enrich(
      ctx,
      AttrString('http.method', 'GET'),
      AttrString('user.id', 'u-123'),
      AttrString('custom_service_name', 'checkout'),
    );
    logger.finish(ctx, 'success');
    await logger.emit(ctx);

    assert.equal(sink.getEvents().length, 1);
    const payload = JSON.parse(sink.getEvents()[0]);
    assert.equal(payload.http?.method, 'GET');
    assert.equal(payload.user?.id, 'u-123');
    assert.equal(payload.attrs?.custom_service_name, 'checkout');
  });

  it('off protects canonical fields silently without warning or error', async () => {
    const sink = new MemorySink();
    const warnings: string[] = [];
    const origWarn = console.warn;
    console.warn = (...args: unknown[]) => warnings.push(args.map(String).join(' '));
    try {
      const logger = new Logger({ service: 'payments', sink, strictMode: 'off' });
      const ctx = logger.startEvent({ event: 'payment.processed' });
      logger.enrich(ctx, AttrString('service', 'spoofed'), AttrString('custom_tag', 'ok'));
      logger.finish(ctx, 'success');
      await logger.emit(ctx);

      assert.equal(sink.getEvents().length, 1);
      const payload = JSON.parse(sink.getEvents()[0]);
      assert.equal(payload.service, 'payments');
      assert.equal(payload.attrs?.service, undefined);
      assert.equal(payload.attrs?.custom_tag, 'ok');
      assert.equal(warnings.length, 0);
    } finally {
      console.warn = origWarn;
    }
  });

  it('reads LOZA_STRICT_MODE from environment and validates unknown values', () => {
    const prevMode = process.env.LOZA_STRICT_MODE;
    const prevPolicy = process.env.LOZA_DUPLICATE_POLICY;
    try {
      delete process.env.LOZA_DUPLICATE_POLICY;
      process.env.LOZA_STRICT_MODE = 'enforce';
      assert.equal(fromEnv().strictMode, 'enforce');

      process.env.LOZA_STRICT_MODE = 'off';
      assert.equal(fromEnv().strictMode, 'off');

      process.env.LOZA_STRICT_MODE = 'invalid_mode';
      assert.throws(() => fromEnv(), /invalid strictMode/i);

      delete process.env.LOZA_STRICT_MODE;
      process.env.LOZA_DUPLICATE_POLICY = 'bogus_policy';
      assert.throws(() => fromEnv(), /unknown duplicatePolicy/i);
    } finally {
      if (prevMode === undefined) delete process.env.LOZA_STRICT_MODE;
      else process.env.LOZA_STRICT_MODE = prevMode;
      if (prevPolicy === undefined) delete process.env.LOZA_DUPLICATE_POLICY;
      else process.env.LOZA_DUPLICATE_POLICY = prevPolicy;
    }
  });

  it('maps legacy strict=true and duplicatePolicy=error_on_duplicate to enforce and rejects unknown values', async () => {
    const sink1 = new MemorySink();
    const logger1 = new Logger({ service: 'payments', sink: sink1, strict: true });
    const ctx1 = logger1.startEvent({ event: 'legacy.strict' });
    logger1.enrich(ctx1, AttrString('service', 'spoofed'));
    logger1.finish(ctx1, 'success');
    await assert.rejects(() => logger1.emit(ctx1), /duplicate field: service/);

    const sink2 = new MemorySink();
    const logger2 = new Logger(dev('payments').withSink(sink2).withDuplicatePolicy('error_on_duplicate').build());
    const ctx2 = logger2.startEvent({ event: 'legacy.policy' });
    logger2.enrich(ctx2, AttrString('trace_id', 'spoofed'));
    logger2.finish(ctx2, 'success');
    await assert.rejects(() => logger2.emit(ctx2), /duplicate field: trace_id/);

    assert.throws(() => new Logger({ service: 'payments', strictMode: 'bogus' as any }), /invalid strictMode/i);
    assert.throws(() => new Logger({ service: 'payments', duplicatePolicy: 'bogus' }), /unknown duplicatePolicy/i);

    // Production preset defaults strictMode to 'warn'
    assert.equal(production('payments').build().strictMode, 'warn');
  });

  it('covers env legacy adapters, builder precedence, WithStrictMode, and validateConfig', () => {
    const prevMode = process.env.LOZA_STRICT_MODE;
    const prevPolicy = process.env.LOZA_DUPLICATE_POLICY;
    const prevStrict = process.env.LOZA_STRICT;
    const origWarn = console.warn;
    console.warn = () => {};
    try {
      delete process.env.LOZA_STRICT_MODE;
      delete process.env.LOZA_STRICT;
      process.env.LOZA_DUPLICATE_POLICY = 'error_on_duplicate';
      assert.equal(fromEnv().strictMode, 'enforce');

      process.env.LOZA_DUPLICATE_POLICY = 'canonical_wins';
      assert.equal(fromEnv().strictMode, 'warn');

      delete process.env.LOZA_DUPLICATE_POLICY;
      process.env.LOZA_STRICT = 'true';
      assert.equal(fromEnv().strictMode, 'enforce');

      process.env.LOZA_STRICT = 'false';
      assert.equal(fromEnv().strictMode, 'warn');

      process.env.LOZA_STRICT = 'not_a_bool';
      assert.throws(() => fromEnv(), /invalid LOZA_STRICT/i);

      // Builder explicit strictMode wins over legacy withStrict and withDuplicatePolicy
      const built = dev('payments')
        .withStrictMode('off')
        .withStrict(true)
        .withDuplicatePolicy('error_on_duplicate')
        .build();
      assert.equal(built.strictMode, 'off');

      // Functional option WithStrictMode and explicit strictMode precedence in withOptions
      const opted = WithStrictMode('enforce')(defaultConfig());
      assert.equal(opted.strictMode, 'enforce');

      const merged = withOptions(defaultConfig(), {
        strictMode: 'off',
        strict: true,
        duplicatePolicy: 'error_on_duplicate',
      });
      assert.equal(merged.strictMode, 'off');

      // validateConfig rejects invalid duplicatePolicy directly
      assert.throws(
        () => validateConfig({ ...defaultConfig(), duplicatePolicy: 'unknown_policy' }),
        /unknown duplicatePolicy/i,
      );
    } finally {
      console.warn = origWarn;
      if (prevMode === undefined) delete process.env.LOZA_STRICT_MODE;
      else process.env.LOZA_STRICT_MODE = prevMode;
      if (prevPolicy === undefined) delete process.env.LOZA_DUPLICATE_POLICY;
      else process.env.LOZA_DUPLICATE_POLICY = prevPolicy;
      if (prevStrict === undefined) delete process.env.LOZA_STRICT;
      else process.env.LOZA_STRICT = prevStrict;
    }
  });
});
