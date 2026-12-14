import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { Logger } from '../src/core/logger.ts';
import {
  DeliveryError,
  MetricsCollector,
  MemorySink,
  HTTPBatchSink,
  test as testConfig,
  WithFallbackSink,
  WithMetrics,
  sampleNone,
} from '../src/index.ts';
import type { Sink, StatsHandler } from '../src/index.ts';

class FailingSink implements Sink {
  calls = 0;
  private msg: string;
  constructor(msg = 'sink failed') {
    this.msg = msg;
  }
  name() { return 'failing'; }
  write(_encoded: string): void {
    this.calls += 1;
    throw new Error(this.msg);
  }
  flush() {}
  close() {}
}

describe('FallbackSink, StatsHandler, and MetricsCollector alignment', () => {
  it('sync primary failure -> fallback success calls onEmit and records success metric', async () => {
    const primary = new FailingSink('primary down');
    const fallback = new MemorySink();
    const metrics = new MetricsCollector();
    const emits: unknown[] = [];
    const errors: unknown[] = [];
    const deliveryFailures: Array<{ event: unknown; error: unknown }> = [];

    const stats: StatsHandler = {
      onEmit: (ev) => emits.push(ev),
      onError: (err) => errors.push(err),
      onDeliveryFailed: (ev, err) => deliveryFailures.push({ event: ev, error: err }),
    };

    const cfg = testConfig('js-sync-fb-ok')
      .withSink(primary)
      .withFallbackSink(fallback)
      .withMetrics(metrics)
      .withStatsHandler(stats)
      .build();
    const logger = new Logger(cfg);

    const ctx = logger.startEvent({ event: 'order.created' });
    logger.finish(ctx, 'success');
    const encoded = await logger.emit(ctx);

    assert.ok(encoded);
    assert.equal(fallback.events.length, 1);
    assert.equal(emits.length, 1);
    assert.equal(errors.length, 1);
    assert.equal(deliveryFailures.length, 0);

    const snap = metrics.snapshot();
    assert.equal(snap.counters.events_created_total, 1);
    assert.equal(snap.counters.events_finished_total, 1);
    assert.equal(snap.labeledCounters?.events_emitted_total?.success, 1);
    assert.equal(snap.labeledCounters?.events_emitted_total?.failure ?? 0, 0);
    assert.equal(snap.emitDuration?.count, 1);

    await logger.flush();
    await logger.close();
  });

  it('sync primary failure -> fallback failure calls onDeliveryFailed once and records failure metric', async () => {
    const primary = new FailingSink('primary down');
    const fallback = new FailingSink('fallback down');
    const metrics = new MetricsCollector();
    const emits: unknown[] = [];
    const errors: unknown[] = [];
    const deliveryFailures: Array<{ event: unknown; error: unknown }> = [];

    const stats: StatsHandler = {
      onEmit: (ev) => emits.push(ev),
      onError: (err) => errors.push(err),
      onDeliveryFailed: (ev, err) => deliveryFailures.push({ event: ev, error: err }),
    };

    let cfg = testConfig('js-sync-fb-fail')
      .withSink(primary)
      .withStatsHandler(stats)
      .build();
    cfg = WithFallbackSink(fallback)(cfg);
    cfg = WithMetrics(metrics)(cfg);

    const logger = new Logger(cfg);
    const ctx = logger.startEvent({ event: 'order.failed' });
    logger.finish(ctx, 'success');
    await assert.rejects(
      () => logger.emit(ctx),
      (err: unknown) => err instanceof DeliveryError && /fallback down/.test(err.message),
    );

    assert.equal(fallback.calls, 1);
    assert.equal(emits.length, 0);
    assert.equal(errors.length, 2);
    assert.equal(deliveryFailures.length, 1);

    const snap = metrics.snapshot();
    assert.equal(snap.labeledCounters?.events_emitted_total?.failure, 1);
  });

  it('async HTTPBatchSink failure routes to fallbackSink on success and calls onDeliveryFailed on failure', async () => {
    const server = http.createServer((_req, res) => {
      res.statusCode = 503;
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ error: 'service unavailable' }));
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
    const addr = server.address();
    assert.ok(addr && typeof addr === 'object');
    const endpoint = `http://127.0.0.1:${addr.port}/events`;

    try {
      // Case 1: primary HTTPBatchSink fails -> fallback MemorySink succeeds
      const fallbackOk = new MemorySink();
      const metricsOk = new MetricsCollector();
      const emitsOk: unknown[] = [];
      const deliveryFailuresOk: unknown[] = [];
      const sinkOk = new HTTPBatchSink({
        endpoint,
        service: 'js-async-fb-ok',
        batchSize: 1,
        retries: 1,
        baseDelay: 1,
        maxDelay: 5,
        enableCompression: false,
        fallbackSink: fallbackOk,
        metrics: metricsOk,
        statsHandler: {
          onEmit: (ev) => emitsOk.push(ev),
          onDeliveryFailed: (_ev, err) => deliveryFailuresOk.push(err),
        },
      });
      const loggerOk = new Logger(
        testConfig('js-async-fb-ok')
          .withSink(sinkOk)
          .withFallbackSink(fallbackOk)
          .withMetrics(metricsOk)
          .withStatsHandler({
            onEmit: (ev) => emitsOk.push(ev),
            onDeliveryFailed: (_ev, err) => deliveryFailuresOk.push(err),
          })
          .build(),
      );
      const ctx1 = loggerOk.startEvent({ event: 'async.fb.ok' });
      loggerOk.finish(ctx1, 'success');
      const res1 = await loggerOk.emit(ctx1);
      assert.ok(res1);
      assert.equal(fallbackOk.events.length, 1);
      assert.equal(emitsOk.length, 1);
      assert.equal(deliveryFailuresOk.length, 0);
      assert.equal(metricsOk.snapshot().labeledCounters?.retry_total?.['1'], 1);

      // Case 2: primary HTTPBatchSink fails -> fallback sink also fails
      const fallbackFail = new FailingSink('async fallback down');
      const metricsFail = new MetricsCollector();
      const errorsFail: unknown[] = [];
      const deliveryFailuresFail: unknown[] = [];
      const sinkFail = new HTTPBatchSink({
        endpoint,
        service: 'js-async-fb-fail',
        batchSize: 10,
        flushIntervalMs: 15,
        retries: 0,
        enableCompression: false,
        fallbackSink: fallbackFail,
        metrics: metricsFail,
        statsHandler: {
          onError: (err) => errorsFail.push(err),
          onDeliveryFailed: (_ev, err) => deliveryFailuresFail.push(err),
        },
      });
      await sinkFail.write('{"event":"async.fb.fail"}');
      await new Promise(resolve => setTimeout(resolve, 60));
      assert.equal(fallbackFail.calls, 1);
      assert.ok(errorsFail.length >= 1);
      assert.equal(deliveryFailuresFail.length, 1);
      await sinkFail.close().catch(() => undefined);
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });

  it('invokes onDrop("sampled_out"), isolates throwing StatsHandler, and exports all 9 Prometheus metrics', async () => {
    const metrics = new MetricsCollector({ bufferCapacity: 128 });
    const drops: string[] = [];
    const stats: StatsHandler = {
      onDrop: (reason) => drops.push(reason),
    };

    const sampledLogger = new Logger(
      testConfig('js-sampled')
        .withSampler(sampleNone())
        .withMetrics(metrics)
        .withStatsHandler(stats)
        .build(),
    );
    const ctx = sampledLogger.startEvent({ event: 'dropped.event' });
    sampledLogger.finish(ctx, 'success');
    assert.equal(await sampledLogger.emit(ctx), null);
    assert.deepEqual(drops, ['sampled_out']);

    // Record remaining contract metrics so all 9 appear with labels and buckets
    metrics.onEventEmitted(true);
    metrics.onEventEmitted(false);
    metrics.onRetry(1);
    metrics.onBackpressure();
    metrics.setBufferSize(3);

    const prom = metrics.renderPrometheus();
    const requiredMetrics = [
      'loza_sdk_events_created_total',
      'loza_sdk_events_finished_total',
      'loza_sdk_events_emitted_total{status="success"}',
      'loza_sdk_events_emitted_total{status="failure"}',
      'loza_sdk_events_dropped_total{reason="sampled_out"}',
      'loza_sdk_retry_total{attempt="1"}',
      'loza_sdk_backpressure_total',
      'loza_sdk_buffer_size',
      'loza_sdk_buffer_capacity',
      'loza_sdk_emit_duration_seconds_bucket{le="0.001"}',
      'loza_sdk_emit_duration_seconds_bucket{le="+Inf"}',
      'loza_sdk_emit_duration_seconds_sum',
      'loza_sdk_emit_duration_seconds_count',
    ];
    for (const expected of requiredMetrics) {
      assert.ok(prom.includes(expected), `expected Prometheus output to include ${expected}:\n${prom}`);
    }

    // Throwing StatsHandler must never break emit(), drop, or delivery failure
    const throwingStats: StatsHandler = {
      onEmit: () => { throw new Error('onEmit boom'); },
      onDrop: () => { throw new Error('onDrop boom'); },
      onError: () => { throw new Error('onError boom'); },
      onDeliveryFailed: () => { throw new Error('onDeliveryFailed boom'); },
    };
    const throwingLogger = new Logger(
      testConfig('js-throwing-stats')
        .withSink(new MemorySink())
        .withStatsHandler(throwingStats)
        .build(),
    );
    const ctx2 = throwingLogger.startEvent({ event: 'safe.emit' });
    throwingLogger.finish(ctx2, 'success');
    const out = await throwingLogger.emit(ctx2);
    assert.ok(out);

    const throwingDropLogger = new Logger(
      testConfig('js-throwing-drop')
        .withSampler(sampleNone())
        .withStatsHandler(throwingStats)
        .build(),
    );
    const ctxDrop = throwingDropLogger.startEvent({ event: 'safe.drop' });
    throwingDropLogger.finishError(ctxDrop, new Error('boom'));
    assert.equal(await throwingDropLogger.emit(ctxDrop), null);

    const throwingFailLogger = new Logger(
      testConfig('js-throwing-fail')
        .withSink(new FailingSink('primary boom'))
        .withStatsHandler(throwingStats)
        .build(),
    );
    const ctxFail = throwingFailLogger.startEvent({ event: 'safe.fail' });
    throwingFailLogger.finish(ctxFail, 'success');
    await assert.rejects(
      () => throwingFailLogger.emit(ctxFail),
      (err: unknown) => err instanceof DeliveryError && /primary boom/.test(err.message),
    );
  });

  it('covers MetricsCollector edge cases, labeled counters, custom buckets, and HTTPBatchSink overflow metrics', async () => {
    const metrics = new MetricsCollector({
      namespace: 'custom_ns',
      histogramBuckets: [0.5, 0.1, -1, Number.NaN, Number.POSITIVE_INFINITY, 0.1],
    });
    metrics.inc('legacy_counter', 2);
    metrics.setGauge('legacy_gauge', 7);
    metrics.incLabeled('custom_labeled', 'z');
    metrics.incLabeled('custom_labeled', 'z', 3);
    metrics.incLabeled('events_emitted_total', 'success');
    metrics.onEventEmitted();
    metrics.onEventDropped('a"b\\c\nd');
    metrics.observeEmitDuration(Number.NaN);
    metrics.observeEmitDuration(-0.5);
    metrics.observeEmitDuration(0.05);
    metrics.observeEmitDuration(5.0);
    metrics.setBufferCapacity(64);

    const snap = metrics.snapshot();
    assert.equal(snap.gauges.buffer_capacity, 64);
    assert.equal(snap.labeledCounters?.custom_labeled?.z, 4);
    assert.equal(snap.emitDuration?.count, 4);
    assert.equal(snap.emitDuration?.buckets['0.1'], 3);
    assert.equal(snap.emitDuration?.buckets['0.5'], 3);

    const promDefaultNs = metrics.renderPrometheus('   ');
    assert.ok(promDefaultNs.includes('loza_sdk_events_created_total 0'));
    assert.ok(promDefaultNs.includes('loza_sdk_events_dropped_total{reason="a\\"b\\\\c\\nd"} 1'));
    assert.ok(promDefaultNs.includes('loza_sdk_legacy_counter 2'));
    assert.ok(promDefaultNs.includes('loza_sdk_legacy_gauge 7'));

    const promCustomNs = metrics.renderPrometheus();
    assert.ok(promCustomNs.includes('custom_ns_buffer_capacity 64'));

    // Validation error path with metrics + finishError
    const valMetrics = new MetricsCollector();
    const valLogger = new Logger(
      testConfig('js-val-metrics')
        .withMetrics(valMetrics)
        .withRedactor(() => { throw new Error('redactor boom'); })
        .build(),
    );
    valLogger._reconfigure(
      testConfig('js-val-metrics')
        .withMetrics(valMetrics)
        .withRedactor(() => { throw new Error('redactor boom'); })
        .build(),
    );
    const valCtx = valLogger.startEvent({ event: 'val.err' });
    valLogger.finishError(valCtx, new Error('op failed'));
    await assert.rejects(() => valLogger.emit(valCtx), /redactor boom/);
    const valSnap = valMetrics.snapshot();
    assert.equal(valSnap.counters.events_finished_total, 1);
    assert.equal(valSnap.labeledCounters?.events_dropped_total?.validation, 1);
    assert.equal(valSnap.labeledCounters?.events_emitted_total?.failure, 1);

    // HTTPBatchSink overflow + throwing StatsHandler isolation
    const server = http.createServer((_req, res) => {
      res.statusCode = 503;
      res.end('unavailable');
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
    const addr = server.address();
    assert.ok(addr && typeof addr === 'object');
    const endpoint = `http://127.0.0.1:${addr.port}/events`;

    try {
      const sinkMetrics = new MetricsCollector();
      const sink = new HTTPBatchSink({
        endpoint,
        service: 'js-overflow-metrics',
        batchSize: 10,
        maxQueueSize: 1,
        overflowPolicy: 'drop-oldest',
        flushIntervalMs: 15,
        retries: 0,
        enableCompression: false,
        fallbackSink: new FailingSink('fb boom'),
        metrics: sinkMetrics,
        statsHandler: {
          onBufferOverflow: () => { throw new Error('overflow boom'); },
          onDrop: () => { throw new Error('drop boom'); },
          onError: () => { throw new Error('error boom'); },
          onDeliveryFailed: () => { throw new Error('delivery failed boom'); },
        },
      });
      await sink.write('{"event":"one"}');
      await sink.write('{"event":"two"}');
      await new Promise(resolve => setTimeout(resolve, 60));
      const sinkSnap = sinkMetrics.snapshot();
      assert.ok((sinkSnap.counters.backpressure_total ?? 0) >= 1);
      assert.ok((sinkSnap.labeledCounters?.events_dropped_total?.capacity ?? 0) >= 1);
      assert.ok((sinkSnap.labeledCounters?.events_emitted_total?.failure ?? 0) >= 1);
      await sink.close().catch(() => undefined);
    } finally {
      await new Promise<void>(resolve => server.close(() => resolve()));
    }

    // Network error retry path records retry_total metric
    const netMetrics = new MetricsCollector();
    const netSink = new HTTPBatchSink({
      endpoint: 'http://127.0.0.1:1/events',
      service: 'js-net-retry',
      batchSize: 1,
      retries: 1,
      baseDelay: 1,
      maxDelay: 2,
      timeout: 50,
      enableCompression: false,
      metrics: netMetrics,
    });
    await assert.rejects(() => netSink.write('{"event":"net.err"}'), /collector send failed/);
    assert.equal(netMetrics.snapshot().labeledCounters?.retry_total?.['1'], 1);
    await netSink.close().catch(() => undefined);

    // HTTP 429 retryable response records backpressure and retry metrics and clamps Retry-After
    let attempts429 = 0;
    const retryServer = http.createServer((_req, res) => {
      attempts429 += 1;
      res.setHeader('Content-Type', 'application/json');
      if (attempts429 === 1) {
        res.statusCode = 429;
        res.setHeader('Retry-After', '1');
        res.end(JSON.stringify({ request_id: 'r1', status: 'rejected', error: 'rate_limited' }));
        return;
      }
      res.statusCode = 200;
      res.end(JSON.stringify({ request_id: 'r2', status: 'accepted', accepted: 1, acks: [] }));
    });
    await new Promise<void>(resolve => retryServer.listen(0, '127.0.0.1', resolve));
    const retryAddr = retryServer.address();
    assert.ok(retryAddr && typeof retryAddr === 'object');
    try {
      const retryMetrics = new MetricsCollector();
      const retrySink = new HTTPBatchSink({
        endpoint: `http://127.0.0.1:${retryAddr.port}/events`,
        service: 'js-429-retry',
        batchSize: 1,
        retries: 1,
        baseDelay: 1,
        maxDelay: 5,
        enableCompression: false,
        metrics: retryMetrics,
      });
      await retrySink.write('{"event":"retry.429"}');
      const retrySnap = retryMetrics.snapshot();
      assert.equal(attempts429, 2);
      assert.equal(retrySnap.counters.backpressure_total, 1);
      assert.equal(retrySnap.labeledCounters?.retry_total?.['1'], 1);
      await retrySink.close();
    } finally {
      await new Promise<void>(resolve => retryServer.close(() => resolve()));
    }
  });
});
