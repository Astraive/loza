import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { Logger } from '../src/core/logger.ts';
import {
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
    const encoded = await logger.emit(ctx);

    assert.equal(encoded, null);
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

    // Throwing StatsHandler must never break emit()
    const throwingLogger = new Logger(
      testConfig('js-throwing-stats')
        .withSink(new MemorySink())
        .withStatsHandler({
          onEmit: () => { throw new Error('onEmit boom'); },
          onDrop: () => { throw new Error('onDrop boom'); },
          onError: () => { throw new Error('onError boom'); },
          onDeliveryFailed: () => { throw new Error('onDeliveryFailed boom'); },
        })
        .build(),
    );
    const ctx2 = throwingLogger.startEvent({ event: 'safe.emit' });
    throwingLogger.finish(ctx2, 'success');
    const out = await throwingLogger.emit(ctx2);
    assert.ok(out);
  });
});
