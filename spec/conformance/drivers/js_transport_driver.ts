import { HTTPBatchSink } from '../../../sdks/js/src/sinks/standard-sinks.js';

const baseUrl = process.env.LOZA_MOCK_BASE_URL;
const deadUrl = process.env.LOZA_DEAD_URL;
if (!baseUrl || !deadUrl) {
  throw new Error('LOZA_MOCK_BASE_URL and LOZA_DEAD_URL are required');
}

function sampleEvent(name: string): string {
  return JSON.stringify({
    schema_version: 'v1',
    event_version: 'v1',
    event_id: `evt-${name}`,
    timestamp: '2026-01-01T00:00:00Z',
    service: 'checkout',
    event: name,
    kind: 'event',
  });
}

async function runScenario(fn: () => Promise<void>): Promise<{ ok: boolean; error?: string; duration_ms: number }> {
  const started = Date.now();
  try {
    await fn();
    return { ok: true, duration_ms: Date.now() - started };
  } catch (err) {
    return { ok: false, error: err instanceof Error ? err.message : String(err), duration_ms: Date.now() - started };
  }
}

async function main(): Promise<void> {
  const results: Record<string, { ok: boolean; error?: string; duration_ms: number }> = {};

  // 1. Default gzipped JSON envelope
  results.default_gzip_json = await runScenario(async () => {
    const sink = new HTTPBatchSink({ endpoint: `${baseUrl}/v1/events/default`, service: 'checkout' });
    await sink.write(sampleEvent('default.gzip'));
    await sink.close();
  });

  // 2. Opt-in uncompressed NDJSON
  results.opt_in_ndjson_uncompressed = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/ndjson`,
      service: 'checkout',
      enableCompression: false,
      ndjson: true,
    });
    await sink.write(sampleEvent('ndjson.one'));
    await sink.close();
  });

  // 3. 429 retry with Retry-After and retry_after_ms clamped to maxDelay (4 attempts total)
  results.retry_429_clamped = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/retry-429`,
      service: 'checkout',
      retries: 3,
      baseDelay: 5,
      maxDelay: 25,
    });
    await sink.write(sampleEvent('retry.429'));
    await sink.flush();
  });

  // 4. 207 retryable ack succeeds on retry
  results.retry_207_ack = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/retry-207`,
      service: 'checkout',
      retries: 3,
      baseDelay: 5,
      maxDelay: 25,
    });
    await sink.write(sampleEvent('retry.207'));
    await sink.close();
  });

  // 5. Connection-refused retry
  results.conn_refused_retry = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: deadUrl,
      service: 'checkout',
      retries: 2,
      baseDelay: 15,
      maxDelay: 30,
      timeout: 500,
    });
    await sink.write(sampleEvent('conn.refused'));
    await sink.flush();
  });

  // 6. Partial with invalid > 0 fails permanently
  results.partial_invalid_permanent = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/partial-invalid`,
      service: 'checkout',
      retries: 3,
      baseDelay: 5,
      maxDelay: 25,
    });
    await sink.write(sampleEvent('partial.invalid'));
    await sink.flush();
  });

  // 7. Partial with quarantined-only succeeds
  results.partial_quarantined_success = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/partial-quarantined`,
      service: 'checkout',
      retries: 3,
      baseDelay: 5,
      maxDelay: 25,
    });
    await sink.write(sampleEvent('partial.quarantined'));
    await sink.close();
  });

  // 8. Malformed 202 response fails without retrying
  results.malformed_202_failure = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/malformed-202`,
      service: 'checkout',
      retries: 2,
      baseDelay: 5,
      maxDelay: 25,
    });
    await sink.write(sampleEvent('malformed.202'));
    await sink.flush();
  });

  // 9. Batch size and flush interval
  results.batch_size_and_timer = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/batch`,
      service: 'checkout',
      batchSize: 3,
      flushIntervalMs: 80,
    });
    await sink.write(sampleEvent('b1'));
    await sink.write(sampleEvent('b2'));
    await sink.write(sampleEvent('b3'));
    await sink.write(sampleEvent('b4'));
    await new Promise((r) => setTimeout(r, 200));
    await sink.close();
  });

  // 10. Canonical defaults
  const defaultSink = new HTTPBatchSink({ endpoint: `${baseUrl}/v1/events/default`, service: 'checkout' }) as unknown as {
    batchSize: number;
    flushIntervalMs: number;
    timeout: number;
    baseDelay: number;
    maxDelay: number;
    retries: number;
    maxQueueSize: number;
  };
  (results as Record<string, unknown>).canonical_defaults = {
    ok: true,
    duration_ms: 0,
    batch_size: defaultSink.batchSize,
    flush_interval_ms: defaultSink.flushIntervalMs,
    timeout_ms: defaultSink.timeout,
    base_delay_ms: defaultSink.baseDelay,
    max_delay_ms: defaultSink.maxDelay,
    max_retries: defaultSink.retries,
    max_queue_size: defaultSink.maxQueueSize,
  };

  // 11. Timeout enforcement
  results.timeout_enforcement = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/slow`,
      service: 'checkout',
      batchSize: 1,
      retries: 0,
      timeout: 100,
    });
    await sink.write(sampleEvent('slow.timeout'));
  });

  // 12. Default base backoff timing
  results.default_base_backoff = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/retry-backoff`,
      service: 'checkout',
      batchSize: 1,
      retries: 1,
    });
    await sink.write(sampleEvent('backoff.default'));
  });

  // 13. DropOldest eviction
  results.drop_oldest_eviction = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/drop-oldest`,
      service: 'checkout',
      batchSize: 10,
      flushIntervalMs: 60000,
      maxQueueSize: 2,
      overflowPolicy: 'drop-oldest',
    });
    await sink.write(sampleEvent('d1'));
    await sink.write(sampleEvent('d2'));
    await sink.write(sampleEvent('d3'));
    await sink.close();
  });

  // 14. Bounded failed-batch requeue
  results.bounded_requeue = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/fail-then-ok`,
      service: 'checkout',
      batchSize: 10,
      flushIntervalMs: 60000,
      maxQueueSize: 2,
      overflowPolicy: 'drop-oldest',
      retries: 0,
    });
    await sink.write(sampleEvent('r1'));
    await sink.write(sampleEvent('r2'));
    await sink.write(sampleEvent('r3'));
    try {
      await sink.flush();
    } catch {
      // expected initial failure
    }
    if (sink.queueSize() > 2) {
      throw new Error(`requeue exceeded capacity: ${sink.queueSize()}`);
    }
    await sink.close();
  });

  // 15. Non-empty source.service enforcement
  results.non_empty_source_service = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/empty-service`,
      service: '',
      retries: 0,
    });
    await sink.write(sampleEvent('empty.svc'));
    await sink.flush();
  });

  // 16. Default retries without manual override
  results.default_retry_no_override = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/default-retry`,
      service: 'checkout',
    });
    await sink.write(sampleEvent('default.retry'));
    await sink.close();
  });

  // 17. Explicit zero retries disables retries
  results.zero_retries_disabled = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/zero-retries`,
      service: 'checkout',
      batchSize: 1,
      retries: 0,
    });
    await sink.write(sampleEvent('zero.retries'));
  });

  // 18. Non-JSON 429 retry
  results.non_json_429_retry = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/non-json-429`,
      service: 'checkout',
      batchSize: 1,
      retries: 2,
      baseDelay: 10,
      maxDelay: 50,
    });
    await sink.write(sampleEvent('nonjson.429'));
    await sink.close();
  });

  // 19. Non-JSON 503 retry
  results.non_json_503_retry = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/non-json-503`,
      service: 'checkout',
      batchSize: 1,
      retries: 2,
      baseDelay: 10,
      maxDelay: 50,
    });
    await sink.write(sampleEvent('nonjson.503'));
    await sink.close();
  });

  // 20. Post-close write at batch_size = 1
  results.post_close_write_batch_one = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/post-close-1`,
      service: 'checkout',
      batchSize: 1,
    });
    await sink.close();
    await sink.write(sampleEvent('post.close.1'));
  });

  // 21. Post-close write at batch_size > 1
  results.post_close_write_batched = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/post-close-batched`,
      service: 'checkout',
      batchSize: 10,
      flushIntervalMs: 60000,
    });
    await sink.close();
    await sink.write(sampleEvent('post.close.batched'));
  });

  // 22. DropNewest overflow policy
  results.overflow_drop_newest = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/drop-newest`,
      service: 'checkout',
      batchSize: 10,
      flushIntervalMs: 60000,
      maxQueueSize: 2,
      overflowPolicy: 'drop-newest',
    });
    await sink.write(sampleEvent('n1'));
    await sink.write(sampleEvent('n2'));
    await sink.write(sampleEvent('n3'));
    await sink.close();
  });

  // 23. Error overflow policy
  results.overflow_error = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/overflow-error`,
      service: 'checkout',
      batchSize: 10,
      flushIntervalMs: 60000,
      maxQueueSize: 2,
      overflowPolicy: 'error',
    });
    await sink.write(sampleEvent('e1'));
    await sink.write(sampleEvent('e2'));
    let errored = false;
    try {
      await sink.write(sampleEvent('e3'));
    } catch {
      errored = true;
    }
    if (!errored) {
      throw new Error('expected overflowPolicy="error" to reject write when full');
    }
    await sink.close();
  });

  // 24. Block overflow policy
  results.overflow_block = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/overflow-block`,
      service: 'checkout',
      batchSize: 10,
      flushIntervalMs: 60000,
      maxQueueSize: 2,
      overflowPolicy: 'block',
      blockTimeoutMs: 50,
    });
    await sink.write(sampleEvent('bk1'));
    await sink.write(sampleEvent('bk2'));
    await sink.write(sampleEvent('bk3'));
    await sink.close();
  });

  // 25. Bounded jitter backoff
  results.bounded_jitter = await runScenario(async () => {
    const sink = new HTTPBatchSink({
      endpoint: `${baseUrl}/v1/events/jitter`,
      service: 'checkout',
      batchSize: 1,
      retries: 3,
      baseDelay: 40,
      maxDelay: 120,
    });
    await sink.write(sampleEvent('jitter.test'));
    await sink.close();
  });

  process.stdout.write(JSON.stringify(results));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
