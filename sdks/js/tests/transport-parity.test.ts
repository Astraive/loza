import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { HTTPBatchSink } from '../src/sinks/standard-sinks.js';

function startServer(
  handler: (req: http.IncomingMessage, res: http.ServerResponse) => void,
): Promise<{ url: string; close: () => Promise<void> }> {
  return new Promise((resolve) => {
    const server = http.createServer(handler);
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      if (!addr || typeof addr === 'string') {
        throw new Error('unexpected server address');
      }
      resolve({
        url: `http://127.0.0.1:${addr.port}/v1/events`,
        close: () => new Promise<void>((resClose) => server.close(() => resClose())),
      });
    });
  });
}

describe('HTTPBatchSink transport parity', () => {
  it('fails permanently on status=partial with invalid > 0 or rejected > 0', async () => {
    for (const payload of [
      { request_id: 'r1', status: 'partial', accepted: 1, invalid: 1, rejected: 0, acks: [] },
      { request_id: 'r2', status: 'partial', accepted: 1, invalid: 0, rejected: 1, acks: [] },
    ]) {
      let attempts = 0;
      const srv = await startServer((_req, res) => {
        attempts++;
        res.writeHead(207, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(payload));
      });
      try {
        const sink = new HTTPBatchSink({
          endpoint: srv.url,
          service: 'checkout',
          retries: 3,
          baseDelay: 1,
          maxDelay: 5,
          enableCompression: false,
        });
        await sink.write(JSON.stringify({ event: 'test.partial' }));
        await assert.rejects(() => sink.flush(), /collector reported batch failure/);
        assert.equal(attempts, 1);
      } finally {
        await srv.close();
      }
    }
  });

  it('succeeds on status=partial with only quarantined events', async () => {
    let attempts = 0;
    const srv = await startServer((_req, res) => {
      attempts++;
      res.writeHead(207, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        request_id: 'r-q',
        status: 'partial',
        accepted: 1,
        rejected: 0,
        invalid: 0,
        quarantined: 1,
        acks: [{ index: 1, event_id: 'evt-q', status: 'quarantined', retryable: false }],
        errors: [{ index: 1, event_id: 'evt-q', code: 'unknown_field', message: 'quarantined', retryable: false }],
      }));
    });
    try {
      const sink = new HTTPBatchSink({
        endpoint: srv.url,
        service: 'checkout',
        retries: 3,
        baseDelay: 1,
        maxDelay: 5,
        enableCompression: false,
      });
      await sink.write(JSON.stringify({ event: 'test.quarantined' }));
      await sink.flush();
      assert.equal(attempts, 1);
    } finally {
      await srv.close();
    }
  });

  it('clamps Retry-After header and retry_after_ms to maxDelay and runs 4 total attempts for retries=3', async () => {
    let attempts = 0;
    const srv = await startServer((_req, res) => {
      attempts++;
      if (attempts === 1) {
        res.writeHead(429, { 'Content-Type': 'application/json', 'Retry-After': '60' });
        res.end(JSON.stringify({ request_id: 'r1', status: 'rejected', error: 'rate limited' }));
        return;
      }
      if (attempts === 2) {
        res.writeHead(429, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ request_id: 'r2', status: 'rejected', error: 'rate limited', retry_after_ms: 60000 }));
        return;
      }
      res.writeHead(429, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ request_id: `r${attempts}`, status: 'rejected', error: 'rate limited' }));
    });
    try {
      const sink = new HTTPBatchSink({
        endpoint: srv.url,
        service: 'checkout',
        retries: 3,
        baseDelay: 5,
        maxDelay: 25,
        enableCompression: false,
      });
      await sink.write(JSON.stringify({ event: 'test.retry' }));
      const started = Date.now();
      await assert.rejects(() => sink.flush(), /collector reported retryable errors/);
      const elapsed = Date.now() - started;
      assert.equal(attempts, 4);
      assert.ok(elapsed < 500, `expected clamped retries to finish quickly, took ${elapsed}ms`);
    } finally {
      await srv.close();
    }
  });

  it('rejects malformed 2xx response bodies without retrying', async () => {
    let attempts = 0;
    const srv = await startServer((_req, res) => {
      attempts++;
      res.writeHead(202, { 'Content-Type': 'application/json' });
      res.end('not-json');
    });
    try {
      const sink = new HTTPBatchSink({
        endpoint: srv.url,
        service: 'checkout',
        retries: 3,
        baseDelay: 1,
        maxDelay: 5,
        enableCompression: false,
      });
      await sink.write(JSON.stringify({ event: 'test.malformed' }));
      await assert.rejects(() => sink.flush(), /collector response decode failed/);
      assert.equal(attempts, 1);
    } finally {
      await srv.close();
    }
  });

  it('handles non-2xx plain-text and empty error bodies', async () => {
    let attempts = 0;
    const srv = await startServer((_req, res) => {
      attempts++;
      if (attempts === 1) {
        res.writeHead(503, { 'Content-Type': 'text/plain' });
        res.end('Service Unavailable');
        return;
      }
      res.writeHead(500);
      res.end('');
    });
    try {
      const sink = new HTTPBatchSink({
        endpoint: srv.url,
        service: 'checkout',
        retries: 1,
        baseDelay: 1,
        maxDelay: 5,
        enableCompression: false,
      });
      await sink.write(JSON.stringify({ event: 'test.non2xx' }));
      await assert.rejects(() => sink.flush(), /collector reported batch failure/);
      assert.equal(attempts, 2);
    } finally {
      await srv.close();
    }
  });

  it('uses canonical TRANSPORT_DEFAULTS for batchSize=100 and timeout=5000', () => {
    const sink = new HTTPBatchSink({ endpoint: 'http://127.0.0.1:9999/v1/events', service: 'checkout' });
    const internals = sink as unknown as {
      batchSize: number;
      flushIntervalMs: number;
      timeout: number;
      retries: number;
      baseDelay: number;
      maxDelay: number;
    };
    assert.equal(internals.batchSize, 100);
    assert.equal(internals.flushIntervalMs, 5000);
    assert.equal(internals.timeout, 5000);
    assert.equal(internals.retries, 3);
    assert.equal(internals.baseDelay, 100);
    assert.equal(internals.maxDelay, 30000);
  });

  it('rejects empty source.service before sending ingest envelope', async () => {
    let attempts = 0;
    const srv = await startServer((_req, res) => {
      attempts++;
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ request_id: 'ok', status: 'accepted', accepted: 1, rejected: 0, invalid: 0, acks: [] }));
    });
    try {
      const sink = new HTTPBatchSink({
        endpoint: srv.url,
        retries: 2,
        enableCompression: false,
      });
      await sink.write(JSON.stringify({ event: 'test.empty_service' }));
      await assert.rejects(() => sink.flush(), /source\.service/);
      assert.equal(attempts, 0);
    } finally {
      await srv.close();
    }
  });

  it('aborts slow collector requests when timeout is exceeded', async () => {
    const srv = await startServer((_req, res) => {
      setTimeout(() => {
        if (!res.writableEnded) {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ request_id: 'slow', status: 'accepted', accepted: 1, rejected: 0, invalid: 0, acks: [] }));
        }
      }, 400);
    });
    try {
      const sink = new HTTPBatchSink({
        endpoint: srv.url,
        service: 'checkout',
        timeout: 60,
        retries: 0,
        enableCompression: false,
      });
      const started = Date.now();
      await sink.write(JSON.stringify({ event: 'test.slow' }));
      await assert.rejects(() => sink.flush(), /timeout|collector send failed/);
      assert.ok(Date.now() - started < 300);
    } finally {
      await srv.close();
    }
  });

  it('notifies onDeliveryFailed on scheduled flush errors and parses HTTP-date Retry-After', async () => {
    let attempts = 0;
    const srv = await startServer((_req, res) => {
      attempts++;
      if (attempts === 1) {
        res.writeHead(503, { 'Content-Type': 'application/json', 'Retry-After': new Date(Date.now() + 20).toUTCString() });
        res.end(JSON.stringify({ request_id: 'r1', status: 'rejected', accepted: 0, rejected: 1, invalid: 0, acks: [] }));
        return;
      }
      if (attempts === 2) {
        res.writeHead(503, { 'Content-Type': 'application/json', 'Retry-After': 'not-a-date' });
        res.end(JSON.stringify({ request_id: 'r2', status: 'rejected', accepted: 0, rejected: 1, invalid: 0, acks: [] }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ request_id: 'r3', status: 'accepted', accepted: 1, rejected: 0, invalid: 0, acks: [] }));
    });
    try {
      const sink = new HTTPBatchSink({
        endpoint: srv.url,
        service: 'checkout',
        retries: 2,
        baseDelay: 5,
        maxDelay: 50,
        enableCompression: false,
      });
      await sink.write(JSON.stringify({ event: 'test.retry_date' }));
      await sink.flush();
      assert.equal(attempts, 3);
      assert.equal(sink.metrics.queued, 0);
      assert.equal(sink.droppedEvents, 0);

      let failedNotified = 0;
      const failSink = new HTTPBatchSink({
        endpoint: 'http://127.0.0.1:1/unreachable',
        service: 'checkout',
        retries: 0,
        flushIntervalMs: 10,
        batchSize: 10,
        enableCompression: false,
        statsHandler: {
          onDeliveryFailed: () => {
            failedNotified++;
            throw new Error('stats callback error');
          },
        },
      });
      await failSink.write(JSON.stringify({ event: 'test.scheduled_fail' }));
      failSink.pause();
      failSink.resume();
      await new Promise((r) => setTimeout(r, 80));
      assert.ok(failedNotified >= 1);
      failSink.pause();
    } finally {
      await srv.close();
    }
  });
});
