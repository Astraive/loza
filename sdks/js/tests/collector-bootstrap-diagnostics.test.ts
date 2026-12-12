import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { StderrDiagnostics } from '../src/sinks/diagnostics.ts';
import { HTTPBatchSink } from '../src/sinks/standard-sinks.ts';
import { Logger } from '../src/core/logger.ts';
import { production, test as testPreset } from '../src/index.ts';

describe('StderrDiagnostics and collector bootstrap', () => {
  const originalSilent = process.env.LOZA_SILENT_ERRORS;
  const originalApiKey = process.env.LOZA_API_KEY;

  afterEach(() => {
    if (originalSilent === undefined) delete process.env.LOZA_SILENT_ERRORS;
    else process.env.LOZA_SILENT_ERRORS = originalSilent;
    if (originalApiKey === undefined) delete process.env.LOZA_API_KEY;
    else process.env.LOZA_API_KEY = originalApiKey;
  });

  it('rate-limits diagnostics, formats hint, and redacts secrets', () => {
    const secret = 'lz_sec_live_js_secret_token';
    process.env.LOZA_API_KEY = secret;
    delete process.env.LOZA_SILENT_ERRORS;

    let now = 1_000;
    const lines: string[] = [];
    const diag = new StderrDiagnostics({
      environment: 'production',
      silent: false,
      intervalMs: 30_000,
      now: () => now,
      write: (line) => lines.push(line),
    });

    diag.report(new Error(`HTTP 401 unauthorized: Bearer ${secret}`));
    assert.equal(lines.length, 1);
    assert.match(lines[0], /\[loza-js\]/);
    assert.match(lines[0], /401/);
    assert.match(lines[0], /LOZA_API_KEY/);
    assert.ok(!lines[0].includes(secret));

    now += 5_000;
    diag.report(new Error('HTTP 401 unauthorized'));
    now += 10_000;
    diag.report(new Error('HTTP 401 unauthorized'));
    assert.equal(lines.length, 1);

    now += 20_000;
    diag.report(new Error('ECONNREFUSED 127.0.0.1:9308'));
    assert.equal(lines.length, 2);
    assert.match(lines[1], /2 failures suppressed/);
    assert.match(lines[1], /collector is running and reachable/);
  });

  it('suppresses diagnostics in test env, silentErrors config, and LOZA_SILENT_ERRORS=true', () => {
    const lines: string[] = [];
    const write = (line: string) => lines.push(line);

    new StderrDiagnostics({ environment: 'test', silent: false, write }).report(new Error('HTTP 401'));
    new StderrDiagnostics({ environment: 'production', silent: true, write }).report(new Error('HTTP 401'));

    process.env.LOZA_SILENT_ERRORS = 'true';
    new StderrDiagnostics({ environment: 'production', silent: false, write }).report(new Error('HTTP 401'));

    assert.equal(lines.length, 0);
  });

  it('HTTPBatchSink.scheduleFlush emits diagnostic on 401 and stays silent with statsHandler', async () => {
    delete process.env.LOZA_SILENT_ERRORS;

    const server = http.createServer((_req, res) => {
      res.writeHead(401, { 'Content-Type': 'application/json' });
      res.end('{"error":"unauthorized"}');
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', () => resolve()));
    const addr = server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 0;
    const endpoint = `http://127.0.0.1:${port}/events`;

    try {
      const lines: string[] = [];
      const diag = new StderrDiagnostics({
        environment: 'production',
        silent: false,
        write: (line) => lines.push(line),
      });

      const sink = new HTTPBatchSink({
        endpoint,
        batchSize: 10,
        flushIntervalMs: 15,
        retries: 0,
        diagnostics: diag,
      });
      await sink.write('{"event":"test"}');
      await new Promise((r) => setTimeout(r, 120));
      sink.pause();

      assert.equal(lines.length, 1);
      assert.match(lines[0], /\[loza-js\]/);
      assert.match(lines[0], /unauthorized/i);
      assert.match(lines[0], /LOZA_API_KEY/);

      // With custom statsHandler.onDeliveryFailed, stderr stays quiet.
      const lines2: string[] = [];
      let callbackCount = 0;
      const sinkWithHandler = new HTTPBatchSink({
        endpoint,
        batchSize: 10,
        flushIntervalMs: 15,
        retries: 0,
        statsHandler: {
          onDeliveryFailed: () => { callbackCount += 1; },
        } as any,
        diagnostics: new StderrDiagnostics({
          environment: 'production',
          silent: false,
          write: (line) => lines2.push(line),
        }),
      });
      await sinkWithHandler.write('{"event":"test"}');
      await new Promise((r) => setTimeout(r, 120));
      sinkWithHandler.pause();

      assert.ok(callbackCount >= 1);
      assert.equal(lines2.length, 0);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('test preset does not auto-install HTTPBatchSink', () => {
    const logger = new Logger(testPreset('checkout').withCollectorEndpoint('http://127.0.0.1:9308'));
    assert.equal((logger as any)._resolvedSink, null);

    const prod = new Logger(production('checkout').withCollectorEndpoint('http://127.0.0.1:9308').withSilentErrors(true));
    assert.equal((prod as any)._resolvedSink?.name(), 'httpbatch');
  });
});
