import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import {
  StderrDiagnostics,
  diagnosticRemediationHint,
  sanitizeDiagnosticError,
} from '../src/sinks/diagnostics.ts';
import { HTTPBatchSink } from '../src/sinks/standard-sinks.ts';
import { Logger } from '../src/core/logger.ts';
import {
  WithSilentErrors,
  fromEnv,
  production,
  test as testPreset,
} from '../src/index.ts';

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

  it('sanitizes edge-case error inputs, truncates long messages, and covers all hints', () => {
    delete process.env.LOZA_API_KEY;
    assert.equal(sanitizeDiagnosticError(null), 'unknown error');
    assert.equal(sanitizeDiagnosticError(undefined), 'unknown error');
    assert.equal(sanitizeDiagnosticError('plain failure\nline 2'), 'plain failure line 2');
    assert.equal(sanitizeDiagnosticError(new Error('')), 'Error');

    const unnamedErr = new Error('');
    unnamedErr.name = '';
    assert.equal(sanitizeDiagnosticError(unnamedErr), 'unknown error');

    process.env.LOZA_API_KEY = '   ';
    assert.equal(sanitizeDiagnosticError('Basic dXNlcjpwYXNz'), 'Basic <redacted>');

    const longMsg = 'x'.repeat(300);
    const truncated = sanitizeDiagnosticError(new Error(longMsg));
    assert.equal(truncated.length, 259);
    assert.ok(truncated.endsWith('...'));

    assert.match(diagnosticRemediationHint('HTTP 403 forbidden'), /LOZA_API_KEY/);
    assert.match(diagnosticRemediationHint('request timed out'), /collector is running and reachable/);
    assert.match(diagnosticRemediationHint('HTTP 503 service unavailable'), /overloaded or unavailable/);
    assert.match(diagnosticRemediationHint('unexpected error'), /LOZA_SILENT_ERRORS=true/);
  });

  it('handles nullish errors, default constructor, and throwing writer safely', () => {
    delete process.env.LOZA_SILENT_ERRORS;
    const defaultDiag = new StderrDiagnostics();
    defaultDiag.report(null);
    defaultDiag.report(undefined);

    const throwingDiag = new StderrDiagnostics({
      environment: 'production',
      write: () => {
        throw new Error('stderr closed');
      },
    });
    assert.doesNotThrow(() => throwingDiag.report(new Error('HTTP 500')));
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

  it('reads LOZA_SILENT_ERRORS in fromEnv and supports WithSilentErrors option', () => {
    process.env.LOZA_SILENT_ERRORS = 'true';
    assert.equal(fromEnv().silentErrors, true);

    process.env.LOZA_SILENT_ERRORS = 'false';
    assert.equal(fromEnv().silentErrors, false);

    const cfg = WithSilentErrors(true)(production('checkout'));
    assert.equal(cfg.silentErrors, true);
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
        service: 'checkout',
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
        service: 'checkout',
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

      // With custom statsHandler.onError (without onDeliveryFailed), onError is invoked and stderr stays quiet.
      const lines3: string[] = [];
      let onErrorCount = 0;
      const sinkWithOnError = new HTTPBatchSink({
        endpoint,
        service: 'checkout',
        batchSize: 10,
        flushIntervalMs: 15,
        retries: 0,
        statsHandler: {
          onError: () => {
            onErrorCount += 1;
            throw new Error('handler error');
          },
        } as any,
        diagnostics: new StderrDiagnostics({
          environment: 'production',
          silent: false,
          write: (line) => lines3.push(line),
        }),
      });
      await sinkWithOnError.write('{"event":"test"}');
      await new Promise((r) => setTimeout(r, 120));
      sinkWithOnError.pause();

      assert.ok(onErrorCount >= 1);
      assert.equal(lines3.length, 0);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('test preset does not auto-install HTTPBatchSink and Basic auth skips LOZA_API_KEY', () => {
    process.env.LOZA_API_KEY = 'lz_sec_env_auto';
    const logger = new Logger(testPreset('checkout').withCollectorEndpoint('http://127.0.0.1:9308'));
    assert.equal((logger as any)._resolvedSink, null);

    const prod = new Logger(production('checkout').withCollectorEndpoint('http://127.0.0.1:9308').withSilentErrors(true));
    assert.equal((prod as any)._resolvedSink?.name(), 'httpbatch');

    const basicAuthLogger = new Logger(
      production('checkout')
        .withCollectorEndpoint('http://127.0.0.1:9308')
        .withBasicAuth('collector-user', 'collector-pass')
        .withSilentErrors(true),
    );
    assert.equal((basicAuthLogger as any)._resolvedSink?.name(), 'httpbatch');
  });
});
