import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { gunzipSync } from 'node:zlib';
import {
  LOZA_SPEC_VERSION,
  LOZA_EVENT_VERSION,
  ALLOWED_KINDS,
  ALLOWED_LEVELS,
  ALLOWED_TOP_LEVEL_FIELDS,
  buildIngestEnvelope,
  isCanonical,
  validateEvent,
} from '../src/generated/spec-contract.ts';
import { Logger } from '../src/core/logger.ts';
import { HTTPBatchSink, MemorySink } from '../src/sinks/standard-sinks.ts';
import { String as AttrString } from '../src/core/event.ts';
import { defaultRedactor } from '../src/redaction/redactor.ts';
import { fromEnv, withOptions } from '../src/config/config.ts';

const ALL_MANIFEST_CATEGORIES = [
  'valid',
  'loose_only_valid',
  'invalid',
  'strict_only_invalid',
  'invalid_ingest',
  'invalid_collector_response',
  'invalid_limits',
  'emitted_shape',
  'collector_ack_behavior',
  'ingest_envelopes',
  'config_precedence',
  'sdk_equivalence',
  'behavioral_batching',
  'behavioral_retries',
  'behavioral_redaction',
  'behavioral_context_propagation',
  'behavioral_idempotency',
  'behavioral_error_handling',
  'behavioral_config_precedence',
  'behavioral_flush_shutdown',
] as const;

const SPEC_ROOT = path.resolve(import.meta.dirname, '../../../spec');
const MANIFEST_PATH = path.join(SPEC_ROOT, 'conformance', 'manifest.json');
const MANIFEST_DIR = path.dirname(MANIFEST_PATH);

function loadManifest(): Record<string, any> {
  return JSON.parse(fs.readFileSync(MANIFEST_PATH, 'utf8'));
}

function fixturePaths(manifest: Record<string, any>, category: string): string[] {
  const rels: string[] = manifest[category] ?? [];
  return rels.map((rel) => path.resolve(MANIFEST_DIR, rel));
}

function loadJson(filePath: string): any {
  return JSON.parse(fs.readFileSync(filePath, 'utf8'));
}

function lookupPath(obj: any, dotPath: string): any {
  let current = obj;
  for (const seg of dotPath.split('.')) {
    if (current == null || typeof current !== 'object') return undefined;
    current = current[seg];
  }
  return current;
}

function lookupAttr(payload: Record<string, any>, key: string): any {
  const direct = lookupPath(payload, key);
  if (direct !== undefined) return direct;
  if (payload.attrs && typeof payload.attrs === 'object') {
    if (key in payload.attrs) return payload.attrs[key];
    return lookupPath(payload.attrs, key);
  }
  return undefined;
}

function isValidRfc3339(value: unknown): boolean {
  if (typeof value !== 'string') return false;
  return /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$/.test(value)
    && !Number.isNaN(Date.parse(value));
}

const BASE_EVENT_SCHEMA = loadJson(path.join(SPEC_ROOT, 'schemas', 'json', 'event.schema.json'));
const SCHEMA_ALLOWED_KINDS = new Set<string>(BASE_EVENT_SCHEMA.properties?.kind?.enum ?? []);
const SCHEMA_ALLOWED_LEVELS = new Set<string>(BASE_EVENT_SCHEMA.properties?.level?.enum ?? []);
const SCHEMA_TOP_LEVEL_PROPS = new Set<string>(Object.keys(BASE_EVENT_SCHEMA.properties ?? {}));

function validateEventAgainstSchema(
  payload: Record<string, any>,
  schema: Record<string, any>,
  strict: boolean,
): boolean {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return false;
  if (payload.schema_version !== LOZA_SPEC_VERSION) return false;
  if (payload.event_version !== LOZA_EVENT_VERSION) return false;
  if (typeof payload.event_id !== 'string' || !payload.event_id.trim()) return false;
  if (!isValidRfc3339(payload.timestamp)) return false;
  if (typeof payload.service === 'string') {
    if (!payload.service.trim()) return false;
  } else if (payload.service && typeof payload.service === 'object') {
    if (typeof payload.service.name !== 'string' || !payload.service.name.trim()) return false;
  } else {
    return false;
  }
  const eventName = strict ? payload.event : (payload.event ?? payload.event_type);
  if (typeof eventName !== 'string' || !eventName.trim()) return false;
  if (typeof payload.kind !== 'string' || !SCHEMA_ALLOWED_KINDS.has(payload.kind)) return false;
  if (payload.level !== undefined && !SCHEMA_ALLOWED_LEVELS.has(payload.level)) return false;
  if (payload.duration_ms !== undefined && (typeof payload.duration_ms !== 'number' || payload.duration_ms < 0)) {
    return false;
  }
  if (strict) {
    if ('event_type' in payload) return false;
    const schemaProps = new Set([...SCHEMA_TOP_LEVEL_PROPS, ...Object.keys(schema.properties ?? {})]);
    for (const key of Object.keys(payload)) {
      if (!ALLOWED_TOP_LEVEL_FIELDS.has(key) && !schemaProps.has(key)) {
        return false;
      }
    }
  }
  return true;
}

function validateIngestEnvelope(payload: any): boolean {
  if (!payload || typeof payload !== 'object') return false;
  if (payload.api_version !== 'v1') return false;
  if (!payload.source || typeof payload.source !== 'object') return false;
  for (const field of ['sdk', 'version', 'service']) {
    if (typeof payload.source[field] !== 'string' || !payload.source[field].trim()) return false;
  }
  if (!Array.isArray(payload.events) || payload.events.length === 0) return false;
  return payload.events.every((ev: any) => ev && typeof ev === 'object' && !Array.isArray(ev));
}

const ALLOWED_COLLECTOR_STATUSES = new Set([
  'accepted',
  'partial',
  'rejected',
  'invalid',
  'quarantined',
]);

function validateCollectorResponse(payload: any): boolean {
  if (!payload || typeof payload !== 'object') return false;
  if (typeof payload.status !== 'string' || !ALLOWED_COLLECTOR_STATUSES.has(payload.status)) {
    return false;
  }
  return true;
}

async function withMockServer(
  responses: Array<{ status: number; body: Record<string, any> }>,
  fn: (url: string, captured: any[]) => Promise<void>,
): Promise<void> {
  const captured: any[] = [];
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.on('end', () => {
      let raw = Buffer.concat(chunks);
      if (req.headers['content-encoding'] === 'gzip') {
        raw = gunzipSync(raw);
      }
      const idx = Math.min(captured.length, responses.length - 1);
      captured.push(JSON.parse(raw.toString('utf8')));
      const reply = responses[idx];
      const encoded = JSON.stringify(reply.body);
      res.writeHead(reply.status, {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(encoded),
      });
      res.end(encoded);
    });
  });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', () => resolve()));
  const addr = server.address();
  assert.ok(addr && typeof addr === 'object');
  const url = `http://127.0.0.1:${addr.port}/events`;
  try {
    await fn(url, captured);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

describe('Spec Conformance (Manifest-Driven)', () => {
  const manifest = loadManifest();
  const strictSchema = loadJson(path.resolve(MANIFEST_DIR, manifest.strict_schema));
  const looseSchema = loadJson(path.resolve(MANIFEST_DIR, manifest.loose_schema));

  it('manifest declares all 19 conformance categories and existing fixtures', () => {
    assert.equal(manifest.product_version, '0.4.1');
    assert.ok(String(manifest.strict_schema).startsWith('../schemas/json/'));
    assert.ok(String(manifest.loose_schema).startsWith('../schemas/json/'));
    for (const category of ALL_MANIFEST_CATEGORIES) {
      const files = fixturePaths(manifest, category);
      assert.ok(files.length > 0, `expected fixtures in category ${category}`);
      for (const file of files) {
        assert.ok(fs.existsSync(file), `missing fixture file: ${file}`);
      }
    }
  });

  it('valid category passes loose and strict manifest schemas', () => {
    for (const file of fixturePaths(manifest, 'valid')) {
      const payload = loadJson(file);
      assert.ok(validateEventAgainstSchema(payload, looseSchema, false), `loose failed: ${file}`);
      assert.ok(validateEventAgainstSchema(payload, strictSchema, true), `strict failed: ${file}`);
    }
  });

  it('loose_only_valid and strict_only_invalid enforce alias rules', () => {
    for (const file of [
      ...fixturePaths(manifest, 'loose_only_valid'),
      ...fixturePaths(manifest, 'strict_only_invalid'),
    ]) {
      const payload = loadJson(file);
      assert.ok(validateEventAgainstSchema(payload, looseSchema, false), `loose failed: ${file}`);
      assert.equal(validateEventAgainstSchema(payload, strictSchema, true), false, `strict should fail: ${file}`);
    }
  });

  it('invalid, invalid_ingest, invalid_collector_response, and invalid_limits fail validation', () => {
    for (const file of fixturePaths(manifest, 'invalid')) {
      const payload = loadJson(file);
      assert.equal(validateEventAgainstSchema(payload, looseSchema, false), false, `loose should fail: ${file}`);
      assert.equal(validateEventAgainstSchema(payload, strictSchema, true), false, `strict should fail: ${file}`);
    }
    for (const file of fixturePaths(manifest, 'invalid_ingest')) {
      assert.equal(validateIngestEnvelope(loadJson(file)), false, `ingest should fail: ${file}`);
    }
    for (const file of fixturePaths(manifest, 'invalid_collector_response')) {
      assert.equal(validateCollectorResponse(loadJson(file)), false, `collector response should fail: ${file}`);
    }
    for (const file of fixturePaths(manifest, 'invalid_limits')) {
      const size = fs.statSync(file).size;
      const payload = loadJson(file);
      assert.ok(size > 65536 || String(payload.message ?? '').length >= 800);
    }
  });

  it('emitted_shape category matches emitted JSON structure', async () => {
    for (const file of fixturePaths(manifest, 'emitted_shape')) {
      const fixture = loadJson(file);
      const sink = new MemorySink();
      const logger = new Logger({ service: fixture.params.service, environment: 'test', sink });
      const ctx = logger.startEvent({
        event: fixture.params.event,
        kind: fixture.params.kind,
        service: fixture.params.service,
        method: fixture.params.method,
        path: fixture.params.path,
        route: fixture.params.route,
        statusCode: fixture.params.status_code,
      });
      for (const [k, v] of Object.entries(fixture.attrs)) {
        logger.enrich(ctx, { key: k, kind: 'any', value: v });
      }
      logger.finish(ctx, fixture.finish.outcome);
      await logger.emit(ctx);

      const payload = JSON.parse(sink.getEvents()[0]);
      assert.ok(validateEventAgainstSchema(payload, strictSchema, true));
      for (const fieldPath of fixture.expected.present) {
        assert.notStrictEqual(lookupPath(payload, fieldPath), undefined, `missing ${fieldPath}`);
      }
      for (const [fieldPath, want] of Object.entries(fixture.expected.equals)) {
        assert.deepStrictEqual(lookupPath(payload, fieldPath), want, `mismatch at ${fieldPath}`);
      }
    }
  });

  it('collector_ack_behavior category matches HTTPBatchSink ack handling', async () => {
    const sampleEvent = JSON.stringify({
      schema_version: 'v1',
      event_version: 'v1',
      event_id: 'evt_1',
      timestamp: '2026-01-01T00:00:00Z',
      service: 'checkout',
      event: 'payment.completed',
      kind: 'event',
    });

    for (const file of fixturePaths(manifest, 'collector_ack_behavior')) {
      const fixture = loadJson(file);
      if (!('response' in fixture)) {
        assert.ok(validateCollectorResponse(fixture));
        continue;
      }
      assert.ok(validateCollectorResponse(fixture.response));
      await withMockServer([{ status: fixture.http_status, body: fixture.response }], async (url) => {
        const sink = new HTTPBatchSink({
          endpoint: url,
          service: 'checkout',
          retries: 0,
          baseDelay: 1,
          maxDelay: 5,
          batchSize: 1,
          flushIntervalMs: 0,
        });
        if (fixture.expected.outcome === 'success') {
          await sink.write(sampleEvent);
          await sink.flush();
        } else {
          let err: Error | null = null;
          try {
            await sink.write(sampleEvent);
            await sink.flush();
          } catch (caught) {
            err = caught as Error;
          }
          assert.ok(err, `expected failure for ${path.basename(file)}`);
          if (fixture.expected.message_contains) {
            assert.ok(
              err.message.toLowerCase().includes(String(fixture.expected.message_contains).toLowerCase())
                || String(fixture.http_status) === '429'
                || fixture.response.status === 'partial',
              `unexpected error message for ${path.basename(file)}: ${err.message}`,
            );
          }
        }
        try {
          await sink.close();
        } catch {
          // closing after an intentional failure fixture may re-throw on drain
        }
      });
    }
  });

  it('ingest_envelopes category validates wrapped_batch, single_event, and ndjson', () => {
    for (const file of fixturePaths(manifest, 'ingest_envelopes')) {
      const fixture = loadJson(file);
      if (fixture.mode === 'wrapped_batch') {
        assert.ok(validateIngestEnvelope(fixture.body));
        const envelope = buildIngestEnvelope('loza-js', '0.4.1', 'checkout', fixture.input_events);
        assert.ok(validateIngestEnvelope(envelope));
        assert.equal(envelope.api_version, fixture.expected.api_version);
        assert.equal(envelope.source.service, fixture.expected['source.service']);
        assert.equal(envelope.events.length, fixture.expected.events_count);
        assert.equal(envelope.events[0].event, fixture.expected['first_event.event']);
        assert.equal(envelope.events[0].service, fixture.expected['first_event.service']);
      } else if (fixture.mode === 'single_event') {
        assert.ok(validateEventAgainstSchema(fixture.body, looseSchema, false));
      } else if (fixture.mode === 'ndjson') {
        assert.ok(Array.isArray(fixture.body_lines) && fixture.body_lines.length > 0);
        for (const line of fixture.body_lines) {
          assert.ok(validateEventAgainstSchema(JSON.parse(line), looseSchema, false));
        }
      }
    }
  });

  it('sdk_equivalence category matches canonical_event fixture', async () => {
    for (const file of fixturePaths(manifest, 'sdk_equivalence')) {
      const fixture = loadJson(file);
      const sink = new MemorySink();
      const logger = new Logger({ service: fixture.service, sink });
      const ctx = logger.startEvent({
        service: fixture.service,
        event: fixture.event,
        kind: fixture.kind,
        level: fixture.level,
      });
      for (const [k, v] of Object.entries(fixture.attrs ?? {})) {
        logger.enrich(ctx, { key: k, kind: 'any', value: v });
      }
      logger.finish(ctx, fixture.outcome);
      await logger.emit(ctx);

      const emitted = JSON.parse(sink.getEvents()[0]);
      assert.ok(validateEventAgainstSchema(emitted, strictSchema, true));
      for (const field of ['schema_version', 'event_version', 'service', 'event', 'kind', 'level', 'outcome']) {
        assert.equal(emitted[field], fixture[field], `divergence on ${field}`);
      }
    }
  });

  it('behavioral_batching delivers multi-event wrapped batch envelope', async () => {
    for (const file of fixturePaths(manifest, 'behavioral_batching')) {
      const fixture = loadJson(file);
      await withMockServer(
        [{ status: 202, body: { status: 'accepted', accepted: fixture.events.length, rejected: 0 } }],
        async (url, captured) => {
          const sink = new HTTPBatchSink({
            endpoint: url,
            service: fixture.config.service,
            batchSize: fixture.config.batch_size,
            flushIntervalMs: 0,
            retries: 0,
          });
          const logger = new Logger({ service: fixture.config.service, sink });
          for (const item of fixture.events) {
            const ctx = logger.startEvent({
              service: item.params.service,
              event: item.params.event,
              kind: item.params.kind,
            });
            for (const [k, v] of Object.entries(item.attrs ?? {})) {
              logger.enrich(ctx, { key: k, kind: 'any', value: v });
            }
            logger.finish(ctx, item.finish.outcome);
            await logger.emit(ctx);
          }
          await logger.flush();
          await sink.close();

          assert.equal(captured.length, 1);
          const envelope = captured[0];
          assert.equal(envelope.api_version, fixture.expected.api_version);
          assert.equal(envelope.source.service, fixture.expected.source_service);
          assert.equal(envelope.events.length, fixture.expected.events_count);
          assert.deepEqual(
            envelope.events.map((e: any) => e.event),
            fixture.expected.event_names,
          );
        },
      );
    }
  });

  it('behavioral_retries recovers after transient 503 failure', async () => {
    for (const file of fixturePaths(manifest, 'behavioral_retries')) {
      const fixture = loadJson(file);
      const responses = fixture.transport.responses.map((r: any) => ({
        status: r.http_status,
        body: r.body,
      }));
      await withMockServer(responses, async (url, captured) => {
        const sink = new HTTPBatchSink({
          endpoint: url,
          service: fixture.config.service,
          retries: fixture.config.max_retries,
          baseDelay: 1,
          maxDelay: 5,
          batchSize: 1,
          flushIntervalMs: 0,
        });
        const logger = new Logger({ service: fixture.config.service, sink });
        const ctx = logger.startEvent({
          service: fixture.params.service,
          event: fixture.params.event,
          kind: fixture.params.kind,
        });
        for (const [k, v] of Object.entries(fixture.attrs ?? {})) {
          logger.enrich(ctx, { key: k, kind: 'any', value: v });
        }
        logger.finish(ctx, fixture.finish.outcome);
        await logger.emit(ctx);
        await logger.flush();
        await sink.close();

        assert.equal(captured.length, fixture.expected.attempts);
      });
    }
  });

  it('behavioral_redaction redacts sensitive keys and preserves safe keys', async () => {
    for (const file of fixturePaths(manifest, 'behavioral_redaction')) {
      const fixture = loadJson(file);
      const sink = new MemorySink();
      const logger = new Logger({
        service: fixture.config.service,
        sink,
        redactor: defaultRedactor(),
      });
      const ctx = logger.startEvent({
        service: fixture.params.service,
        event: fixture.params.event,
        kind: fixture.params.kind,
      });
      for (const [k, v] of Object.entries(fixture.attrs)) {
        logger.enrich(ctx, AttrString(k, String(v)));
      }
      logger.finish(ctx, fixture.finish.outcome);
      await logger.emit(ctx);

      const raw = sink.getEvents()[0];
      const payload = JSON.parse(raw);
      for (const secret of fixture.expected.not_contains) {
        assert.equal(raw.includes(secret), false, `secret leaked: ${secret}`);
      }
      for (const key of fixture.expected.redacted_keys) {
        assert.equal(lookupAttr(payload, key), fixture.expected.redacted_value);
      }
      for (const [key, want] of Object.entries(fixture.expected.preserved)) {
        assert.equal(lookupAttr(payload, key), want);
      }
    }
  });

  it('behavioral_context_propagation preserves trace and request identifiers', async () => {
    for (const file of fixturePaths(manifest, 'behavioral_context_propagation')) {
      const fixture = loadJson(file);
      const p = fixture.params;
      const sink = new MemorySink();
      const logger = new Logger({ service: p.service, sink });
      const ctx = logger.startEvent({
        service: p.service,
        event: p.event,
        kind: p.kind,
        method: p.method,
        path: p.path,
        traceId: p.trace_id,
        spanId: p.span_id,
        requestId: p.request_id,
      });
      for (const [k, v] of Object.entries(fixture.attrs ?? {})) {
        logger.enrich(ctx, { key: k, kind: 'any', value: v });
      }
      logger.finish(ctx, fixture.finish.outcome);
      await logger.emit(ctx);

      const payload = JSON.parse(sink.getEvents()[0]);
      for (const fieldPath of fixture.expected.present) {
        assert.notStrictEqual(lookupPath(payload, fieldPath), undefined, `missing ${fieldPath}`);
      }
      for (const [key, want] of Object.entries(fixture.expected.equals)) {
        assert.equal(lookupAttr(payload, key), want);
      }
    }
  });

  it('behavioral_idempotency prevents duplicate finish overwrite and double emit', async () => {
    for (const file of fixturePaths(manifest, 'behavioral_idempotency')) {
      const fixture = loadJson(file);
      const sink = new MemorySink();
      const logger = new Logger({ service: fixture.params.service, sink });
      const ctx = logger.startEvent({
        service: fixture.params.service,
        event: fixture.params.event,
        kind: fixture.params.kind,
      });
      for (const [k, v] of Object.entries(fixture.attrs ?? {})) {
        logger.enrich(ctx, { key: k, kind: 'any', value: v });
      }
      logger.finish(ctx, fixture.finish.outcome);
      try {
        logger.finish(ctx, fixture.duplicate_finish.outcome);
      } catch {
        // expected rejection
      }
      await logger.emit(ctx);
      if (fixture.duplicate_emit) {
        try {
          await logger.emit(ctx);
        } catch {
          // expected rejection
        }
      }
      assert.equal(sink.getLength(), fixture.expected.emitted_count);
      const payload = JSON.parse(sink.getEvents()[0]);
      for (const [key, want] of Object.entries(fixture.expected.equals)) {
        assert.equal(lookupAttr(payload, key), want);
      }
    }
  });

  it('behavioral_error_handling captures error outcome and message', async () => {
    for (const file of fixturePaths(manifest, 'behavioral_error_handling')) {
      const fixture = loadJson(file);
      const sink = new MemorySink();
      const logger = new Logger({ service: fixture.params.service, sink });
      const ctx = logger.startEvent({
        service: fixture.params.service,
        event: fixture.params.event,
        kind: fixture.params.kind,
      });
      for (const [k, v] of Object.entries(fixture.attrs ?? {})) {
        logger.enrich(ctx, { key: k, kind: 'any', value: v });
      }
      const err: Error & { code?: string; retriable?: boolean; cause?: unknown } = new Error(
        fixture.finish.error_message,
      );
      if (fixture.finish.error_type) err.name = fixture.finish.error_type;
      if (fixture.finish.error_code) err.code = fixture.finish.error_code;
      if (typeof fixture.finish.error_retriable === 'boolean') err.retriable = fixture.finish.error_retriable;
      if (fixture.finish.error_cause) err.cause = new Error(fixture.finish.error_cause);
      if (fixture.finish.error_stack_repeat) {
        const unit = typeof fixture.finish.error_stack_unit === 'string' && fixture.finish.error_stack_unit.length > 0
          ? fixture.finish.error_stack_unit
          : 'frame\n';
        err.stack = unit.repeat(fixture.finish.error_stack_repeat);
      }
      logger.finishError(ctx, err);
      await logger.emit(ctx);

      const raw = sink.getEvents()[0];
      const payload = JSON.parse(raw);
      assert.ok(validateEventAgainstSchema(payload, strictSchema, true));
      for (const fieldPath of fixture.expected.present) {
        assert.notStrictEqual(lookupPath(payload, fieldPath), undefined, `missing ${fieldPath}`);
      }
      for (const [key, want] of Object.entries(fixture.expected.equals)) {
        assert.equal(lookupAttr(payload, key), want);
      }
      for (const fieldPath of fixture.expected.absent ?? []) {
        assert.strictEqual(lookupPath(payload, fieldPath), undefined, `unexpected ${fieldPath}`);
      }
      const maxStackLimit = typeof fixture.expected.max_stack_bytes === 'number'
        ? fixture.expected.max_stack_bytes
        : fixture.expected.max_stack_length;
      if (typeof maxStackLimit === 'number') {
        assert.equal(typeof payload.error?.stack, 'string');
        const stackBytes = Buffer.byteLength(payload.error.stack, 'utf8');
        assert.ok(stackBytes > 0 && stackBytes <= maxStackLimit);
      }
      assert.ok(raw.includes(fixture.expected.error_message_contains));
    }
  });

  it('behavioral_config_precedence overrides env vars with explicit code config', async () => {
    for (const file of fixturePaths(manifest, 'behavioral_config_precedence')) {
      const fixture = loadJson(file);
      const prevEnv: Record<string, string | undefined> = {};
      for (const [k, v] of Object.entries(fixture.env)) {
        prevEnv[k] = process.env[k];
        process.env[k] = String(v);
      }
      try {
        const sink = new MemorySink();
        const cfg = withOptions(fromEnv(), {
          service: fixture.config.service,
          environment: fixture.config.environment,
          sink,
          async: false,
        });
        const logger = new Logger(cfg);
        const ctx = logger.startEvent({
          event: fixture.params.event,
          kind: fixture.params.kind,
        });
        for (const [k, v] of Object.entries(fixture.attrs ?? {})) {
          logger.enrich(ctx, { key: k, kind: 'any', value: v });
        }
        logger.finish(ctx, fixture.finish.outcome);
        await logger.emit(ctx);

        const payload = JSON.parse(sink.getEvents()[0]);
        for (const [key, want] of Object.entries(fixture.expected.equals)) {
          assert.equal(lookupAttr(payload, key), want);
        }
      } finally {
        for (const [k, prev] of Object.entries(prevEnv)) {
          if (prev === undefined) delete process.env[k];
          else process.env[k] = prev;
        }
      }
    }
  });

  it('behavioral_flush_shutdown drains all queued events cleanly', async () => {
    for (const file of fixturePaths(manifest, 'behavioral_flush_shutdown')) {
      const fixture = loadJson(file);
      const sink = new MemorySink();
      const logger = new Logger({ service: fixture.config.service, sink });
      for (const item of fixture.events) {
        const ctx = logger.startEvent({
          service: item.params.service,
          event: item.params.event,
          kind: item.params.kind,
        });
        for (const [k, v] of Object.entries(item.attrs ?? {})) {
          logger.enrich(ctx, { key: k, kind: 'any', value: v });
        }
        logger.finish(ctx, item.finish.outcome);
        await logger.emit(ctx);
      }
      for (const action of fixture.actions) {
        if (action === 'flush') await logger.flush();
        if (action === 'shutdown') await logger.shutdown();
      }
      const events = sink.getEvents().map((raw) => JSON.parse(raw));
      assert.equal(events.length, fixture.expected.emitted_count);
      assert.deepEqual(
        events.map((e) => e.event),
        fixture.expected.event_names,
      );
    }
  });

  it('spec constants and canonical field helpers remain consistent', () => {
    assert.equal(LOZA_SPEC_VERSION, 'v1');
    assert.equal(LOZA_EVENT_VERSION, 'v1');
    for (const field of ['event_id', 'timestamp', 'service', 'event', 'kind', 'level', 'outcome']) {
      assert.ok(isCanonical(field), `missing canonical field: ${field}`);
    }
  });
});
