import { describe, it, expect } from 'bun:test';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { EventEmitter } from 'node:events';
import { Logger } from '../src/core/logger.ts';
import {
  MemorySink,
  sampleAll,
  sampleRandom,
  fromRequest,
  getEvent,
  parseTraceparent,
  formatTraceparent,
  isSampledTraceFlags,
  generateSpanId,
  extractHeaders,
  injectHeaders,
} from '../src/index.ts';
import { lozaHttpMiddleware } from '../src/middleware/http.ts';
import { lozaMiddleware } from '../src/middleware/express.ts';

const FIXTURE_PATH = resolve(import.meta.dir, '../../../spec/conformance/w3c_trace_context.json');
const vectors = JSON.parse(readFileSync(FIXTURE_PATH, 'utf-8'));

describe('W3C Trace Context Conformance (JS)', () => {
  it('parses and formats all valid traceparent vectors', () => {
    for (const c of vectors.valid_traceparent) {
      const parsed = parseTraceparent(c.header);
      expect(parsed).not.toBeNull();
      expect(parsed!.version).toBe(c.expected.version);
      expect(parsed!.traceId).toBe(c.expected.trace_id);
      expect(parsed!.spanId).toBe(c.expected.span_id);
      expect(parsed!.traceFlags).toBe(c.expected.trace_flags);
      expect(isSampledTraceFlags(parsed!.traceFlags)).toBe(c.expected.sampled);
      expect(
        formatTraceparent(parsed!.traceId, parsed!.spanId, parsed!.traceFlags, parsed!.version),
      ).toBe(c.expected.formatted);
    }
  });

  it('rejects all invalid traceparent vectors', () => {
    for (const c of vectors.invalid_traceparent) {
      expect(parseTraceparent(c.header)).toBeNull();
    }
  });

  it('preserves tracestate and injects valid W3C headers', () => {
    for (const c of vectors.tracestate_preservation) {
      const extracted = extractHeaders(c.headers);
      expect(extracted.traceId).toBe(c.expected.trace_id);
      expect(extracted.spanId).toBe(c.expected.span_id);
      expect(extracted.traceFlags).toBe(c.expected.trace_flags);
      expect(extracted.tracestate).toBe(c.expected.tracestate);

      const outbound: Record<string, string> = {};
      injectHeaders(outbound, extracted);
      expect(outbound['traceparent']).toBe(
        `00-${c.expected.trace_id}-${c.expected.span_id}-${c.expected.trace_flags}`,
      );
      expect(outbound['tracestate']).toBe(c.expected.tracestate);
    }
  });

  it('extracts W3C headers in HTTP and Express middlewares', async () => {
    for (const c of vectors.middleware_extraction) {
      const sink = new MemorySink();
      const logger = new Logger({ service: 'js-http-svc', sink });

      // Test Node HTTP middleware
      const httpMw = lozaHttpMiddleware({ service: 'js-http-svc', logger });
      let capturedHttp: any = null;
      const req = { method: 'GET', url: '/test', headers: c.headers, socket: { remoteAddress: '127.0.0.1' } };
      const res: any = new EventEmitter();
      res.statusCode = 200;
      res.end = () => {};

      httpMw(req, res, () => {
        capturedHttp = getEvent();
        res.end();
      });

      expect(capturedHttp).not.toBeNull();
      if (c.expected.rejects_raw_traceparent) {
        const rawTp = c.headers['traceparent'];
        expect(capturedHttp.traceId).not.toBe(rawTp);
        expect(capturedHttp.attrs['trace.id']).not.toBe(rawTp);
      }
      if (c.expected.trace_id) expect(capturedHttp.traceId).toBe(c.expected.trace_id);
      if (c.expected.parent_span_id) expect(capturedHttp.parentId).toBe(c.expected.parent_span_id);
      if (c.expected.child_span_differs_from_parent) {
        expect(capturedHttp.spanId.length).toBe(16);
        expect(capturedHttp.spanId).not.toBe(c.expected.parent_span_id);
      }
      if (c.expected.trace_flags) expect(capturedHttp.traceFlags).toBe(c.expected.trace_flags);
      if (c.expected.tracestate) expect(capturedHttp.tracestate).toBe(c.expected.tracestate);
      if (c.expected.request_id) expect(capturedHttp.requestId).toBe(c.expected.request_id);

      // Test Express middleware
      const expressMw = lozaMiddleware({ service: 'js-express-svc', logger });
      let capturedExpress: any = null;
      const expReq = { method: 'GET', path: '/test', headers: c.headers, ip: '127.0.0.1' };
      const expRes: any = new EventEmitter();
      expRes.statusCode = 200;
      expRes.end = () => {};

      expressMw(expReq, expRes, () => {
        capturedExpress = getEvent();
        expRes.end();
      });
      expect(capturedExpress).not.toBeNull();
      if (c.expected.trace_id) expect(capturedExpress.traceId).toBe(c.expected.trace_id);
      if (c.expected.trace_flags) expect(capturedExpress.traceFlags).toBe(c.expected.trace_flags);
      if (c.expected.tracestate) expect(capturedExpress.tracestate).toBe(c.expected.tracestate);
    }
  });

  it('honors W3C sampled bit and writes local sampling decisions into trace_flags', async () => {
    for (const c of vectors.sampled_bit_decisions) {
      const sink = new MemorySink();
      const drops: string[] = [];
      const sampler = c.local_sampler === 'sample_all' ? sampleAll() : sampleRandom(0.0);
      const logger = new Logger({
        service: 'js-sampler',
        sink,
        sampler,
        statsHandler: { onDrop: (reason: string) => drops.push(reason) },
      });

      const params: any = { event: 'http.request', kind: 'http' };
      if (c.inbound_traceparent) {
        const parsed = parseTraceparent(c.inbound_traceparent)!;
        params.traceId = parsed.traceId;
        params.parentId = parsed.spanId;
        params.spanId = generateSpanId();
        params.traceFlags = parsed.traceFlags;
        params.traceVersion = parsed.version;
      } else {
        params.traceId = '0af7651916cd43dd8448eb211c80319c';
        params.spanId = generateSpanId();
      }

      const ev = logger.startEvent(params);
      logger.finish(ev, 'success');
      const raw = await logger.emit(ev);

      if (c.expected_emitted) {
        expect(raw).not.toBeNull();
        expect(sink.getLength()).toBe(1);
        const payload = JSON.parse(raw!);
        expect(payload.trace_flags).toBe(c.expected_trace_flags);
        expect(drops).toEqual([]);
      } else {
        expect(raw).toBeNull();
        expect(sink.getLength()).toBe(0);
        expect(drops).toContain('sampled');
      }

      expect(ev.traceFlags).toBe(c.expected_trace_flags);
      const outbound: Record<string, string> = {};
      injectHeaders(outbound, ev);
      expect(outbound['traceparent'].endsWith(`-${c.expected_trace_flags}`)).toBe(true);
    }
  });

  it('fromRequest parses W3C traceparent and never stores raw traceparent in traceId or trace.id', () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'js-req', sink });
    const tp = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01';
    const ev = fromRequest(
      {
        method: 'GET',
        path: '/orders',
        headers: { TraceParent: tp, TraceState: 'vendor=1', 'X-Request-ID': 'req-js-1' },
      },
      logger,
    );
    expect(ev.traceId).toBe('0af7651916cd43dd8448eb211c80319c');
    expect(ev.traceId).not.toBe(tp);
    expect(ev.attrs['trace.id']).toBe('0af7651916cd43dd8448eb211c80319c');
    expect(ev.parentId).toBe('b7ad6b7169203331');
    expect(ev.spanId.length).toBe(16);
    expect(ev.spanId).not.toBe('b7ad6b7169203331');
    expect(ev.traceFlags).toBe('01');
    expect(ev.tracestate).toBe('vendor=1');
    expect(ev.requestId).toBe('req-js-1');
  });
});
