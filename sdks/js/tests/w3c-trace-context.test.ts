import { describe, it } from 'bun:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { lozaMiddleware } from '../src/middleware/express.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';
import { lozaNextMiddleware } from '../src/middleware/next.ts';
import { lozaHttpMiddleware } from '../src/middleware/http.ts';
import { lozaHonoMiddleware } from '../src/middleware/hono.ts';
import { lozaKoaMiddleware } from '../src/middleware/koa.ts';
import { Logger, fromRequest } from '../src/core/logger.ts';
import * as facade from '../src/loza.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import {
  parseTraceParent,
  formatTraceParent,
  extractTraceContext,
  injectTraceContext,
  getHeaderValue,
  isValidTraceId,
  isValidSpanId,
} from '../src/core/trace-context.ts';
import {
  injectTraceHeaders,
  traceIdFromContext,
  spanIdFromContext,
  parentIdFromContext,
  traceStateFromContext,
  traceFlagsFromContext,
} from '../src/core/context.ts';

const VALID_TRACE_ID = '4bf92f3577b34da6a3ce929d0e0e4736';
const VALID_PARENT_ID = '00f067aa0ba902b7';
const VALID_TRACEPARENT = `00-${VALID_TRACE_ID}-${VALID_PARENT_ID}-01`;
const VALID_TRACESTATE = 'rojo=00f067aa0ba902b7,congo=t61rcWkgMzE';

type MiddlewareRunner = {
  name: string;
  supportsAsyncContext: boolean;
  create: (opts?: { service?: string; logger?: Logger }) => any;
  invoke: (
    mw: any,
    headers: Record<string, string>,
    onHandler?: () => void,
  ) => Promise<void>;
};

const ALL_MIDDLEWARES: MiddlewareRunner[] = [
  {
    name: 'express',
    supportsAsyncContext: true,
    create: (opts) => lozaMiddleware(opts),
    invoke: async (mw, headers, onHandler) => {
      const res: any = { statusCode: 200, end() {}, on() {} };
      const req = { method: 'GET', path: '/items', route: { path: '/items' }, headers, ip: '127.0.0.1' };
      mw(req, res, () => {
        onHandler?.();
        res.end();
      });
      await Promise.resolve();
    },
  },
  {
    name: 'fastify',
    supportsAsyncContext: false,
    create: (opts) => lozaFastifyPlugin(opts),
    invoke: async (mw, headers, onHandler) => {
      const reply = Object.assign(Promise.resolve(), { statusCode: 200 });
      await mw(
        { method: 'GET', url: '/items', routeOptions: { url: '/items' }, headers, ip: '127.0.0.1' },
        reply,
      );
      onHandler?.();
      await reply;
      await Promise.resolve();
    },
  },
  {
    name: 'next',
    supportsAsyncContext: true,
    create: (opts) => lozaNextMiddleware(opts),
    invoke: async (mw, headers, onHandler) => {
      const webHeaders = new Headers(headers);
      await mw(
        { method: 'GET', url: '/items', nextUrl: { pathname: '/items' }, headers: webHeaders },
        async () => {
          onHandler?.();
          return { status: 200 };
        },
      );
    },
  },
  {
    name: 'http',
    supportsAsyncContext: true,
    create: (opts) => lozaHttpMiddleware(opts),
    invoke: async (mw, headers, onHandler) => {
      const res: any = { statusCode: 200, end() {}, on() {} };
      const req = { method: 'GET', url: '/items', headers, socket: { remoteAddress: '127.0.0.1' } };
      mw(req, res, () => {
        onHandler?.();
        res.end();
      });
      await Promise.resolve();
    },
  },
  {
    name: 'hono',
    supportsAsyncContext: true,
    create: (opts) => lozaHonoMiddleware(opts),
    invoke: async (mw, headers, onHandler) => {
      const lower: Record<string, string> = {};
      for (const [k, v] of Object.entries(headers)) lower[k.toLowerCase()] = v;
      await mw(
        {
          req: {
            method: 'GET',
            path: '/items',
            routePath: '/items',
            ip: '127.0.0.1',
            header: (name: string) => lower[name.toLowerCase()],
          },
          res: { status: 200 },
        },
        async () => {
          onHandler?.();
        },
      );
    },
  },
  {
    name: 'koa',
    supportsAsyncContext: true,
    create: (opts) => lozaKoaMiddleware(opts),
    invoke: async (mw, headers, onHandler) => {
      await mw(
        {
          method: 'GET',
          path: '/items',
          route: { path: '/items' },
          headers,
          ip: '127.0.0.1',
          status: 200,
        },
        async () => {
          onHandler?.();
        },
      );
    },
  },
];

describe('W3C Trace Context parser and helpers', () => {
  it('uses zero Node-only modules in trace-context.ts for Edge compatibility', () => {
    const src = readFileSync(fileURLToPath(new URL('../src/core/trace-context.ts', import.meta.url)), 'utf8');
    assert.ok(!src.includes('node:'), 'trace-context.ts must not import any node:* modules');
    assert.ok(!/\brequire\(/.test(src), 'trace-context.ts must not call require()');
  });

  it('parses valid traceparent values and rejects spec-invalid values', () => {
    const parsed = parseTraceParent(`  ${VALID_TRACEPARENT}  `);
    assert.deepEqual(parsed, {
      version: '00',
      traceId: VALID_TRACE_ID,
      parentId: VALID_PARENT_ID,
      traceFlags: '01',
    });

    // Future version (non-ff) with extra trailing fields is allowed by W3C spec
    const future = parseTraceParent(`01-${VALID_TRACE_ID}-${VALID_PARENT_ID}-00-extra`);
    assert.equal(future?.version, '01');
    assert.equal(future?.traceId, VALID_TRACE_ID);

    const invalidCases = [
      '',
      '   ',
      'trace',
      `ff-${VALID_TRACE_ID}-${VALID_PARENT_ID}-01`, // version ff is forbidden
      `00-00000000000000000000000000000000-${VALID_PARENT_ID}-01`, // all-zero trace-id
      `00-${VALID_TRACE_ID}-0000000000000000-01`, // all-zero parent-id
      `00-${VALID_TRACE_ID}-${VALID_PARENT_ID}-01-extra`, // v00 must have exact 4 fields
      `00-short-${VALID_PARENT_ID}-01`, // wrong trace-id length
      `00-${VALID_TRACE_ID}-short-01`, // wrong parent-id length
      `00-${VALID_TRACE_ID.toUpperCase()}-${VALID_PARENT_ID}-01`, // uppercase hex rejected
      `00-${VALID_TRACE_ID}-${VALID_PARENT_ID}-1`, // wrong flags length
    ];
    for (const bad of invalidCases) {
      assert.equal(parseTraceParent(bad), null, `expected invalid traceparent to be rejected: ${bad}`);
    }
  });

  it('extracts traceparent + tracestate and falls back cleanly on invalid headers', () => {
    const valid = extractTraceContext({
      TraceParent: VALID_TRACEPARENT,
      TraceState: ['rojo=1', 'congo=2'],
      'X-Request-ID': 'req-123',
    });
    assert.equal(valid.fromTraceParent, true);
    assert.equal(valid.traceId, VALID_TRACE_ID);
    assert.equal(valid.parentId, VALID_PARENT_ID);
    assert.equal(valid.traceFlags, '01');
    assert.equal(valid.traceState, 'rojo=1,congo=2');
    assert.equal(valid.requestId, 'req-123');
    assert.ok(isValidSpanId(valid.spanId));
    assert.notEqual(valid.spanId, VALID_PARENT_ID);

    const fallback = extractTraceContext({
      traceparent: `ff-${VALID_TRACE_ID}-${VALID_PARENT_ID}-01`,
      tracestate: VALID_TRACESTATE,
      'x-trace-id': 'legacy-trace-99',
      'x-request-id': 'req-legacy',
    });
    assert.equal(fallback.fromTraceParent, false);
    assert.equal(fallback.traceId, 'legacy-trace-99');
    assert.equal(fallback.parentId, '');
    assert.equal(fallback.traceState, '');
    assert.equal(fallback.requestId, 'req-legacy');
    assert.ok(isValidSpanId(fallback.spanId));

    const fresh = extractTraceContext({});
    assert.equal(fresh.fromTraceParent, false);
    assert.ok(isValidTraceId(fresh.traceId));
    assert.ok(isValidSpanId(fresh.spanId));
    assert.equal(fresh.parentId, '');
    assert.equal(fresh.traceState, '');
  });

  it('formats and injects W3C traceparent and tracestate into plain objects and Headers', () => {
    const outObj = injectTraceContext({} as Record<string, string>, {
      requestId: 'req-1',
      traceId: VALID_TRACE_ID,
      spanId: VALID_PARENT_ID,
      traceFlags: '01',
      traceState: VALID_TRACESTATE,
    });
    assert.equal(outObj['traceparent'], formatTraceParent(VALID_TRACE_ID, VALID_PARENT_ID, '01'));
    assert.equal(outObj['tracestate'], VALID_TRACESTATE);
    assert.equal(outObj['x-request-id'], 'req-1');

    const outHeaders = injectTraceContext(new Headers(), {
      traceId: VALID_TRACE_ID,
      spanId: VALID_PARENT_ID,
      traceFlags: '00',
      traceState: VALID_TRACESTATE,
    });
    assert.equal(outHeaders.get('traceparent'), `00-${VALID_TRACE_ID}-${VALID_PARENT_ID}-00`);
    assert.equal(outHeaders.get('tracestate'), VALID_TRACESTATE);
  });

  it('handles edge cases for parseTraceParent, formatTraceParent, getHeaderValue, injectTraceContext, and empty context', () => {
    // Non-string / empty segment traceparent inputs
    assert.equal(parseTraceParent(null), null);
    assert.equal(parseTraceParent(undefined), null);
    assert.equal(parseTraceParent(`00--${VALID_PARENT_ID}-01`), null);

    // formatTraceParent edge cases
    assert.equal(formatTraceParent('not-hex', VALID_PARENT_ID), '');
    assert.equal(formatTraceParent(VALID_TRACE_ID, 'not-hex'), '');
    assert.equal(formatTraceParent(VALID_TRACE_ID, VALID_PARENT_ID, 'invalid'), `00-${VALID_TRACE_ID}-${VALID_PARENT_ID}-01`);

    // getHeaderValue edge cases: nullish, primitive, throwing getter/Headers, arrays, non-string values
    assert.equal(getHeaderValue(null, 'traceparent'), '');
    assert.equal(getHeaderValue(42, 'traceparent'), '');
    assert.equal(getHeaderValue(() => { throw new Error('boom'); }, 'traceparent'), '');
    assert.equal(getHeaderValue({ get: () => { throw new Error('boom'); } }, 'traceparent'), '');
    assert.equal(getHeaderValue({ 'x-test': [] }, 'x-test'), '');
    assert.equal(getHeaderValue({ 'x-test': [123, '  '] }, 'x-test'), '');
    assert.equal(getHeaderValue({ 'x-test': ['first', 'second'] }, 'x-test', false), 'first');
    assert.equal(getHeaderValue({ 'x-test': { nested: true } }, 'x-test'), '');

    // injectTraceContext edge cases: null source, non-W3C traceId, omitted traceFlags/traceState
    const untouched = injectTraceContext({ existing: '1' } as Record<string, string>, null);
    assert.deepEqual(untouched, { existing: '1' });

    const nonW3C = injectTraceContext({} as Record<string, string>, {
      traceId: 'legacy-non-hex',
      spanId: VALID_PARENT_ID,
    });
    assert.equal(nonW3C['x-trace-id'], 'legacy-non-hex');
    assert.equal(nonW3C['traceparent'], undefined);

    const noState = injectTraceContext({} as Record<string, string>, {
      traceId: VALID_TRACE_ID,
      spanId: VALID_PARENT_ID,
    });
    assert.equal(noState['traceparent'], `00-${VALID_TRACE_ID}-${VALID_PARENT_ID}-01`);
    assert.equal(noState['tracestate'], undefined);

    // Context getters outside any active event context
    assert.equal(traceIdFromContext(), '');
    assert.equal(spanIdFromContext(), '');
    assert.equal(parentIdFromContext(), '');
    assert.equal(traceStateFromContext(), '');
    assert.equal(traceFlagsFromContext(), '');
    assert.deepEqual(injectTraceHeaders({}), {});
  });

  it('fromRequest parses W3C traceparent and tracestate and falls back on invalid headers', () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'svc', sink });

    const ev = fromRequest({
      method: 'POST',
      path: '/orders',
      headers: {
        traceparent: VALID_TRACEPARENT,
        tracestate: VALID_TRACESTATE,
        'x-request-id': 'req-w3c',
      },
    }, logger);
    assert.equal(ev.traceId, VALID_TRACE_ID);
    assert.equal(ev.parentId, VALID_PARENT_ID);
    assert.equal(ev.traceState, VALID_TRACESTATE);
    assert.equal(ev.traceFlags, '01');
    assert.equal(ev.requestId, 'req-w3c');
    assert.ok(isValidSpanId(ev.spanId));

    const fallbackEv = fromRequest({
      method: 'GET',
      path: '/legacy',
      headers: {
        traceparent: 'ff-invalid',
        'x-trace-id': 'legacy-id',
      },
    }, logger);
    assert.equal(fallbackEv.traceId, 'legacy-id');
    assert.equal(fallbackEv.parentId, '');
    assert.equal(fallbackEv.traceState, '');
  });
});

describe('JS HTTP middlewares logger binding and W3C Trace Context', () => {
  it('delivers events to the global configured sink when configure() is called before OR after registration', async () => {
    const originalConfig = facade.defaultLogger().getConfig();
    try {
      for (const spec of ALL_MIDDLEWARES) {
        // 1. configure() BEFORE registering middleware
        const sinkBefore = new MemorySink();
        facade.configure(testConfig('app-before').withSink(sinkBefore));
        const mwBefore = spec.create({ service: `${spec.name}-before` });
        await spec.invoke(mwBefore, {});
        assert.equal(sinkBefore.getLength(), 1, `${spec.name}: expected 1 event when configured before registration`);
        assert.equal(JSON.parse(sinkBefore.getEvents()[0]!).service, `${spec.name}-before`);

        // 2. configure() AFTER registering middleware
        const mwAfter = spec.create({ service: `${spec.name}-after` });
        const sinkAfter = new MemorySink();
        facade.configure(testConfig('app-after').withSink(sinkAfter));
        await spec.invoke(mwAfter, {});
        assert.equal(sinkAfter.getLength(), 1, `${spec.name}: expected 1 event when configured after registration`);
        assert.equal(JSON.parse(sinkAfter.getEvents()[0]!).service, `${spec.name}-after`);
      }
    } finally {
      facade.configure(originalConfig);
    }
  });

  it('routes events only to an explicit custom logger option when provided', async () => {
    const originalConfig = facade.defaultLogger().getConfig();
    try {
      const globalSink = new MemorySink();
      facade.configure(testConfig('global-app').withSink(globalSink));

      for (const spec of ALL_MIDDLEWARES) {
        const customSink = new MemorySink();
        const customLogger = new Logger({ service: `${spec.name}-custom`, sink: customSink });
        const mw = spec.create({ service: `${spec.name}-custom`, logger: customLogger });
        await spec.invoke(mw, {});

        assert.equal(customSink.getLength(), 1, `${spec.name}: custom logger sink should receive 1 event`);
        assert.equal(globalSink.getLength(), 0, `${spec.name}: global sink must not receive custom-logger events`);
      }
    } finally {
      facade.configure(originalConfig);
    }
  });

  it('extracts valid W3C traceparent and tracestate and propagates them to outbound headers', async () => {
    for (const spec of ALL_MIDDLEWARES) {
      const sink = new MemorySink();
      const logger = new Logger({ service: spec.name, sink });
      const mw = spec.create({ service: spec.name, logger });

      let outboundHeaders: Record<string, string> = {};
      let ctxTraceId = '';
      let ctxSpanId = '';
      let ctxParentId = '';
      let ctxTraceState = '';
      let ctxTraceFlags = '';

      await spec.invoke(
        mw,
        {
          traceparent: VALID_TRACEPARENT,
          tracestate: VALID_TRACESTATE,
          'x-request-id': 'req-42',
        },
        () => {
          if (spec.supportsAsyncContext) {
            ctxTraceId = traceIdFromContext();
            ctxSpanId = spanIdFromContext();
            ctxParentId = parentIdFromContext();
            ctxTraceState = traceStateFromContext();
            ctxTraceFlags = traceFlagsFromContext();
            outboundHeaders = injectTraceHeaders({});
          }
        },
      );

      assert.equal(sink.getLength(), 1, `${spec.name}: expected 1 emitted event`);
      const payload = JSON.parse(sink.getEvents()[0]!);
      assert.equal(payload.trace_id, VALID_TRACE_ID, `${spec.name}: trace_id mismatch`);
      assert.equal(payload.parent_id, VALID_PARENT_ID, `${spec.name}: parent_id mismatch`);
      assert.ok(isValidSpanId(payload.span_id), `${spec.name}: span_id should be valid 16-hex`);
      assert.notEqual(payload.span_id, VALID_PARENT_ID, `${spec.name}: span_id should be newly generated`);
      assert.equal(payload.request_id, 'req-42', `${spec.name}: request_id mismatch`);

      if (spec.supportsAsyncContext) {
        assert.equal(ctxTraceId, VALID_TRACE_ID);
        assert.equal(ctxParentId, VALID_PARENT_ID);
        assert.equal(ctxSpanId, payload.span_id);
        assert.equal(ctxTraceState, VALID_TRACESTATE);
        assert.equal(ctxTraceFlags, '01');
        assert.equal(outboundHeaders['traceparent'], `00-${VALID_TRACE_ID}-${payload.span_id}-01`);
        assert.equal(outboundHeaders['tracestate'], VALID_TRACESTATE);
      }
    }
  });

  it('falls back cleanly to X-Trace-ID or generated IDs when traceparent is invalid', async () => {
    for (const spec of ALL_MIDDLEWARES) {
      const sink = new MemorySink();
      const logger = new Logger({ service: spec.name, sink });
      const mw = spec.create({ service: spec.name, logger });

      // Invalid traceparent with X-Trace-ID fallback
      await spec.invoke(mw, {
        traceparent: `ff-${VALID_TRACE_ID}-${VALID_PARENT_ID}-01`,
        'x-trace-id': 'legacy-trace-123',
        'x-request-id': 'req-fallback',
      });

      // Invalid traceparent without X-Trace-ID -> fresh generated IDs
      await spec.invoke(mw, {
        traceparent: '00-00000000000000000000000000000000-0000000000000000-01',
      });

      assert.equal(sink.getLength(), 2, `${spec.name}: expected 2 emitted events`);
      const first = JSON.parse(sink.getEvents()[0]!);
      assert.equal(first.trace_id, 'legacy-trace-123', `${spec.name}: should fall back to x-trace-id`);
      assert.equal(first.parent_id, undefined, `${spec.name}: invalid traceparent should not set parent_id`);
      assert.equal(first.request_id, 'req-fallback');

      const second = JSON.parse(sink.getEvents()[1]!);
      assert.ok(isValidTraceId(second.trace_id), `${spec.name}: should generate fresh 32-hex trace_id`);
      assert.ok(isValidSpanId(second.span_id), `${spec.name}: should generate fresh 16-hex span_id`);
      assert.equal(second.parent_id, undefined);
    }
  });
});
