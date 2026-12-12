import { describe, it } from 'bun:test';
import assert from 'node:assert/strict';
import Koa from 'koa';
import { once } from 'node:events';
import { lozaHttpMiddleware } from '../src/middleware/http.ts';
import { lozaMiddleware } from '../src/middleware/express.ts';
import { lozaKoaMiddleware } from '../src/middleware/koa.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';
import { lozaHonoMiddleware } from '../src/middleware/hono.ts';
import { lozaNextMiddleware } from '../src/middleware/next.ts';
import { Logger } from '../src/core/logger.ts';
import * as facade from '../src/loza.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';

/** Capture attribute values the middleware enriches onto an event. */
async function captureHonoRemoteIP(ctx: any): Promise<unknown> {
  const captured: Record<string, unknown> = {};
  const originalEnrich = Logger.prototype.enrich;
  Logger.prototype.enrich = function (this: Logger, ...args: any[]) {
    for (const attr of args.slice(1)) {
      if (attr && typeof attr === 'object' && 'key' in attr) captured[attr.key] = attr.value;
    }
    return originalEnrich.apply(this, args as any);
  };
  try {
    await lozaHonoMiddleware({ service: 'hono' })(ctx, async () => {});
  } finally {
    Logger.prototype.enrich = originalEnrich;
  }
  return captured['http.remote_ip'];
}

type HttpResponse = {
  statusCode: number;
  end: (...args: unknown[]) => unknown;
  on: (name: string, handler: (err: Error) => void) => void;
};

describe('framework middleware', () => {
  it('records HTTP middleware success and error responses', async () => {
    let errorHandler: ((err: Error) => void) | undefined;
    const errorResponse: HttpResponse = {
      statusCode: 200,
      end() {
        return 'ignored';
      },
      on(name, handler) {
        if (name === 'error') errorHandler = handler;
      },
    };
    const req = { method: 'GET', url: '/health', headers: {}, socket: {} };
    let nextCalls = 0;
    const middleware = lozaHttpMiddleware({ service: 'edge' });
    middleware(req, errorResponse, () => {
      nextCalls++;
    });
    assert.equal(nextCalls, 1);
    assert.ok(errorHandler);
    errorHandler(new Error('socket failed'));
    await Promise.resolve();

    let ended = false;
    const successResponse: HttpResponse = {
      statusCode: 200,
      end() {
        ended = true;
        return 'ended';
      },
      on() {},
    };
    lozaHttpMiddleware({ service: 'edge' })(req, successResponse, () => {});
    assert.equal(successResponse.end('body'), 'ended');
    assert.equal(ended, true);

    const res500: HttpResponse = {
      statusCode: 500,
      end() {},
      on() {},
    };
    lozaHttpMiddleware()(req, res500, () => {});
    res500.end();
  });

  it('emits and rethrows when downstream middleware throws synchronously', () => {
    const captured: any[] = [];
    let emitCount = 0;
    const originalStart = Logger.prototype.startHTTPEvent;
    const originalEmit = Logger.prototype.emit;
    (Logger.prototype as any).startHTTPEvent = function (...args: any[]) {
      const ev = originalStart.apply(this, args as any);
      captured.push(ev);
      return ev;
    };
    (Logger.prototype as any).emit = function (...args: any[]) {
      emitCount++;
      return originalEmit.apply(this, args as any);
    };
    try {
      const boom = new Error('sync middleware failure');
      const req = { method: 'GET', url: '/boom', headers: {}, socket: {} };
      const res: HttpResponse = { statusCode: 200, end() {}, on() {} };

      assert.throws(
        () =>
          lozaHttpMiddleware({ service: 'edge' })(req, res, () => {
            throw boom;
          }),
        /sync middleware failure/,
      );

      assert.equal(captured.length, 1);
      assert.equal(emitCount, 1, 'event must be emitted when next() throws synchronously');
      assert.equal(captured[0].getEventState(), 'emitted');
      assert.ok(captured[0].error, 'event must record the thrown error');

      // Frameworks (e.g. Express) call res.end after handling the rethrown error;
      // that later completion must not finish/emit the already-emitted event.
      assert.doesNotThrow(() => (res.end as (...args: unknown[]) => unknown)());
      assert.equal(emitCount, 1, 'res.end must not emit the event a second time');
    } finally {
      (Logger.prototype as any).startHTTPEvent = originalStart;
      (Logger.prototype as any).emit = originalEmit;
    }
  });

  it('finishes HTTP events exactly once when error and end both fire', () => {
    const middlewares: Array<[string, (opts: { service?: string }) => (req: any, res: any, next: any) => void]> = [
      ['http', lozaHttpMiddleware],
      ['express', lozaMiddleware],
    ];
    const req = { method: 'GET', url: '/abort', headers: {}, socket: {} };

    for (const [name, create] of middlewares) {
      // Client abort emits 'error' after the response has ended.
      {
        let errorHandler: ((err: Error) => void) | undefined;
        const res: HttpResponse = {
          statusCode: 200,
          end() {},
          on(evt, handler) {
            if (evt === 'error') errorHandler = handler;
          },
        };
        create({ service: 'regression' })(req, res, () => {});
        res.end();
        assert.doesNotThrow(() => errorHandler?.(new Error('abort')), `${name}: end then error must not throw`);
      }

      // Client abort emits 'error' before res.end() runs.
      {
        let errorHandler: ((err: Error) => void) | undefined;
        const res: HttpResponse = {
          statusCode: 200,
          end() {},
          on(evt, handler) {
            if (evt === 'error') errorHandler = handler;
          },
        };
        create({ service: 'regression' })(req, res, () => {});
        assert.doesNotThrow(() => errorHandler?.(new Error('abort')), `${name}: error handler must not throw`);
        assert.doesNotThrow(() => res.end(), `${name}: end after error must not throw`);
      }
    }
  });

  it('records Express routes from extractor, route path, and request path', () => {
    const responses: number[] = [];
    const makeRes = (statusCode: number): HttpResponse => ({
      statusCode,
      end() {
        responses.push(statusCode);
      },
      on() {},
    });
    let nextCalls = 0;
    const extractor = lozaMiddleware({ service: 'api', routeExtractor: () => '/custom' });
    const first = makeRes(200);
    extractor(
      { method: 'POST', path: '/ignored', route: { path: '/route' }, headers: { 'user-agent': 'ua' }, ip: '1.2.3.4' },
      first,
      () => {
        nextCalls++;
      },
    );
    first.end();
    const routeResponse = makeRes(404);
    lozaMiddleware()({ method: 'GET', path: '/path', route: { path: '' } }, routeResponse, () => {
      nextCalls++;
    });
    routeResponse.end();
    const fallbackResponse = makeRes(500);
    lozaMiddleware()({ method: 'GET', path: '/path', headers: {}, socket: {} }, fallbackResponse, () => {
      nextCalls++;
    });
    fallbackResponse.end();
    assert.equal(nextCalls, 3);
    assert.deepEqual(responses, [200, 404, 500]);
  });

  it('ends the Express response even when an error already finished the event', async () => {
    let errorHandler: ((err: Error) => void) | undefined;
    let ended = false;
    const res: HttpResponse = {
      statusCode: 200,
      end() {
        ended = true;
        return 'ended';
      },
      on(name, handler) {
        if (name === 'error') errorHandler = handler;
      },
    };
    const req = { method: 'GET', path: '/broken', headers: {}, socket: {} };
    lozaMiddleware({ service: 'api' })(req, res, () => {});
    assert.ok(errorHandler);

    // A socket error finishes/emits the event before the response is ended.
    errorHandler!(new Error('socket failed'));
    await Promise.resolve();

    // The override must still end the response instead of throwing a
    // double-finish error from loza.finish.
    assert.equal(res.end('body'), 'ended');
    assert.equal(ended, true);

    // A repeated end must not re-finish the event or swallow the real end.
    assert.equal(res.end(), 'ended');
  });

  it('finishes Koa events and rethrows route errors', async () => {
    let successRan = false;
    await lozaKoaMiddleware({ service: 'koa' })(
      { method: 'GET', path: '/ok', route: { path: '/ok' }, headers: {}, socket: {}, status: 201 },
      async () => {
        successRan = true;
      },
    );
    assert.equal(successRan, true);

    const original = new Error('boom');
    await assert.rejects(
      () =>
        lozaKoaMiddleware()({ method: 'GET', path: '/bad', headers: {}, socket: {}, status: 500 }, async () => {
          throw original;
        }),
      (error) => error === original,
    );
  });

  it('preserves the Koa route error through the real dispatcher if telemetry emit fails', async () => {
    const app = new Koa();
    const original = new Error('finite application error');
    let receivedError: unknown;
    app.use(async (ctx, next) => {
      try {
        await next();
      } catch (error) {
        receivedError = error;
        ctx.status = 503;
        ctx.body = 'handled application error';
      }
    });
    app.use(lozaKoaMiddleware({ service: 'koa-error' }));
    app.use(async () => {
      throw original;
    });

    const originalFinishError = Logger.prototype.finishError;
    const originalEmit = Logger.prototype.emit;
    let finishErrorCalls = 0;
    let emitCalls = 0;
    Logger.prototype.finishError = function (this: Logger, ...args: Parameters<Logger['finishError']>) {
      finishErrorCalls += 1;
      return originalFinishError.apply(this, args);
    };
    Logger.prototype.emit = async function (this: Logger, _ctx: Parameters<Logger['emit']>[0]) {
      emitCalls += 1;
      throw new Error('telemetry delivery failed');
    };

    const server = app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    try {
      const address = server.address();
      assert.ok(address && typeof address !== 'string');
      const response = await fetch(`http://127.0.0.1:${address.port}/finite`);
      assert.equal(response.status, 503);
      assert.equal(await response.text(), 'handled application error');
    } finally {
      Logger.prototype.finishError = originalFinishError;
      Logger.prototype.emit = originalEmit;
      const closed = once(server, 'close');
      server.closeAllConnections?.();
      server.close();
      await closed;
    }

    assert.equal(receivedError, original);
    assert.equal(finishErrorCalls, 1);
    assert.equal(emitCalls, 1);
  });

  it('uses the configured global sink for Koa and Hono requests', async () => {
    const originalConfig = facade.defaultLogger().getConfig();
    try {
      const koaSink = new MemorySink();
      facade.configure(testConfig('configured-app').withSink(koaSink));
      let koaNextRan = false;
      await lozaKoaMiddleware({ service: 'koa-configured' })(
        {
          method: 'GET',
          path: '/finite',
          route: { path: '/finite' },
          headers: {},
          socket: {},
          status: 200,
        },
        async () => {
          koaNextRan = true;
        },
      );
      assert.equal(koaNextRan, true);
      assert.equal(koaSink.getLength(), 1);
      const koaPayload = JSON.parse(koaSink.getEvents()[0]!);
      assert.equal(koaPayload.service, 'koa-configured');

      const honoSink = new MemorySink();
      facade.configure(testConfig('configured-app').withSink(honoSink));
      let honoNextRan = false;
      await lozaHonoMiddleware({ service: 'hono-configured' })(
        {
          req: {
            method: 'GET',
            path: '/finite',
            routePath: '/finite',
            header: () => '',
          },
          res: { status: 200 },
        },
        async () => {
          honoNextRan = true;
        },
      );
      assert.equal(honoNextRan, true);
      assert.equal(honoSink.getLength(), 1);
      const honoPayload = JSON.parse(honoSink.getEvents()[0]!);
      assert.equal(honoPayload.service, 'hono-configured');
    } finally {
      facade.configure(originalConfig);
    }
  });

  it('finishes Fastify reply promises on fulfillment and rejection', async () => {
    const success = lozaFastifyPlugin({ service: 'fastify' });
    let fulfilled = false;
    const reply = Object.assign(
      Promise.resolve().then(() => {
        fulfilled = true;
      }),
      { statusCode: 200 },
    );
    await success(
      { method: 'GET', url: '/ok', routeOptions: { url: '/users/:id' }, headers: {}, socket: {}, ip: '' },
      reply,
    );
    assert.equal(fulfilled, true);

    const failure = lozaFastifyPlugin();
    const failedReply = Object.assign(Promise.reject(new Error('failed')), { statusCode: 503 });
    failedReply.catch(() => {});
    await failure({ method: 'POST', url: '/bad', headers: {}, socket: {}, ip: '127.0.0.1' }, failedReply);
  });

  it('Fastify middleware strips query strings from path, route, and event', async () => {
    const original = Logger.prototype.startHTTPEvent;
    const captured: any[] = [];
    (Logger.prototype as any).startHTTPEvent = function (params: any) {
      captured.push(params);
      return original.call(this, params);
    };
    try {
      const plugin = lozaFastifyPlugin({ service: 'fastify' });
      const makeReply = () => Object.assign(Promise.resolve(), { statusCode: 200 });

      // Fastify exposes a stable route pattern: the query string still must not leak.
      await plugin(
        {
          method: 'GET',
          url: '/login?token=super-secret&user=alice',
          routeOptions: { url: '/login' },
          headers: {},
          ip: '1.2.3.4',
        },
        makeReply(),
      );
      // With no route pattern, the fallback route must be the query-stripped pathname.
      await plugin({ method: 'POST', url: '/search?q=private-value', headers: {}, ip: '1.2.3.4' }, makeReply());

      assert.equal(captured.length, 2);
      assert.equal(captured[0].path, '/login');
      assert.equal(captured[0].route, '/login');
      assert.equal(captured[0].event, 'GET /login');
      assert.equal(captured[1].path, '/search');
      assert.equal(captured[1].route, '/search');
      assert.equal(captured[1].event, 'POST /search');

      for (const params of captured) {
        assert.ok(!String(params.path).includes('?'));
        assert.ok(!String(params.route).includes('?'));
        assert.ok(!String(params.event).includes('?'));
        assert.ok(!JSON.stringify(params).includes('super-secret'));
        assert.ok(!JSON.stringify(params).includes('private-value'));
      }
    } finally {
      (Logger.prototype as any).startHTTPEvent = original;
    }
  });

  it('finishes Hono events on success and thrown errors', async () => {
    const successContext = {
      req: {
        method: 'GET',
        path: '/ok',
        routePath: '/route',
        header(name: string) {
          return name === 'user-agent' ? 'ua' : '10.0.0.1';
        },
      },
      res: { status: 200 },
    };
    let called = false;
    await lozaHonoMiddleware({ service: 'hono' })(successContext, async () => {
      called = true;
    });
    assert.equal(called, true);
    await lozaHonoMiddleware()(
      { req: { method: 'POST', path: '/bad', header: () => '' }, res: { status: 500 } },
      async () => {
        throw new Error('bad');
      },
    );
  });

  it('does not trust a client-controlled x-forwarded-for for the Hono remote IP', async () => {
    const spoofed = '203.0.113.66';
    const trustedIP = '198.51.100.10';
    const ctx = {
      req: {
        method: 'GET',
        path: '/me',
        routePath: '/me',
        ip: trustedIP, // framework-resolved remote address (trusted)
        header(name: string) {
          if (name === 'x-forwarded-for') return spoofed;
          if (name === 'user-agent') return 'curl/8';
          return undefined;
        },
      },
      res: { status: 200 },
    };
    assert.equal(await captureHonoRemoteIP(ctx), trustedIP);

    // Without a framework-resolved IP we must not fall back to the spoofable
    // header — an empty value is safer than trusting attacker input.
    const noResolvedIP = {
      req: { method: 'GET', path: '/me', header: (name: string) => (name === 'x-forwarded-for' ? spoofed : undefined) },
      res: { status: 200 },
    };
    assert.equal(await captureHonoRemoteIP(noResolvedIP), '');
  });

  it('returns Next responses and rethrows failures', async () => {
    const middleware = lozaNextMiddleware({ service: 'next' });
    const request = {
      method: '',
      url: '/fallback',
      headers: { get: (name: string) => (name === 'user-agent' ? 'ua' : '') },
    };
    const response = { status: 200 };
    assert.equal(await middleware(request, async () => response), response);
    const nextRequest = {
      method: 'POST',
      nextUrl: { pathname: '/users' },
      headers: { get: () => '10.0.0.2' },
    };
    await assert.rejects(
      () =>
        middleware(nextRequest, async () => {
          throw new Error('request failed');
        }),
      /request failed/,
    );
  });

  it('does not record a spoofed X-Forwarded-For chain verbatim as http.remote_ip', async () => {
    // Capture the event the middleware enriches so we can assert on the actual
    // attribute value (the middleware owns its Logger and exposes no sink).
    const original = Logger.prototype.startHTTPEvent;
    let captured: any;
    Logger.prototype.startHTTPEvent = function (params: any) {
      captured = original.call(this, params);
      return captured;
    };

    const makeRequest = (xff: string) => ({
      method: 'GET',
      url: '/inspect',
      headers: {
        get: (name: string) => (name === 'user-agent' ? 'ua' : name === 'x-forwarded-for' ? xff : ''),
      },
    });

    try {
      const middleware = lozaNextMiddleware({ service: 'next' });

      // A client prepends a fake address; the trusted proxy appends the real
      // client. The raw chain must never be recorded, and the client-controlled
      // leftmost value must not win over the appended hop.
      await middleware(makeRequest('203.0.113.10, 198.51.100.20'), async () => ({ status: 200 }));
      assert.equal(captured.get('http.remote_ip'), '198.51.100.20');
      assert.equal(captured.get('http.user_agent'), 'ua');

      // Multiple prepended spoofed entries are still ignored.
      await middleware(makeRequest('203.0.113.10, 9.9.9.9, 198.51.100.20'), async () => ({ status: 200 }));
      assert.equal(captured.get('http.remote_ip'), '198.51.100.20');

      // Invalid rightmost entries are skipped in favour of the last valid IP.
      await middleware(makeRequest('203.0.113.10, not-an-ip'), async () => ({ status: 200 }));
      assert.equal(captured.get('http.remote_ip'), '203.0.113.10');

      // IPv6 hops are supported and trimmed.
      await middleware(makeRequest(' 203.0.113.10 , 2001:db8::1 '), async () => ({ status: 200 }));
      assert.equal(captured.get('http.remote_ip'), '2001:db8::1');

      // A header containing no valid IP never becomes a remote IP.
      await middleware(makeRequest('attacker-controlled-key'), async () => ({ status: 200 }));
      assert.equal(captured.get('http.remote_ip'), '');
    } finally {
      Logger.prototype.startHTTPEvent = original;
    }
  });
  it('validates forwarded IP edge cases and Next route fallbacks', async () => {
    const originalStart = Logger.prototype.startHTTPEvent;
    const originalFinish = Logger.prototype.finish;
    let capturedParams: { event?: string; path?: string; route?: string } | undefined;
    let captured: { get(key: string): unknown } | undefined;
    let outcome: string | undefined;
    Logger.prototype.startHTTPEvent = function (params) {
      capturedParams = params;
      captured = originalStart.call(this, params);
      return captured;
    };
    Logger.prototype.finish = function (ctx, result, ...attrs) {
      outcome = result;
      return originalFinish.call(this, ctx, result, ...attrs);
    };

    try {
      const middleware = lozaNextMiddleware();
      const run = async (xff: string, status = 200) => {
        const response = { status };
        await middleware(
          {
            method: '',
            nextUrl: { pathname: '' },
            url: '',
            headers: { get: (name: string) => (name === 'x-forwarded-for' ? xff : null) },
          },
          async () => response,
        );
        const event = captured;
        assert.ok(event);
        return event.get('http.remote_ip');
      };
      const trustedIP = '203.0.113.10';

      for (const invalidIP of [
        '192.0.2.not-an-octet',
        '192.0.2.256',
        'fe80::1%eth0',
        '1::2::3',
        '::ffff:192.0.2.256',
        '2001:db8::12345',
        '1:2:3:4:5:6:7::8',
      ]) {
        assert.equal(await run(`${trustedIP}, ${invalidIP}`), trustedIP, invalidIP);
      }

      assert.equal(await run('::'), '::');
      assert.equal(await run('::ffff:192.0.2.1'), '::ffff:192.0.2.1');
      assert.equal(await run('2001:db8:0:0:0:0:0:1'), '2001:db8:0:0:0:0:0:1');
      await run('', 503);

      const params = capturedParams;
      assert.ok(params);
      assert.equal(params.event, 'GET ');
      assert.equal(params.path, '');
      assert.equal(params.route, '');
      assert.equal(outcome, 'error');
    } finally {
      Logger.prototype.startHTTPEvent = originalStart;
      Logger.prototype.finish = originalFinish;
    }
  });
});
