import { describe, it } from 'bun:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { Logger } from '../src/core/logger.ts';
import { test as testConfig } from '../src/config/config.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { String as AttrString, Int as AttrInt } from '../src/core/event.ts';
import { getEvent } from '../src/core/context.ts';
import { extractError } from '../src/core/errors.ts';
import { EventView } from '../src/core/event-view.ts';
import { configure, reset } from '../src/loza.ts';
import { lozaFastifyPlugin } from '../src/middleware/fastify.ts';
import { lozaHonoMiddleware } from '../src/middleware/hono.ts';
import { lozaKoaMiddleware } from '../src/middleware/koa.ts';

function simulateFastifyRequest(
  hook: ReturnType<typeof lozaFastifyPlugin>,
  req: any,
  handler: (request: any) => Promise<number>,
): Promise<void> {
  return new Promise((resolve, reject) => {
    let resolveReply!: () => void;
    let rejectReply!: (err: unknown) => void;
    const replyPromise = new Promise<void>((res, rej) => {
      resolveReply = res;
      rejectReply = rej;
    });
    const reply: any = Object.assign(replyPromise, { statusCode: 200 });

    // Fastify invokes callback-based onRequest hooks with `done`, and continues
    // the request lifecycle (including async route handlers) inside `done()`.
    const ret = hook(req, reply, (err?: Error) => {
      if (err) {
        rejectReply(err);
        reject(err);
        return;
      }
      Promise.resolve()
        .then(() => handler(req))
        .then((status) => {
          reply.statusCode = status;
          resolveReply();
        })
        .catch((handlerErr) => {
          rejectReply(handlerErr);
        })
        .finally(() => {
          // Allow reply.then microtasks (finish + emit) to settle.
          setImmediate(resolve);
        });
    });

    // Callback-based Fastify hooks must not return a Promise.
    assert.equal(ret, undefined);
  });
}

describe('async context propagation conformance (JavaScript)', () => {
  it('fastify.ts does not use AsyncLocalStorage.enterWith', () => {
    const src = readFileSync(join(import.meta.dirname, '../src/middleware/fastify.ts'), 'utf8');
    assert.equal(src.includes('.enterWith('), false);
  });

  it('Fastify hook scopes getEvent() across awaited helpers, attaches request.lozaEvent, and restores context', async () => {
    const sink = new MemorySink();
    const logger = new Logger(testConfig('fastify-conformance').withSink(sink));
    const hook = lozaFastifyPlugin({ service: 'fastify-conformance', logger });

    async function enrichInHelper(userId: string, total: number): Promise<void> {
      await new Promise((r) => setTimeout(r, 2));
      const ev = getEvent();
      assert.ok(ev, 'expected active event inside awaited helper');
      logger.enrich(ev, AttrString('user.id', userId), AttrInt('order.total', total));
    }

    assert.equal(getEvent(), undefined);
    const req: any = {
      method: 'POST',
      url: '/orders/42?debug=1',
      routeOptions: { url: '/orders/:id' },
      headers: { 'user-agent': 'conformance-agent' },
      ip: '10.0.0.1',
    };

    await simulateFastifyRequest(hook, req, async (request) => {
      const current = getEvent();
      assert.ok(current, 'expected active event in Fastify route handler');
      assert.equal(request.lozaEvent, current, 'request.lozaEvent must reference the active event');
      await enrichInHelper('u-42', 250);
      return 201;
    });

    assert.equal(getEvent(), undefined, 'context must be restored after request completes');
    assert.equal(sink.getLength(), 1);
    const payload = JSON.parse(sink.getEvents()[0]!);
    assert.equal(payload.user.id, 'u-42');
    assert.equal(payload.attrs.order.total, 250);
    assert.equal(payload.status_code ?? payload.attrs?.status_code, 201);
    assert.equal(payload.outcome, 'success');
  });

  it('Fastify hook maintains zero cross-request bleed across 50 concurrent requests', async () => {
    const sink = new MemorySink();
    const logger = new Logger(testConfig('fastify-concurrent').withSink(sink));
    const hook = lozaFastifyPlugin({ service: 'fastify-concurrent', logger });

    const requests = Array.from({ length: 50 }, (_, idx) => {
      const req: any = {
        method: 'GET',
        url: `/orders/${idx}`,
        routeOptions: { url: '/orders/:id' },
        headers: { 'user-agent': `agent-${idx}` },
        ip: '127.0.0.1',
      };
      return simulateFastifyRequest(hook, req, async (request) => {
        const ev1 = getEvent();
        assert.ok(ev1);
        assert.equal(request.lozaEvent, ev1);
        logger.enrich(ev1, AttrString('user.id', `user-${idx}`));

        // Interleave async hops so concurrent requests overlap across timers.
        await new Promise((r) => setTimeout(r, (idx % 5) + 1));

        const ev2 = getEvent();
        assert.equal(ev2, ev1, 'event must remain identical across awaits');
        logger.enrich(ev2!, AttrString('order.id', `order-${idx}`));
        return 200;
      });
    });

    await Promise.all(requests);
    assert.equal(getEvent(), undefined);
    assert.equal(sink.getLength(), 50);

    const seen = new Set<string>();
    for (const raw of sink.getEvents()) {
      const payload = JSON.parse(raw);
      const idx = String(payload.http.path).split('/').pop();
      assert.equal(payload.user.id, `user-${idx}`);
      assert.equal(payload.attrs.order.id, `order-${idx}`);
      seen.add(payload.user.id);
    }
    assert.equal(seen.size, 50);
  });

  it('Fastify hook handles 5xx outcomes, missing URL fallbacks, and rejected replies', async () => {
    const sink = new MemorySink();
    const logger = new Logger(testConfig('fastify-edges').withSink(sink));
    const hook = lozaFastifyPlugin({ service: 'fastify-edges', logger });

    const req500: any = { method: 'GET', socket: { remoteAddress: '10.0.0.2' } };
    await simulateFastifyRequest(hook, req500, async () => 503);

    const reqReject: any = { method: 'POST', url: '/boom' };
    await simulateFastifyRequest(hook, reqReject, async () => {
      throw new Error('handler boom');
    });

    assert.equal(sink.getLength(), 2);
    const first = JSON.parse(sink.getEvents()[0]!);
    const second = JSON.parse(sink.getEvents()[1]!);
    assert.equal(first.outcome, 'error');
    assert.equal(first.http.remote_ip, '10.0.0.2');
    assert.equal(second.outcome, 'error');
  });

  it('covers Hono/Koa 5xx fallbacks, extractError aliases, and EventView Date cloning', async () => {
    const sink = new MemorySink();
    configure(testConfig('middleware-edges').withSink(sink));
    try {
      const hono = lozaHonoMiddleware();
      await hono(
        {
          req: { method: 'GET', path: '', header: () => '' },
          res: { status: 502 },
        },
        async () => {},
      );

      const koa = lozaKoaMiddleware();
      await koa(
        {
          method: 'GET',
          path: '',
          status: 504,
        },
        async () => {},
      );

      assert.equal(sink.getLength(), 2);
      assert.equal(JSON.parse(sink.getEvents()[0]!).outcome, 'error');
      assert.equal(JSON.parse(sink.getEvents()[1]!).outcome, 'error');
    } finally {
      reset();
    }

    const err = Object.assign(new Error('retry me'), {
      name: '',
      retryable: true,
      cause: 'upstream-reset',
    });
    err.stack = undefined;
    const extracted = extractError(err);
    assert.equal(extracted.type, 'Error');
    assert.equal(extracted.retriable, true);
    assert.equal(extracted.cause, 'upstream-reset');

    const logger = new Logger(testConfig('view-edges').withSink(new MemorySink()));
    const ev = logger.startEvent({ event: 'view.date' });
    ev.attrs.when = new Date('2026-01-02T00:00:00.000Z');
    const view = new EventView(ev);
    assert.ok(view.attrs.when instanceof Date);
    assert.equal(Object.isFrozen(view.attrs.when), true);
  });
});
