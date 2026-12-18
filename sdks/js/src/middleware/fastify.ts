import { Logger } from '../core/logger.ts';
import { String as AttrString, Int as AttrInt } from '../core/event.ts';
import { runWithEvent } from '../core/context.ts';

export interface FastifyPluginOptions {
  service?: string;
  logger?: Logger;
}

export function lozaFastifyPlugin(opts: FastifyPluginOptions = {}) {
  const loza = opts.logger ?? new Logger({ service: opts.service });

  // Callback-based Fastify `onRequest` hook (non-async) so Fastify executes
  // the rest of the request lifecycle inside `done()`. Scoping `done()` with
  // `runWithEvent` propagates the active event to route handlers and awaited
  // helpers without ever calling `AsyncLocalStorage.enterWith`.
  return function lozaFastifyOnRequest(
    request: any,
    reply: any,
    done?: (err?: Error) => void,
  ): void {
    const startedAt = Date.now();
    // Fastify's request.url includes the query string. Strip it before recording
    // so secrets/PII in query params never land in telemetry attributes.
    const path = request.url?.split('?')[0] || '';
    // Prefer Fastify's stable route pattern (e.g. /users/:id) over the raw URL;
    // when it is unavailable, fall back to the query-stripped pathname.
    const route = request.routeOptions?.url || path;

    const ev = loza.startHTTPEvent({
      event: `${request.method} ${route}`,
      kind: 'http',
      method: request.method,
      path,
      route,
      service: opts.service,
    });

    if (request && typeof request === 'object') {
      request.lozaEvent = ev;
    }

    loza.enrich(ev,
      AttrString('http.user_agent', request.headers?.['user-agent'] || ''),
      AttrString('http.remote_ip', request.ip || request.socket?.remoteAddress || ''),
    );

    let settled = false;
    const settle = (finalize: () => void): void => {
      if (settled) return;
      settled = true;
      try {
        finalize();
      } catch {
        // Telemetry finalization must never alter HTTP status or mask errors.
      } finally {
        loza.emit(ev).catch(() => {});
      }
    };

    reply?.then?.(
      () => {
        const durationMs = Date.now() - startedAt;
        const outcome = reply.statusCode >= 500 ? 'error' : 'success';
        settle(() => {
          loza.finish(ev, outcome,
            AttrInt('http.status_code', reply.statusCode),
            AttrInt('http.duration_ms', durationMs),
          );
        });
      },
      (err: any) => {
        settle(() => {
          loza.finishError(ev, err);
        });
      },
    );

    if (typeof done === 'function') {
      runWithEvent(ev, () => done());
    }
  };
}
