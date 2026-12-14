import type { Logger } from '../core/logger.ts';
import { defaultLogger } from '../loza.ts';
import { String as AttrString, Int as AttrInt } from '../core/event.ts';
import { runWithEvent } from '../core/context.ts';
import { extractTraceContext } from '../core/trace-context.ts';

export interface KoaMiddlewareOptions {
  service?: string;
  logger?: Logger;
}

export function lozaKoaMiddleware(opts: KoaMiddlewareOptions = {}) {
  const loza = opts.logger ?? defaultLogger();

  return async (ctx: any, next: any) => {
    const startedAt = Date.now();
    const route = ctx.route?.path || ctx.path || '';
    const traceCtx = extractTraceContext(ctx.headers);

    const ev = loza.startHTTPEvent({
      event: `${ctx.method} ${route}`,
      kind: 'http',
      method: ctx.method,
      path: ctx.path,
      route,
      service: opts.service,
      requestId: traceCtx.requestId || undefined,
      traceId: traceCtx.traceId,
      spanId: traceCtx.spanId,
      parentId: traceCtx.parentId || undefined,
      traceFlags: traceCtx.traceFlags,
      traceState: traceCtx.traceState || undefined,
    });

    loza.enrich(ev,
      AttrString('http.user_agent', ctx.headers?.['user-agent'] || ''),
      AttrString('http.remote_ip', ctx.ip || ctx.socket?.remoteAddress || ''),
    );

    let routeFailed = false;
    let routeError: unknown;
    try {
      // Scope downstream handling with run(); context is restored afterwards.
      await runWithEvent(ev, () => next());
      const durationMs = Date.now() - startedAt;
      const outcome = ctx.status >= 500 ? 'error' : 'success';
      loza.finish(ev, outcome,
        AttrInt('status_code', ctx.status),
        AttrInt('duration_ms', durationMs),
      );
    } catch (err: unknown) {
      routeFailed = true;
      routeError = err;
      const durationMs = Date.now() - startedAt;
      try {
        loza.finishError(ev, err,
          AttrInt('status_code', ctx.status || 500),
          AttrInt('duration_ms', durationMs),
        );
      } catch {
        // A telemetry finalization failure must not replace the route error.
      }
    }
    try {
      await loza.emit(ev);
    } catch {
      // A telemetry delivery failure must not replace the route error.
    }
    if (routeFailed) throw routeError;
  };
}
