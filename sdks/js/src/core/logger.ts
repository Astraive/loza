import {
  Event, EventStateEmitting, EventStateEmitted,
  EventStateDeliveryFailed, EventStateFailedValidation,
  Float64, Int64,
  String as StringAttr,
} from './event.ts';
import { DeliveryError, EventClosedError, LozaError } from './errors.ts';
import type { Attr, Params } from './event.ts';
import { collectorRouteURL, defaultConfig, fromEnv, withOptions, dev, production, test, validateConfig, ConfigBuilder, mapLegacyDuplicatePolicy } from '../config/config.ts';
import type { Config, ConfigOptions } from '../config/config.ts';
import type { Sink } from '../sinks/sink.ts';
import { HTTPBatchSink } from '../sinks/standard-sinks.ts';
import type { StatsHandler } from '../sinks/standard-sinks.ts';
import { encodeJSON } from '../jsonenc/encoder.ts';
import { getEvent, runWithEvent } from './context.ts';
import {
  extractHeaders,
  generateSpanId,
  isSampledTraceFlags,
  isValidTraceFlags,
} from './trace-context.ts';
import { LevelDebug, LevelInfo, LevelNotice, LevelWarn, LevelError, LevelFatal, parseLevel } from './level.ts';
import type { Level } from './level.ts';
import { sanitizeEvent } from './sanitize.ts';
import { defaultRedactor, isAutoDefaultRedactor } from '../redaction/redactor.ts';
import { EventView } from './event-view.ts';
import { EventValidationError } from './errors.ts';
import { CANONICAL_FIELDS } from '../generated/spec-contract.ts';
import type { ProcessHandle, GroupHandle, TimerHandle } from './timing.ts';

/** Resolve the effective sink: explicit sink > HTTPBatchSink from collectorUrl > null. */
function resolveSink(cfg: Config): Sink | null {
  if (cfg.sink) return cfg.sink;
  if (cfg.collectorUrl) {
    return new HTTPBatchSink({
      endpoint: collectorRouteURL(cfg.collectorUrl, cfg.collectorName, '/events'),
      apiKey: cfg.apiKey,
      username: cfg.username,
      password: cfg.password,
      service: cfg.service,
      batchSize: cfg.batchSize,
      flushIntervalMs: cfg.flushIntervalMs,
      maxQueueSize: cfg.async.queueSize,
      overflowPolicy: cfg.async.overflowPolicy,
      retries: cfg.maxRetries,
      baseDelay: 100,
      maxDelay: cfg.maxBackoffMs,
      timeout: cfg.timeoutMs,
      enableCompression: cfg.enableCompression,
      statsHandler: cfg.statsHandler as StatsHandler | undefined,
    });
  }
  return null;
}

/** Resolve the effective config, activating defaultRedactor when security policy requires it. */
function resolveConfig(cfg?: Partial<Config>): Config {
  const base = defaultConfig();
  const merged: Config = {
    ...base,
    ...cfg,
    async: { ...base.async, ...cfg?.async },
    security: { ...base.security, ...cfg?.security },
  };
  if (merged.security.redactByDefault && !merged.security.allowPII) {
    if (merged.redactor === null) {
      merged.redactor = defaultRedactor();
    }
  } else if (isAutoDefaultRedactor(merged.redactor)) {
    merged.redactor = null;
  }
  if (cfg && !(cfg instanceof ConfigBuilder) && cfg.strictMode === undefined) {
    if (cfg.duplicatePolicy !== undefined) {
      const mapped = mapLegacyDuplicatePolicy(cfg.duplicatePolicy);
      merged.strictMode = mapped;
      console.warn(`[loza] deprecation warning: duplicatePolicy="${cfg.duplicatePolicy}" is deprecated; mapped to strictMode="${mapped}". Use strictMode instead.`);
    } else if (cfg.strict === true) {
      merged.strictMode = 'enforce';
      console.warn('[loza] deprecation warning: strict=true is deprecated; mapped to strictMode="enforce". Use strictMode instead.');
    }
  }
  return validateConfig(merged);
}

/** The core LOZA logger. */
export class Logger {
  private cfg: Config;
  private _resolvedSink: Sink | null;
  private _closed = false;
  private _shutdownPromise: Promise<void> | null = null;

  constructor(cfg?: Partial<Config>) {
    this.cfg = resolveConfig(cfg);
    this._resolvedSink = resolveSink(this.cfg);
  }

  /** Create a child logger with modified config. */
  child(opts: ConfigOptions): Logger {
    return new Logger(withOptions(this.cfg, opts));
  }

  /** Create an immutable child logger that preserves config and emits loza.alias. */
  alias(name: string): Logger {
    return this.child({ alias: name });
  }

  /** Get the current config. */
  getConfig(): Config { return { ...this.cfg }; }

  // --- Event lifecycle ---

  /**
   * Create a new event. The event is returned, not installed into async
   * context: use `runWithEvent` (or `runEvent`) to scope it to a unit of work.
   * This avoids the cross-request context bleed caused by `enterWith`.
   */
  startEvent(params: Params): Event {
    const ev = new Event(params, this.cfg.service, this.cfg.environment);
    if (!ev.service && this.cfg.service) ev.service = this.cfg.service;
    if (!ev.version && this.cfg.version) ev.version = this.cfg.version;
    if (!ev.environment && this.cfg.environment) ev.environment = this.cfg.environment;
    if (this.cfg.alias) ev.set('loza.alias', this.cfg.alias);

    // Custom attrs are applied by the Event constructor via applyAttr,
    // which tracks sensitive/hash/drop keys. See event.ts:500-504.

    return ev;
  }

  /** Enrich the current event with attributes. */
  enrich(ctx: Event, ...attrs: Attr[]): void {
    ctx.enrich(...attrs);
  }

  /** Alias for enrich — the v1-preferred name. */
  append(ctx: Event, ...attrs: Attr[]): void {
    ctx.enrich(...attrs);
  }

  /** Set a single attr by key on the event. */
  set(ctx: Event, key: string, value: any): void {
    ctx.set(key, value);
  }

  /** Merge a plain object's entries into the event's attrs. */
  merge(ctx: Event, obj: Record<string, any>): void {
    ctx.merge(obj);
  }

  /** Remove an attr by key from the event. */
  delete(ctx: Event, key: string): void {
    ctx.delete(key);
  }

  /** Return the value for a key from the event's attrs. */
  get(ctx: Event, key: string): any {
    return ctx.get(key);
  }

  /** Return all attrs whose key starts with prefix., with prefix stripped. */
  getGroup(ctx: Event, prefix: string): Record<string, any> {
    return ctx.getGroup(prefix);
  }

  /** Record a checkpoint on the current event. */
  checkpoint(ctx: Event, name: string, attrs?: Record<string, any>): void {
    ctx.checkpoint(name, attrs);
  }

  /** Start a named process step and return a handle. */
  process(ctx: Event, name: string, ...attrs: Attr[]): ProcessHandle {
    return ctx.startProcess(name, ...attrs);
  }
  startProcess(ctx: Event, name: string, ...attrs: Attr[]): ProcessHandle {
    return this.process(ctx, name, ...attrs);
  }
  finishProcess(handle: ProcessHandle, ...attrs: Attr[]): void {
    handle.finish(...attrs);
  }
  finishProcessError(handle: ProcessHandle, err: unknown, ...attrs: Attr[]): void {
    handle.finishError(err, ...attrs);
  }

  /** Start a named group and return a handle. */
  group(ctx: Event, name: string, ...attrs: Attr[]): GroupHandle {
    return ctx.startGroup(name, ...attrs);
  }
  startGroup(ctx: Event, name: string, ...attrs: Attr[]): GroupHandle {
    return this.group(ctx, name, ...attrs);
  }
  finishGroup(handle: GroupHandle, ...attrs: Attr[]): void {
    handle.finish(...attrs);
  }
  finishGroupError(handle: GroupHandle, err: unknown, ...attrs: Attr[]): void {
    handle.finishError(err, ...attrs);
  }

  /** Start a named timer and return a handle. */
  timer(ctx: Event, name: string, ...attrs: Attr[]): TimerHandle {
    return ctx.startTimer(name, ...attrs);
  }
  startTimer(ctx: Event, name: string, ...attrs: Attr[]): TimerHandle {
    return this.timer(ctx, name, ...attrs);
  }
  stopTimer(handle: TimerHandle, ...attrs: Attr[]): void {
    handle.stop(...attrs);
  }

  /** Finish the event with an outcome. */
  finish(ctx: Event, outcome: string, ...attrs: Attr[]): void {
    ctx.finish(outcome, ...attrs);
  }

  /** Finish the event with an error. */
  finishError(ctx: Event, err: unknown, ...attrs: Attr[]): void {
    ctx.finishError(err, ...attrs);
  }

  /** Emit the event — sanitize, encode, apply redactor, deliver to sink. */
  async emit(ctx: Event): Promise<string | null> {
    if (ctx.state === EventStateEmitting || ctx.state === EventStateEmitted) return null; // idempotent
    if (
      ctx.state === EventStateDeliveryFailed ||
      ctx.state === EventStateFailedValidation
    ) {
      throw new EventClosedError();
    }
    if (this._closed) {
      ctx.markDeliveryFailed();
      throw new LozaError('logger has been shut down');
    }

    // Apply W3C sampled bit when a valid parent traceparent flag is present;
    // otherwise evaluate the configured SDK sampler inside try/catch BEFORE
    // locking the event in `emitting`, transitioning to a terminal failed state
    // if the sampler throws.
    let sampled: boolean;
    try {
      if (ctx.traceFlags && isValidTraceFlags(ctx.traceFlags)) {
        sampled = isSampledTraceFlags(ctx.traceFlags);
      } else {
        sampled = !this.cfg.sampler || this.cfg.sampler(ctx);
        ctx.traceFlags = sampled ? '01' : '00';
      }
    } catch (err) {
      ctx.markFailedValidation();
      (this.cfg.statsHandler as { onError?: (err: unknown) => void } | undefined)?.onError?.(err);
      throw err;
    }

    if (!ctx.markEmitted()) return null;

    if (!sampled) {
      (this.cfg.statsHandler as { onDrop?: (reason: string) => void } | undefined)?.onDrop?.('sampled');
      ctx.markEmittedDone();
      return null;
    }

    // Sanitize -> encode -> redact -> serialize. `markEmitted()` has already set
    // `_emitted`, so any failure here must transition the event to a terminal
    // failed state; otherwise it stays stuck in `emitting` and later emit()
    // calls short-circuit at the idempotency guard above.
    let encoded: string;
    try {
      // Sanitize: clone + apply sensitive/hash/drop + security limits
      const sanitized = sanitizeEvent(ctx, this.cfg.security);

      // Enforce canonical-precedence and strictMode collision policy
      const strictMode = this.cfg.strictMode ?? 'warn';
      for (const key of Object.keys(sanitized.attrs)) {
        if (!CANONICAL_FIELDS.has(key)) continue;
        if (strictMode === 'enforce') {
          throw new EventValidationError(`duplicate field: ${key}`);
        }
        if (strictMode === 'warn') {
          console.warn(`[loza] warning: custom attribute "${key}" collides with canonical field; keeping canonical value and dropping custom attribute`);
        }
        delete sanitized.attrs[key];
      }

      // Create immutable view for schema encoding
      const view = new EventView(sanitized);

      // Encode via schema
      let payload = this.cfg.schema.encode(view);

      // Apply redactor
      if (this.cfg.redactor) {
        payload = this.cfg.redactor(payload);
      }

      // Serialize
      encoded = encodeJSON(payload);

      // Enforce maxEventBytes
      const maxEventBytes = this.cfg.security.maxEventBytes;
      if (maxEventBytes > 0) {
        const byteLen = new TextEncoder().encode(encoded).byteLength;
        if (byteLen > maxEventBytes) {
          if (this.cfg.security.dropOversizedEvents) {
            (this.cfg.statsHandler as { onDrop?: (reason: string) => void } | undefined)?.onDrop?.('oversized_event');
            ctx.markEmittedDone();
            return null;
          }
          throw new Error(`event exceeds max_event_bytes (${byteLen} > ${maxEventBytes})`);
        }
      }
    } catch (err) {
      ctx.markFailedValidation();
      const handler = this.cfg.statsHandler as StatsHandler | undefined;
      if (handler?.onError) {
        try {
          handler.onError(err);
        } catch {
          // Never let statsHandler errors mask the original validation error
        }
      }
      throw err;
    }

    // Deliver to sink
    const sink = this._resolvedSink;
    if (sink) {
      try {
        await sink.write(encoded);
      } catch (err) {
        ctx.markDeliveryFailed();
        const stats = this.cfg.statsHandler as
          | { onDeliveryFailed?: (event: Event, err: unknown) => void; onError?: (err: unknown) => void }
          | undefined;
        stats?.onError?.(err);
        stats?.onDeliveryFailed?.(ctx, err);
        const detail = err instanceof Error ? err.message : String(err);
        throw new DeliveryError(`sink write failed: ${detail}`, { cause: err });
      }
    }

    ctx.markEmittedDone();
    return encoded;
  }

  /** Start, run fn, finish, and emit in one call. */
  async runEvent(params: Params, fn: (ctx: Event) => void | Promise<void>, finishAttrs: Attr[] = []): Promise<string | null> {
    const ctx = this.startEvent(params);
    try {
      // Scope the event to the callback with run(); the context is restored
      // automatically once the work (and its async children) completes.
      await runWithEvent(ctx, () => fn(ctx));
      if (!ctx.getEventState().startsWith('finished')) {
        ctx.finish('success', ...finishAttrs);
      }
    } catch (err) {
      if (!ctx.getEventState().startsWith('finished')) {
        ctx.finishError(err, ...finishAttrs);
      }
      try {
        await this.emit(ctx);
      } catch {
        // Preserve and re-throw the original user callback exception.
      }
      throw err;
    }
    return this.emit(ctx);
  }

  /** Run fn with existing event, auto finish/emit. */
  async run(ctx: Event, fn: (ctx: Event) => void | Promise<void>, finishAttrs: Attr[] = []): Promise<string | null> {
    try {
      // Scope the event to the callback so downstream work sees it in context.
      await runWithEvent(ctx, () => fn(ctx));
      if (!ctx.getEventState().startsWith('finished')) {
        ctx.finish('success', ...finishAttrs);
      }
    } catch (err) {
      if (!ctx.getEventState().startsWith('finished')) {
        ctx.finishError(err, ...finishAttrs);
      }
      try {
        await this.emit(ctx);
      } catch {
        // Preserve and re-throw the original user callback exception.
      }
      throw err;
    }
    return this.emit(ctx);
  }

  /** Start an HTTP event. */
  startHTTPEvent(params: Params): Event {
    return this.startEvent({ ...params, kind: 'http' });
  }

  /** Start a job event. */
  startJobEvent(params: Params): Event {
    return this.startEvent({ ...params, kind: 'job' });
  }

  /** Start a queue event. */
  startQueueEvent(params: Params): Event {
    return this.startEvent({ ...params, kind: 'queue' });
  }

  /** Start a CLI event. */
  startCLIEvent(params: Params): Event {
    return this.startEvent({ ...params, kind: 'cli' });
  }

  /** Start a cron event. */
  startCronEvent(params: Params): Event {
    return this.startEvent({ ...params, kind: 'cron' });
  }

  // --- Immediate log helpers ---

  private async immediate(level: Level, message: string, attrs: Attr[] = []): Promise<void> {
    const ctx = this.startEvent({ event: message, level, message });
    if (attrs.length > 0) ctx.enrich(...attrs);
    ctx.finish('success');
    await this.emit(ctx);
  }

  debug(message: string, ...attrs: Attr[]): Promise<void> { return this.immediate(LevelDebug, message, attrs); }
  info(message: string, ...attrs: Attr[]): Promise<void> { return this.immediate(LevelInfo, message, attrs); }
  notice(message: string, ...attrs: Attr[]): Promise<void> { return this.immediate(LevelNotice, message, attrs); }
  warn(message: string, ...attrs: Attr[]): Promise<void> { return this.immediate(LevelWarn, message, attrs); }
  error(message: string, ...attrs: Attr[]): Promise<void> { return this.immediate(LevelError, message, attrs); }
  fatal(message: string, ...attrs: Attr[]): Promise<void> { return this.immediate(LevelFatal, message, attrs); }

  // Logging helpers
  async event(name: string, ...attrs: Attr[]): Promise<void> { return this.immediate(LevelInfo, name, attrs); }
  async track(name: string, ...attrs: Attr[]): Promise<void> { return this.event(name, ...attrs); }
  async audit(name: string, ...attrs: Attr[]): Promise<void> {
    const all: Attr[] = [StringAttr('audit.name', name), ...attrs];
    return this.immediate(LevelInfo, name, all);
  }
  async security(name: string, ...attrs: Attr[]): Promise<void> {
    const all: Attr[] = [StringAttr('security.name', name), ...attrs];
    return this.immediate(LevelWarn, name, all);
  }
  async metric(name: string, value: number, ...attrs: Attr[]): Promise<void> {
    const all: Attr[] = [Float64('value', value), ...attrs];
    return this.immediate(LevelInfo, `metric.${name}`, all);
  }
  async count(name: string, value: number, ...attrs: Attr[]): Promise<void> {
    const all: Attr[] = [Int64('count', value), ...attrs];
    return this.immediate(LevelInfo, `metric.${name}`, all);
  }
  async gauge(name: string, value: number, ...attrs: Attr[]): Promise<void> {
    const all: Attr[] = [Float64('gauge', value), ...attrs];
    return this.immediate(LevelInfo, `metric.${name}`, all);
  }
  async histogram(name: string, value: number, ...attrs: Attr[]): Promise<void> {
    const all: Attr[] = [Float64('observation', value), ...attrs];
    return this.immediate(LevelInfo, `metric.${name}`, all);
  }
  async breadcrumb(name: string, ...attrs: Attr[]): Promise<void> { return this.immediate(LevelDebug, name, attrs); }

  // Lifecycle outcome helpers
  async drop(ctx: Event, reason: string, ...attrs: Attr[]): Promise<string | null> {
    ctx.finish('abandoned', StringAttr('drop_reason', reason), ...attrs);
    return this.emit(ctx);
  }
  async cancel(ctx: Event, reason: string, ...attrs: Attr[]): Promise<string | null> {
    ctx.finish('cancelled', StringAttr('cancel_reason', reason), ...attrs);
    return this.emit(ctx);
  }
  async abandon(ctx: Event, reason: string, ...attrs: Attr[]): Promise<string | null> {
    ctx.finish('abandoned', StringAttr('abandon_reason', reason), ...attrs);
    return this.emit(ctx);
  }
  async retry(ctx: Event, ...attrs: Attr[]): Promise<string | null> {
    ctx.finish('retried', ...attrs);
    return this.emit(ctx);
  }
  async partial(ctx: Event, ...attrs: Attr[]): Promise<string | null> {
    ctx.finish('partial', ...attrs);
    return this.emit(ctx);
  }

  // Clone / Link / Current / Bind / Wrap
  cloneEvent(ctx: Event): Event {
    return ctx.clone();
  }
  linkEvent(ctx: Event, target: string, ...attrs: Attr[]): Event {
    const ev = new Event({
      event: target,
      kind: ctx.kind,
      traceId: ctx.traceId,
      spanId: ctx.spanId,
      service: ctx.service,
    }, ctx.service, ctx.environment);
    if (attrs.length > 0) ev.enrich(...attrs);
    return ev;
  }
  currentEvent(): Event | undefined {
    return getEvent();
  }
  static bindEvent(params: Params, fn: (ctx: Event) => void | Promise<void>, finishAttrs: Attr[] = []): Promise<string | null> {
    return getDefault().runEvent(params, fn, finishAttrs);
  }
  static wrap(name: string, fn: () => void | Promise<void>): Promise<string | null> {
    return getDefault().runEvent({ event: name }, fn);
  }

  /** Flush the sink. */
  flush(): Promise<void> {
    const sink = this._resolvedSink;
    if (sink) return Promise.resolve(sink.flush()) as Promise<void>;
    return Promise.resolve();
  }

  /** Drain pending work, then close the sink. Idempotent; supports optional timeoutMs. */
  async close(timeoutMs?: number): Promise<void> {
    this._closed = true;
    if (!this._shutdownPromise) {
      this._shutdownPromise = this.closeSink(this._resolvedSink);
    }
    if (timeoutMs === undefined || !Number.isFinite(timeoutMs)) {
      return this._shutdownPromise;
    }
    const work = this._shutdownPromise;
    // Prevent unhandledRejection if timeout expires before work finishes and work later rejects.
    work.catch(() => {});
    const waitMs = Math.max(0, timeoutMs);
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        work,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(new LozaError(`shutdown timed out after ${waitMs}ms`));
          }, waitMs);
        }),
      ]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  /** @internal Reset this logger and retire the previous sink. */
  async _reset(): Promise<void> {
    const sink = this._resolvedSink;
    this._reconfigure(defaultConfig());
    await this.closeSink(sink);
  }

  private async closeSink(sink: Sink | null): Promise<void> {
    if (!sink) return;
    let primaryError: unknown;
    let drainFailed = false;
    try {
      if (sink.drain) await sink.drain();
      else await sink.flush();
    } catch (error) {
      drainFailed = true;
      primaryError = error;
    }

    try {
      await sink.close();
    } catch (error) {
      if (!drainFailed) throw error;
    }
    if (drainFailed) throw primaryError;
  }

  /** Shutdown drains and closes the sink. Idempotent; supports optional timeoutMs. */
  shutdown(timeoutMs?: number): Promise<void> {
    return this.close(timeoutMs);
  }

  /** Drain the sink queue — stop accepting new events and flush pending. */
  drain(): Promise<void> {
    const sink = this._resolvedSink;
    if (sink?.drain) return Promise.resolve(sink.drain()) as Promise<void>;
    return this.flush();
  }

  /** Pause event emission. */
  pause(): void {
    const sink = this._resolvedSink;
    if (sink?.pause) sink.pause();
  }

  /** Resume event emission. */
  resume(): void {
    const sink = this._resolvedSink;
    if (sink?.resume) sink.resume();
  }

  /** Return the current sink queue size (events pending flush). */
  queueSize(): number {
    const sink = this._resolvedSink;
    if (sink?.queueSize) return sink.queueSize();
    return 0;
  }

  /** Return SDK health status. */
  health(): boolean | Promise<boolean> {
    const sink = this._resolvedSink;
    if (sink?.health) return sink.health();
    return true;
  }

  /** Reconfigure this logger in-place (used by configure() to update the exported loza instance). */
  _reconfigure(cfg: Config): void {
    this.cfg = resolveConfig(cfg);
    this._resolvedSink = resolveSink(this.cfg);
    this._closed = false;
    this._shutdownPromise = null;
  }
}

export function New(cfg?: Partial<Config>): Logger {
  return new Logger(cfg);
}

/**
 * Create a Logger client using the 4-layer config precedence:
 * LOZA_* env vars > codeConfig > user config file > built-in defaults.
 */
export function newClient(codeConfig?: Partial<Config>): Logger {
  return new Logger(fromEnv(codeConfig));
}

export function bindEvent(params: Params, fn: (ctx: Event) => void | Promise<void>, finishAttrs: Attr[] = []): Promise<string | null> {
  return Logger.bindEvent(params, fn, finishAttrs);
}

export function wrap(name: string, fn: () => void | Promise<void>): Promise<string | null> {
  return Logger.wrap(name, fn);
}

/**
 * Create an event from a framework HTTP request object.
 * Extracts method, path, route, headers, and creates an HTTP event.
 * Cross-SDK parity with Go's StartHTTPEventFromRequest.
 */
export function fromRequest(req: any, logger?: Logger): Event {
  const l = logger ?? getDefault();
  const method = req?.method ?? req?.httpMethod ?? 'GET';
  const path = req?.path ?? req?.url ?? req?.originalUrl ?? req?.pathname ?? '/';
  const route = req?.route?.path ?? req?.route ?? req?.urlPattern ?? path;
  const extracted = extractHeaders(req?.headers);
  const requestId = extracted.requestId || req?.requestId || '';
  const traceId = extracted.traceId || req?.traceId || '';
  const parentId = extracted.hasTraceparent ? extracted.spanId : '';
  const spanId = extracted.hasTraceparent ? generateSpanId() : (extracted.spanId || '');
  const userAgent = req?.headers?.['user-agent'] ?? req?.headers?.['User-Agent'] ?? req?.userAgent ?? '';
  const referer = req?.headers?.['referer'] ?? req?.headers?.['referrer'] ?? req?.headers?.['Referer'] ?? '';
  const ev = l.startEvent({
    event: 'http.request',
    kind: 'http',
    method: method.toUpperCase(),
    path: path,
    route: route,
    level: 'info',
    requestId: requestId || undefined,
    traceId: traceId || undefined,
    spanId: spanId || undefined,
    parentId: parentId || undefined,
    traceFlags: extracted.traceFlags || undefined,
    tracestate: extracted.tracestate || undefined,
    traceVersion: extracted.traceVersion || undefined,
  });
  if (requestId) ev.enrich(StringAttr('request.id', requestId));
  if (traceId) ev.enrich(StringAttr('trace.id', traceId));
  if (userAgent) ev.enrich(StringAttr('http.user_agent', userAgent.slice(0, 512)));
  if (referer) ev.enrich(StringAttr('http.referer', referer.split('?')[0]));
  return ev;
}

/**
 * Run with an existing event context and auto finish/emit.
 * Cross-SDK parity with Go's Run().
 */
export async function run(ctx: Event, fn: () => void | Promise<void>, ...finishAttrs: Attr[]): Promise<string | null> {
  const l = getDefault();
  try {
    // Scope the callback so downstream work sees ctx via getEvent(), and the
    // context is restored automatically when fn (and its async children) end.
    await runWithEvent(ctx, () => fn());
    if (!ctx.getEventState().startsWith('finished')) {
      l.finish(ctx, 'success', ...finishAttrs);
    }
  } catch (err) {
    if (!ctx.getEventState().startsWith('finished')) {
      l.finishError(ctx, err instanceof Error ? err : new Error(`${err}`), ...finishAttrs);
    }
    try {
      await l.emit(ctx);
    } catch {
      // Preserve and re-throw the original user callback exception.
    }
    throw err;
  }
  return l.emit(ctx);
}

export function TryNew(cfg?: Partial<Config>): Logger {
  return new Logger(cfg);
}

export function Default(): Logger {
  return getDefault();
}

export const Configure = configure;

// --- Global logger ---

let _default: Logger | null = null;

/** Get or create the global default logger. */
export function getDefault(): Logger {
  if (!_default) _default = new Logger();
  return _default;
}

/** Configure the global default logger. Auto-creates HTTPBatchSink if collectorUrl is set. */
export function configure(cfg: Config): void {
  if (_default) _default._reconfigure(cfg);
  else _default = new Logger(cfg);
}

/** Reset the global logger to its default configuration and close its prior sink. */
export async function reset(): Promise<void> {
  if (_default) await _default._reset();
}
