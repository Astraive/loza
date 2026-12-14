import type { Sink } from './sink.ts';
import fs from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import { gzip as zlibGzip } from 'node:zlib';
import { promisify } from 'node:util';
import {
  TRANSPORT_DEFAULTS,
  clampRetryDelayMs,
  classifyCollectorResponse,
  parseCollectorResponse,
} from '../generated/spec-contract.ts';
import type { CollectorResponse } from '../generated/spec-contract.ts';
import { isLocalhost, isPublicDSNUsername } from '../config/dsn.ts';
import { SDK_VERSION } from '../config/version.ts';
import type { MetricsCollector } from '../metrics.ts';
const gzipAsync = promisify(zlibGzip);

/** Policy applied when the batch buffer reaches its configured capacity. */
export type OverflowPolicy = 'drop-oldest' | 'drop-newest' | 'block';

/** Observable counters describing batch-buffer overflow. */
export interface SinkMetrics {
  /** Events currently waiting in the buffer. */
  queued: number;
  /** Maximum number of events the buffer may hold (async.queueSize). */
  capacity: number;
  /** Total events shed to keep the buffer bounded. */
  dropped: number;
  /** Events shed because the buffer was full when a new event arrived. */
  droppedOnOverflow: number;
  /** Events shed while re-queuing a batch after a delivery failure. */
  droppedOnDeliveryFailure: number;
}

/** Stats handler for logger and collector pipeline telemetry. */
export interface StatsHandler {
  onEmit?(event: unknown): void;
  onDrop?(reason: string): void;
  onError?(error: unknown): void;
  onDeliveryFailed?(event: unknown, error: unknown): void;
  onCollectorAck?(data: {
    acks: CollectorResponse['acks'];
    errors: CollectorResponse['errors'];
    requestId: string;
    deduped: number;
  }): void;
  onBufferOverflow?(info: { dropped: number; policy: OverflowPolicy }): void;
}

export interface DeliveryFailureHandler extends StatsHandler {
  onDeliveryFailed?(event: unknown, error: unknown): void;
}

/** Stdout sink — writes NDJSON to process.stdout. */
export class StdoutSink implements Sink {
  name() { return 'stdout'; }
  write(encoded: string): void {
    process.stdout.write(encoded + '\n');
  }
  flush() {}
  close() {}
}

/** Stderr sink — writes NDJSON to process.stderr. */
export class StderrSink implements Sink {
  name() { return 'stderr'; }
  write(encoded: string): void {
    process.stderr.write(encoded + '\n');
  }
  flush() {}
  close() {}
}

export class FileSink implements Sink {
  private path: string;
  constructor(path: string) {
    this.path = path;
  }
  name() { return 'file'; }
  write(encoded: string): void { fs.appendFileSync(this.path, encoded + '\n'); }
  flush() {}
  close() {}
}

export class RotatingFileSink implements Sink {
  private path: string;
  private maxBytes: number;
  private maxBackups: number;
  private currentSize: number;
  private writeCount: number;

  constructor(path: string, maxBytes?: number, maxBackups?: number) {
    this.path = path;
    this.maxBytes = maxBytes ?? 100 * 1024 * 1024;
    this.maxBackups = maxBackups ?? 5;
    this.currentSize = this.getFileSize();
    this.writeCount = 0;
  }

  name() { return 'rotating_file'; }

  write(encoded: string): void {
    const line = encoded + '\n';
    const lineBytes = Buffer.byteLength(line, 'utf-8');

    if (this.currentSize + lineBytes > this.maxBytes) {
      this.rotate();
    }

    fs.appendFileSync(this.path, line);
    this.currentSize += lineBytes;
    this.writeCount++;
  }

  flush() {}
  close() {}

  private getFileSize(): number {
    try {
      return fs.statSync(this.path).size;
    } catch {
      return 0;
    }
  }

  private rotate(): void {
    // Keep milliseconds and append a numeric suffix on collision so two
    // rotations in the same second (or millisecond) cannot resolve to the
    // same destination. `fs.renameSync` overwrites on POSIX, so reusing a
    // name would silently discard the earlier backup.
    const timestamp = new Date().toISOString().replace(/[:.]/g, '-');
    let backupPath = `${this.path}.${timestamp}`;
    let suffix = 1;
    while (fs.existsSync(backupPath)) {
      backupPath = `${this.path}.${timestamp}.${suffix++}`;
    }
    try {
      fs.renameSync(this.path, backupPath);
    } catch {
      // File might not exist yet — carry on
    }
    this.currentSize = 0;
    this.pruneBackups();
  }

  private pruneBackups(): void {
    const dir = this.path.substring(0, this.path.lastIndexOf('/') + 1) || '.';
    const base = this.path.substring(this.path.lastIndexOf('/') + 1);
    try {
      const files = fs.readdirSync(dir)
        .filter(f => f.startsWith(base + '.') && f !== base)
        .map(f => ({
          name: f,
          mtime: fs.statSync(`${dir}/${f}`).mtimeMs,
        }))
        .sort((a, b) => b.mtime - a.mtime);

      for (const file of files.slice(this.maxBackups)) {
        fs.unlinkSync(`${dir}/${file.name}`);
      }
    } catch {
      // Best-effort cleanup
    }
  }
}

/** Noop sink — discards all events. */
export class NoopSink implements Sink {
  name() { return 'noop'; }
  write(_encoded: string): void {}
  flush() {}
  close() {}
}

/** Memory sink — captures events in memory for testing. */
export class MemorySink implements Sink {
  private events: string[] = [];

  name() { return 'memory'; }
  write(encoded: string): void {
    this.events.push(encoded);
  }
  flush() {}
  close() {}

  getEvents(): string[] { return [...this.events]; }
  getLength(): number { return this.events.length; }
  clear(): void { this.events = []; }
}

/** HTTP batch sink — sends events to loza-collector via HTTP. */
export class HTTPBatchSink implements Sink {
  private endpoint: string;
  private apiKey: string;
  private username: string;
  private password: string;
  private authHeader: string;
  private sdkName: string;
  private sdkVersion: string;
  private service: string;
  private timeout: number;
  private retries: number;
  private baseDelay: number;
  private maxDelay: number;
  private enableCompression: boolean;
  private ndjson: boolean;
  private buffer: string[] = [];
  private maxQueueSize: number;
  private overflowPolicy: OverflowPolicy;
  private blockTimeoutMs: number;
  private _droppedEvents = 0;
  private _droppedOnOverflow = 0;
  private _droppedOnDeliveryFailure = 0;
  private spaceWaiters: Array<() => void> = [];
  private flushTimer: ReturnType<typeof setTimeout> | null = null;
  private flushTail: Promise<void> = Promise.resolve();
  private closed = false;
  private batchSize: number;
  private flushIntervalMs: number;
  private statsHandler: StatsHandler | null;
  private fallbackSink: Sink | null;
  private metricsCollector: MetricsCollector | null;
  private _lastResponse: CollectorResponse | null = null;

  constructor(opts: {
    endpoint: string;
    apiKey?: string;
    username?: string;
    password?: string;
    authHeader?: string;
    sdkName?: string;
    sdkVersion?: string;
    service?: string;
    timeout?: number;
    retries?: number;
    baseDelay?: number;
    maxDelay?: number;
    enableCompression?: boolean;
    ndjson?: boolean;
    batchSize?: number;
    flushIntervalMs?: number;
    /** Maximum events buffered while waiting for delivery (async.queueSize). */
    maxQueueSize?: number;
    /** Alias for maxQueueSize. */
    queueSize?: number;
    /** What to do when the buffer is full. Defaults to drop-oldest. */
    overflowPolicy?: OverflowPolicy;
    /** How long the block policy waits for capacity before shedding an event (ms). */
    blockTimeoutMs?: number;
    statsHandler?: StatsHandler;
    fallbackSink?: Sink;
    metrics?: MetricsCollector;
  }) {
    this.endpoint = opts.endpoint;
    const endpoint = new URL(this.endpoint);
    if (endpoint.username || endpoint.password) {
      throw new Error('invalid HTTP sink endpoint: credentials must not be embedded in the URL');
    }
    this.apiKey = opts.apiKey || '';
    this.username = opts.username || '';
    this.password = opts.password || '';
    if (!this.username && this.password) {
      throw new Error('invalid HTTP sink options: Basic password requires a username');
    }
    if (this.username && !this.password && !isPublicDSNUsername(this.username)) {
      throw new Error('invalid HTTP sink options: Basic credentials require a password unless username is an lz_pub_ capability');
    }
    if ((this.apiKey || this.username) &&
      endpoint.protocol === 'http:' &&
      !isLocalhost(endpoint.hostname)) {
      throw new Error('invalid HTTP sink options: credentials require HTTPS (HTTP is allowed only for localhost)');
    }
    this.authHeader = opts.authHeader || 'Authorization';
    this.sdkName = opts.sdkName || 'loza-js';
    this.sdkVersion = opts.sdkVersion || SDK_VERSION;
    this.service = opts.service || '';
    this.timeout = opts.timeout || TRANSPORT_DEFAULTS.defaultTimeoutMs;
    this.retries = opts.retries ?? TRANSPORT_DEFAULTS.defaultMaxRetries;
    this.baseDelay = opts.baseDelay ?? TRANSPORT_DEFAULTS.defaultBaseDelayMs;
    this.maxDelay = opts.maxDelay ?? TRANSPORT_DEFAULTS.defaultMaxDelayMs;
    this.enableCompression = opts.enableCompression ?? TRANSPORT_DEFAULTS.defaultCompression;
    this.ndjson = opts.ndjson ?? TRANSPORT_DEFAULTS.defaultNdjson;
    const capacity = opts.maxQueueSize ?? opts.queueSize ?? 8192;
    this.maxQueueSize = Number.isFinite(capacity) && capacity > 0 ? Math.floor(capacity) : 8192;
    this.overflowPolicy = opts.overflowPolicy ?? 'drop-oldest';
    this.blockTimeoutMs = opts.blockTimeoutMs ?? 1000;
    this.batchSize = opts.batchSize || TRANSPORT_DEFAULTS.defaultBatchSize;
    this.flushIntervalMs = opts.flushIntervalMs || TRANSPORT_DEFAULTS.defaultFlushIntervalMs;
    this.statsHandler = opts.statsHandler || null;
    this.fallbackSink = opts.fallbackSink || null;
    this.metricsCollector = opts.metrics || null;
    this.metricsCollector?.setBufferCapacity(this.maxQueueSize);
  }

  name() { return 'httpbatch'; }

  /** Get the last parsed collector response. */
  get lastCollectorResponse(): CollectorResponse | null { return this._lastResponse; }

  async write(encoded: string): Promise<void> {
    if (this.closed) throw new Error('httpbatch sink is closed');

    if (this.overflowPolicy === 'block') {
      // Backpressure: wait for a flush to free capacity. If no space becomes
      // available (e.g. a sustained outage) shed this event rather than block
      // the caller forever, and surface the drop through metrics.
      if (!(await this.ensureRoom())) {
        this.recordDrop(1, 'overflow');
      } else {
        this.buffer.push(encoded);
      }
    } else if (this.buffer.length >= this.maxQueueSize) {
      if (this.overflowPolicy === 'drop-newest') {
        this.recordDrop(1, 'overflow');
      } else {
        // drop-oldest: evict the oldest buffered event to make room.
        this.buffer.shift();
        this.buffer.push(encoded);
        this.recordDrop(1, 'overflow');
      }
    } else {
      this.buffer.push(encoded);
    }
    this.metricsCollector?.setBufferSize(this.buffer.length);

    if (this.buffer.length >= this.batchSize) {
      await this.flush();
    } else {
      this.scheduleFlush();
    }
  }

  /** Wait until the buffer has free capacity; false means the wait timed out. */
  private async ensureRoom(): Promise<boolean> {
    while (this.buffer.length >= this.maxQueueSize) {
      if (this.closed) return false;
      const acquired = await new Promise<boolean>((resolve) => {
        let settled = false;
        let timer: ReturnType<typeof setTimeout>;
        const finish = (ok: boolean) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          this.spaceWaiters = this.spaceWaiters.filter(w => w !== waiter);
          resolve(ok);
        };
        const waiter = () => finish(true);
        timer = setTimeout(() => finish(false), Math.max(this.blockTimeoutMs, 1));
        this.spaceWaiters.push(waiter);
      });
      if (!acquired) return false;
    }
    return true;
  }

  /** Wake buffered writers after a flush frees capacity or the sink closes. */
  private notifySpace(): void {
    if (this.spaceWaiters.length === 0) return;
    const waiters = this.spaceWaiters;
    this.spaceWaiters = [];
    for (const wake of waiters) wake();
  }

  private recordDrop(count: number, source: 'overflow' | 'delivery-failure'): void {
    if (count <= 0) return;
    this._droppedEvents += count;
    if (source === 'overflow') this._droppedOnOverflow += count;
    else this._droppedOnDeliveryFailure += count;
    for (let i = 0; i < count; i++) {
      this.metricsCollector?.onEventDropped(source === 'overflow' ? 'capacity' : 'transport');
    }
    if (source === 'overflow') {
      this.metricsCollector?.onBackpressure();
    }
    try {
      (this.statsHandler as DeliveryFailureHandler | null)?.onBufferOverflow?.({
        dropped: count,
        policy: this.overflowPolicy,
      });
    } catch { /* stats callbacks cannot break delivery */ }
    try {
      this.statsHandler?.onDrop?.(source === 'overflow' ? 'capacity' : 'transport');
    } catch { /* stats callbacks cannot break delivery */ }
  }

  /** Re-queue a failed batch without ever growing past the configured capacity. */
  private restoreFailedBatch(events: string[]): number {
    const combined = [...events, ...this.buffer];
    if (combined.length <= this.maxQueueSize) {
      this.buffer = combined;
      return 0;
    }
    const dropped = combined.length - this.maxQueueSize;
    if (this.overflowPolicy === 'drop-newest') {
      // Keep the oldest events (the failed batch and events buffered before it).
      combined.length = this.maxQueueSize;
    } else {
      // drop-oldest (and the block fallback): keep the freshest events.
      combined.splice(0, dropped);
    }
    this.buffer = combined;
    return dropped;
  }

  flush(): Promise<void> {
    if (this.flushTimer) {
      clearTimeout(this.flushTimer);
      this.flushTimer = null;
    }
    const operation = this.flushTail.then(() => this.flushOnce());
    this.flushTail = operation.catch(() => undefined);
    return operation;
  }

  private async flushOnce(): Promise<void> {
    if (this.buffer.length === 0) return;

    const events = this.buffer;
    this.buffer = [];
    this.metricsCollector?.setBufferSize(0);
    this.notifySpace();
    try {
      let envelope: string;
      if (this.ndjson) {
        envelope = events.join('\n');
      } else {
        const service = this.service.trim();
        if (!service) {
          throw new Error('invalid ingest envelope: source.service must be a non-empty string');
        }
        envelope = JSON.stringify({
          api_version: 'v1',
          source: { sdk: this.sdkName, version: this.sdkVersion, service },
          events: events.map(e => JSON.parse(e)),
        });
      }

      const body = this.enableCompression
        ? await gzipAsync(Buffer.from(envelope, 'utf-8'))
        : Buffer.from(envelope, 'utf-8');

      let lastError: Error | null = null;
      for (let attempt = 0; attempt <= this.retries; attempt++) {
        try {
          const result = await this.post(body);
          this._lastResponse = result.response;
          this.notifyCollectorAck(result.response);

          const classification = classifyCollectorResponse(result.statusCode, result.response);
          if (classification.outcome === 'success') return;

          const rawRetryAfterMs =
            typeof result.response.retry_after_ms === 'number' && Number.isFinite(result.response.retry_after_ms)
              ? result.response.retry_after_ms
              : this.parseRetryAfter(result.retryAfterHeader);

          lastError = new Error(
            `collector reported ${classification.outcome === 'retryable' ? 'retryable errors' : 'batch failure'}: ` +
            classification.reason
          );

          if (result.statusCode === 429 || result.statusCode === 503) {
            this.metricsCollector?.onBackpressure();
          }

          if (classification.outcome === 'retryable' && attempt < this.retries) {
            this.metricsCollector?.onRetry(attempt + 1);
            const delay = rawRetryAfterMs !== null
              ? clampRetryDelayMs(rawRetryAfterMs, this.maxDelay)
              : Math.min(this.baseDelay * 2 ** attempt, this.maxDelay);
            await sleep(delay);
            continue;
          }
          throw lastError;
        } catch (err) {
          if (err instanceof Error && (
            err.message.startsWith('collector reported') ||
            err.message.startsWith('collector response decode failed')
          )) throw err;
          lastError = err instanceof Error ? err : new Error(String(err));
          if (attempt < this.retries) {
            this.metricsCollector?.onRetry(attempt + 1);
            await sleep(Math.min(this.baseDelay * 2 ** attempt, this.maxDelay));
            continue;
          }
          throw new Error(`collector send failed: ${lastError.message}`);
        }
      }
      if (lastError) throw new Error(`collector send failed: ${lastError.message}`);
    } catch (error) {
      if (this.fallbackSink) {
        try {
          for (const encoded of events) {
            await this.fallbackSink.write(encoded);
          }
          return;
        } catch (fallbackErr) {
          try {
            this.statsHandler?.onError?.(fallbackErr);
          } catch { /* stats callbacks cannot break delivery */ }
          error = fallbackErr;
        }
      }
      const dropped = this.restoreFailedBatch(events);
      this.metricsCollector?.setBufferSize(this.buffer.length);
      if (dropped > 0) this.recordDrop(dropped, 'delivery-failure');
      throw error;
    }
  }

  async drain(): Promise<void> {
    this.closed = true;
    this.pause();
    this.notifySpace();
    await this.flush();
  }
  pause(): void {
    if (this.flushTimer) {
      clearTimeout(this.flushTimer);
      this.flushTimer = null;
    }
  }
  resume(): void {
    if (!this.closed) this.scheduleFlush();
  }
  queueSize(): number {
    return this.buffer.length;
  }

  /** Observable buffer metrics, including events shed by the overflow policy. */
  get metrics(): SinkMetrics {
    return {
      queued: this.buffer.length,
      capacity: this.maxQueueSize,
      dropped: this._droppedEvents,
      droppedOnOverflow: this._droppedOnOverflow,
      droppedOnDeliveryFailure: this._droppedOnDeliveryFailure,
    };
  }

  /** Total events shed to keep the buffer bounded. */
  get droppedEvents(): number { return this._droppedEvents; }

  async close(): Promise<void> {
    await this.drain();
  }

  private scheduleFlush(): void {
    if (this.closed || this.buffer.length === 0 || this.flushTimer) return;
    this.flushTimer = setTimeout(() => {
      this.flushTimer = null;
      void this.flush().catch(error => {
        this.metricsCollector?.onEventEmitted(false);
        try {
          this.statsHandler?.onError?.(error);
        } catch { /* stats callbacks cannot break delivery */ }
        try {
          (this.statsHandler as DeliveryFailureHandler | null)?.onDeliveryFailed?.(undefined, error);
        } catch { /* stats callbacks cannot break delivery */ }
      });
    }, this.flushIntervalMs);
  }

  private classifyOutcome(statusCode: number, response: CollectorResponse): 'success' | 'retryable' | 'permanent' {
    return classifyCollectorResponse(statusCode, response).outcome;
  }

  private parseRetryAfter(header: string | null | undefined): number | null {
    if (!header) return null;
    const trimmed = header.trim();
    if (!trimmed) return null;

    // Try numeric seconds
    const num = Number(trimmed);
    if (Number.isFinite(num)) return Math.max(0, num * 1000);

    // Try HTTP-date
    try {
      const date = new Date(trimmed);
      if (!isNaN(date.getTime())) {
        const ms = date.getTime() - Date.now();
        return ms > 0 ? ms : 0;
      }
    } catch { /* ignore */ }

    return null;
  }

  private notifyCollectorAck(response: CollectorResponse): void {
    if (!this.statsHandler?.onCollectorAck) return;
    try {
      this.statsHandler.onCollectorAck({
        acks: response.acks || [],
        errors: response.errors || [],
        requestId: response.request_id || '',
        deduped: response.deduped || 0,
      });
    } catch { /* swallow */ }
  }

  private post(body: Buffer): Promise<{ statusCode: number; retryAfterHeader: string | null; response: CollectorResponse }> {
    return new Promise((resolve, reject) => {
      const url = new URL(this.endpoint);
      const isHttps = url.protocol === 'https:';
      const mod = isHttps ? https : http;

      const headers: Record<string, string> = {
        'Content-Type': this.ndjson ? 'application/x-ndjson' : 'application/json',
        'Content-Length': body.length.toString(),
        ...(this.enableCompression ? { 'Content-Encoding': 'gzip' } : {}),
      };
      if (this.apiKey) {
        headers[this.authHeader] = this.authHeader.toLowerCase() === 'authorization'
          ? `Bearer ${this.apiKey}`
          : this.apiKey;
      } else if (this.username && (this.password || isPublicDSNUsername(this.username))) {
        headers.Authorization = `Basic ${Buffer.from(`${this.username}:${this.password}`, 'utf8').toString('base64')}`;
      }

      const req = mod.request({
        hostname: url.hostname,
        port: url.port || (isHttps ? 443 : 80),
        path: url.pathname + url.search,
        method: 'POST',
        headers,
        timeout: this.timeout,
      }, (res) => {
        let data = '';
        res.on('data', (chunk: Buffer) => { data += chunk.toString(); });
        res.on('end', () => {
          clearTimeout(timer);
          const statusCode = res.statusCode || 0;
          const retryAfterHeader = res.headers['retry-after'] || null;

          const trimmed = data.trim();
          let response: CollectorResponse;
          if (!trimmed) {
            const is2xx = statusCode >= 200 && statusCode < 300;
            response = {
              request_id: '',
              status: is2xx ? 'accepted' : 'rejected',
              accepted: is2xx ? 1 : 0,
              rejected: is2xx ? 0 : 1,
              invalid: 0,
              quarantined: 0,
              acks: [],
              errors: [],
            };
          } else {
            try {
              response = parseCollectorResponse(trimmed);
            } catch (parseErr) {
              if (statusCode >= 200 && statusCode < 300) {
                reject(new Error(`collector response decode failed: ${parseErr instanceof Error ? parseErr.message : String(parseErr)}`));
                return;
              }
              response = {
                request_id: '',
                status: 'rejected',
                accepted: 0,
                rejected: 1,
                invalid: 0,
                quarantined: 0,
                error: trimmed.slice(0, 512),
                acks: [],
                errors: [],
              };
            }
          }

          resolve({ statusCode, retryAfterHeader, response });
        });
      });

      const timer = setTimeout(() => {
        req.destroy(new Error('timeout'));
      }, this.timeout);

      req.on('error', (err) => { clearTimeout(timer); reject(err); });
      req.on('timeout', () => { clearTimeout(timer); req.destroy(); reject(new Error('timeout')); });
      req.write(body);
      req.end();
    });
  }
}

export class CollectorSink extends HTTPBatchSink {}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

/** Options for HTTPBatchSink constructor. */
export interface HTTPBatchSinkOptions {
  endpoint: string;
  apiKey?: string;
  username?: string;
  password?: string;
  authHeader?: string;
  sdkVersion?: string;
  service?: string;
  timeout?: number;
  retries?: number;
  baseDelay?: number;
  maxDelay?: number;
  enableCompression?: boolean;
  ndjson?: boolean;
  batchSize?: number;
  flushIntervalMs?: number;
  /** Maximum events buffered while waiting for delivery (async.queueSize). */
  maxQueueSize?: number;
  /** Alias for maxQueueSize. */
  queueSize?: number;
  /** What to do when the buffer is full. Defaults to drop-oldest. */
  overflowPolicy?: OverflowPolicy;
  /** How long the block policy waits for capacity before shedding an event (ms). */
  blockTimeoutMs?: number;
  statsHandler?: StatsHandler;
  fallbackSink?: Sink;
  metrics?: MetricsCollector;
}

// --- MultiSink — fans out to multiple sinks ---

export class MultiSink implements Sink {
  private sinks: Sink[];
  constructor(sinks: Sink[]) { this.sinks = sinks; }
  name() { return 'multi'; }
  async write(encoded: string): Promise<void> {
    await Promise.all(this.sinks.map(s => Promise.resolve(s.write(encoded))));
  }
  async flush(): Promise<void> {
    await Promise.all(this.sinks.map(s => Promise.resolve(s.flush())));
  }
  async close(): Promise<void> {
    await Promise.all(this.sinks.map(s => Promise.resolve(s.close())));
  }
}

// --- OTLP Sink ---

export class OtlpSink implements Sink {
  private delegate: HTTPBatchSink;
  constructor(endpoint?: string, service = 'loza-otlp') {
    this.delegate = new HTTPBatchSink({
      endpoint: endpoint || 'http://127.0.0.1:9308/events',
      service,
    });
  }
  name() { return 'otlp'; }
  async write(encoded: string): Promise<void> { await this.delegate.write(encoded); }
  async flush(): Promise<void> { await this.delegate.flush(); }
  async close(): Promise<void> { await this.delegate.close(); }
}

// --- Lowercase factory functions ---

export function stdoutSink(): StdoutSink { return new StdoutSink(); }
export function stderrSink(): StderrSink { return new StderrSink(); }
export function noopSink(): NoopSink { return new NoopSink(); }
export function memorySink(): MemorySink { return new MemorySink(); }
export function fileSink(path: string): FileSink { return new FileSink(path); }
export function rotatingFileSink(path: string, maxBytes?: number, maxBackups?: number): RotatingFileSink { return new RotatingFileSink(path, maxBytes, maxBackups); }
export function collectorSink(opts: HTTPBatchSinkOptions): CollectorSink { return new CollectorSink(opts); }
export function httpBatchSink(opts: HTTPBatchSinkOptions): HTTPBatchSink { return new HTTPBatchSink(opts); }
export function multiSink(...sinks: Sink[]): MultiSink { return new MultiSink(sinks); }
export function otlpSink(endpoint?: string): OtlpSink { return new OtlpSink(endpoint); }

export async function drain(sink: Sink & { drain?: () => void | Promise<void> }): Promise<void> {
  if (typeof sink.drain === 'function') return sink.drain();
  await Promise.resolve(sink.flush?.());
}

export function pause(sink: Sink & { pause?: () => void }): void {
  sink.pause?.();
}

export function resume(sink: Sink & { resume?: () => void }): void {
  sink.resume?.();
}

export function queueSize(sink: Sink & { queueSize?: () => number; getLength?: () => number }): number {
  if (typeof sink.queueSize === 'function') return sink.queueSize();
  if (typeof sink.getLength === 'function') return sink.getLength();
  return 0;
}

export async function health(sink: Sink): Promise<{ name: string; status: 'healthy' | 'unhealthy' }> {
  const healthy = typeof sink.health === 'function' ? await sink.health() : true;
  return { name: sink.name(), status: healthy ? 'healthy' : 'unhealthy' };
}

/** Options accepted by {@link kafkaSink}. */
export interface KafkaSinkOptions {
  endpoint?: string;
  apiKey?: string;
  username?: string;
  password?: string;
  authHeader?: string;
  sdkName?: string;
  sdkVersion?: string;
  service?: string;
  topic?: string;
  timeout?: number;
  retries?: number;
  baseDelay?: number;
  maxDelay?: number;
  enableCompression?: boolean;
  ndjson?: boolean;
  batchSize?: number;
  flushIntervalMs?: number;
  statsHandler?: StatsHandler;
}

const KAFKA_SINK_OPTION_KEYS = new Set<keyof KafkaSinkOptions>([
  'endpoint', 'apiKey', 'username', 'password', 'authHeader', 'sdkName',
  'sdkVersion', 'service', 'topic', 'timeout', 'retries', 'baseDelay',
  'maxDelay', 'enableCompression', 'ndjson', 'batchSize', 'flushIntervalMs',
  'statsHandler',
]);

/**
 * Send events to the collector with Kafka routing metadata.
 *
 * This is a thin wrapper over HTTPBatchSink: the collector must have a Kafka
 * sink configured to route events by the `topic`/`service` metadata. All HTTP
 * batch options (credentials, timeouts, retries, ...) are forwarded to the
 * underlying sink, and `topic` is used as the routing `service` (matching the
 * Python SDK's `kafka_sink`). Unsupported keys are rejected rather than
 * silently discarded.
 */
export function kafkaSink(config?: Record<string, unknown>): Sink {
  const raw = config ?? {};
  const unsupported = Object.keys(raw)
    .filter(key => !KAFKA_SINK_OPTION_KEYS.has(key as keyof KafkaSinkOptions))
    .sort();
  if (unsupported.length > 0) {
    throw new Error(
      `invalid kafka sink options: unsupported key(s): ${unsupported.join(', ')}. ` +
      `Supported keys: ${[...KAFKA_SINK_OPTION_KEYS].sort().join(', ')}`
    );
  }

  const endpoint = (raw.endpoint as string) || 'http://127.0.0.1:9308/events';
  const topic = raw.topic as string | undefined;
  const service = topic || (raw.service as string | undefined) || '';

  return new HTTPBatchSink({
    endpoint,
    service,
    apiKey: raw.apiKey as string | undefined,
    username: raw.username as string | undefined,
    password: raw.password as string | undefined,
    authHeader: raw.authHeader as string | undefined,
    sdkName: raw.sdkName as string | undefined,
    sdkVersion: raw.sdkVersion as string | undefined,
    timeout: raw.timeout as number | undefined,
    retries: raw.retries as number | undefined,
    baseDelay: raw.baseDelay as number | undefined,
    maxDelay: raw.maxDelay as number | undefined,
    enableCompression: raw.enableCompression as boolean | undefined,
    ndjson: raw.ndjson as boolean | undefined,
    batchSize: raw.batchSize as number | undefined,
    flushIntervalMs: raw.flushIntervalMs as number | undefined,
    statsHandler: raw.statsHandler as StatsHandler | undefined,
  });
}

export function httpSink(opts: HTTPBatchSinkOptions): HTTPBatchSink {
  return httpBatchSink(opts);
}
