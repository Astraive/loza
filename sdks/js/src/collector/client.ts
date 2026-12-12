import http from 'node:http';
import https from 'node:https';
import { gzip as zlibGzip } from 'node:zlib';
import { promisify } from 'node:util';
import { buildIngestEnvelope, parseCollectorResponse } from '../generated/spec-contract.ts';
import type { CollectorResponse } from '../generated/spec-contract.ts';
import { isLocalhost, isPublicDSNUsername } from '../config/dsn.ts';
import { SDK_VERSION } from '../config/version.ts';
const gzipAsync = promisify(zlibGzip);

export interface CollectorClientOptions {
  url: string;
  collectorName?: string;
  apiKey?: string;
  username?: string;
  password?: string;
  authHeader?: string;
  timeout?: number;
  enableCompression?: boolean;
}

export interface VersionInfo {
  version: string;
  ingest_api_version: string;
  schema_version: string;
  event_version: string;
}

export interface LqlQueryValue {
  type?: string;
  value: unknown;
}

export interface LqlQueryResult {
  columns: string[];
  rows: Record<string, unknown>[];
  duration_ms?: number;
}

export class LqlCompilationError extends Error {
  readonly status: number;
  readonly diagnostics: unknown[];

  constructor(status: number, message: string, diagnostics: unknown[] = []) {
    super(message);
    this.name = 'LqlCompilationError';
    this.status = status;
    this.diagnostics = diagnostics;
  }
}

/** Standalone client for loza-collector HTTP API. */
export class CollectorClient {
  private url: string;
  private collectorName: string;
  private apiKey: string;
  private username: string;
  private password: string;
  private authHeader: string;
  private timeout: number;
  private enableCompression: boolean;

  constructor(opts: CollectorClientOptions) {
    this.url = opts.url.replace(/\/$/, '');
    const endpoint = new URL(this.url);
    if (endpoint.username || endpoint.password) {
      throw new Error('invalid CollectorClient URL: credentials must not be embedded in the URL');
    }
    this.apiKey = opts.apiKey || '';
    this.username = opts.username || '';
    this.password = opts.password || '';
    this.collectorName = opts.collectorName || '';
    if (!this.username && this.password) {
      throw new Error('invalid CollectorClient options: Basic password requires a username');
    }
    if (this.username && !this.password && !isPublicDSNUsername(this.username)) {
      throw new Error(
        'invalid CollectorClient options: Basic credentials require a password unless username is an lz_pub_ capability',
      );
    }
    // Every credential (API key, Basic pair, or lz_pub_ capability) travels in
    // a request header. Sending any of them over plain HTTP to a non-loopback
    // host exposes the secret on the wire, so validate all credential shapes
    // here rather than only the Basic-enabled case.
    const hostname = endpoint.hostname.replace(/^\[|\]$/g, '');
    const isLoopback = hostname === 'localhost' || hostname === '127.0.0.1' || hostname === '::1';
    const hasCredentials = Boolean(this.apiKey) || Boolean(this.username);
    if (hasCredentials && endpoint.protocol === 'http:' && !isLoopback) {
      throw new Error(
        'invalid CollectorClient options: credentials require HTTPS (HTTP is allowed only for localhost)',
      );
    }
    if (!this.apiKey && this.username && endpoint.protocol === 'http:' && !isLocalhost(endpoint.hostname)) {
      throw new Error(
        'invalid CollectorClient options: Basic credentials require HTTPS (HTTP is allowed only for localhost)',
      );
    }
    this.authHeader = opts.authHeader || 'x-loza-api-key';
    this.timeout = opts.timeout || 5000;
    this.enableCompression = opts.enableCompression ?? true;
  }

  /** Check if collector is healthy. */
  async health(): Promise<boolean> {
    try {
      const res = await this.get('/health');
      return res.statusCode === 200;
    } catch {
      return false;
    }
  }

  /** Check if collector is ready. */
  async ready(): Promise<boolean> {
    try {
      const res = await this.get('/ready');
      return res.statusCode === 200;
    } catch {
      return false;
    }
  }

  /** Get collector version info. */
  async version(): Promise<VersionInfo> {
    const res = await this.get('/version');
    return JSON.parse(res.body);
  }

  /** Send a batch of events to the collector. */
  async sendBatch(events: Record<string, any>[]): Promise<CollectorResponse> {
    const envelope = buildIngestEnvelope('loza-js', SDK_VERSION, '', events);
    let body = Buffer.from(JSON.stringify(envelope), 'utf-8');

    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
    };

    if (this.enableCompression) {
      body = await gzipAsync(body);
      headers['Content-Encoding'] = 'gzip';
    }

    if (this.apiKey) {
      headers[this.authHeader] =
        this.authHeader.toLowerCase() === 'authorization' ? `Bearer ${this.apiKey}` : this.apiKey;
    }

    const res = await this.request('POST', this.collectorPath('/events'), body, headers);
    return parseCollectorResponse(res.body);
  }

  /** Execute LQL source through the collector's server-side compiler. */
  async queryLql(query: string, parameters: Record<string, LqlQueryValue> = {}, limit = 1000): Promise<LqlQueryResult> {
    const truncatedLimit = Math.trunc(limit);
    const normalizedLimit = Number.isNaN(truncatedLimit) ? 1 : Math.min(Math.max(truncatedLimit, 1), 1000);
    const res = await this.request(
      'POST',
      this.collectorPath('/lql/query'),
      Buffer.from(JSON.stringify({ query, parameters, limit: normalizedLimit }), 'utf-8'),
    );
    let payload: unknown;
    try {
      payload = JSON.parse(res.body) as unknown;
    } catch {
      throw new LqlCompilationError(res.statusCode, 'invalid LQL compiler response');
    }
    const body = payload && typeof payload === 'object' ? (payload as Record<string, unknown>) : {};
    if (res.statusCode >= 400) {
      const message = typeof body.error === 'string' ? body.error : 'LQL compilation failed';
      const diagnostics = Array.isArray(body.diagnostics) ? body.diagnostics : [];
      throw new LqlCompilationError(res.statusCode, message, diagnostics);
    }
    return {
      columns: Array.isArray(body.columns)
        ? body.columns.filter((column): column is string => typeof column === 'string')
        : [],
      rows: Array.isArray(body.rows)
        ? body.rows.filter((row): row is Record<string, unknown> => Boolean(row) && typeof row === 'object')
        : [],
      duration_ms: typeof body.duration_ms === 'number' ? body.duration_ms : undefined,
    };
  }
  // --- Collector Admin API methods ---

  /** Validate an event against the collector schema. */
  async validate(event: Record<string, any>): Promise<any> {
    const res = await this.request(
      'POST',
      this.collectorPath('/validate'),
      Buffer.from(JSON.stringify(event), 'utf-8'),
    );
    return JSON.parse(res.body);
  }

  /** Ingest events (alias for sendBatch). */
  async ingest(events: Record<string, any>[]): Promise<any> {
    return this.sendBatch(events);
  }

  /** Query events from the collector. */
  async query(query: Record<string, any>): Promise<any> {
    const res = await this.request('POST', this.collectorPath('/query'), Buffer.from(JSON.stringify(query), 'utf-8'));
    return JSON.parse(res.body);
  }

  /** Tail events from the collector (streaming stub). */
  async tail(query?: Record<string, unknown>): Promise<unknown> {
    const params = query
      ? `?${new URLSearchParams(Object.entries(query).map(([key, value]) => [key, String(value)])).toString()}`
      : '';
    const res = await this.request('GET', `${this.collectorPath('/tail')}${params}`);
    return JSON.parse(res.body);
  }

  /** Delete events from the collector. */
  async delete(query: Record<string, any>): Promise<any> {
    const res = await this.request(
      'DELETE',
      this.collectorPath('/events'),
      Buffer.from(JSON.stringify(query), 'utf-8'),
    );
    return JSON.parse(res.body);
  }

  /** Replay events from the collector. */
  async replay(query: Record<string, any>): Promise<any> {
    const res = await this.request('POST', '/replay', Buffer.from(JSON.stringify(query), 'utf-8'));
    return JSON.parse(res.body);
  }

  /** List DLQ entries. */
  async dlqList(query?: Record<string, any>): Promise<any> {
    const res = await this.request('GET', `/dlq${query ? '?' + new URLSearchParams(query as any).toString() : ''}`);
    return JSON.parse(res.body);
  }

  /** Read a DLQ entry by ID. */
  async dlqRead(id: string): Promise<any> {
    const res = await this.request('GET', `/dlq/${encodeURIComponent(id)}`);
    return JSON.parse(res.body);
  }

  /** Replay a DLQ entry by ID. */
  async dlqReplay(id: string): Promise<any> {
    const res = await this.request('POST', `/dlq/${encodeURIComponent(id)}/replay`);
    return JSON.parse(res.body);
  }

  /** Create an API key. */
  async keysCreate(name: string, scopes?: string[]): Promise<any> {
    const body = JSON.stringify({ name, scopes: scopes || ['ingest'] });
    const res = await this.request('POST', '/keys', Buffer.from(body, 'utf-8'));
    return JSON.parse(res.body);
  }

  /** Revoke an API key. */
  async keysRevoke(id: string): Promise<any> {
    const res = await this.request('POST', `/keys/${encodeURIComponent(id)}/revoke`);
    return JSON.parse(res.body);
  }

  /** Rotate an API key. */
  async keysRotate(id: string): Promise<any> {
    const res = await this.request('POST', `/keys/${encodeURIComponent(id)}/rotate`);
    return JSON.parse(res.body);
  }

  /** List configured sinks. */
  async sinksList(): Promise<any> {
    const res = await this.request('GET', '/sinks');
    return JSON.parse(res.body);
  }

  /** Test a configured sink. */
  async sinksTest(name: string): Promise<any> {
    const res = await this.request('POST', `/sinks/${encodeURIComponent(name)}/test`);
    return JSON.parse(res.body);
  }

  /** Validate an event governance policy. */
  async policyValidate(policy: Record<string, any>): Promise<any> {
    const res = await this.request('POST', '/policy/validate', Buffer.from(JSON.stringify(policy), 'utf-8'));
    return JSON.parse(res.body);
  }

  /** Check an event against the active schema. */
  async schemaCheck(event: Record<string, any>): Promise<any> {
    const res = await this.request('POST', '/schema/check', Buffer.from(JSON.stringify(event), 'utf-8'));
    return JSON.parse(res.body);
  }

  /** Publish schema metadata. */
  async schemaPublish(schema: Record<string, any>): Promise<any> {
    const res = await this.request('POST', '/schema/publish', Buffer.from(JSON.stringify(schema), 'utf-8'));
    return JSON.parse(res.body);
  }

  /** Apply retention policy immediately. */
  async retentionApply(policy?: Record<string, any>): Promise<any> {
    const res = await this.request('POST', '/retention/apply', Buffer.from(JSON.stringify(policy || {}), 'utf-8'));
    return JSON.parse(res.body);
  }

  private collectorPath(path: string): string {
    return this.collectorName ? `/collectors/${encodeURIComponent(this.collectorName)}${path}` : path;
  }

  private get(path: string): Promise<{ statusCode: number; body: string }> {
    return this.request('GET', path);
  }

  private request(
    method: string,
    path: string,
    body?: Buffer,
    extraHeaders?: Record<string, string>,
  ): Promise<{ statusCode: number; body: string }> {
    return new Promise((resolve, reject) => {
      const url = new URL(`${this.url}${path}`);
      const isHttps = url.protocol === 'https:';
      const mod = isHttps ? https : http;

      const headers: Record<string, string> = { ...extraHeaders };
      if (this.apiKey && !headers[this.authHeader])
        headers[this.authHeader] =
          this.authHeader.toLowerCase() === 'authorization' ? `Bearer ${this.apiKey}` : this.apiKey;
      if (
        !this.apiKey &&
        this.username &&
        (this.password || isPublicDSNUsername(this.username)) &&
        !headers.Authorization
      ) {
        headers.Authorization = `Basic ${Buffer.from(`${this.username}:${this.password}`, 'utf8').toString('base64')}`;
      }
      if (body) headers['Content-Length'] = body.length.toString();

      const req = mod.request(
        {
          hostname: url.hostname,
          port: url.port || (isHttps ? 443 : 80),
          path: url.pathname + url.search,
          method,
          headers,
          timeout: this.timeout,
        },
        (res) => {
          const chunks: Buffer[] = [];
          res.on('data', (chunk: Buffer) => {
            chunks.push(chunk);
          });
          res.on('end', () => {
            resolve({ statusCode: res.statusCode || 0, body: Buffer.concat(chunks).toString('utf8') });
          });
        },
      );

      req.on('error', reject);
      req.on('timeout', () => {
        req.destroy();
        reject(new Error('timeout'));
      });
      if (body) req.write(body);
      req.end();
    });
  }
}
