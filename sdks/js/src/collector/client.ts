import http from 'node:http';
import https from 'node:https';
import { gzip as zlibGzip } from 'node:zlib';
import { promisify } from 'node:util';
import {
  COLLECTOR_ROUTES,
  MAX_COLLECTOR_RESPONSE_BYTES,
  buildIngestEnvelope,
  parseCollectorResponse,
} from '../generated/spec-contract.ts';
import type { CollectorResponse, CollectorRoute } from '../generated/spec-contract.ts';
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

export class CollectorHttpError extends Error {
  readonly statusCode: number;
  readonly body: string;

  constructor(statusCode: number, body: string) {
    const snippet = body.length > 512 ? `${body.slice(0, 512)}...` : body;
    super(`collector HTTP ${statusCode}: ${snippet}`);
    this.name = 'CollectorHttpError';
    this.statusCode = statusCode;
    this.body = body;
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
      throw new Error('invalid CollectorClient options: Basic credentials require a password unless username is an lz_pub_ capability');
    }
    // Every credential (API key, Basic pair, or lz_pub_ capability) travels in
    // a request header. Sending any of them over plain HTTP to a non-loopback
    // host exposes the secret on the wire, so validate all credential shapes
    // here rather than only the Basic-enabled case.
    const hostname = endpoint.hostname.replace(/^\[|\]$/g, '');
    const isLoopback = hostname === 'localhost' || hostname === '127.0.0.1' || hostname === '::1';
    const hasCredentials = Boolean(this.apiKey) || Boolean(this.username);
    if (hasCredentials && endpoint.protocol === 'http:' && !isLoopback) {
      throw new Error('invalid CollectorClient options: credentials require HTTPS (HTTP is allowed only for localhost)');
    }
    if (!this.apiKey && this.username &&
      endpoint.protocol === 'http:' &&
      !isLocalhost(endpoint.hostname)) {
      throw new Error('invalid CollectorClient options: Basic credentials require HTTPS (HTTP is allowed only for localhost)');
    }
    this.authHeader = opts.authHeader || 'Authorization';
    this.timeout = opts.timeout || 5000;
    this.enableCompression = opts.enableCompression ?? true;
  }

  /** Check if collector is healthy. */
  async health(): Promise<boolean> {
    try {
      const res = await this.get(this.routePath(COLLECTOR_ROUTES.health, COLLECTOR_ROUTES.health.path));
      return res.statusCode === 200;
    } catch {
      return false;
    }
  }

  /** Check if collector is ready. */
  async ready(): Promise<boolean> {
    try {
      const res = await this.get(this.routePath(COLLECTOR_ROUTES.ready, COLLECTOR_ROUTES.ready.path));
      return res.statusCode === 200;
    } catch {
      return false;
    }
  }

  /** Get collector version info. */
  async version(): Promise<VersionInfo> {
    const res = await this.get(this.routePath(COLLECTOR_ROUTES.version, COLLECTOR_ROUTES.version.path));
    return JSON.parse(res.body);
  }

  /** Get collector operational status. */
  async status(): Promise<any> {
    const res = await this.get(this.routePath(COLLECTOR_ROUTES.status, COLLECTOR_ROUTES.status.path));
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
      headers[this.authHeader] = this.authHeader.toLowerCase() === 'authorization'
        ? `Bearer ${this.apiKey}`
        : this.apiKey;
    }

    const res = await this.request(
      COLLECTOR_ROUTES.ingest.method,
      this.routePath(COLLECTOR_ROUTES.ingest, COLLECTOR_ROUTES.ingest.path),
      body,
      headers,
    );
    return parseCollectorResponse(res.body);
  }

  /** Execute LQL source through the collector's server-side compiler. */
  async queryLql(
    query: string,
    parameters: Record<string, LqlQueryValue> = {},
    limit = 1000,
  ): Promise<LqlQueryResult> {
    const truncatedLimit = Math.trunc(limit);
    const normalizedLimit = Number.isNaN(truncatedLimit)
      ? 1
      : Math.min(Math.max(truncatedLimit, 1), 1000);
    let res: { statusCode: number; body: string };
    try {
      res = await this.request(
        COLLECTOR_ROUTES.query_lql.method,
        this.routePath(COLLECTOR_ROUTES.query_lql, COLLECTOR_ROUTES.query_lql.path),
        Buffer.from(JSON.stringify({ query, parameters, limit: normalizedLimit }), 'utf-8'),
      );
    } catch (err) {
      if (err instanceof CollectorHttpError) {
        let errPayload: Record<string, unknown> = {};
        try {
          const parsed = JSON.parse(err.body) as unknown;
          if (parsed && typeof parsed === 'object') {
            errPayload = parsed as Record<string, unknown>;
          }
        } catch {
          throw new LqlCompilationError(err.statusCode, 'invalid LQL compiler response');
        }
        const message = typeof errPayload.error === 'string' ? errPayload.error : 'LQL compilation failed';
        const diagnostics = Array.isArray(errPayload.diagnostics) ? errPayload.diagnostics : [];
        throw new LqlCompilationError(err.statusCode, message, diagnostics);
      }
      throw err;
    }
    let payload: unknown;
    try {
      payload = JSON.parse(res.body) as unknown;
    } catch {
      throw new LqlCompilationError(res.statusCode, 'invalid LQL compiler response');
    }
    const body = payload && typeof payload === 'object' ? payload as Record<string, unknown> : {};
    return {
      columns: Array.isArray(body.columns) ? body.columns.filter((column): column is string => typeof column === 'string') : [],
      rows: Array.isArray(body.rows) ? body.rows.filter((row): row is Record<string, unknown> => Boolean(row) && typeof row === 'object') : [],
      duration_ms: typeof body.duration_ms === 'number' ? body.duration_ms : undefined,
    };
  }
  // --- Collector Admin API methods ---

  /** Validate an event against the collector schema. */
  async validate(event: Record<string, any>): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.validate.method,
      this.routePath(COLLECTOR_ROUTES.validate, COLLECTOR_ROUTES.validate.path),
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
    const res = await this.request(
      COLLECTOR_ROUTES.query.method,
      this.routePath(COLLECTOR_ROUTES.query, COLLECTOR_ROUTES.query.path),
      Buffer.from(JSON.stringify(query), 'utf-8'),
    );
    return JSON.parse(res.body);
  }

  /** Tail events from the collector (streaming stub). */
  async tail(query?: Record<string, unknown>): Promise<unknown> {
    const params = query
      ? `?${new URLSearchParams(Object.entries(query).map(([key, value]) => [key, String(value)])).toString()}`
      : '';
    const res = await this.request(
      COLLECTOR_ROUTES.tail.method,
      `${this.routePath(COLLECTOR_ROUTES.tail, COLLECTOR_ROUTES.tail.path)}${params}`,
    );
    return JSON.parse(res.body);
  }

  /**
   * Delete events from the collector using path-based routes.
   * Accepts an event ID string or an object specifying one of `event_id` (or `id`),
   * `tenant_id`, or `user_id` (with optional `reason`). Bare filter objects are
   * rejected instead of sending `DELETE /events` which triggers `invalid_path`.
   */
  async delete(query: string | Record<string, any>): Promise<any> {
    if (typeof query === 'string') {
      return this.deleteEvent(query);
    }
    const reason = typeof query?.reason === 'string' && query.reason.trim() !== ''
      ? Buffer.from(JSON.stringify({ reason: query.reason.trim() }), 'utf-8')
      : undefined;
    const eventId = typeof query?.event_id === 'string' ? query.event_id.trim()
      : (typeof query?.id === 'string' ? query.id.trim() : '');
    if (eventId) {
      const res = await this.request(
        COLLECTOR_ROUTES.delete_event.method,
        this.routePath(COLLECTOR_ROUTES.delete_event, `/events/${encodeURIComponent(eventId)}`),
        reason,
      );
      return JSON.parse(res.body);
    }
    const tenantId = typeof query?.tenant_id === 'string' ? query.tenant_id.trim() : '';
    if (tenantId) {
      const res = await this.request(
        COLLECTOR_ROUTES.delete_by_tenant.method,
        this.routePath(COLLECTOR_ROUTES.delete_by_tenant, `/events/by-tenant/${encodeURIComponent(tenantId)}`),
        reason,
      );
      return JSON.parse(res.body);
    }
    const userId = typeof query?.user_id === 'string' ? query.user_id.trim() : '';
    if (userId) {
      const res = await this.request(
        COLLECTOR_ROUTES.delete_by_user.method,
        this.routePath(COLLECTOR_ROUTES.delete_by_user, `/events/by-user/${encodeURIComponent(userId)}`),
        reason,
      );
      return JSON.parse(res.body);
    }
    throw new Error('delete requires event_id, tenant_id, or user_id');
  }

  /** Delete a single event by event ID. */
  async deleteEvent(eventId: string, reason?: string): Promise<any> {
    const trimmed = eventId.trim();
    if (!trimmed) throw new Error('deleteEvent requires a non-empty eventId');
    const body = reason && reason.trim() !== '' ? Buffer.from(JSON.stringify({ reason: reason.trim() }), 'utf-8') : undefined;
    const res = await this.request(
      COLLECTOR_ROUTES.delete_event.method,
      this.routePath(COLLECTOR_ROUTES.delete_event, `/events/${encodeURIComponent(trimmed)}`),
      body,
    );
    return JSON.parse(res.body);
  }

  /** Delete events for a tenant ID. */
  async deleteByTenant(tenantId: string, reason?: string): Promise<any> {
    const trimmed = tenantId.trim();
    if (!trimmed) throw new Error('deleteByTenant requires a non-empty tenantId');
    const body = reason && reason.trim() !== '' ? Buffer.from(JSON.stringify({ reason: reason.trim() }), 'utf-8') : undefined;
    const res = await this.request(
      COLLECTOR_ROUTES.delete_by_tenant.method,
      this.routePath(COLLECTOR_ROUTES.delete_by_tenant, `/events/by-tenant/${encodeURIComponent(trimmed)}`),
      body,
    );
    return JSON.parse(res.body);
  }

  /** Delete events for a user ID. */
  async deleteByUser(userId: string, reason?: string): Promise<any> {
    const trimmed = userId.trim();
    if (!trimmed) throw new Error('deleteByUser requires a non-empty userId');
    const body = reason && reason.trim() !== '' ? Buffer.from(JSON.stringify({ reason: reason.trim() }), 'utf-8') : undefined;
    const res = await this.request(
      COLLECTOR_ROUTES.delete_by_user.method,
      this.routePath(COLLECTOR_ROUTES.delete_by_user, `/events/by-user/${encodeURIComponent(trimmed)}`),
      body,
    );
    return JSON.parse(res.body);
  }

  /** Replay events from the collector. */
  async replay(query: Record<string, any>): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.replay.method,
      this.routePath(COLLECTOR_ROUTES.replay, COLLECTOR_ROUTES.replay.path),
      Buffer.from(JSON.stringify(query), 'utf-8'),
    );
    return JSON.parse(res.body);
  }

  /** List DLQ entries. */
  async dlqList(query?: Record<string, any>): Promise<any> {
    const basePath = this.routePath(COLLECTOR_ROUTES.dlq_list, COLLECTOR_ROUTES.dlq_list.path);
    const res = await this.request(
      COLLECTOR_ROUTES.dlq_list.method,
      `${basePath}${query ? '?' + new URLSearchParams(query as any).toString() : ''}`,
    );
    return JSON.parse(res.body);
  }

  /** Read a DLQ entry by ID. */
  async dlqRead(id: string): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.dlq_read.method,
      this.routePath(COLLECTOR_ROUTES.dlq_read, `/dlq/${encodeURIComponent(id)}`),
    );
    return JSON.parse(res.body);
  }

  /** Replay a single DLQ entry by ID. */
  async dlqReplay(id: string): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.dlq_replay.method,
      this.routePath(COLLECTOR_ROUTES.dlq_replay, `/dlq/${encodeURIComponent(id)}/replay`),
    );
    return JSON.parse(res.body);
  }

  /** Replay all DLQ entries. */
  async dlqReplayAll(): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.dlq_replay_all.method,
      this.routePath(COLLECTOR_ROUTES.dlq_replay_all, COLLECTOR_ROUTES.dlq_replay_all.path),
    );
    return JSON.parse(res.body);
  }

  /** Create an API key. */
  async keysCreate(name: string, scopes?: string[]): Promise<any> {
    const body = JSON.stringify({ name, scopes: scopes || ['ingest'] });
    const res = await this.request(
      COLLECTOR_ROUTES.keys_create.method,
      this.routePath(COLLECTOR_ROUTES.keys_create, COLLECTOR_ROUTES.keys_create.path),
      Buffer.from(body, 'utf-8'),
    );
    return JSON.parse(res.body);
  }

  /** Revoke an API key. */
  async keysRevoke(id: string): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.keys_revoke.method,
      this.routePath(COLLECTOR_ROUTES.keys_revoke, `/keys/${encodeURIComponent(id)}`),
    );
    return JSON.parse(res.body);
  }

  /** Rotate an API key. */
  async keysRotate(id: string): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.keys_rotate.method,
      this.routePath(COLLECTOR_ROUTES.keys_rotate, `/keys/${encodeURIComponent(id)}/rotate`),
    );
    return JSON.parse(res.body);
  }

  /** List configured sinks. */
  async sinksList(): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.sinks_list.method,
      this.routePath(COLLECTOR_ROUTES.sinks_list, COLLECTOR_ROUTES.sinks_list.path),
    );
    return JSON.parse(res.body);
  }

  /** Test a configured sink. */
  async sinksTest(name: string): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.sinks_test.method,
      this.routePath(COLLECTOR_ROUTES.sinks_test, `/sinks/${encodeURIComponent(name)}/test`),
    );
    return JSON.parse(res.body);
  }

  /** Validate an event governance policy. */
  async policyValidate(policy: Record<string, any>): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.policy_validate.method,
      this.routePath(COLLECTOR_ROUTES.policy_validate, COLLECTOR_ROUTES.policy_validate.path),
      Buffer.from(JSON.stringify(policy), 'utf-8'),
    );
    return JSON.parse(res.body);
  }

  /** Check an event against the active schema. */
  async schemaCheck(event: Record<string, any>): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.schema_check.method,
      this.routePath(COLLECTOR_ROUTES.schema_check, COLLECTOR_ROUTES.schema_check.path),
      Buffer.from(JSON.stringify(event), 'utf-8'),
    );
    return JSON.parse(res.body);
  }

  /** Publish schema metadata. */
  async schemaPublish(schema: Record<string, any>): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.schema_publish.method,
      this.routePath(COLLECTOR_ROUTES.schema_publish, COLLECTOR_ROUTES.schema_publish.path),
      Buffer.from(JSON.stringify(schema), 'utf-8'),
    );
    return JSON.parse(res.body);
  }

  /** Apply retention policy immediately. */
  async retentionApply(policy?: Record<string, any>): Promise<any> {
    const res = await this.request(
      COLLECTOR_ROUTES.retention_apply.method,
      this.routePath(COLLECTOR_ROUTES.retention_apply, COLLECTOR_ROUTES.retention_apply.path),
      Buffer.from(JSON.stringify(policy || {}), 'utf-8'),
    );
    return JSON.parse(res.body);
  }

  private collectorPath(path: string): string {
    return this.collectorName
      ? `/collectors/${encodeURIComponent(this.collectorName)}${path}`
      : path;
  }

  private routePath(route: CollectorRoute, resolvedPath: string): string {
    return route.scope === 'dataRoute' ? this.collectorPath(resolvedPath) : resolvedPath;
  }

  private get(path: string): Promise<{ statusCode: number; body: string }> {
    return this.request('GET', path);
  }

  private request(method: string, path: string, body?: Buffer, extraHeaders?: Record<string, string>): Promise<{ statusCode: number; body: string }> {
    return new Promise((resolve, reject) => {
      let settled = false;
      const finishResolve = (val: { statusCode: number; body: string }) => {
        if (!settled) {
          settled = true;
          resolve(val);
        }
      };
      const finishReject = (err: Error) => {
        if (!settled) {
          settled = true;
          reject(err);
        }
      };

      const url = new URL(`${this.url}${path}`);
      const isHttps = url.protocol === 'https:';
      const mod = isHttps ? https : http;

      const headers: Record<string, string> = { ...extraHeaders };
      const hasContentType = Object.keys(headers).some((k) => k.toLowerCase() === 'content-type');
      if (body && !hasContentType) {
        headers['Content-Type'] = 'application/json';
      }
      if (this.apiKey && !headers[this.authHeader]) headers[this.authHeader] =
        this.authHeader.toLowerCase() === 'authorization' ? `Bearer ${this.apiKey}` : this.apiKey;
      if (!this.apiKey && this.username && (this.password || isPublicDSNUsername(this.username)) && !headers.Authorization) {
        headers.Authorization = `Basic ${Buffer.from(`${this.username}:${this.password}`, 'utf8').toString('base64')}`;
      }
      if (body) headers['Content-Length'] = body.length.toString();

      const req = mod.request({
        hostname: url.hostname,
        port: url.port || (isHttps ? 443 : 80),
        path: url.pathname + url.search,
        method,
        headers,
        timeout: this.timeout,
      }, (res) => {
        const chunks: Buffer[] = [];
        let totalBytes = 0;
        res.on('data', (chunk: Buffer) => {
          totalBytes += chunk.length;
          if (totalBytes > MAX_COLLECTOR_RESPONSE_BYTES) {
            res.destroy();
            req.destroy();
            finishReject(new Error(`collector response exceeds ${MAX_COLLECTOR_RESPONSE_BYTES} bytes`));
            return;
          }
          chunks.push(chunk);
        });
        res.on('error', (err: Error) => finishReject(err));
        res.on('end', () => {
          const statusCode = res.statusCode || 0;
          const responseBody = Buffer.concat(chunks).toString('utf8');
          if (statusCode >= 400) {
            finishReject(new CollectorHttpError(statusCode, responseBody));
            return;
          }
          finishResolve({ statusCode, body: responseBody });
        });
      });

      req.on('error', (err: Error) => finishReject(err));
      req.on('timeout', () => { req.destroy(); finishReject(new Error('timeout')); });
      if (body) req.write(body);
      req.end();
    });
  }
}
