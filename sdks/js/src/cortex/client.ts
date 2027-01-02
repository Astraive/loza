import http from 'node:http';
import https from 'node:https';
import {
  CORTEX_BEARER_AUTH_HEADER,
  CORTEX_BEARER_AUTH_PREFIX,
  CORTEX_DEFAULT_AUTH_HEADER,
  CORTEX_DEFAULT_TIMEOUT_MS,
  CORTEX_HEALTH_EXPECTED_BODY,
  CORTEX_HEALTH_PATH,
  CORTEX_INGEST_BATCH_PATH,
  CORTEX_LOOPBACK_HOSTS,
  CORTEX_MAX_RESPONSE_BYTES,
  CORTEX_METRICS_PATH,
  CORTEX_READY_EXPECTED_STATUS,
  CORTEX_READY_PATH,
  CORTEX_RECONSTRUCT_PATH,
  CORTEX_RECORD_FEEDBACK_PATH,
  CORTEX_RECORD_REMEDIATION_PATH,
} from '../generated/cortex-contract.ts';

/** Loopback hosts are the only plaintext endpoints where sending a credential is safe. */
function isLoopbackHost(hostname: string): boolean {
  const host = hostname.replace(/^\[|\]$/g, '').toLowerCase();
  return CORTEX_LOOPBACK_HOSTS.has(host);
}

export interface CortexClientOptions {
  url: string;
  apiKey?: string;
  authHeader?: string;
  timeout?: number;
  maxResponseBytes?: number;
}

export interface ReconstructionResult {
  incident_id: string;
  timestamp: string;
  related_events: any[];
  causal_chain: any[];
  similar_past_incidents: any[];
  suggested_remediations: any[];
  related_services: string[];
  symptoms: any[];
  confidence: number;
  explain: string;
}

export interface GraphResult {
  nodes: any[];
  edges: any[];
}

export interface Remediation {
  remediation_id?: string;
  incident_id: string;
  action: string;
  timestamp?: string;
  operator?: string;
  attributes?: Record<string, any>;
}

export interface Feedback {
  feedback_id?: string;
  remediation_id?: string;
  incident_id: string;
  outcome: string;
  time_to_resolve_seconds?: number;
  timestamp?: string;
  notes?: string;
}

// --- Normalization ---

function normalizeTimestamp(ts: string): string {
  ts = (ts || '').trim();
  return ts || new Date().toISOString();
}

/** Normalize an IncidentContext: trim strings, clamp confidence, fill empty timestamps. */
export function normalizeIncidentContext(ctx: any): void {
  if (!ctx) return;
  ctx.incident_id = (ctx.incident_id || '').trim();
  ctx.timestamp = normalizeTimestamp(ctx.timestamp);
  if (typeof ctx.confidence === 'number') {
    ctx.confidence = Math.max(0, Math.min(1, ctx.confidence));
  }
  if (Array.isArray(ctx.related_services)) {
    ctx.related_services = ctx.related_services.map((s: string) => (s || '').trim());
  }
}

/** Normalize GraphView: trim node IDs. */
export function normalizeGraphView(gv: any): void {
  if (!gv) return;
  for (const node of gv.nodes || []) {
    if (node && typeof node.id === 'string') node.id = node.id.trim();
  }
}

/**
 * Normalize Remediation: trim strings, normalize a supplied timestamp.
 *
 * Optional fields that the caller omitted are left untouched — they are never
 * injected as '' or as the current time into a caller-owned object.
 */
export function normalizeRemediation(r: any): void {
  if (!r) return;
  if (r.remediation_id !== undefined) r.remediation_id = (r.remediation_id || '').trim();
  r.incident_id = (r.incident_id || '').trim();
  r.action = (r.action || '').trim();
  if (r.operator !== undefined) r.operator = (r.operator || '').trim();
  if (r.timestamp !== undefined) r.timestamp = normalizeTimestamp(r.timestamp);
}

// --- Validation ---

/** Validate IncidentContext has required fields. */
export function validateIncidentContext(ctx: any): void {
  if (!ctx) throw new Error('cortex: incident context is nil');
  if (!ctx.incident_id) throw new Error('cortex: incident_id is required');
  if (!ctx.timestamp) throw new Error('cortex: timestamp is required');
  if (typeof ctx.confidence === 'number' && (ctx.confidence < 0 || ctx.confidence > 1)) {
    throw new Error(`cortex: confidence must be in [0.0, 1.0], got ${ctx.confidence}`);
  }
}

/** Validate GraphView has valid structure. */
export function validateGraphView(gv: any): void {
  if (!gv) throw new Error('cortex: graph view is nil');
  for (let i = 0; i < (gv.nodes || []).length; i++) {
    if (!gv.nodes[i] || !gv.nodes[i].id) throw new Error(`cortex: node ${i} missing 'id'`);
  }
  for (let i = 0; i < (gv.edges || []).length; i++) {
    const edge = gv.edges[i];
    if (!edge || (!edge.source && !edge.from_node_id)) {
      throw new Error(`cortex: edge ${i} missing 'source' or 'from_node_id'`);
    }
    if (!edge.target && !edge.to_node_id) {
      throw new Error(`cortex: edge ${i} missing 'target' or 'to_node_id'`);
    }
  }
}

/** Validate Remediation has required fields. */
export function validateRemediation(r: any): void {
  if (!r) throw new Error('cortex: remediation is nil');
  if (!r.incident_id) throw new Error('cortex: incident_id is required');
  if (!r.action) throw new Error('cortex: action is required');
}

/** Validate Feedback has required fields. */
export function validateFeedback(f: any): void {
  if (!f) throw new Error('cortex: feedback is nil');
  if (!f.incident_id) throw new Error('cortex: incident_id is required');
  if (!f.outcome) throw new Error('cortex: outcome is required');
}

/** Error thrown when cortex responds with a non-success HTTP status. */
export class CortexHttpError extends Error {
  readonly status: number;
  readonly body: string;

  constructor(status: number, body: string) {
    const detail = body.length > 1000 ? `${body.slice(0, 1000)}…` : body;
    super(`cortex returned ${status}: ${detail}`);
    this.name = 'CortexHttpError';
    this.status = status;
    this.body = body;
  }
}

/** Client for loza-cortex HTTP API. */
export class CortexClient {
  private url: string;
  private apiKey: string;
  private authHeader: string;
  private timeout: number;
  private maxResponseBytes: number;

  constructor(opts: CortexClientOptions) {
    const endpoint = new URL(opts.url);
    if (endpoint.protocol !== 'http:' && endpoint.protocol !== 'https:') {
      throw new Error('cortex: URL must use HTTP(S)');
    }
    if (endpoint.username || endpoint.password) {
      throw new Error('cortex: credentials must not be embedded in the URL');
    }
    const apiKey = opts.apiKey || '';
    if (apiKey && endpoint.protocol === 'http:' && !isLoopbackHost(endpoint.hostname)) {
      throw new Error('invalid CortexClient options: API keys require HTTPS (HTTP is allowed only for localhost)');
    }
    this.url = endpoint.toString().replace(/\/$/, '');
    this.apiKey = apiKey;
    const configuredHeader = (opts.authHeader || '').trim();
    this.authHeader = configuredHeader || CORTEX_DEFAULT_AUTH_HEADER;
    this.timeout = opts.timeout || CORTEX_DEFAULT_TIMEOUT_MS;
    this.maxResponseBytes = opts.maxResponseBytes || CORTEX_MAX_RESPONSE_BYTES;
  }

  /** Check if cortex is healthy. */
  async health(): Promise<boolean> {
    try {
      const res = await this.get(CORTEX_HEALTH_PATH);
      return res.statusCode === 200 && res.body.trim() === CORTEX_HEALTH_EXPECTED_BODY;
    } catch {
      return false;
    }
  }

  /** Check if cortex is ready. */
  async ready(): Promise<boolean> {
    try {
      const res = await this.get(CORTEX_READY_PATH);
      if (res.statusCode !== 200) return false;
      const parsed = JSON.parse(res.body);
      return parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed) && parsed.status === CORTEX_READY_EXPECTED_STATUS;
    } catch {
      return false;
    }
  }

  /** Fetch Prometheus metrics from cortex. */
  async metrics(): Promise<string> {
    const res = await this.get(CORTEX_METRICS_PATH);
    return res.body;
  }

  /** Ingest events into cortex. */
  async ingestBatch(events: Record<string, any>[]): Promise<void> {
    await this.post(CORTEX_INGEST_BATCH_PATH, { events });
  }

  /** Ingest events as NDJSON. */
  async ingestJsonl(events: Record<string, any>[]): Promise<void> {
    const body = events.map(e => JSON.stringify(e)).join('\n');
    await this.request('POST', '/events/jsonl', body, 'application/x-ndjson');
  }

  /** Reconstruct incident context. */
  async reconstruct(incidentId: string, mode: string = 'fast'): Promise<ReconstructionResult> {
    const res = await this.post(CORTEX_RECONSTRUCT_PATH, { incident_id: incidentId, mode });
    const result = JSON.parse(res.body);
    normalizeIncidentContext(result);
    validateIncidentContext(result);
    return result;
  }

  /** Reconstruct incident context using the URL-path variant with query-param mode. */
  async reconstructIncident(incidentId: string, mode: string = 'fast'): Promise<ReconstructionResult> {
    const query = mode ? `?mode=${encodeURIComponent(mode)}` : '';
    const res = await this.post(`/incidents/${encodeURIComponent(incidentId)}/reconstruct${query}`, { mode });
    const result = JSON.parse(res.body);
    normalizeIncidentContext(result);
    validateIncidentContext(result);
    return result;
  }

  /** Find incidents similar to the given one. */
  async similarIncidents(incidentId: string, limit: number = 10): Promise<any[]> {
    const res = await this.post(CORTEX_RECONSTRUCT_PATH, { incident_id: incidentId, mode: 'fast', limit });
    const data = JSON.parse(res.body);
    normalizeIncidentContext(data);
    validateIncidentContext(data);
    const items = data.similar_incidents || data.similar_past_incidents || [];
    return limit > 0 ? items.slice(0, limit) : items;
  }

  /** Get service dependency graph. */
  async serviceGraph(service: string, depth?: number): Promise<GraphResult> {
    const query = typeof depth === 'number' && Number.isFinite(depth) && depth > 0
      ? `?depth=${Math.trunc(depth)}`
      : '';
    const res = await this.get(`/graph/service/${encodeURIComponent(service)}${query}`);
    const result = JSON.parse(res.body);
    normalizeGraphView(result);
    validateGraphView(result);
    return result;
  }

  /** Get incident graph. */
  async incidentGraph(incidentId: string, depth?: number): Promise<GraphResult> {
    const query = typeof depth === 'number' && Number.isFinite(depth) && depth > 0
      ? `?depth=${Math.trunc(depth)}`
      : '';
    const res = await this.get(`/graph/incident/${encodeURIComponent(incidentId)}${query}`);
    const result = JSON.parse(res.body);
    normalizeGraphView(result);
    validateGraphView(result);
    return result;
  }

  /** Record remediation action. */
  async recordRemediation(data: Remediation): Promise<void> {
    // Normalize a copy so the caller-owned object is never mutated in place.
    const normalized: Remediation = { ...data };
    normalizeRemediation(normalized);
    validateRemediation(normalized);
    await this.post(CORTEX_RECORD_REMEDIATION_PATH, normalized);
  }

  /** Record incident feedback. */
  async recordFeedback(data: Feedback): Promise<void> {
    validateFeedback(data);
    await this.post(CORTEX_RECORD_FEEDBACK_PATH, data);
  }

  private get(path: string): Promise<{ statusCode: number; body: string }> {
    return this.request('GET', path);
  }

  private post(path: string, body: any): Promise<{ statusCode: number; body: string }> {
    return this.request('POST', path, JSON.stringify(body));
  }

  private request(method: string, path: string, body?: string, contentType?: string): Promise<{ statusCode: number; body: string }> {
    return new Promise((resolve, reject) => {
      const url = new URL(`${this.url}${path}`);
      const isHttps = url.protocol === 'https:';
      const mod = isHttps ? https : http;

      const headers: Record<string, string> = {};
      // Never attach the credential to a non-TLS request to a remote host.
      if (this.apiKey && (isHttps || isLoopbackHost(url.hostname))) {
        if (
          this.authHeader.toLowerCase() === CORTEX_BEARER_AUTH_HEADER.toLowerCase() &&
          !this.apiKey.toLowerCase().startsWith(CORTEX_BEARER_AUTH_PREFIX.toLowerCase())
        ) {
          headers[this.authHeader] = `${CORTEX_BEARER_AUTH_PREFIX}${this.apiKey}`;
        } else {
          headers[this.authHeader] = this.apiKey;
        }
      }
      if (body) {
        headers['Content-Type'] = contentType || 'application/json';
        headers['Content-Length'] = Buffer.byteLength(body).toString();
      }

      const req = mod.request({
        hostname: url.hostname,
        port: url.port || (isHttps ? 443 : 80),
        path: `${url.pathname}${url.search}`,
        method,
        headers,
        timeout: this.timeout,
      }, (res) => {
        const chunks: Buffer[] = [];
        let bytes = 0;
        let overflowed = false;
        res.on('data', (chunk: Buffer) => {
          bytes += chunk.length;
          if (bytes > this.maxResponseBytes) {
            overflowed = true;
            const err = new Error(`response exceeds ${this.maxResponseBytes} bytes`);
            req.destroy();
            reject(err);
            return;
          }
          chunks.push(chunk);
        });
        res.on('end', () => {
          if (overflowed) return;
          const statusCode = res.statusCode || 0;
          const body = Buffer.concat(chunks).toString('utf8');
          if (statusCode >= 300) {
            reject(new CortexHttpError(statusCode, body));
            return;
          }
          resolve({ statusCode, body });
        });
      });

      req.on('error', reject);
      req.on('timeout', () => { req.destroy(); reject(new Error('timeout')); });
      if (body) req.write(body);
      req.end();
    });
  }
}
