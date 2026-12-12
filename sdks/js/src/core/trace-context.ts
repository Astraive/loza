import { randomBytes } from 'node:crypto';
import type { Event } from './event.ts';

export interface W3CTraceContext {
  version: string;
  traceId: string;
  spanId: string;
  traceFlags: string;
  tracestate?: string;
}

export interface ExtractedTraceHeaders {
  requestId: string;
  traceId: string;
  spanId: string;
  traceFlags: string;
  traceVersion: string;
  tracestate: string;
  hasTraceparent: boolean;
}

export interface InjectableTraceContext {
  requestId?: string;
  traceId?: string;
  spanId?: string;
  traceFlags?: string;
  tracestate?: string;
  traceVersion?: string;
}

const HEX_RE = /^[0-9a-fA-F]+$/;

function isHexOfLength(value: unknown, len: number): value is string {
  return typeof value === 'string' && value.length === len && HEX_RE.test(value);
}

function isAllZero(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) !== 48) return false;
  }
  return true;
}

export function isValidVersion(version: unknown): version is string {
  return isHexOfLength(version, 2) && version.toLowerCase() !== 'ff';
}

export function isValidTraceId(traceId: unknown): traceId is string {
  return isHexOfLength(traceId, 32) && !isAllZero(traceId);
}

export function isValidSpanId(spanId: unknown): spanId is string {
  return isHexOfLength(spanId, 16) && !isAllZero(spanId);
}

export function isValidTraceFlags(traceFlags: unknown): traceFlags is string {
  return isHexOfLength(traceFlags, 2);
}

/** Return true when traceFlags is valid 2-hex and bit 0 (sampled) is set. */
export function isSampledTraceFlags(traceFlags: unknown): boolean {
  if (!isValidTraceFlags(traceFlags)) return false;
  return (parseInt(traceFlags, 16) & 0x01) === 0x01;
}

/**
 * Parse and validate a W3C `traceparent` header.
 * Rejects version `ff`, all-zero trace_id / span_id, and malformed lengths/characters.
 */
export function parseTraceparent(header: unknown): W3CTraceContext | null {
  if (typeof header !== 'string') return null;
  const parts = header.trim().split('-');
  if (parts.length !== 4) return null;
  const [version, traceId, spanId, flags] = parts;
  if (
    !isValidVersion(version) ||
    !isValidTraceId(traceId) ||
    !isValidSpanId(spanId) ||
    !isValidTraceFlags(flags)
  ) {
    return null;
  }
  return {
    version: version.toLowerCase(),
    traceId: traceId.toLowerCase(),
    spanId: spanId.toLowerCase(),
    traceFlags: flags.toLowerCase(),
  };
}

/**
 * Format a W3C `traceparent` header value, or return null if any field is invalid.
 */
export function formatTraceparent(
  traceId: string,
  spanId: string,
  traceFlags = '01',
  version = '00',
): string | null {
  const effVersion = version || '00';
  const effFlags = traceFlags || '01';
  if (
    !isValidVersion(effVersion) ||
    !isValidTraceId(traceId) ||
    !isValidSpanId(spanId) ||
    !isValidTraceFlags(effFlags)
  ) {
    return null;
  }
  return `${effVersion.toLowerCase()}-${traceId.toLowerCase()}-${spanId.toLowerCase()}-${effFlags.toLowerCase()}`;
}

/** Generate a random non-zero 32-char lowercase hex W3C trace-id. */
export function generateTraceId(): string {
  for (;;) {
    const id = randomBytes(16).toString('hex');
    if (!isAllZero(id)) return id;
  }
}

/** Generate a random non-zero 16-char lowercase hex W3C span-id. */
export function generateSpanId(): string {
  for (;;) {
    const id = randomBytes(8).toString('hex');
    if (!isAllZero(id)) return id;
  }
}

function lookupHeader(headers: unknown, name: string): string {
  if (!headers || typeof headers !== 'object') return '';
  const wanted = name.toLowerCase();

  // Support Fetch Headers API (headers.get)
  if (typeof (headers as { get?: unknown }).get === 'function') {
    const val = (headers as { get: (k: string) => string | null }).get(wanted);
    return typeof val === 'string' ? val.trim() : '';
  }

  for (const [k, v] of Object.entries(headers as Record<string, unknown>)) {
    if (k.toLowerCase() !== wanted) continue;
    if (typeof v === 'string') return v.trim();
    if (Array.isArray(v) && v.length > 0 && typeof v[0] === 'string') {
      return v[0].trim();
    }
  }
  return '';
}

/**
 * Extract W3C Trace Context and LOZA correlation headers case-insensitively.
 * Invalid `traceparent` headers are rejected safely and fall back to legacy `x-trace-id`/`x-span-id`.
 */
export function extractHeaders(headers: unknown): ExtractedTraceHeaders {
  const requestId = lookupHeader(headers, 'x-request-id');
  const rawTraceparent = lookupHeader(headers, 'traceparent');
  const parsed = rawTraceparent ? parseTraceparent(rawTraceparent) : null;

  if (parsed) {
    return {
      requestId,
      traceId: parsed.traceId,
      spanId: parsed.spanId,
      traceFlags: parsed.traceFlags,
      traceVersion: parsed.version,
      tracestate: lookupHeader(headers, 'tracestate'),
      hasTraceparent: true,
    };
  }

  return {
    requestId,
    traceId: lookupHeader(headers, 'x-trace-id'),
    spanId: lookupHeader(headers, 'x-span-id'),
    traceFlags: '',
    traceVersion: '',
    tracestate: '',
    hasTraceparent: false,
  };
}

/**
 * Inject W3C `traceparent`, `tracestate`, and `x-request-id` headers from a LOZA Event or context object.
 */
export function injectHeaders(
  headers: Record<string, string>,
  ctx?: Event | InjectableTraceContext | null,
): Record<string, string> {
  if (!ctx) return headers;
  const requestId = ctx.requestId || '';
  const traceId = ctx.traceId || '';
  let spanId = ctx.spanId || '';
  const traceFlags = ctx.traceFlags || '01';
  const traceVersion = ctx.traceVersion || '00';
  const tracestate = ctx.tracestate || '';

  if (requestId) {
    headers['x-request-id'] = requestId;
  }
  if (traceId) {
    if (isValidTraceId(traceId) && !isValidSpanId(spanId)) {
      spanId = generateSpanId();
    }
    const formatted = formatTraceparent(traceId, spanId, traceFlags, traceVersion);
    if (formatted) {
      headers['traceparent'] = formatted;
    } else {
      headers['x-trace-id'] = traceId;
    }
  }
  if (tracestate) {
    headers['tracestate'] = tracestate;
  }
  return headers;
}
