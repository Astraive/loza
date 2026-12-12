/**
 * Zero-dependency W3C Trace Context (traceparent / tracestate) parser,
 * validator, generator, and HTTP header propagation helpers.
 *
 * Uses only standard Web/ECMAScript APIs so it remains compatible with
 * Edge runtimes (Next.js Edge Middleware, Cloudflare Workers, Hono, etc.).
 */

const HEX_2 = /^[0-9a-f]{2}$/;
const HEX_16 = /^[0-9a-f]{16}$/;
const HEX_32 = /^[0-9a-f]{32}$/;
const ZERO_TRACE_ID = '00000000000000000000000000000000';
const ZERO_SPAN_ID = '0000000000000000';

export interface ParsedTraceParent {
  version: string;
  traceId: string;
  parentId: string;
  traceFlags: string;
}

export interface ExtractedTraceContext {
  requestId: string;
  traceId: string;
  spanId: string;
  parentId: string;
  traceFlags: string;
  traceState: string;
  fromTraceParent: boolean;
}

export interface TraceContextSource {
  requestId?: string;
  traceId?: string;
  spanId?: string;
  traceFlags?: string;
  traceState?: string;
}

/** Check whether a trace ID is a valid W3C 32-lowercase-hex non-zero value. */
export function isValidTraceId(value: string | null | undefined): boolean {
  return typeof value === 'string' && HEX_32.test(value) && value !== ZERO_TRACE_ID;
}

/** Check whether a span/parent ID is a valid W3C 16-lowercase-hex non-zero value. */
export function isValidSpanId(value: string | null | undefined): boolean {
  return typeof value === 'string' && HEX_16.test(value) && value !== ZERO_SPAN_ID;
}

/**
 * Parse and validate a W3C `traceparent` header value.
 *
 * Rejects version `ff`, all-zero trace-id, all-zero parent-id, non-lowercase
 * hex, and wrong field lengths (version `00` must have exactly 4 parts).
 */
export function parseTraceParent(header: string | null | undefined): ParsedTraceParent | null {
  if (typeof header !== 'string') return null;
  const trimmed = header.trim();
  if (!trimmed) return null;

  const parts = trimmed.split('-');
  if (parts.length < 4) return null;

  const [version, traceId, parentId, traceFlags] = parts;
  if (!version || !traceId || !parentId || !traceFlags) return null;
  if (!HEX_2.test(version) || version === 'ff') return null;
  if (version === '00' && parts.length !== 4) return null;
  if (!isValidTraceId(traceId)) return null;
  if (!isValidSpanId(parentId)) return null;
  if (!HEX_2.test(traceFlags)) return null;

  return { version, traceId, parentId, traceFlags };
}

function randomHexBytes(byteLength: number): string {
  const bytes = new Uint8Array(byteLength);
  const cryptoObj = globalThis.crypto;
  if (cryptoObj && typeof cryptoObj.getRandomValues === 'function') {
    cryptoObj.getRandomValues(bytes);
  } else {
    for (let i = 0; i < byteLength; i++) {
      bytes[i] = Math.floor(Math.random() * 256);
    }
  }
  let allZero = true;
  let hex = '';
  for (let i = 0; i < byteLength; i++) {
    const b = bytes[i]!;
    if (b !== 0) allZero = false;
    hex += b.toString(16).padStart(2, '0');
  }
  if (allZero) {
    bytes[byteLength - 1] = 1;
    hex = hex.slice(0, -2) + '01';
  }
  return hex;
}

/** Generate a valid W3C 32-lowercase-hex non-zero trace ID. */
export function generateTraceId(): string {
  return randomHexBytes(16);
}

/** Generate a valid W3C 16-lowercase-hex non-zero span ID. */
export function generateSpanId(): string {
  return randomHexBytes(8);
}

/** Format a W3C `traceparent` header value, or return `''` if IDs are not valid W3C hex. */
export function formatTraceParent(
  traceId: string | null | undefined,
  spanId: string | null | undefined,
  traceFlags = '01',
): string {
  if (!isValidTraceId(traceId) || !isValidSpanId(spanId)) return '';
  const flags = typeof traceFlags === 'string' && HEX_2.test(traceFlags) ? traceFlags : '01';
  return `00-${traceId}-${spanId}-${flags}`;
}

function coerceHeaderValue(value: unknown, joinMultiple: boolean): string {
  if (typeof value === 'string') return value.trim();
  if (Array.isArray(value)) {
    const parts = value
      .filter((v): v is string => typeof v === 'string')
      .map((v) => v.trim())
      .filter(Boolean);
    if (parts.length === 0) return '';
    return joinMultiple ? parts.join(',') : parts[0]!;
  }
  return '';
}

/**
 * Read a header case-insensitively from a Web `Headers` object, a header
 * getter function `(name: string) => string | undefined`, or a plain record.
 */
export function getHeaderValue(headers: unknown, name: string, joinMultiple = false): string {
  if (!headers) return '';
  const lowerName = name.toLowerCase();

  if (typeof headers === 'function') {
    try {
      return coerceHeaderValue((headers as (n: string) => unknown)(lowerName), joinMultiple);
    } catch {
      return '';
    }
  }

  if (typeof headers === 'object') {
    const maybeHeaders = headers as Record<string, unknown> & { get?: (n: string) => unknown };
    if (typeof maybeHeaders.get === 'function') {
      try {
        return coerceHeaderValue(maybeHeaders.get(lowerName), joinMultiple);
      } catch {
        return '';
      }
    }

    if (lowerName in maybeHeaders) {
      return coerceHeaderValue(maybeHeaders[lowerName], joinMultiple);
    }
    for (const [k, v] of Object.entries(maybeHeaders)) {
      if (k.toLowerCase() === lowerName) {
        return coerceHeaderValue(v, joinMultiple);
      }
    }
  }

  return '';
}

/**
 * Extract W3C Trace Context (`traceparent` and `tracestate`) from inbound HTTP
 * headers with safe fallback to `x-trace-id`, `x-request-id`, or freshly
 * generated W3C trace and span IDs.
 */
export function extractTraceContext(headers: unknown): ExtractedTraceContext {
  const requestId = getHeaderValue(headers, 'x-request-id');
  const rawTraceParent = getHeaderValue(headers, 'traceparent');
  const parsed = parseTraceParent(rawTraceParent);

  if (parsed) {
    const traceState = getHeaderValue(headers, 'tracestate', true);
    return {
      requestId,
      traceId: parsed.traceId,
      spanId: generateSpanId(),
      parentId: parsed.parentId,
      traceFlags: parsed.traceFlags,
      traceState,
      fromTraceParent: true,
    };
  }

  const fallbackTraceId = getHeaderValue(headers, 'x-trace-id');
  return {
    requestId,
    traceId: fallbackTraceId || generateTraceId(),
    spanId: generateSpanId(),
    parentId: '',
    traceFlags: '01',
    traceState: '',
    fromTraceParent: false,
  };
}

/**
 * Inject W3C Trace Context (`traceparent`, `tracestate`) and legacy correlation
 * headers (`x-trace-id`, `x-request-id`) into an outbound `Headers` instance or
 * plain header record.
 */
export function injectTraceContext<T extends Headers | Record<string, string>>(
  headers: T,
  source: TraceContextSource | null | undefined,
): T {
  if (!headers || !source) return headers;

  const setHeader = (key: string, value: string): void => {
    if (!value) return;
    if (typeof (headers as Headers).set === 'function') {
      (headers as Headers).set(key, value);
    } else {
      (headers as Record<string, string>)[key] = value;
    }
  };

  if (source.requestId) {
    setHeader('x-request-id', source.requestId);
  }
  if (source.traceId) {
    setHeader('x-trace-id', source.traceId);
  }

  const traceparent = formatTraceParent(source.traceId, source.spanId, source.traceFlags || '01');
  if (traceparent) {
    setHeader('traceparent', traceparent);
    if (source.traceState) {
      setHeader('tracestate', source.traceState);
    }
  }

  return headers;
}
