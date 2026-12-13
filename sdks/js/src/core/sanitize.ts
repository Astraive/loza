import type { Event } from './event.ts';
import { secureHash } from '../redaction/redactor.ts';

export interface SanitizeLimits {
  maxFieldBytes?: number;
  maxAttrCount?: number;
  maxAttrsDepth?: number;
}

const textEncoder = new TextEncoder();

/** Truncate a string to at most maxBytes UTF-8 bytes without splitting codepoints. */
function truncateUTF8(value: string, maxBytes: number): string {
  if (maxBytes <= 0) return value;
  const encoded = textEncoder.encode(value);
  if (encoded.byteLength <= maxBytes) return value;
  let bytes = 0;
  let end = 0;
  for (const ch of value) {
    const chBytes = textEncoder.encode(ch).byteLength;
    if (bytes + chBytes > maxBytes) break;
    bytes += chBytes;
    end += ch.length;
  }
  return value.slice(0, end);
}

function isPlainObject(value: unknown): value is Record<string, any> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === null || proto === Object.prototype;
}

const GROUP_PREFIXES = new Set(['user', 'tenant', 'http', 'resource']);

function sanitizeValue(
  value: any,
  depth: number,
  maxFieldBytes: number,
  maxAttrsDepth: number,
  seen: WeakSet<object>,
): any {
  if (typeof value === 'string') {
    return maxFieldBytes > 0 ? truncateUTF8(value, maxFieldBytes) : value;
  }
  if (value === null || typeof value !== 'object') {
    return value;
  }
  if (seen.has(value)) {
    return value;
  }
  if (Array.isArray(value)) {
    seen.add(value);
    const out = value.map(item =>
      sanitizeValue(item, depth, maxFieldBytes, maxAttrsDepth, seen),
    );
    seen.delete(value);
    return out;
  }
  if (isPlainObject(value)) {
    if (maxAttrsDepth > 0 && depth >= maxAttrsDepth) {
      return {};
    }
    seen.add(value);
    const out: Record<string, any> = {};
    for (const key of Object.keys(value)) {
      Object.defineProperty(out, key, {
        value: sanitizeValue(value[key], depth + 1, maxFieldBytes, maxAttrsDepth, seen),
        writable: true,
        enumerable: true,
        configurable: true,
      });
    }
    seen.delete(value);
    return out;
  }
  return value;
}

/**
 * Sanitize an event for safe schema encoding.
 * Clones the event, applies sensitive→[REDACTED], hashValue→HMAC-SHA256, drop→delete,
 * and enforces optional security limits (maxAttrCount, maxFieldBytes, maxAttrsDepth).
 * The original event is never mutated.
 */
export function sanitizeEvent(event: Event, limits?: SanitizeLimits): Event {
  const clone = event.clone();

  // Apply sensitive keys → redact values
  for (const key of clone.sensitiveKeys) {
    if (key in clone.attrs) {
      clone.attrs[key] = '[REDACTED]';
    }
  }

  // Apply hash keys → keyed HMAC-SHA256 hash values
  for (const key of clone.hashKeys) {
    if (key in clone.attrs) {
      const val = clone.attrs[key];
      // Coerce non-strings (numbers, bigints, booleans, objects, etc.) before
      // hashing so sensitive values are never emitted in cleartext.
      clone.attrs[key] = secureHash(val);
    }
  }

  // Remove dropped keys
  for (const key of clone.droppedKeys) {
    delete clone.attrs[key];
  }

  if (limits) {
    const maxAttrCount = limits.maxAttrCount ?? 0;
    const maxFieldBytes = limits.maxFieldBytes ?? 0;
    const maxAttrsDepth = limits.maxAttrsDepth ?? 0;

    // Enforce maxAttrCount
    if (maxAttrCount > 0) {
      const keys = Object.keys(clone.attrs);
      if (keys.length > maxAttrCount) {
        const trimmed: Record<string, any> = {};
        for (let i = 0; i < maxAttrCount; i++) {
          const k = keys[i];
          Object.defineProperty(trimmed, k, {
            value: clone.attrs[k],
            writable: true,
            enumerable: true,
            configurable: true,
          });
        }
        trimmed._truncated = true;
        clone.attrs = trimmed;
      }
    }

    // Enforce maxFieldBytes and maxAttrsDepth
    if (maxFieldBytes > 0 || maxAttrsDepth > 0) {
      const sanitizedAttrs: Record<string, any> = {};
      const seen = new WeakSet<object>();
      for (const key of Object.keys(clone.attrs)) {
        const dotIdx = key.indexOf('.');
        const isGroupRouted = dotIdx > 0 && GROUP_PREFIXES.has(key.substring(0, dotIdx));
        const keyDepth = isGroupRouted ? 1 : key.split('.').length;
        if (maxAttrsDepth > 0 && keyDepth > maxAttrsDepth) {
          continue;
        }
        Object.defineProperty(sanitizedAttrs, key, {
          value: sanitizeValue(clone.attrs[key], keyDepth, maxFieldBytes, maxAttrsDepth, seen),
          writable: true,
          enumerable: true,
          configurable: true,
        });
      }
      clone.attrs = sanitizedAttrs;

      if (maxFieldBytes > 0 && clone.message) {
        clone.message = truncateUTF8(clone.message, maxFieldBytes);
      }
    }
  }

  return clone;
}
