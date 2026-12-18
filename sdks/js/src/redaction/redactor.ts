import { createHmac, randomBytes } from 'node:crypto';

/** Redactor function type — transforms a payload dict. */
export type Redactor = (payload: Record<string, any>) => Record<string, any>;

const REDACTED = '[REDACTED]';
const HASH_SECRET_ENV = 'LOZA_HASH_SECRET';
const processHashKey: Buffer = randomBytes(32);

const AUTO_DEFAULT_REDACTOR = Symbol('loza.autoDefaultRedactor');

/** Resolve HMAC key: explicit secret > LOZA_HASH_SECRET env var > 32-byte per-process random key. */
function resolveHashKey(secret?: string | Uint8Array): Buffer | Uint8Array {
  if (secret !== undefined) {
    if (typeof secret === 'string') {
      if (secret.length > 0) return Buffer.from(secret, 'utf8');
    } else if (secret.byteLength > 0) {
      return secret;
    }
  }
  const configured = process.env[HASH_SECRET_ENV];
  if (configured && configured.length > 0) {
    return Buffer.from(configured, 'utf8');
  }
  return processHashKey;
}

/**
 * Compute a keyed HMAC-SHA256 raw lowercase hex digest of `value`.
 * Uses `secret` if non-empty, otherwise reads `LOZA_HASH_SECRET`, falling back
 * to a 32-byte cryptographically random per-process key. Never falls back to
 * unkeyed SHA-256.
 */
export function secureHash(value: unknown, secret?: string | Uint8Array): string {
  return createHmac('sha256', resolveHashKey(secret)).update(String(value), 'utf8').digest('hex');
}

/**
 * Convenience alias for redactKeys.
 * Usage: redact('password', 'secret', 'token')
 */
export function redact(...keys: string[]): Redactor {
  return redactKeys(...keys);
}

/** Safety-net keys for obviously sensitive fields. Collector owns full PII policy. */
const DEFAULT_KEYS: Set<string> = new Set([
  'password',
  'passwd',
  'pwd',
  'secret',
  'token',
  'access_token',
  'refresh_token',
  'api_key',
  'apikey',
  'auth',
  'authorization',
  'credential',
  'private_key',
  'client_secret',
]);

/** Split a lowercased key into non-empty segments delimited by _, ., or -. */
function splitKeySegments(key: string): string[] {
  return key
    .toLowerCase()
    .split(/[._-]+/)
    .filter(Boolean);
}

/** Return true when `needle` appears as a contiguous run of segments in `haystack`. */
function containsSegmentRun(haystack: string[], needle: string[]): boolean {
  if (needle.length > haystack.length) return false;
  outer: for (let i = 0; i <= haystack.length - needle.length; i++) {
    for (let j = 0; j < needle.length; j++) {
      if (haystack[i + j] !== needle[j]) continue outer;
    }
    return true;
  }
  return false;
}

/** Pre-split wanted terms once when building a key-based redactor. */
function compileWantedSegments(keys: Iterable<string>): string[][] {
  const result: string[][] = [];
  for (const k of keys) {
    const segs = splitKeySegments(k);
    if (segs.length > 0) result.push(segs);
  }
  return result;
}

/** Case-insensitive contiguous segment-window key match across _, ., and - delimiters. */
function matchesKey(key: string, wantedSegments: string[][]): boolean {
  const keySegments = splitKeySegments(key);
  if (keySegments.length === 0) return false;
  for (const wanted of wantedSegments) {
    if (containsSegmentRun(keySegments, wanted)) return true;
  }
  return false;
}

/** True for objects whose contents are represented by own enumerable string keys.
 *  This covers plain objects (in any realm), Object.create(null) objects and class
 *  instances, while leaving opaque built-ins (Date, Map, Set, RegExp, typed arrays,
 *  ...) untouched so their internal data is not flattened into an empty object. */
function isDictionaryObject(obj: any): boolean {
  return obj !== null && typeof obj === 'object' && Object.prototype.toString.call(obj) === '[object Object]';
}

/** Walk a payload recursively, applying a transform to matching keys. */
function walk(obj: any, transform: (key: string, value: any) => [boolean, any]): any {
  if (Array.isArray(obj)) {
    return obj.map((item) => walk(item, transform));
  }
  if (isDictionaryObject(obj)) {
    const out: Record<string, any> = {};
    for (const [k, v] of Object.entries(obj)) {
      const [keep, newVal] = transform(k, v);
      if (keep) {
        out[k] = walk(newVal, transform);
      }
    }
    return out;
  }
  return obj;
}

/** Default redactor — replaces values of sensitive keys with [REDACTED]. */
export function defaultRedactor(): Redactor {
  return redactKeys(...DEFAULT_KEYS);
}

/** @internal Create a default redactor tagged as preset-installed so Logger can honor security opt-outs. */
export function createAutoDefaultRedactor(): Redactor {
  const fn = defaultRedactor();
  (fn as any)[AUTO_DEFAULT_REDACTOR] = true;
  return fn;
}

/** @internal Report whether `r` was auto-installed by a config preset. */
export function isAutoDefaultRedactor(r: Redactor | null | undefined): boolean {
  return Boolean(r && (r as any)[AUTO_DEFAULT_REDACTOR]);
}

/** Identity redactor that leaves payloads unchanged (explicit opt-out). */
export function noopRedactor(): Redactor {
  return (payload) => payload;
}

/** Redactor that replaces matching key values with [REDACTED]. */
export function redactKeys(...keys: string[]): Redactor {
  const wanted = compileWantedSegments(keys);
  return (payload) =>
    walk(payload, (key, value) => {
      if (matchesKey(key, wanted)) return [true, REDACTED];
      return [true, value];
    });
}

/** Redactor that replaces matching key values with a keyed HMAC-SHA256 raw lowercase hex digest. */
export function hashKeys(...keys: string[]): Redactor {
  const wanted = compileWantedSegments(keys);
  return (payload) =>
    walk(payload, (key, value) => {
      if (matchesKey(key, wanted)) {
        return [true, secureHash(value)];
      }
      return [true, value];
    });
}

/** Redactor like hashKeys that uses an explicit HMAC secret when non-empty. */
export function hashKeysWithSecret(secret: string | Uint8Array, ...keys: string[]): Redactor {
  const wanted = compileWantedSegments(keys);
  const keyCopy = typeof secret === 'string' ? secret : new Uint8Array(secret);
  return (payload) =>
    walk(payload, (key, value) => {
      if (matchesKey(key, wanted)) {
        return [true, secureHash(value, keyCopy)];
      }
      return [true, value];
    });
}

/** Redactor that drops matching keys entirely. */
export function dropKeys(...keys: string[]): Redactor {
  const wanted = compileWantedSegments(keys);
  return (payload) =>
    walk(payload, (key, value) => {
      if (matchesKey(key, wanted)) return [false, value];
      return [true, value];
    });
}

/** Redactor that masks matching key values (first 2 + last 2 chars visible).
 *  Non-string values are coerced with String(value) before masking so no typed
 *  value escapes unmasked. */
export function maskKeys(...keys: string[]): Redactor {
  const wanted = compileWantedSegments(keys);
  return (payload) =>
    walk(payload, (key, value) => {
      if (matchesKey(key, wanted)) {
        const str = String(value);
        if (str.length <= 4) return [true, '****'];
        return [true, str.slice(0, 2) + '*'.repeat(str.length - 4) + str.slice(-2)];
      }
      return [true, value];
    });
}

/** Redactor that chains multiple redactors, applying each one in order to the
 *  previous result (so a later redactor can transform the same key as an earlier
 *  one; when keys overlap, the last redactor wins). */
export function composeRedactors(...redactors: Redactor[]): Redactor {
  return (payload) => {
    let current = { ...payload };
    for (const r of redactors) {
      current = r(current);
    }
    return current;
  };
}

/** Redactor that replaces values of keys matching any regex pattern (case-insensitive) with [REDACTED]. */
export function redactKeyPatterns(...patterns: string[]): Redactor {
  const regexes = patterns.map((p) => new RegExp(p, 'i'));
  return (payload) =>
    walk(payload, (key, value) => {
      if (regexes.some((r) => r.test(key))) return [true, REDACTED];
      return [true, value];
    });
}

/** Redactor that replaces string values matching any regex pattern (case-sensitive) with [REDACTED]. */
export function redactValuePatterns(...patterns: string[]): Redactor {
  const regexes = patterns.map((p) => new RegExp(p));
  return (payload) =>
    walk(payload, (_key, value) => {
      if (typeof value === 'string' && regexes.some((r) => r.test(value))) {
        return [true, REDACTED];
      }
      return [true, value];
    });
}

/**
 * Redactor that replaces values of keys matching regex patterns with [REDACTED].
 * @deprecated Use {@link redactKeyPatterns} or {@link redactValuePatterns} instead.
 */
export function redactPatterns(...patterns: string[]): Redactor {
  return redactKeyPatterns(...patterns);
}
