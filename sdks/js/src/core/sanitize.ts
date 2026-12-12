import type { Event } from './event.ts';
import { secureHash } from '../redaction/redactor.ts';

/**
 * Sanitize an event for safe schema encoding.
 * Clones the event, applies sensitive→[REDACTED], hashValue→HMAC-SHA256, drop→delete.
 * The original event is never mutated.
 */
export function sanitizeEvent(event: Event): Event {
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

  return clone;
}
