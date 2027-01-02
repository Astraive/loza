/** Base error for all LOZA SDK errors. */
export class LozaError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'LozaError';
  }
}

/** Thrown when emit() is called twice on the same event. */
export class DuplicateEmitError extends LozaError {
  constructor() {
    super('event already emitted');
    this.name = 'DuplicateEmitError';
  }
}

/** Thrown when mutating an event that has been emitted or closed. */
export class EventClosedError extends LozaError {
  constructor() {
    super('event is closed');
    this.name = 'EventClosedError';
  }
}

/** Thrown when finish() is called twice. */
export class EventAlreadyFinishedError extends LozaError {
  constructor() {
    super('event already finished');
    this.name = 'EventAlreadyFinishedError';
  }
}

/** Thrown when strict validation fails. */
export class EventValidationError extends LozaError {
  constructor(message: string) {
    super(message);
    this.name = 'EventValidationError';
  }
}

/** Canonical maximum length of error.stack in UTF-8 bytes per loza-contract.json. */
export const MAX_ERROR_STACK_LENGTH = 16384;

/**
 * Truncate an error stack string to at most MAX_ERROR_STACK_LENGTH UTF-8 bytes
 * on a valid Unicode code point boundary without splitting UTF-16 surrogate pairs.
 */
export function truncateErrorStack(stack?: string): string | undefined {
  if (stack === undefined) return undefined;
  // Each UTF-16 code unit encodes to at most 3 UTF-8 bytes (surrogate pairs are 2 units -> 4 bytes).
  if (stack.length * 3 <= MAX_ERROR_STACK_LENGTH) return stack;
  let bytes = 0;
  let cutIndex = 0;
  for (let i = 0; i < stack.length; ) {
    const cp = stack.codePointAt(i)!;
    const unitLen = cp > 0xffff ? 2 : 1;
    let charBytes: number;
    if (cp <= 0x7f) {
      charBytes = 1;
    } else if (cp <= 0x7ff) {
      charBytes = 2;
    } else if (cp <= 0xffff) {
      charBytes = 3;
    } else {
      charBytes = 4;
    }
    if (bytes + charBytes > MAX_ERROR_STACK_LENGTH) {
      return stack.slice(0, cutIndex);
    }
    bytes += charBytes;
    i += unitLen;
    cutIndex = i;
  }
  return stack;
}

/** Thrown when synchronous sink delivery fails. */
export class DeliveryError extends LozaError {
  override readonly cause?: unknown;

  constructor(message: string, options?: { cause?: unknown }) {
    super(message);
    this.name = 'DeliveryError';
    if (options && 'cause' in options) {
      this.cause = options.cause;
    }
  }
}

/** Error info attached to an event. */
export interface ErrorInfo {
  type: string;
  message: string;
  code?: string;
  retriable?: boolean;
  cause?: string;
  stack?: string;
}

/** Custom error extractor hook converting a thrown value into ErrorInfo. */
export type ErrorExtractor = (err: unknown) => ErrorInfo;

/** Normalize an ErrorInfo object before serialization (canonical retriable + bounded stack). */
export function normalizeErrorInfo(info: ErrorInfo, includeStack: boolean = true): ErrorInfo {
  const raw = info as ErrorInfo & { retryable?: boolean };
  const out: ErrorInfo = {
    type: info.type,
    message: info.message,
  };
  if (info.code !== undefined && info.code !== '') {
    out.code = info.code;
  }
  const retriableVal = info.retriable !== undefined ? info.retriable : raw.retryable;
  if (typeof retriableVal === 'boolean') {
    out.retriable = retriableVal;
  }
  if (info.cause !== undefined && info.cause !== '') {
    out.cause = info.cause;
  }
  if (includeStack && info.stack !== undefined && info.stack !== '') {
    out.stack = truncateErrorStack(info.stack);
  }
  return out;
}

/** Extract error info from a thrown value. */
export function extractError(err: unknown, includeStack: boolean = true): ErrorInfo {
  if (err instanceof Error) {
    const raw = err as Error & {
      code?: unknown;
      retriable?: unknown;
      retryable?: unknown;
      cause?: unknown;
    };
    const info: ErrorInfo = {
      type: err.name || 'Error',
      message: err.message,
    };
    if (typeof raw.code === 'string' && raw.code !== '') {
      info.code = raw.code;
    }
    if (typeof raw.retriable === 'boolean') {
      info.retriable = raw.retriable;
    } else if (typeof raw.retryable === 'boolean') {
      info.retriable = raw.retryable;
    }
    if (raw.cause !== undefined && raw.cause !== null) {
      info.cause = raw.cause instanceof Error ? raw.cause.message : String(raw.cause);
    }
    if (includeStack && typeof err.stack === 'string' && err.stack !== '') {
      info.stack = truncateErrorStack(err.stack);
    }
    return info;
  }
  return { type: 'Error', message: String(err) };
}
