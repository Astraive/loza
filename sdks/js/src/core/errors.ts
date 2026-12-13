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

/** Canonical maximum length of error.stack per loza-contract.json. */
export const MAX_ERROR_STACK_LENGTH = 16384;

/** Truncate an error stack string to MAX_ERROR_STACK_LENGTH characters. */
export function truncateErrorStack(stack?: string): string | undefined {
  if (stack === undefined) return undefined;
  if (stack.length <= MAX_ERROR_STACK_LENGTH) return stack;
  return stack.slice(0, MAX_ERROR_STACK_LENGTH);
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

/** Normalize an ErrorInfo object before serialization (canonical retriable + bounded stack). */
export function normalizeErrorInfo(info: ErrorInfo): ErrorInfo {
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
  if (info.stack !== undefined) {
    out.stack = truncateErrorStack(info.stack);
  }
  return out;
}

/** Extract error info from a thrown value. */
export function extractError(err: unknown): ErrorInfo {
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
    if (typeof err.stack === 'string') {
      info.stack = truncateErrorStack(err.stack);
    }
    return info;
  }
  return { type: 'Error', message: String(err) };
}
