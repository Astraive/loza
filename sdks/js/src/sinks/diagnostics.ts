const DEFAULT_DIAGNOSTIC_INTERVAL_MS = 30_000;
const MAX_DIAGNOSTIC_ERROR_LEN = 256;
const AUTH_TOKEN_RE = /\b(Bearer|Basic)\s+[^\s,;]+/gi;

export function isSilentErrorsEnv(): boolean {
  if (typeof process === 'undefined' || !process.env) {
    return false;
  }
  const val = (process.env.LOZA_SILENT_ERRORS || '').trim().toLowerCase();
  return val === '1' || val === 'true' || val === 'yes' || val === 'on';
}

export function shouldEmitStderrDiagnostics(environment: string, silent: boolean): boolean {
  if (silent || isSilentErrorsEnv()) {
    return false;
  }
  return environment.trim().toLowerCase() !== 'test';
}

export function sanitizeDiagnosticError(error: unknown): string {
  let msg: string;
  if (error instanceof Error) {
    msg = error.message || error.name || 'unknown error';
  } else if (error === null || error === undefined) {
    msg = 'unknown error';
  } else {
    msg = String(error);
  }
  msg = msg.replace(/[\r\n]+/g, ' ');
  msg = msg.replace(AUTH_TOKEN_RE, '$1 <redacted>');
  if (typeof process !== 'undefined' && process.env?.LOZA_API_KEY) {
    const secret = process.env.LOZA_API_KEY.trim();
    if (secret) {
      msg = msg.split(secret).join('<redacted>');
    }
  }
  msg = msg.trim();
  if (msg.length > MAX_DIAGNOSTIC_ERROR_LEN) {
    msg = msg.slice(0, MAX_DIAGNOSTIC_ERROR_LEN) + '...';
  }
  return msg;
}

export function diagnosticRemediationHint(message: string): string {
  const lower = message.toLowerCase();
  if (
    lower.includes('401') ||
    lower.includes('403') ||
    lower.includes('unauthorized') ||
    lower.includes('forbidden')
  ) {
    return 'check LOZA_API_KEY or collector authentication settings';
  }
  if (
    lower.includes('econnrefused') ||
    lower.includes('connection refused') ||
    lower.includes('enotfound') ||
    lower.includes('unreachable') ||
    lower.includes('timed out') ||
    lower.includes('timeout') ||
    lower.includes('fetch failed') ||
    lower.includes('unable to connect')
  ) {
    return 'verify the collector is running and reachable';
  }
  if (
    lower.includes('429') ||
    lower.includes('500') ||
    lower.includes('502') ||
    lower.includes('503') ||
    lower.includes('504')
  ) {
    return 'collector is overloaded or unavailable; check collector health';
  }
  return 'configure statsHandler to handle delivery errors or set LOZA_SILENT_ERRORS=true to silence';
}

export interface StderrDiagnosticsOptions {
  environment?: string;
  silent?: boolean;
  intervalMs?: number;
  sdkName?: string;
  now?: () => number;
  write?: (line: string) => void;
}

/**
 * Rate-limited stderr diagnostic reporter for unhandled async delivery errors.
 * Emits the first failure immediately and then at most once every 30s per instance.
 */
export class StderrDiagnostics {
  private readonly environment: string;
  private readonly silent: boolean;
  private readonly intervalMs: number;
  private readonly sdkName: string;
  private readonly now: () => number;
  private readonly write: (line: string) => void;
  private lastEmittedAt: number | null = null;
  private suppressed = 0;

  constructor(opts: StderrDiagnosticsOptions = {}) {
    this.environment = opts.environment ?? '';
    this.silent = opts.silent ?? false;
    this.intervalMs = opts.intervalMs && opts.intervalMs > 0 ? opts.intervalMs : DEFAULT_DIAGNOSTIC_INTERVAL_MS;
    this.sdkName = opts.sdkName || 'loza-js';
    this.now = opts.now ?? (() => Date.now());
    this.write = opts.write ?? ((line: string) => console.error(line));
  }

  report(error: unknown): void {
    if (error === null || error === undefined) {
      return;
    }
    if (!shouldEmitStderrDiagnostics(this.environment, this.silent)) {
      return;
    }

    const now = this.now();
    if (this.lastEmittedAt !== null && now - this.lastEmittedAt < this.intervalMs) {
      this.suppressed += 1;
      return;
    }
    const suppressed = this.suppressed;
    this.suppressed = 0;
    this.lastEmittedAt = now;

    const summary = sanitizeDiagnosticError(error);
    const hint = diagnosticRemediationHint(summary);
    const line = suppressed > 0
      ? `[${this.sdkName}] collector delivery failed: ${summary} (${suppressed} failures suppressed since last warning; hint: ${hint})`
      : `[${this.sdkName}] collector delivery failed: ${summary} (hint: ${hint})`;

    try {
      this.write(line);
    } catch {
      // Never fail or block application code on stderr write errors.
    }
  }
}
