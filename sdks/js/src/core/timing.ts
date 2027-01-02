import { EventClosedError, extractError, normalizeErrorInfo } from "./errors.ts";
import type { ErrorInfo } from "./errors.ts";
/** Timing primitives: Process, Timer, Group, Stopwatch. */

export interface ProcessEntry {
  step: number;
  name: string;
  started_at_ms: number;
  ended_at_ms: number;
  duration_ms: number;
  outcome?: string;
  status_code?: number;
  error?: ErrorInfo;
  attrs?: Record<string, any>;
  [key: string]: any;
}

export interface GroupEntry {
  name: string;
  started_at_ms: number;
  ended_at_ms: number;
  duration_ms: number;
  status_code?: number;
  [key: string]: any;
}

export interface TimerEntry {
  name: string;
  duration_ms: number;
  status_code?: number;
  [key: string]: any;
}

const RESERVED_PROCESS_KEYS = new Set([
  "step",
  "name",
  "started_at_ms",
  "ended_at_ms",
  "duration_ms",
  "outcome",
  "status_code",
  "error",
  "attrs",
]);

const RESERVED_GROUP_KEYS = new Set([
  "name",
  "started_at_ms",
  "ended_at_ms",
  "duration_ms",
  "status_code",
]);

const RESERVED_TIMER_KEYS = new Set([
  "name",
  "duration_ms",
  "status_code",
]);

function flattenExtraAttrs(
  target: Record<string, any>,
  extra: Record<string, any>,
  reserved: ReadonlySet<string>,
): void {
  for (const [key, value] of Object.entries(extra)) {
    if (
      reserved.has(key) ||
      key === "__proto__" ||
      key === "constructor" ||
      key === "prototype"
    ) {
      continue;
    }
    target[key] = value;
  }
}

function ensureEventMutable(event: unknown): void {
  if (event && typeof event === "object" && "ensureMutable" in event) {
    const guard = event.ensureMutable;
    if (typeof guard === "function") guard.call(event);
  }
}

/**
 * Split timing attrs into a numeric status code and the remaining attributes.
 * Shared by process/group `finish` and timer `stop` so the parsing stays consistent.
 */
function extractStatusCode(attrs: any[]): {
  code: number;
  extra: Record<string, any>;
} {
  let code = 0;
  const extra: Record<string, any> = {};
  for (const a of attrs) {
    if (a && a.key) {
      if (a.key === "status_code" && typeof a.value === "number") {
        code = a.value;
      } else {
        extra[a.key] = a.value;
      }
    }
  }
  return { code, extra };
}

/** Handle for a named process step with automatic duration tracking. */
export class ProcessHandle {
  private _event: any;
  private _name: string;
  private _step: number;
  private _startedAt: number;
  private _startedAtMs: number;
  private _attrs: any[];

  constructor(
    event: any,
    name: string,
    step: number,
    startedAt: number,
    attrs: any[] = [],
  ) {
    this._event = event;
    this._name = name;
    this._step = step;
    this._startedAt = startedAt;
    this._startedAtMs = startedAt - (this._event.startedAt || startedAt);
    this._attrs = attrs;
  }

  finish(...attrs: any[]): void {
    this._record(undefined, undefined, attrs);
  }

  finishError(err: unknown, ...attrs: any[]): void {
    ensureEventMutable(this._event);
    const info = normalizeErrorInfo(extractError(err));
    this._record("error", info, attrs);
  }

  private _record(
    outcome: string | undefined,
    error: ErrorInfo | undefined,
    attrs: any[],
  ): void {
    ensureEventMutable(this._event);
    const now = Date.now();
    const endedMs = now - (this._event.startedAt || now);
    const { code: statusCode, extra } = extractStatusCode([
      ...this._attrs,
      ...attrs,
    ]);
    ensureEventMutable(this._event);
    const entry: ProcessEntry = {
      step: this._step,
      name: this._name,
      started_at_ms: this._startedAtMs,
      ended_at_ms: endedMs,
      duration_ms: endedMs - this._startedAtMs,
    };
    if (outcome) entry.outcome = outcome;
    if (statusCode) entry.status_code = statusCode;
    if (error) entry.error = error;
    const nestedAttrs: Record<string, any> = {};
    flattenExtraAttrs(nestedAttrs, extra, RESERVED_PROCESS_KEYS);
    if (Object.keys(nestedAttrs).length > 0) {
      entry.attrs = nestedAttrs;
    }
    let processes = this._event.processes;
    ensureEventMutable(this._event);
    if (!processes) {
      processes = [];
      this._event.processes = processes;
      ensureEventMutable(this._event);
    }
    processes.push(entry);
  }

  duration(): number {
    return Date.now() - this._startedAt;
  }
}

/** Handle for a named timer with automatic duration tracking. */
export class TimerHandle {
  private _event: any;
  private _name: string;
  private _startedAt: number;
  private _attrs: any[];

  constructor(event: any, name: string, startedAt: number, attrs: any[] = []) {
    this._event = event;
    this._name = name;
    this._startedAt = startedAt;
    this._attrs = attrs;
  }

  stop(...attrs: any[]): void {
    ensureEventMutable(this._event);
    const durationMs = Date.now() - this._startedAt;
    const { code: statusCode, extra } = extractStatusCode([
      ...this._attrs,
      ...attrs,
    ]);
    ensureEventMutable(this._event);
    const entry: TimerEntry = {
      name: this._name,
      duration_ms: durationMs,
    };
    if (statusCode) entry.status_code = statusCode;
    flattenExtraAttrs(entry, extra, RESERVED_TIMER_KEYS);
    let timers = this._event.timers;
    ensureEventMutable(this._event);
    if (!timers) {
      timers = [];
      this._event.timers = timers;
      ensureEventMutable(this._event);
    }
    timers.push(entry);
  }
  stopTimer(...attrs: any[]): void {
    this.stop(...attrs);
  }

  stopError(err: unknown, ...attrs: any[]): void {
    ensureEventMutable(this._event);
    this.stop({ key: "error_message", value: String(err) }, ...attrs);
  }

  duration(): number {
    return Date.now() - this._startedAt;
  }
}

/** withProcess wraps fn inside a named process step. */
export function withProcess(
  event: any,
  name: string,
  fn: () => void,
  ...attrs: any[]
): void {
  const h = event.startProcess(name, ...attrs);
  try {
    fn();
  } catch (e) {
    try {
      h.finishError(e);
    } catch (cleanupError) {
      if (!(cleanupError instanceof EventClosedError)) throw cleanupError;
    }
    throw e;
  }
  h.finish();
}

/** withGroup wraps fn inside a named group phase. */
export function withGroup(
  event: any,
  name: string,
  fn: () => void,
  ...attrs: any[]
): void {
  const h = event.startGroup(name, ...attrs);
  try {
    fn();
  } catch (e) {
    try {
      h.finishError(e);
    } catch (cleanupError) {
      if (!(cleanupError instanceof EventClosedError)) throw cleanupError;
    }
    throw e;
  }
  h.finish();
}

/** withTimer wraps fn inside a named timer. */
export function withTimer(
  event: any,
  name: string,
  fn: () => void,
  ...attrs: any[]
): void {
  const h = event.startTimer(name, ...attrs);
  try {
    fn();
  } catch (e) {
    try {
      h.stopError(e);
    } catch (cleanupError) {
      if (!(cleanupError instanceof EventClosedError)) throw cleanupError;
    }
    throw e;
  }
  h.stop();
}

/** Handle for a named group phase with automatic duration tracking. */
export class GroupHandle {
  private _event: any;
  private _name: string;
  private _startedAt: number;
  private _startedAtMs: number;
  private _attrs: any[];

  constructor(event: any, name: string, startedAt: number, attrs: any[] = []) {
    this._event = event;
    this._name = name;
    this._startedAt = startedAt;
    this._startedAtMs = startedAt - (this._event.startedAt || startedAt);
    this._attrs = attrs;
  }

  finish(...attrs: any[]): void {
    ensureEventMutable(this._event);
    const now = Date.now();
    const endedMs = now - (this._event.startedAt || now);
    const { code: statusCode, extra } = extractStatusCode([
      ...this._attrs,
      ...attrs,
    ]);
    ensureEventMutable(this._event);
    const entry: GroupEntry = {
      name: this._name,
      started_at_ms: this._startedAtMs,
      ended_at_ms: endedMs,
      duration_ms: endedMs - this._startedAtMs,
    };
    if (statusCode) entry.status_code = statusCode;
    flattenExtraAttrs(entry, extra, RESERVED_GROUP_KEYS);
    let groups = this._event.groups;
    ensureEventMutable(this._event);
    if (!groups) {
      groups = [];
      this._event.groups = groups;
      ensureEventMutable(this._event);
    }
    groups.push(entry);
  }

  finishError(err: unknown, ...attrs: any[]): void {
    ensureEventMutable(this._event);
    this.finish({ key: "error_message", value: String(err) }, ...attrs);
  }

  finishGroupError(err: unknown, ...attrs: any[]): void {
    this.finishError(err, ...attrs);
  }

  duration(): number {
    return Date.now() - this._startedAt;
  }
}

/** Measure creates a standalone stopwatch. */
export function measure(): StopwatchHandle {
  return new StopwatchHandle();
}

/** Phase is a convenience alias for starting a group on an event. */
export function phase(event: any, name: string, ...attrs: any[]): GroupHandle {
  return event.startGroup(name, ...attrs);
}

/** Span is a convenience alias for starting a timer on an event. */
export function span(event: any, name: string, ...attrs: any[]): TimerHandle {
  return event.startTimer(name, ...attrs);
}

/** Step is a convenience alias for starting a process on an event. */
export function step(event: any, name: string, ...attrs: any[]): ProcessHandle {
  return event.startProcess(name, ...attrs);
}

/** Standalone elapsed-time measurer with no event reference. */
export class StopwatchHandle {
  private _startedAt: number;

  constructor() {
    this._startedAt = Date.now();
  }

  elapsed(): number {
    return Date.now() - this._startedAt;
  }
}

/** Create a new standalone stopwatch. */
export function stopwatch(): StopwatchHandle {
  return new StopwatchHandle();
}
