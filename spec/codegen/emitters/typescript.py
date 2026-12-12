from __future__ import annotations

import json
from typing import Any


def _ts_string_array(values: list[str]) -> str:
    return ", ".join(json.dumps(v) for v in values)


def render_typescript_contract(contract: dict[str, Any]) -> str:
    enums = contract["enums"]
    limits = contract["limits"]
    transport = contract["transport"]
    canonical_fields = contract["canonical_fields"]
    top_level_fields = sorted(
        set(contract["allowed_top_level_fields"])
        | {"host", "runtime", "region", "deployment_id", "parent_id", "finished_at", "custom"}
    )
    collector_statuses = contract["collector_statuses"]
    retryable_statuses = transport["retryable_http_statuses"]

    return f"""/**
 * LOZA Spec Contract — generated from spec/codegen/generate.py.
 * DO NOT EDIT BY HAND. Run `python3 spec/codegen/generate.py` to regenerate.
 */

export const LOZA_SPEC_VERSION = {json.dumps(contract["spec_version"])};
export const LOZA_EVENT_VERSION = {json.dumps(contract["event_version"])};
export const LOZA_INGEST_API_VERSION = {json.dumps(contract["api_version"])};
export const MAX_EVENT_BYTES = {limits["max_event_size_bytes"]};
export const MAX_BATCH_EVENTS = {limits["max_batch_events"]};
export const MAX_BATCH_BYTES = {limits["max_batch_size_bytes"]};

export const TRANSPORT_DEFAULTS = {{
  defaultContentType: {json.dumps(transport["default_content_type"])},
  defaultEncoding: {json.dumps(transport["default_encoding"])},
  defaultCompression: {json.dumps(transport["default_compression"])},
  defaultNdjson: {json.dumps(transport["default_ndjson"])},
  defaultBatchSize: {transport["default_batch_size"]},
  defaultFlushIntervalMs: {transport["default_flush_interval_ms"]},
  defaultMaxRetries: {transport["default_max_retries"]},
  defaultTotalAttempts: {transport["default_total_attempts"]},
  defaultBaseDelayMs: {transport["default_base_delay_ms"]},
  defaultMaxDelayMs: {transport["default_max_delay_ms"]},
  defaultTimeoutMs: {transport["default_timeout_ms"]},
  retryableHttpStatuses: new Set<number>([{", ".join(str(s) for s in retryable_statuses)}]),
  quarantinedPartialPolicy: {json.dumps(transport["quarantined_partial_policy"])},
}} as const;

export const ALLOWED_KINDS = new Set([{_ts_string_array(enums["kinds"])}]);
export const ALLOWED_LEVELS = new Set([{_ts_string_array(enums["levels"])}]);
export const ALLOWED_OUTCOMES = new Set([{_ts_string_array(enums["outcomes"])}]);
export const ALLOWED_PARTIAL_REASONS = new Set([{_ts_string_array(enums["partial_reasons"])}]);
export const ALLOWED_EVENT_STATES = new Set([{_ts_string_array(enums["event_states"])}]);
export const ALLOWED_COLLECTOR_STATUSES = new Set([{_ts_string_array(collector_statuses)}]);

export const CANONICAL_FIELDS = new Set([{_ts_string_array(canonical_fields)}]);
export const ALLOWED_TOP_LEVEL_FIELDS = new Set([{_ts_string_array(top_level_fields)}]);

export interface CollectorAck {{
  index?: number;
  event_id: string;
  status: string;
  retryable: boolean;
  reason?: string;
  code?: string;
  message?: string;
  duplicate?: boolean;
}}

export interface CollectorError {{
  index?: number;
  event_id?: string;
  code: string;
  message: string;
  retryable: boolean;
  field?: string;
}}

export interface CollectorResponse {{
  request_id: string;
  status: string;
  accepted: number;
  rejected: number;
  invalid: number;
  quarantined?: number;
  deduped?: number;
  duplicates?: number;
  retry_after_ms?: number;
  error?: string;
  reason?: string;
  acks: CollectorAck[];
  errors?: CollectorError[];
}}

export type CollectorOutcome = 'success' | 'retryable' | 'permanent';

export interface CollectorClassification {{
  outcome: CollectorOutcome;
  reason: string;
}}

/** Clamp a retry delay in milliseconds to [0, maxDelayMs]. */
export function clampRetryDelayMs(delayMs: number, maxDelayMs: number): number {{
  if (!Number.isFinite(maxDelayMs) || maxDelayMs <= 0) return 0;
  if (!Number.isFinite(delayMs) || delayMs <= 0) return 0;
  return Math.min(delayMs, maxDelayMs);
}}

function firstNonEmpty(...values: Array<string | undefined | null>): string {{
  for (const value of values) {{
    if (typeof value === 'string' && value.trim() !== '') return value;
  }}
  return '';
}}

function responseSummary(response: CollectorResponse): string {{
  return firstNonEmpty(
    response.error,
    response.reason,
    `accepted=${{response.accepted ?? 0}} rejected=${{response.rejected ?? 0}} invalid=${{response.invalid ?? 0}}`,
  );
}}

function matchedQuarantinedErrors(response: CollectorResponse): boolean[] {{
  const errors = Array.isArray(response.errors) ? response.errors : [];
  const acks = Array.isArray(response.acks) ? response.acks : [];
  const matched = new Array<boolean>(errors.length).fill(false);
  const quarantined = response.quarantined ?? 0;
  const rejected = response.rejected ?? 0;
  const invalid = response.invalid ?? 0;
  if (quarantined <= 0 || rejected > 0 || invalid > 0 || response.status === 'rejected' || response.status === 'invalid') {{
    return matched;
  }}

  const eventIndexes = new Map<string, Set<number>>();
  const addEventIndex = (eventId: string | undefined, index: number | undefined) => {{
    if (!eventId || typeof index !== 'number' || !Number.isInteger(index) || index < 0) return;
    let set = eventIndexes.get(eventId);
    if (!set) {{
      set = new Set<number>();
      eventIndexes.set(eventId, set);
    }}
    set.add(index);
  }};
  for (const ack of acks) addEventIndex(ack.event_id, ack.index);
  for (const item of errors) addEventIndex(item.event_id, item.index);

  const quarantineKeys = new Array<string>(acks.length).fill('');
  const quarantineKeyIds = new Map<string, string>();
  const conflictingKeys = new Set<string>();
  let ambiguous = false;

  for (let i = 0; i < acks.length; i++) {{
    const ack = acks[i];
    if (ack.status !== 'quarantined' || ack.retryable) continue;
    let key = '';
    if (typeof ack.index === 'number' && Number.isInteger(ack.index) && ack.index >= 0) {{
      key = `index:${{ack.index}}`;
    }} else if (ack.event_id) {{
      const idxs = eventIndexes.get(ack.event_id);
      if (!idxs || idxs.size === 0) {{
        key = `event:${{ack.event_id}}`;
      }} else if (idxs.size === 1) {{
        key = `index:${{idxs.values().next().value}}`;
      }} else {{
        ambiguous = true;
        key = `ambiguous-event:${{i}}`;
      }}
    }} else {{
      key = `position:${{i}}`;
    }}
    quarantineKeys[i] = key;
    const prevId = quarantineKeyIds.get(key);
    if (prevId && ack.event_id && prevId !== ack.event_id) {{
      conflictingKeys.add(key);
    }} else if (ack.event_id) {{
      quarantineKeyIds.set(key, ack.event_id);
    }}
  }}

  const distinct = new Set<string>();
  for (const key of quarantineKeys) {{
    if (key) distinct.add(key);
  }}

  if (!ambiguous && distinct.size === quarantined) {{
    for (let i = 0; i < acks.length; i++) {{
      const key = quarantineKeys[i];
      if (!key || conflictingKeys.has(key)) continue;
      const ack = acks[i];
      for (let j = 0; j < errors.length; j++) {{
        const item = errors[j];
        if (item.retryable) continue;
        const idsAgree = !item.event_id || !ack.event_id || item.event_id === ack.event_id;
        const sameIndex =
          typeof item.index === 'number' &&
          typeof ack.index === 'number' &&
          item.index === ack.index;
        const sameEventId =
          Boolean(item.event_id) &&
          item.event_id === ack.event_id &&
          (eventIndexes.get(item.event_id!)?.size ?? 0) <= 1 &&
          (typeof item.index !== 'number' || typeof ack.index !== 'number' || item.index === ack.index);
        if (idsAgree && (sameIndex || sameEventId)) {{
          matched[j] = true;
        }}
      }}
    }}
  }}

  return matched;
}}

/** Check if a collector response contains any retryable error or ack. */
export function retryableCollectorError(response: CollectorResponse): string | null {{
  for (const item of response.errors ?? []) {{
    if (item.retryable) {{
      return firstNonEmpty(item.message, item.code, 'retryable_error');
    }}
  }}
  for (const ack of response.acks ?? []) {{
    if (ack.retryable) {{
      return firstNonEmpty(ack.message, ack.reason, ack.status, 'retryable_ack');
    }}
  }}
  return null;
}}

/** Check if a collector response represents a permanent failure under the canonical policy. */
export function permanentCollectorFailure(response: CollectorResponse): string | null {{
  const errors = Array.isArray(response.errors) ? response.errors : [];
  const acks = Array.isArray(response.acks) ? response.acks : [];
  const matched = matchedQuarantinedErrors(response);
  for (let i = 0; i < errors.length; i++) {{
    const item = errors[i];
    if (item.retryable || matched[i]) continue;
    return firstNonEmpty(item.message, item.code, 'permanent collector error');
  }}
  for (const ack of acks) {{
    if (!ack.retryable && (ack.status === 'rejected' || ack.status === 'invalid')) {{
      return firstNonEmpty(ack.reason, ack.message, ack.status);
    }}
  }}
  const rejected = response.rejected ?? 0;
  const invalid = response.invalid ?? 0;
  const quarantined = response.quarantined ?? 0;
  if (response.status === 'rejected' || response.status === 'invalid' || rejected > 0 || invalid > 0) {{
    return responseSummary(response);
  }}
  if (response.status === 'partial' || response.status === 'quarantined') {{
    if (quarantined > 0 && rejected === 0 && invalid === 0) {{
      return null;
    }}
    return responseSummary(response);
  }}
  return null;
}}

/** Classify a collector HTTP status + parsed response using the canonical contract rules. */
export function classifyCollectorResponse(
  statusCode: number,
  response: CollectorResponse,
): CollectorClassification {{
  const retryable = retryableCollectorError(response);
  if (retryable !== null) {{
    return {{ outcome: 'retryable', reason: retryable }};
  }}
  if (TRANSPORT_DEFAULTS.retryableHttpStatuses.has(statusCode)) {{
    return {{ outcome: 'retryable', reason: responseSummary(response) }};
  }}
  const permanent = permanentCollectorFailure(response);
  if (statusCode >= 300) {{
    return {{ outcome: 'permanent', reason: permanent ?? responseSummary(response) }};
  }}
  if (permanent !== null) {{
    return {{ outcome: 'permanent', reason: permanent }};
  }}
  return {{ outcome: 'success', reason: '' }};
}}

/** Normalize event aliases: event_type -> event. Returns a copy. */
export function normalizeEventAliases(payload: Record<string, any>): Record<string, any> {{
  const normalized = {{ ...payload }};
  if (typeof normalized.event === 'string' && normalized.event.trim()) {{
    if ('event_type' in normalized) {{
      delete normalized.event_type;
    }}
    return normalized;
  }}
  const alias = normalized.event_type;
  if (typeof alias === 'string' && alias.trim()) {{
    normalized.event = alias.trim();
    delete normalized.event_type;
    return normalized;
  }}
  return normalized;
}}

/** Build an ingest envelope for the collector, normalizing event aliases. */
export function buildIngestEnvelope(
  sdkName: string,
  sdkVersion: string,
  service: string,
  events: Record<string, any>[],
): Record<string, any> {{
  const normalizedEvents = events.map(normalizeEventAliases);
  return {{
    api_version: LOZA_INGEST_API_VERSION,
    source: {{ sdk: sdkName, version: sdkVersion, service }},
    events: normalizedEvents,
  }};
}}

/** Parse a collector response JSON string into a CollectorResponse object. */
export function parseCollectorResponse(raw: string): CollectorResponse {{
  const parsed = JSON.parse(raw);
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {{
    throw new Error('collector response must be a JSON object');
  }}
  const response: CollectorResponse = {{
    request_id: typeof parsed.request_id === 'string' ? parsed.request_id : '',
    status: typeof parsed.status === 'string' ? parsed.status : '',
    accepted: typeof parsed.accepted === 'number' ? parsed.accepted : 0,
    rejected: typeof parsed.rejected === 'number' ? parsed.rejected : 0,
    invalid: typeof parsed.invalid === 'number' ? parsed.invalid : 0,
    acks: Array.isArray(parsed.acks) ? parsed.acks : [],
  }};
  if (typeof parsed.quarantined === 'number') response.quarantined = parsed.quarantined;
  if (typeof parsed.deduped === 'number') response.deduped = parsed.deduped;
  if (typeof parsed.duplicates === 'number') response.duplicates = parsed.duplicates;
  if (typeof parsed.retry_after_ms === 'number') response.retry_after_ms = parsed.retry_after_ms;
  if (typeof parsed.error === 'string') response.error = parsed.error;
  if (typeof parsed.reason === 'string') response.reason = parsed.reason;
  if (Array.isArray(parsed.errors)) response.errors = parsed.errors;
  return response;
}}

/** Check if a key is in the canonical field set. */
export function isCanonical(key: string): boolean {{
  return CANONICAL_FIELDS.has(key);
}}

/**
 * Validate an event payload against the spec contract.
 * Returns true if valid, throws Error if invalid.
 */
export function validateEvent(payload: Record<string, any>, strict = true): boolean {{
  if (!payload || typeof payload !== 'object') {{
    throw new Error('Event payload must be a non-null object');
  }}
  if (strict) {{
    if (!payload.event || typeof payload.event !== 'string' || !payload.event.trim()) {{
      throw new Error('Event must have a non-empty "event" field');
    }}
    if (!ALLOWED_KINDS.has(payload.kind ?? 'event')) {{
      throw new Error(`Invalid kind: ${{payload.kind}}`);
    }}
    if (payload.level && !ALLOWED_LEVELS.has(payload.level)) {{
      throw new Error(`Invalid level: ${{payload.level}}`);
    }}
  }} else {{
    if (payload.event_type && !payload.event) {{
      payload.event = payload.event_type;
      delete payload.event_type;
    }}
  }}
  return true;
}}

/** NormalizeEvent aliases normalizeEventAliases — cross-SDK naming parity. */
export const normalizeEvent = normalizeEventAliases;
"""
