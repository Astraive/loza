import type { Logger } from '../core/logger.ts';
import type { Sink } from '../sinks/sink.ts';
import type { OverflowPolicy } from '../sinks/standard-sinks.ts';
import type { Redactor } from '../redaction/redactor.ts';
import { createAutoDefaultRedactor } from '../redaction/redactor.ts';
import type { Sampler } from '../sampling/sampler.ts';
import { sampleAll, sampleNone } from '../sampling/sampler.ts';
import type { Schema } from '../core/schema.ts';
import { DefaultSchema } from '../core/schema.ts';
import type { Level } from '../core/level.ts';
import { loadFileConfig, mergeFileConfig } from './config-file.ts';
import { applyDSN } from './dsn-config.ts';
import { isLocalhost, isPublicDSNUsername, parse as parseDSN } from './dsn.ts';
import {
  MAX_ATTRS_DEPTH,
  MAX_ATTR_VALUE_LENGTH,
  MAX_EVENT_BYTES,
} from '../generated/spec-contract.ts';

function hasBasicCredentials(cfg: Pick<Config, 'apiKey' | 'username' | 'password'>): boolean {
  return !cfg.apiKey && !!cfg.username && (!!cfg.password || isPublicDSNUsername(cfg.username));
}

/** Single URL validation gate reused by every config entry point. */
function requireTLSForCredentials(endpoint: URL, cfg: Pick<Config, 'apiKey' | 'username'>): void {
  const hasCredentials = !!cfg.apiKey || !!cfg.username;
  if (hasCredentials && endpoint.protocol === 'http:' && !isLocalhost(endpoint.hostname)) {
    throw new Error('invalid Loza config: credentials require HTTPS (HTTP is allowed only for localhost)');
  }
}

function hasCredentials(cfg: Pick<Config, 'apiKey' | 'username' | 'password'>): boolean {
  return !!cfg.apiKey || hasBasicCredentials(cfg);
}

export function collectorRouteURL(baseURL: string, collectorName: string, route: string): string {
  const base = baseURL.replace(/\/+$/, '');
  return collectorName ? `${base}/collectors/${encodeURIComponent(collectorName)}${route}` : `${base}${route}`;
}

/** Apply a collector endpoint, resolving loza:// DSNs without retaining userinfo. */
function applyCollectorURL(cfg: Config, raw: string): void {
  if (!raw.startsWith('loza://')) {
    cfg.collectorUrl = raw;
    return;
  }
  applyDSN(cfg, parseDSN(raw));
}

/** Three-valued strict mode for canonical field collision handling. */
export type StrictMode = 'warn' | 'enforce' | 'off';

export const VALID_STRICT_MODES: ReadonlySet<string> = new Set(['warn', 'enforce', 'off']);

export const VALID_DUPLICATE_POLICIES: ReadonlySet<string> = new Set([
  'canonical_wins',
  'user_wins',
  'attr_wins',
  'attrs_win',
  'first_wins',
  'last_wins',
  'keep_both',
  'keep_both_under_attrs',
  'drop_duplicate_attr',
  'error_on_duplicate',
  'error',
]);

/** Parse and normalize a strictMode value, throwing on unknown values. */
export function parseStrictMode(raw: string): StrictMode {
  const normalized = raw.trim().toLowerCase();
  if (!VALID_STRICT_MODES.has(normalized)) {
    throw new Error(`invalid Loza config: invalid strictMode "${raw}" (expected one of: warn, enforce, off)`);
  }
  return normalized as StrictMode;
}

/** Validate a legacy duplicatePolicy string and map it deterministically to StrictMode. */
export function mapLegacyDuplicatePolicy(raw: string): StrictMode {
  const normalized = raw.trim().toLowerCase();
  if (!VALID_DUPLICATE_POLICIES.has(normalized)) {
    throw new Error(`invalid Loza config: unknown duplicatePolicy "${raw}"`);
  }
  if (normalized === 'error_on_duplicate' || normalized === 'error') {
    return 'enforce';
  }
  return 'warn';
}

/** Reject invalid strictMode/duplicatePolicy and credentialed non-local plaintext HTTP before any request is made. */
export function validateConfig(cfg: Config): Config {
  cfg.strictMode = parseStrictMode(cfg.strictMode ?? 'warn');
  if (cfg.duplicatePolicy !== undefined && cfg.duplicatePolicy !== '') {
    const normalizedPolicy = cfg.duplicatePolicy.trim().toLowerCase();
    if (!VALID_DUPLICATE_POLICIES.has(normalizedPolicy)) {
      throw new Error(`invalid Loza config: unknown duplicatePolicy "${cfg.duplicatePolicy}"`);
    }
    cfg.duplicatePolicy = normalizedPolicy;
  }
  if (!cfg.collectorUrl) return cfg;
  const endpoint = new URL(cfg.collectorUrl);
  if (endpoint.username || endpoint.password) {
    throw new Error('invalid Loza config: credentials must not be embedded in the collector URL');
  }
  if (!cfg.username && cfg.password) {
    throw new Error('invalid Loza config: Basic password requires a username');
  }
  if (cfg.username && !cfg.password && !isPublicDSNUsername(cfg.username)) {
    throw new Error('invalid Loza config: Basic credentials require a password unless username is an lz_pub_ capability');
  }
  if (hasCredentials(cfg) && endpoint.protocol === 'http:' && !isLocalhost(endpoint.hostname)) {
    throw new Error('invalid Loza config: credentials require HTTPS (HTTP is allowed only for localhost)');
  }
  requireTLSForCredentials(endpoint, cfg);
  return cfg;
}

/** Async delivery configuration. */
export interface AsyncConfig {
  enabled: boolean;
  queueSize: number;
  /** Policy applied when the bounded batch buffer is full. */
  overflowPolicy: OverflowPolicy;
  workers: number;
  maxBatchBytes: number;
  flushIntervalMs: number;
}

/** Security limits. */
export interface SecurityConfig {
  redactByDefault: boolean;
  allowPII: boolean;
  maxFieldBytes: number;
  maxEventBytes: number;
  maxAttrCount: number;
  maxAttrsDepth: number;
  dropOversizedEvents: boolean;
}

/** Top-level SDK configuration. */
export interface Config {
  service: string;
  alias: string;
  version: string;
  release: string;
  environment: string;
  namespace: string;
  collectorUrl: string;
  collectorName: string;
  apiKey: string;
  username: string;
  password: string;
  sink: Sink | null;
  sinks: Sink[];
  sampler: Sampler;
  redactor: Redactor | null;
  schema: Schema;
  level: string;
  strictMode: StrictMode;
  /** @deprecated Use strictMode ('warn' | 'enforce' | 'off') instead. */
  strict: boolean;
  async: AsyncConfig;
  security: SecurityConfig;
  batchSize: number;
  flushIntervalMs: number;
  maxRetries: number;
  maxBackoffMs: number;
  timeoutMs: number;
  enableCompression: boolean;
  includeHost: boolean;
  includeRuntime: boolean;
  /** @deprecated Use strictMode ('warn' | 'enforce' | 'off') instead. */
  duplicatePolicy: string;
  logger: Logger | null;
  statsHandler?: unknown;
  deploymentId?: string;
  panicRecovery?: boolean;
}

/** Default configuration. */
/** Create a disabled config (no-op). */
export function disabled(): Config {
  return { ...defaultConfig(), sink: null, sampler: sampleNone() };
}

/**
 * Load config using the 4-layer conformance precedence (lowest to highest):
 *   1. Built-in defaults (defaultConfig + loza-js.defaults.yaml)
 *   2. User config file (LOZA_JS_CONFIG / .loza-js.yaml / loza.yaml / ~/.loza/config.yaml)
 *   3. Code-level config (optional Partial<Config> passed to fromEnv/newClient)
 *   4. LOZA_* environment variables (including LOZA_DSN)
 */
export function fromEnv(codeConfig?: Partial<Config>): Config {
  const cfg = defaultConfig();

  // Layer 1 & 2: YAML file config (defaults + user overlay)
  try {
    const fileRaw = loadFileConfig();
    if (Object.keys(fileRaw).length > 0) {
      const merged = mergeFileConfig(cfg, fileRaw);
      Object.assign(cfg, merged);
    }
  } catch {
    // File loading failed silently — continue with hardcoded defaults
  }

  // Layer 3: Code-level config overrides file and defaults
  if (codeConfig) {
    if (codeConfig.collectorUrl !== undefined && codeConfig.collectorUrl !== '') {
      applyCollectorURL(cfg, codeConfig.collectorUrl);
    }
    const { collectorUrl: _collectorUrl, async: codeAsync, security: codeSecurity, ...rest } = codeConfig;
    for (const [key, value] of Object.entries(rest)) {
      if (value !== undefined) {
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        (cfg as any)[key] = value;
      }
    }
    if (codeAsync) {
      cfg.async = { ...cfg.async, ...codeAsync };
    }
    if (codeSecurity) {
      cfg.security = { ...cfg.security, ...codeSecurity };
    }
  }

  // Layer 4: LOZA_* environment variables (highest precedence)
  if (typeof process !== 'undefined') {
    // Parse LOZA_DSN first; malformed DSNs fail fast. Resolved URLs never retain userinfo.
    const dsnRaw = process.env.LOZA_DSN?.trim();
    if (dsnRaw) {
      applyDSN(cfg, parseDSN(dsnRaw));
    }

    // Individual canonical LOZA_* env vars override DSN-derived, code, and file values.
    // Unprefixed env vars (SERVICE, API_KEY, LOG_LEVEL, etc.) are intentionally not read.
    cfg.service = process.env.LOZA_SERVICE_NAME || process.env.LOZA_SERVICE || cfg.service;
    cfg.version = process.env.LOZA_SERVICE_VERSION || process.env.LOZA_VERSION || cfg.version;
    cfg.environment = process.env.LOZA_ENVIRONMENT || process.env.LOZA_ENV || cfg.environment;
    cfg.release = process.env.LOZA_RELEASE || cfg.release;
    cfg.namespace = process.env.LOZA_NAMESPACE || cfg.namespace;
    cfg.collectorUrl = process.env.LOZA_COLLECTOR_URL || process.env.LOZA_COLLECTOR_ENDPOINT || cfg.collectorUrl;
    cfg.apiKey = process.env.LOZA_API_KEY || process.env.LOZA_COLLECTOR_API_KEY || cfg.apiKey;
    cfg.level = process.env.LOZA_LOG_LEVEL || process.env.LOZA_LEVEL || cfg.level;
    const timeoutRaw = process.env.LOZA_TIMEOUT?.trim();
    if (timeoutRaw && /^\d+$/.test(timeoutRaw)) {
      cfg.timeoutMs = parseInt(timeoutRaw, 10);
    }

    const envStrictMode = process.env.LOZA_STRICT_MODE?.trim();
    const envDuplicatePolicy = process.env.LOZA_DUPLICATE_POLICY?.trim();
    const envStrict = process.env.LOZA_STRICT?.trim();
    if (envStrictMode) {
      cfg.strictMode = parseStrictMode(envStrictMode);
    } else if (envDuplicatePolicy) {
      cfg.duplicatePolicy = envDuplicatePolicy;
      cfg.strictMode = mapLegacyDuplicatePolicy(envDuplicatePolicy);
      console.warn(`[loza] deprecation warning: LOZA_DUPLICATE_POLICY is deprecated; mapped "${envDuplicatePolicy}" to strictMode="${cfg.strictMode}". Use LOZA_STRICT_MODE instead.`);
    } else if (envStrict) {
      const lower = envStrict.toLowerCase();
      if (lower === '1' || lower === 'true' || lower === 'yes' || lower === 'on') {
        cfg.strict = true;
        cfg.strictMode = 'enforce';
      } else if (lower === '0' || lower === 'false' || lower === 'no' || lower === 'off') {
        cfg.strict = false;
      } else {
        throw new Error(`invalid Loza config: invalid LOZA_STRICT "${envStrict}"`);
      }
      console.warn(`[loza] deprecation warning: LOZA_STRICT is deprecated; mapped to strictMode="${cfg.strictMode}". Use LOZA_STRICT_MODE instead.`);
    }
  }
  return validateConfig(cfg);
}

export function defaultConfig(): Config {
  return {
    service: '',
    alias: '',
    version: '',
    environment: 'development',
    release: '',
    namespace: '',
    collectorUrl: '',
    collectorName: '',
    apiKey: (typeof process !== 'undefined' && process.env?.LOZA_API_KEY) || '',
    username: '',
    password: '',
    sink: null,
    sinks: [],
    sampler: sampleAll(),
    redactor: null,
    schema: new DefaultSchema(),
    level: 'info',
    strictMode: 'warn',
    strict: false,
    async: {
      enabled: false,
      queueSize: 8192,
      overflowPolicy: 'drop-oldest',
      workers: 1,
      maxBatchBytes: 256 * 1024,
      flushIntervalMs: 100,
    },
    security: {
      redactByDefault: true,
      allowPII: false,
      maxFieldBytes: MAX_ATTR_VALUE_LENGTH,
      maxEventBytes: MAX_EVENT_BYTES,
      maxAttrCount: 512,
      maxAttrsDepth: MAX_ATTRS_DEPTH,
      dropOversizedEvents: true,
    },
    batchSize: 50,
    flushIntervalMs: 5000,
    maxRetries: 3,
    maxBackoffMs: 30000,
    timeoutMs: 5000,
    enableCompression: true,
    includeHost: true,
    includeRuntime: true,
    duplicatePolicy: 'canonical_wins',
    logger: null,
    statsHandler: undefined,
    deploymentId: '',
    panicRecovery: false,
  };
}

/** Development preset. */
export function development(service: string): ConfigBuilder {
  return new ConfigBuilder({ ...defaultConfig(), service, environment: 'development' });
}

/** Alias for development(). */
export function dev(service: string): ConfigBuilder {
  return new ConfigBuilder({ ...defaultConfig(), service, environment: 'development' });
}

/** Production preset. */
export function production(service: string): ConfigBuilder {
  const base = defaultConfig();
  return new ConfigBuilder({
    ...base,
    service,
    environment: 'production',
    redactor: base.security.redactByDefault && !base.security.allowPII ? createAutoDefaultRedactor() : null,
    async: { ...base.async, enabled: true },
    strict: true,
  });
}

/** Test preset. */
export function test(service: string = 'test'): ConfigBuilder {
  return new ConfigBuilder({ ...defaultConfig(), service, environment: 'test' });
}

/** Config builder options. */
export interface ConfigOptions {
  service?: string;
  alias?: string;
  version?: string;
  environment?: string;
  release?: string;
  namespace?: string;
  collectorUrl?: string;
  collectorName?: string;
  apiKey?: string;
  username?: string;
  password?: string;
  sink?: Sink;
  sampler?: Sampler;
  redactor?: Redactor;
  schema?: Schema;
  level?: string;
  strictMode?: StrictMode;
  strict?: boolean;
  async?: boolean;
  asyncQueueSize?: number;
  overflowPolicy?: OverflowPolicy;
  workers?: number;
  batchSize?: number;
  flushIntervalMs?: number;
  enableCompression?: boolean;
  duplicatePolicy?: string;
  statsHandler?: unknown;
  deploymentId?: string;
  includeHost?: boolean;
  panicRecovery?: boolean;
  logger?: Logger;
}

/** Fluent config builder. Implements Config so it can be passed directly to Logger/configure(). */
export class ConfigBuilder implements Config {
  service: string;
  alias: string;
  version: string;
  release: string;
  environment: string;
  namespace: string;
  collectorUrl: string;
  collectorName: string;
  apiKey: string;
  username: string;
  password: string;
  sink: Sink | null;
  sinks: Sink[];
  sampler: Sampler;
  redactor: Redactor | null;
  schema: Schema;
  level: string;
  strictMode: StrictMode;
  strict: boolean;
  private _strictModeExplicit = false;
  async: AsyncConfig;
  security: SecurityConfig;
  batchSize: number;
  flushIntervalMs: number;
  maxRetries: number;
  maxBackoffMs: number;
  timeoutMs: number;
  enableCompression: boolean;
  includeHost: boolean;
  includeRuntime: boolean;
  duplicatePolicy: string;
  logger: Logger | null;
  statsHandler?: unknown;
  deploymentId?: string;
  panicRecovery?: boolean;

  constructor(base: Config) {
    this.service = base.service;
    this.alias = base.alias;
    this.version = base.version;
    this.release = base.release;
    this.environment = base.environment;
    this.namespace = base.namespace;
    this.collectorUrl = base.collectorUrl;
    this.collectorName = base.collectorName;
    this.apiKey = base.apiKey;
    this.username = base.username;
    this.password = base.password;
    this.sink = base.sink;
    this.sinks = base.sinks;
    this.sampler = base.sampler;
    this.redactor = base.redactor;
    this.schema = base.schema;
    this.level = base.level;
    this.strictMode = base.strictMode;
    this.strict = base.strict;
    this.async = { ...base.async };
    this.security = { ...base.security };
    this.batchSize = base.batchSize;
    this.flushIntervalMs = base.flushIntervalMs;
    this.maxRetries = base.maxRetries;
    this.maxBackoffMs = base.maxBackoffMs;
    this.timeoutMs = base.timeoutMs;
    this.enableCompression = base.enableCompression;
    this.includeHost = base.includeHost;
    this.includeRuntime = base.includeRuntime;
    this.duplicatePolicy = base.duplicatePolicy;
    this.logger = base.logger;
    this.statsHandler = base.statsHandler;
    this.deploymentId = base.deploymentId;
    this.panicRecovery = base.panicRecovery;
  }

  withService(service: string): this { this.service = service; return this; }
  withAlias(alias: string): this { this.alias = alias; return this; }
  withVersion(version: string): this { this.version = version; return this; }
  withEnvironment(environment: string): this { this.environment = environment; return this; }
  withCollectorUrl(url: string): this {
    Object.assign(this, withOptions(this, { collectorUrl: url }));
    return this;
  }
  withCollectorName(collectorName: string): this { this.collectorName = collectorName; return this; }
  withApiKey(apiKey: string): this { this.apiKey = apiKey.trim(); return this; }
  withBasicAuth(username: string, password: string): this {
    this.username = username;
    this.password = password;
    return this;
  }
  withSink(sink: Sink): this { this.sink = sink; return this; }
  withSinks(...sinks: Sink[]): this { this.sinks = sinks; return this; }
  withSampler(sampler: Sampler): this { this.sampler = sampler; return this; }
  withRedactor(redactor: Redactor): this { this.redactor = redactor; return this; }
  withSchema(schema: Schema): this { this.schema = schema; return this; }
  withLevel(level: string): this { this.level = level; return this; }
  withStrictMode(mode: StrictMode): this {
    this.strictMode = parseStrictMode(mode);
    this._strictModeExplicit = true;
    return this;
  }
  /** @deprecated Use withStrictMode('warn' | 'enforce' | 'off') instead. */
  withStrict(strict: boolean): this {
    this.strict = strict;
    if (!this._strictModeExplicit && strict) {
      this.strictMode = 'enforce';
      console.warn('[loza] deprecation warning: withStrict(true) is deprecated; mapped to strictMode="enforce". Use withStrictMode instead.');
    }
    return this;
  }
  /** @deprecated Use withStrictMode('warn' | 'enforce' | 'off') instead. */
  withDuplicatePolicy(policy: string): this {
    this.duplicatePolicy = policy;
    const mapped = mapLegacyDuplicatePolicy(policy);
    if (!this._strictModeExplicit) {
      this.strictMode = mapped;
    }
    console.warn(`[loza] deprecation warning: withDuplicatePolicy("${policy}") is deprecated; mapped to strictMode="${mapped}". Use withStrictMode instead.`);
    return this;
  }
  withAsync(enabled: boolean): this { this.async.enabled = enabled; return this; }
  withCollectorEndpoint(url: string): this { return this.withCollectorUrl(url); }
  withStatsHandler(statsHandler: unknown): this { this.statsHandler = statsHandler; return this; }
  withDeploymentID(deploymentId: string): this { this.deploymentId = deploymentId; return this; }
  withIncludeHost(includeHost: boolean): this { this.includeHost = includeHost; return this; }
  withPanicRecovery(panicRecovery: boolean): this { this.panicRecovery = panicRecovery; return this; }
  withBatchSize(n: number): this { this.batchSize = n; return this; }
  withFlushInterval(ms: number): this { this.flushIntervalMs = ms; return this; }
  withEnableCompression(enabled: boolean): this { this.enableCompression = enabled; return this; }
  withRelease(release: string): this { this.release = release; return this; }
  withNamespace(ns: string): this { this.namespace = ns; return this; }
  withOtelBridge(enabled: boolean): this {
    if (enabled) this.async.enabled = true;
    return this;
  }
  withRetry(retries: number): this { this.maxRetries = retries; return this; }
  withTimeout(ms: number): this { this.timeoutMs = ms; return this; }
  withQueueSize(size: number): this { this.async.queueSize = size; return this; }
  withOverflowPolicy(policy: OverflowPolicy): this { this.async.overflowPolicy = policy; return this; }
  withLogger(logger: Logger): this { this.logger = logger; return this; }
  disabled(): Config { return { ...this, sink: null, sampler: sampleNone() }; }
  build(): Config { return validateConfig({ ...this }); }
}

/** Create a config from a base config and options. */
export function withOptions(base: Config, opts: ConfigOptions): Config {
  const cfg = { ...base };
  // Apply the DSN first so explicit options below override DSN-derived values.
  if (opts.collectorUrl !== undefined) applyCollectorURL(cfg, opts.collectorUrl);
  if (opts.service !== undefined) cfg.service = opts.service;
  if (opts.alias !== undefined) cfg.alias = opts.alias;
  if (opts.version !== undefined) cfg.version = opts.version;
  if (opts.environment !== undefined) cfg.environment = opts.environment;
  if (opts.release !== undefined) cfg.release = opts.release;
  if (opts.namespace !== undefined) cfg.namespace = opts.namespace;
  if (opts.collectorName !== undefined) cfg.collectorName = opts.collectorName;
  if (opts.apiKey !== undefined) cfg.apiKey = opts.apiKey.trim();
  if (opts.username !== undefined) cfg.username = opts.username;
  if (opts.password !== undefined) cfg.password = opts.password;
  if (opts.sampler !== undefined) cfg.sampler = opts.sampler;
  if (opts.redactor !== undefined) cfg.redactor = opts.redactor;
  if (opts.schema !== undefined) cfg.schema = opts.schema;
  if (opts.level !== undefined) cfg.level = opts.level;
  if (opts.strictMode !== undefined) {
    cfg.strictMode = parseStrictMode(opts.strictMode);
  }
  if (opts.strict !== undefined) {
    cfg.strict = opts.strict;
    if (opts.strictMode === undefined && opts.duplicatePolicy === undefined && opts.strict) {
      cfg.strictMode = 'enforce';
      console.warn('[loza] deprecation warning: strict=true is deprecated; mapped to strictMode="enforce". Use strictMode instead.');
    }
  }
  if (opts.async !== undefined) cfg.async = { ...cfg.async, enabled: opts.async };
  if (opts.asyncQueueSize !== undefined) cfg.async = { ...cfg.async, enabled: true, queueSize: opts.asyncQueueSize };
  if (opts.overflowPolicy !== undefined) cfg.async = { ...cfg.async, overflowPolicy: opts.overflowPolicy };
  if (opts.workers !== undefined) cfg.async = { ...cfg.async, workers: opts.workers };
  if (opts.batchSize !== undefined) cfg.batchSize = opts.batchSize;
  if (opts.flushIntervalMs !== undefined) cfg.flushIntervalMs = opts.flushIntervalMs;
  if (opts.enableCompression !== undefined) cfg.enableCompression = opts.enableCompression;
  if (opts.duplicatePolicy !== undefined) {
    cfg.duplicatePolicy = opts.duplicatePolicy;
    const mapped = mapLegacyDuplicatePolicy(opts.duplicatePolicy);
    if (opts.strictMode === undefined) {
      cfg.strictMode = mapped;
    }
    console.warn(`[loza] deprecation warning: duplicatePolicy="${opts.duplicatePolicy}" is deprecated; mapped to strictMode="${mapped}". Use strictMode instead.`);
  }
  if (opts.includeHost !== undefined) cfg.includeHost = opts.includeHost;
  if (opts.sink !== undefined) cfg.sink = opts.sink;
  if (opts.logger !== undefined) cfg.logger = opts.logger;
  if (opts.statsHandler !== undefined) cfg.statsHandler = opts.statsHandler;
  if (opts.deploymentId !== undefined) cfg.deploymentId = opts.deploymentId;
  if (opts.panicRecovery !== undefined) cfg.panicRecovery = opts.panicRecovery;
  return validateConfig(cfg);
}

export type ConfigOption = (cfg: Config) => Config;

export function WithService(service: string): ConfigOption { return cfg => withOptions(cfg, { service }); }
export function WithAlias(alias: string): ConfigOption { return cfg => withOptions(cfg, { alias }); }
export function WithVersion(version: string): ConfigOption { return cfg => withOptions(cfg, { version }); }
export function WithEnvironment(environment: string): ConfigOption { return cfg => withOptions(cfg, { environment }); }
export function WithSink(sink: Sink): ConfigOption { return cfg => withOptions(cfg, { sink }); }
export function WithSampler(sampler: Sampler): ConfigOption { return cfg => withOptions(cfg, { sampler }); }
export function WithRedactor(redactor: Redactor): ConfigOption { return cfg => withOptions(cfg, { redactor }); }
export function WithSchema(schema: Schema): ConfigOption { return cfg => withOptions(cfg, { schema }); }
export function WithEventSchema(schema: Schema): ConfigOption { return WithSchema(schema); }
export function WithAsync(enabled: boolean): ConfigOption { return cfg => withOptions(cfg, { async: enabled }); }
export function WithCollectorEndpoint(collectorUrl: string): ConfigOption { return cfg => withOptions(cfg, { collectorUrl }); }
export function WithStrictMode(strictMode: StrictMode): ConfigOption { return cfg => withOptions(cfg, { strictMode }); }
export function WithDuplicatePolicy(duplicatePolicy: string): ConfigOption { return cfg => withOptions(cfg, { duplicatePolicy }); }

export function WithBasicAuth(username: string, password: string): ConfigOption {
  return cfg => withOptions(cfg, { username, password });
}
export function WithStatsHandler(statsHandler: unknown): ConfigOption { return cfg => withOptions(cfg, { statsHandler }); }
export function WithDeploymentID(deploymentId: string): ConfigOption { return cfg => withOptions(cfg, { deploymentId }); }
export function WithIncludeHost(includeHost: boolean): ConfigOption { return cfg => withOptions(cfg, { includeHost }); }
export function WithPanicRecovery(panicRecovery: boolean): ConfigOption { return cfg => withOptions(cfg, { panicRecovery }); }
export function WithApiKey(apiKey: string): ConfigOption { return cfg => { cfg.apiKey = apiKey.trim(); return cfg; }; }
export function WithRelease(release: string): ConfigOption { return cfg => withOptions(cfg, { release }); }
export function WithNamespace(ns: string): ConfigOption { return cfg => withOptions(cfg, { namespace: ns }); }
export function WithOtelBridge(enabled: boolean): ConfigOption {
  return cfg => enabled ? { ...cfg, async: { ...cfg.async, enabled: true } } : cfg;
}
export function WithRetry(retries: number): ConfigOption { return cfg => { cfg.maxRetries = retries; return cfg; }; }
export function WithTimeout(ms: number): ConfigOption { return cfg => { cfg.timeoutMs = ms; return cfg; }; }
export function WithQueueSize(size: number): ConfigOption { return cfg => { cfg.async.queueSize = size; return cfg; }; }
export function WithLogger(logger: Logger): ConfigOption { return cfg => withOptions(cfg, { logger }); }
export function WithOverflowPolicy(policy: OverflowPolicy): ConfigOption { return cfg => withOptions(cfg, { overflowPolicy: policy }); }
