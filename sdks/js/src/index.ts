// --- Spec constants ---
export {
  LOZA_SPEC_VERSION,
  LOZA_EVENT_VERSION,
  LOZA_INGEST_API_VERSION,
  MAX_EVENT_BYTES,
  ALLOWED_KINDS,
  ALLOWED_LEVELS,
  ALLOWED_OUTCOMES,
  ALLOWED_EVENT_STATES,
  CANONICAL_FIELDS,
  ALLOWED_TOP_LEVEL_FIELDS,
  buildIngestEnvelope,
  normalizeEventAliases,
  normalizeEvent,
  validateEvent,
  isCanonical,
  parseCollectorResponse,
} from './generated/spec-contract.ts';

export type { CollectorAck, CollectorError, CollectorResponse } from './generated/spec-contract.ts';

// --- Errors ---
export {
  LozaError,
  DeliveryError,
  DuplicateEmitError,
  EventClosedError,
  EventAlreadyFinishedError,
  EventValidationError,
  MAX_ERROR_STACK_LENGTH,
  extractError,
} from './core/errors.ts';

export type { ErrorInfo } from './core/errors.ts';

// --- Event types + Attr constructors ---
export {
  Event,
  // PascalCase primitive constructors
  String, Int, Int64, Uint64, Float64, Bool, Null, Any, Group, Time, Duration,
  SensitiveString, HashString, MarkSensitive,
  // PascalCase semantic shortcuts
  UserID, TenantID, WorkspaceID, OrganizationID, SessionID,
  RequestID, TraceID, SpanID, IncidentID,
  FeatureFlag, FeatureFlagBool, Experiment,
  OrderID, CartID, ProductID, CustomerID,
  Plan, Currency, Amount, Country, Device, Platform, AppVersion,
  ErrorType, ErrorCode, ErrorMessage, ErrorStack, Retryable,
  // PascalCase generic attrs
  List, MapAttr, Enum, ID, Hash, Redacted,
  // PascalCase identity
  AccountID, DeploymentID,
  HttpRoute, HttpMethod, HttpPath, HttpUserAgent, HttpReferer, HttpRequest, HttpResponse,
  // PascalCase new domain helpers
  PaymentID, SubscriptionID, InvoiceID, JobID, MessageID, CorrelationID,
  CommitSha, Release,
  Money, Percent, Bytes, HttpStatus, StatusCode as StatusCodeFn, ErrorCodeExt,
  Bucket, Tags, Masked, Url, EmailHash, IpHash,
  RegionEx,
  // PascalCase domain packs
  CheckoutCartItemCount, CheckoutCartTotal, CheckoutPaymentMethod, CheckoutStatus,
  PaymentProvider, PaymentMethod, PaymentIntentId, PaymentFailureCode, PaymentRetryAttempt,
  BillingPlan, BillingSubscriptionId, BillingInvoiceId, BillingAmount, BillingInterval,
  AgentName, AgentProvider, AgentModel, AgentRunType, AgentToolName, AgentToolOutcome,
  AgentInputTokens, AgentOutputTokens, AgentCost,
  RagIndex, RagEmbeddingModel, RagChunksRetrieved, RagTopScore, RagQueryHash,
  RagCitationCount, RagRetrievalLatency,
  // camelCase aliases (primary v1 API)
  string, int, int64, uint64, float64, float, bool, null_ as nullAttr, any, json, group, time, duration,
  sensitiveString, hashString, markSensitive,
  userId, tenantId, workspaceId, organizationId, sessionId,
  requestId, traceId, spanId, incidentId,
  featureFlag, featureFlagBool, experiment,
  orderId, cartId, productId, customerId,
  plan, currency, amount, country, device, platform, appVersion,
  errorType, errorCode, errorMessage, errorStack, retryable,
  // camelCase generic attrs
  list, mapAttr, map, enum_, enum_ as enum, id, hash, redacted,
  // camelCase identity
  accountId, deploymentId,
  httpRoute, httpMethod, httpPath, httpUserAgent, httpReferer, httpRequest, httpResponse,
  // camelCase new domain helpers
  paymentId, subscriptionId, invoiceId, jobId, messageId, correlationId,
  commitSha, release,
  money, percent, bytes, httpStatus, statusCode, statusCodeFn, errorCodeExt,
  bucket, tags, masked, url, emailHash, ipHash,
  regionEx, region,
  // camelCase domain packs
  checkoutCartItemCount, checkoutCartTotal, checkoutPaymentMethod, checkoutStatus,
  paymentProvider, paymentMethod, paymentIntentId, paymentFailureCode, paymentRetryAttempt,
  billingPlan, billingSubscriptionId, billingInvoiceId, billingAmount, billingInterval,
  agentName, agentProvider, agentModel, agentRunType, agentToolName, agentToolOutcome,
  agentInputTokens, agentOutputTokens, agentCost,
  ragIndex, ragEmbeddingModel, ragChunksRetrieved, ragTopScore, ragQueryHash,
  ragCitationCount, ragRetrievalLatency,
  // State constants
  EventStateCreated, EventStateActive, EventStateFinished,
  EventStateEmitting, EventStateEmitted,
  EventStateFailedValidation, EventStateDeliveryFailed,
} from './core/event.ts';

export type { Attr, AttrKind, Params, EventState } from './core/event.ts';
export {
  ProcessHandle, TimerHandle, GroupHandle, StopwatchHandle, stopwatch,
  withProcess, withGroup, withTimer,
  measure, phase, span, step,
} from './core/timing.ts';
export type { ProcessEntry, GroupEntry, TimerEntry } from './core/timing.ts';

// --- EventView ---
export { EventView } from './core/event-view.ts';
export { sanitizeEvent } from './core/sanitize.ts';

// --- Level ---
export { LevelDebug, LevelInfo, LevelNotice, LevelWarn, LevelError, LevelFatal, parseLevel, levelName } from './core/level.ts';
export type { Level } from './core/level.ts';


// --- Config + Builder ---
export {
  defaultConfig, dev, development, production, test, withOptions, ConfigBuilder,
  fromEnv, disabled, validateConfig,
  dev as Dev, development as Development, production as Production, test as Test,
  WithService, WithAlias, WithVersion, WithEnvironment, WithSink, WithFallbackSink, WithMetrics, WithSampler,
  WithRedactor, WithSchema, WithEventSchema, WithAsync,
  WithCollectorEndpoint, WithDuplicatePolicy, WithStatsHandler,
  WithDeploymentID, WithIncludeHost, WithPanicRecovery,
  WithApiKey, WithBasicAuth,
  WithRelease, WithNamespace, WithOtelBridge, WithRetry, WithTimeout, WithQueueSize, WithOverflowPolicy, WithLogger,
} from './config/config.ts';
export type { Config, AsyncConfig, SecurityConfig, ConfigOptions } from './config/config.ts';

// --- Config file loading ---
export { loadFileConfig, parseSimpleYAML } from './config/config-file.ts';
export type { YamlRecord } from './config/config-file.ts';

// --- Context ---
export {
  getEvent, hasEvent, eventId, requestIdFromContext, traceIdFromContext,
  spanIdFromContext, parentIdFromContext, traceStateFromContext, traceFlagsFromContext,
  injectTraceHeaders,
  runWithEvent, withoutEvent,
  getEvent as FromContext, hasEvent as HasEvent,
  requestIdFromContext as RequestIDFromContext, traceIdFromContext as TraceIDFromContext,
} from './core/context.ts';

// --- W3C Trace Context ---
export {
  parseTraceParent,
  formatTraceParent,
  extractTraceContext,
  injectTraceContext,
  parseTraceparent,
  formatTraceparent,
  isValidVersion,
  isValidTraceId,
  isValidSpanId,
  isValidTraceFlags,
  isSampledTraceFlags,
  generateTraceId,
  generateSpanId,
  extractHeaders,
  injectHeaders,
} from './core/trace-context.ts';
export type {
  ParsedTraceParent,
  ExtractedTraceContext,
  TraceContextSource,
  W3CTraceContext,
  ExtractedTraceHeaders,
  InjectableTraceContext,
} from './core/trace-context.ts';

// --- Sink ---
export type { Sink } from './sinks/sink.ts';

// --- Standard sinks + factories ---
export {
  StdoutSink, StderrSink, FileSink, RotatingFileSink, NoopSink, MemorySink, HTTPBatchSink, CollectorSink,
  MultiSink, OtlpSink,
  stdoutSink, stderrSink, fileSink, rotatingFileSink, noopSink, memorySink, httpBatchSink, collectorSink,
  multiSink, otlpSink, httpSink, kafkaSink,
  drain as sinkDrain, pause as sinkPause, resume as sinkResume,
  queueSize as sinkQueueSize,
  health as sinkHealth,
} from './sinks/standard-sinks.ts';
export type { StatsHandler, DeliveryFailureHandler, HTTPBatchSinkOptions, KafkaSinkOptions, OverflowPolicy, SinkMetrics } from './sinks/standard-sinks.ts';

// --- Redactor ---
export {
  defaultRedactor, noopRedactor, redactKeys, redact, dropKeys, maskKeys, composeRedactors,
  redactPatterns, redactKeyPatterns, redactValuePatterns,
  hashKeys, hashKeysWithSecret,
  defaultRedactor as DefaultRedactor,
  noopRedactor as NoopRedactor,
  redactKeys as RedactKeys,
  redact as Redact,
  hashKeys as HashKeys,
  hashKeysWithSecret as HashKeysWithSecret,
  dropKeys as DropKeys,
  maskKeys as MaskKeys,
  composeRedactors as ComposeRedactors,
  redactPatterns as RedactPatterns,
  redactKeyPatterns as RedactKeyPatterns,
  redactValuePatterns as RedactValuePatterns,
} from './redaction/redactor.ts';
export type { Redactor } from './redaction/redactor.ts';

// --- Sampler ---
export {
  sampleAll, sampleNone, sampleRandom, sampleRate, sampleErrors,
  sampleSlowRequests, sampleStatusCodes, sampleRoutes,
  sampleUsers, sampleTenants, sampleFeatureFlag, sampleByHeader,
  anySampler, allSampler, notSampler, sampleRateLimited,
  sampleByEvent, sampleByOutcome, shouldSample, allowFields, blockFields,
  maxAttrLength, maxEventBytes, maxAttrs, cardinalityPolicy,
  sampleAll as SampleAll, sampleNone as SampleNone, sampleRandom as SampleRandom,
  sampleRate as SampleRate,
  sampleErrors as SampleErrors, sampleSlowRequests as SampleSlowRequests,
  sampleStatusCodes as SampleStatusCodes, sampleRoutes as SampleRoutes,
  sampleUsers as SampleUsers, sampleTenants as SampleTenants,
  sampleFeatureFlag as SampleFeatureFlag, sampleByHeader as SampleByHeader,
  anySampler as AnySampler, allSampler as AllSampler, notSampler as NotSampler,
  sampleRateLimited as SampleRateLimited,
  sampleByEvent as SampleByEvent, sampleByOutcome as SampleByOutcome,
  shouldSample as ShouldSample,
  allowFields as AllowFields, blockFields as BlockFields,
  maxAttrLength as MaxAttrLength, maxEventBytes as MaxEventBytes,
  maxAttrs as MaxAttrs, cardinalityPolicy as CardinalityPolicy,
} from './sampling/sampler.ts';
export type { Sampler } from './sampling/sampler.ts';

// --- Schema ---
export { DefaultSchema, FlatSchema, NestedSchema, OTelLogSchema, OTelSchema, ECSchema, DatadogSchema, CustomSchema } from './core/schema.ts';
export type { Schema, SchemaFunc } from './core/schema.ts';

export { MetricsCollector, RenderPrometheus, DEFAULT_HISTOGRAM_BUCKETS } from './metrics.ts';
export type { MetricsSnapshot, HistogramSnapshot, MetricsCollectorOptions } from './metrics.ts';

// --- Encoder ---
export { encodeJSON, encodePrettyJSON } from './jsonenc/encoder.ts';

// --- UUID ---
export { uuidv7 } from './core/uuidv7.ts';

// --- Collector Client ---
export { CollectorClient, LqlCompilationError } from './collector/client.ts';
export type { CollectorClientOptions, VersionInfo, LqlQueryValue, LqlQueryResult } from './collector/client.ts';

// --- Cortex Client ---
export { CortexClient, normalizeIncidentContext, normalizeGraphView, normalizeRemediation, validateIncidentContext, validateGraphView, validateRemediation, validateFeedback } from './cortex/client.ts';
export type { CortexClientOptions, ReconstructionResult, GraphResult, Remediation, Feedback } from './cortex/client.ts';

// --- SecurityLimiter ---
export { SecurityLimiter } from './config/security.ts';
export type { SecurityConfig as SecurityLimiterConfig } from './config/security.ts';

// --- Testkit ---
export {
  testkit, testLogger, capture, events, lastEvent, clearEvents,
  assertEvent, assertAttr, expectEvent, expectAttr, assertRedacted,
  assertHasCheckpoint, snapshotEvent, goldenTest, conformanceSuite,
  MockSink, FakeClock, setClock, setIdGenerator, resetForTest,
} from './testkit/helpers.ts';
export type { TestLoggerResult } from './testkit/helpers.ts';

// --- Default facade (loza.*) ---
export {
  loza,
  defaultLogger,
  configure,
  createLoza,
  alias,
  startEvent, startHttpEvent, startJobEvent, startQueueEvent, startCliEvent, startCronEvent,
  append, enrich, set, merge, del, get, getGroup,
  checkpoint, process, startProcess, finishProcess, finishProcessError,
  startGroup, finishGroup, finishGroupError,
  // facade group() aliased to avoid clashing with the group Attr constructor
  group as groupHandle,
  timer, startTimer, stopTimer,
  finish, finishError, emit, runEvent, run, fromRequest,
  flush, shutdown, drain, pause, resume, queueSize, health,
  debug, info, warn, error, fatal,
  notice,
  event, track, audit, security, metric, count, gauge, histogram, breadcrumb,
  drop, cancel, abandon, retry, partial,
  cloneEvent, linkEvent, currentEvent,
  startEvent as StartEvent,
  startHttpEvent as StartHTTPEvent,
  startJobEvent as StartJobEvent,
  startQueueEvent as StartQueueEvent,
  startCliEvent as StartCLIEvent,
  startCronEvent as StartCronEvent,
  append as Append,
  enrich as Enrich,
  set as Set,
  merge as Merge,
  del as Delete,
  get as Get,
  getGroup as GetGroup,
  checkpoint as Checkpoint,
  process as Process,
  startProcess as StartProcess,
  finishProcess as FinishProcess,
  finishProcessError as FinishProcessError,
  startTimer as StartTimer,
  timer as Timer,
  stopTimer as StopTimer,
  startGroup as StartGroup,
  finishGroup as FinishGroup,
  finishGroupError as FinishGroupError,
  finish as Finish,
  finishError as FinishError,
  emit as Emit,
  emit as EmitEvent,
  flush as Flush,
  shutdown as Shutdown,
  drain as Drain,
  pause as Pause,
  resume as Resume,
  queueSize as QueueSize,
  health as Health,
  fromRequest as FromRequest,
  run as Run,
  debug as Debug,
  info as Info,
  notice as Notice,
  warn as Warn,
  error as Error,
  fatal as Fatal,
  event as EventLogger,
  track as Track,
  audit as Audit,
  security as Security,
  metric as Metric,
  count as Count,
  gauge as Gauge,
  histogram as Histogram,
  breadcrumb as Breadcrumb,
  drop as Drop,
  cancel as Cancel,
  abandon as Abandon,
  retry as Retry,
  partial as Partial,
  cloneEvent as CloneEvent,
  linkEvent as LinkEvent,
  currentEvent as CurrentEvent,
  configure as Configure,
  createLoza as CreateLoza,
  alias as Alias,
} from './loza.ts';

// Factory functions — these don't expose the Logger type name directly.
export { reset } from './loza.ts';
export { New, TryNew, Default } from './core/logger.ts';
