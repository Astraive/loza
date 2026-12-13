from __future__ import annotations

import builtins
from collections.abc import Callable
from dataclasses import replace
from typing import Any as _Any, Optional

from .core import (  # noqa: F403
    String,
    Int,
    Int64,
    Uint64,
    Float64,
    Bool,
    Time,
    Duration,
    Null,
    Group,
    SensitiveString,
    HashString,
    MarkSensitive,
    List,
    Map,
    Enum,
    ID,
    Hash,
    Redacted,
    AccountID,
    DeploymentID,
    HTTPRoute,
    HTTPMethod,
    HTTPPath,
    HTTPUserAgent,
    HTTPReferer,
    StrictModeWarn,
    StrictModeEnforce,
    StrictModeOff,
    CanonicalWins,
    UserWins,
    FirstWins,
    LastWins,
    KeepBoth,
    ErrorOnDuplicate,
    ExpandDotKeys,
    PreserveDotKeys,
    SnakeCaseKeys,
    CamelCaseKeys,
    AsyncConfig,
    SecurityConfig,
    FieldNamingConfig,
    Config,
    LOZA_EVENT_VERSION,
    LOZA_INGEST_API_VERSION,
    LOZA_SPEC_VERSION,
    load_layered_config,
    new_client as _new_client_core,
    WithService,
    WithVersion,
    WithEnvironment,
    WithSink,
    WithSampler,
    WithRedactor,
    WithMetrics,
    WithSchema,
    WithEventSchema,
    WithAsync,
    WithCollectorEndpoint,
    WithDuplicatePolicy,
    WithStrictMode,
    WithStatsHandler,
    WithDeploymentID,
    WithIncludeHost,
    WithPanicRecovery,
    WithExitOnFatal,
    WithRelease,
    WithNamespace,
    WithApiKey,
    WithOtelBridge,
    WithRetry,
    WithTimeout,
    WithQueueSize,
    WithFlushInterval,
    WithBatchSize,
    WithLogger,
    Disabled,
    FromEnv,
    with_service,
    with_version,
    with_environment,
    with_sink,
    with_sampler,
    with_redactor,
    with_metrics,
    with_schema,
    with_event_schema,
    with_async,
    with_collector_endpoint,
    with_duplicate_policy,
    with_strict_mode,
    with_stats_handler,
    with_deployment_id,
    with_include_host,
    with_panic_recovery,
    with_exit_on_fatal,
    with_release,
    with_namespace,
    with_api_key,
    with_otel_bridge,
    with_retry,
    with_timeout,
    with_queue_size,
    with_flush_interval,
    with_batch_size,
    with_logger,
    disabled,
    from_env,
    StatsHandler,
    DeliveryFailureHandler,
    FromContext,
    HasEvent,
    EventID,
    RequestIDFromContext,
    TraceIDFromContext,
    SpanIDFromContext,
    Attr,
    Params,
    EventContext,
    SinkTimeoutUnsupportedError,
    TimeoutAwareSink,
    Logger,
    sanitize_event,
    DeliveryError,
    DuplicateEmitError,
    EventAlreadyFinishedError,
    EventClosedError,
    EventValidationError,
    MAX_ERROR_STACK_LENGTH,
    LevelDebug,
    LevelInfo,
    LevelNotice,
    LevelWarn,
    LevelError,
    LevelFatal,
    ParseLevel,
    # generic typed attr constructors (snake_case)
    list_,
    map_,
    enum_,
    id_,
    hash_,
    redacted,
    account_id,
    deployment_id,
    http_route,
    http_method,
    http_path,
    http_user_agent,
    http_referer,
    # domain helpers (snake_case)
    payment_id,
    subscription_id,
    invoice_id,
    job_id,
    message_id,
    correlation_id,
    commit_sha,
    release,
    money,
    percent,
    bytes_attr,
    http_status,
    status_code,
    error_code,
    bucket,
    tags,
    masked,
    url,
    email_hash,
    ip_hash,
    region,
    checkout_cart_item_count,
    checkout_cart_total,
    checkout_payment_method,
    checkout_status,
    payment_provider,
    payment_method,
    payment_intent_id,
    payment_failure_code,
    payment_retry_attempt,
    billing_plan,
    billing_subscription_id,
    billing_invoice_id,
    billing_amount,
    billing_interval,
    agent_name,
    agent_provider,
    agent_model,
    agent_run_type,
    agent_tool_name,
    agent_tool_outcome,
    agent_input_tokens,
    agent_output_tokens,
    agent_cost,
    rag_index,
    rag_embedding_model,
    rag_chunks_retrieved,
    rag_top_score,
    rag_query_hash,
    rag_citation_count,
    rag_retrieval_latency,
    # PascalCase aliases
    PaymentID,
    SubscriptionID,
    InvoiceID,
    JobID,
    MessageID,
    CorrelationID,
    CommitSHA,
    Release,
    Money,
    Percent,
    Bytes,
    HTTPStatus,
    StatusCode,
    Bucket,
    Tags,
    Masked,
    URL,
    EmailHash,
    IPHash,
    Region,
    CheckoutCartItemCount,
    CheckoutCartTotal,
    CheckoutPaymentMethod,
    CheckoutStatus,
    PaymentProvider,
    PaymentMethod,
    PaymentIntentID,
    PaymentFailureCode,
    PaymentRetryAttempt,
    BillingPlan,
    BillingSubscriptionID,
    BillingInvoiceID,
    BillingAmount,
    BillingInterval,
    AgentName,
    AgentProvider,
    AgentModel,
    AgentRunType,
    AgentToolName,
    AgentToolOutcome,
    AgentInputTokens,
    AgentOutputTokens,
    AgentCost,
    RAGIndex,
    RAGEmbeddingModel,
    RAGChunksRetrieved,
    RAGTopScore,
    RAGQueryHash,
    RAGCitationCount,
    RAGRetrievalLatency,
    default_redactor,
    noop_redactor,
    redact,
    redact_keys,
    hash_keys,
    mask_keys,
    drop_keys,
    redact_patterns,
    redact_key_patterns,
    redact_value_patterns,
    compose_redactors,
    sample_all,
    sample_none,
    sample_random,
    sample_rate,
    sample_errors,
    sample_slow_requests,
    sample_status_codes,
    sample_routes,
    sample_users,
    sample_tenants,
    sample_feature_flag,
    sample_by_header,
    any_sampler,
    all_sampler,
    not_sampler,
    sample_rate_limited,
    sample_by_event,
    sample_by_outcome,
    should_sample,
    allow_fields,
    block_fields,
    SampleByEvent,
    SampleByOutcome,
    ShouldSample,
    AllowFields,
    BlockFields,
    Schema,
    SchemaFunc,
    EventView,
    DefaultSchema,
    FlatSchema,
    NestedSchema,
    ECSchema,
    OTelLogSchema,
    DatadogSchema,
    CallableSchema,
    custom_schema,
    StderrSink,
    RotatingFileSink,
    CollectorSink,
)

from .sinks import (
    FileSink,
    HTTPBatchSink,
    MemorySink,
    NoopSink,
    StdoutSink,
    MultiSink,
    multi_sink,
    otlp_sink,
    MultiSinkFactory,
    OTLPSink,
    kafka_sink,
    KafkaSink,
)
from .core.http_client import CollectorClient
from .core.lql import LQLCompilationError, QueryResult, QueryValue, query_lql, query_sql
from .cortex import CortexClient, GraphView, IncidentContext, Remediation, RemediationFeedback
from .core.timing import (
    ProcessHandle,
    TimerHandle,
    GroupHandle,
    StopwatchHandle,
    with_process,
    with_group,
    with_timer,
    finish_group_error,
    measure,
    step,
    phase,
    span,
)
from .testkit import (  # noqa: F403
    TestLogger,
    Capture,
    AssertEvent,
    AssertRedacted,
    AssertHasCheckpoint,
    DecodeEvents,
    CapturingLogger,
    expect_event,
    expect_attr,
    snapshot_event,
    mock_sink,
    fake_clock,
    set_id_generator,
    testkit,
    reset_for_test,
)

# Re-export AttrAny as loza.Any (hides typing.Any at top level)
from .core import AttrAny as _loza_Any, MetricsCollector, MetricsSnapshot

Any = _loza_Any

# ---------------------------------------------------------------------------
# Default logger instance
# ---------------------------------------------------------------------------
_default: Logger = Logger(load_layered_config())


def _reset_default() -> None:
    global _default
    _default = Logger(load_layered_config())


# ---------------------------------------------------------------------------
# Lowercase Pythonic facade — delegates to _default
# ---------------------------------------------------------------------------
def configure(config: Config) -> Logger:
    global _default
    from .core.config import new_client

    _default = new_client(config)
    return _default


def reset() -> Logger:
    return configure(load_layered_config())


def default() -> Logger:
    return _default


def new(config: Config) -> Logger:
    from .core.config import new_client

    return new_client(config)


def try_new(config: Config) -> Logger:
    return new(config)


def new_client(config: Config) -> Logger:
    return _new_client_core(config)


def create_loza(service: str = "", **kwargs: _Any) -> Logger:
    """Create a new Logger instance. Alias for new()."""
    cfg = load_layered_config()
    if service:
        cfg = cfg.with_service(service)
    for k, v in kwargs.items():
        cfg = getattr(cfg, f"with_{k}")(v)
    return new(cfg)


def alias(name: str) -> Logger:
    """Create a same-config Logger that emits loza.alias metadata."""
    return _default.alias(name)


def dev(service: str = "") -> Config:
    return Config.dev(service)


def production(service: str = "") -> Config:
    return Config.production(service)


def test(service: str = "") -> Config:
    return Config.test(service)


def start_event(params: Params) -> EventContext:
    return _default.start_event(replace(params))


def _typed_starter_params(params: Params, kind: str, event: str) -> Params:
    # "event" is Params' generic default, not an explicit typed-starter override.
    return replace(
        params,
        kind=kind if not params.kind or params.kind == "event" else params.kind,
        event=params.event or event,
    )


def start_http_event(params: Params) -> EventContext:
    return start_event(_typed_starter_params(params, "http", "http.request"))


def start_job_event(params: Params) -> EventContext:
    return start_event(_typed_starter_params(params, "job", "job.run"))


def start_queue_event(params: Params) -> EventContext:
    return start_event(_typed_starter_params(params, "queue", "queue.process"))


def start_cli_event(params: Params) -> EventContext:
    return start_event(_typed_starter_params(params, "cli", "cli.run"))


def start_cron_event(params: Params) -> EventContext:
    return start_event(_typed_starter_params(params, "cron", "cron.tick"))


def start_event_from(parent: EventContext | None, params: Params) -> EventContext:
    """Create a child event that inherits trace/span/request IDs from parent."""
    params = replace(params)
    if parent is not None and isinstance(parent, EventContext):
        if not params.request_id:
            params.request_id = parent.params.request_id or parent.request_id
        if not params.trace_id:
            params.trace_id = parent.params.trace_id or parent.trace_id
        if not params.span_id:
            params.span_id = parent.params.span_id or parent.span_id
        if not params.trace_flags:
            params.trace_flags = parent.trace_flags or parent.params.trace_flags
        if not params.tracestate:
            params.tracestate = parent.tracestate or parent.params.tracestate
        if not params.trace_version:
            params.trace_version = parent.trace_version or parent.params.trace_version
        if not params.service:
            params.service = parent.service
    return _default.start_event(params)


def append(ctx: EventContext, *attrs: Attr, **fields: _Any) -> None:
    _default.append(ctx, *attrs, **fields)


def enrich(ctx: EventContext, *attrs: Attr, **fields: _Any) -> None:
    _default.enrich(ctx, *attrs, **fields)


def set(ctx: EventContext, *attrs: Attr, **fields: _Any) -> None:
    _default.set(ctx, *attrs, **fields)


def merge(ctx: EventContext, group: str, *attrs: Attr, **fields: _Any) -> None:
    _default.merge(ctx, group, *attrs, **fields)


def delete(ctx: EventContext, *keys: str) -> None:
    _default.delete(ctx, *keys)


def get(ctx: EventContext, key: str) -> _Any:
    return _default.get(ctx, key)


def get_group(ctx: EventContext, name: str) -> dict[str, _Any] | None:
    return _default.get_group(ctx, name)


def checkpoint(ctx: EventContext, name: str, *attrs: Attr, **fields: _Any) -> None:
    _default.checkpoint(ctx, name, *attrs, **fields)


def process(ctx: EventContext, name: str, *attrs: Attr, **fields: _Any) -> "ProcessHandle":
    return with_process(ctx, name, *attrs, **fields)


def start_process(ctx: EventContext, name: str, *attrs: Attr, **fields: _Any) -> "ProcessHandle":
    return with_process(ctx, name, *attrs, **fields)


def finish_process(handle: "ProcessHandle", **attrs: _Any) -> None:
    handle.finish(**attrs)


def finish_process_error(handle: "ProcessHandle", error: BaseException, **attrs: _Any) -> None:
    handle.finish_error(error, **attrs)


def finish_group(handle: "GroupHandle", **attrs: _Any) -> None:
    handle.finish(**attrs)


def timer(ctx: EventContext, name: str, *attrs: Attr, **fields: _Any) -> "TimerHandle":
    return with_timer(ctx, name, *attrs, **fields)


def start_timer(ctx: EventContext, name: str, *attrs: Attr, **fields: _Any) -> "TimerHandle":
    return with_timer(ctx, name, *attrs, **fields)


def stop_timer(handle: "TimerHandle", **attrs: _Any) -> None:
    handle.stop(**attrs)


def start_group(ctx: EventContext, name: str, *attrs: Attr, **fields: _Any) -> "GroupHandle":
    return with_group(ctx, name, *attrs, **fields)


def stopwatch() -> "StopwatchHandle":
    from .core.timing import StopwatchHandle

    return StopwatchHandle()


def finish(ctx: EventContext, outcome: str, *attrs: Attr, **fields: _Any) -> None:
    _default.finish(ctx, outcome, *attrs, **fields)


def finish_error(ctx: EventContext, error: BaseException, *attrs: Attr, **fields: _Any) -> None:
    _default.finish_error(ctx, error, *attrs, **fields)


def emit(ctx: EventContext) -> str:
    return _default.emit(ctx)


def emit_event(event: EventContext) -> str:
    return _default.emit(event)


def flush(timeout: builtins.float | None = None) -> None:
    if timeout is None:
        _default.flush()
    else:
        _default.flush(timeout)


def shutdown(timeout: builtins.float | None = None) -> None:
    if timeout is None:
        _default.shutdown()
    else:
        _default.shutdown(timeout)


def drain(target: _Any | None = None, timeout: builtins.float | None = None) -> builtins.list:
    """Drain either the global logger pipeline or a specific sink."""
    if target is not None:
        sink_drain = getattr(target, "flush", None)
        if callable(sink_drain):
            sink_drain()
        return []
    return _default.drain()


def pause(target: _Any | None = None) -> None:
    """Pause global logger emission or a specific sink if provided."""
    if target is not None:
        sink_pause = getattr(target, "pause", None)
        if callable(sink_pause):
            sink_pause()
        return
    _default.pause()


def resume(target: _Any | None = None) -> None:
    """Resume global logger emission or a specific sink if provided."""
    if target is not None:
        sink_resume = getattr(target, "resume", None)
        if callable(sink_resume):
            sink_resume()
        return
    _default.resume()


def queue_size(target: _Any | None = None) -> int:
    """Return queue size for the global logger or an explicit sink."""
    if target is not None:
        sink_queue_size = getattr(target, "queue_size", None)
        if callable(sink_queue_size):
            return sink_queue_size()
        if isinstance(sink_queue_size, int):
            return sink_queue_size
        return 0
    return _default.queue_size()


def health(target: _Any | None = None) -> bool:
    """Return health for the global logger or an explicit sink."""
    if target is not None:
        sink_health = getattr(target, "health", None)
        if callable(sink_health):
            return sink_health()
        return True
    return _default.health()


def debug(message: str, **attrs: _Any) -> str:
    return _default.debug(message, **attrs)


def info(message: str, **attrs: _Any) -> str:
    return _default.info(message, **attrs)


def warn(message: str, **attrs: _Any) -> str:
    return _default.warn(message, **attrs)


def error(message: str, **attrs: _Any) -> str:
    return _default.error(message, **attrs)


def fatal(message: str, **attrs: _Any) -> str:
    return _default.fatal(message, **attrs)


def notice(message: str, **attrs: _Any) -> str:
    return _default.notice(message, **attrs)


def event(name: str, **attrs: _Any) -> str:
    ctx = _default.start_event(Params(event=name, kind="event", level="info", message=name))
    _default.enrich(ctx, **attrs)
    _default.finish(ctx, "success")
    return _default.emit(ctx)


def track(name: str, **attrs: _Any) -> str:
    ctx = _default.start_event(Params(event=name, kind="event", level="info", message=name))
    _default.enrich(ctx, **attrs)
    _default.finish(ctx, "success")
    return _default.emit(ctx)


def audit(name: str, **attrs: _Any) -> str:
    ctx = _default.start_event(Params(event=name, kind="event", level="info", message=name))
    _default.enrich(ctx, **attrs)
    _default.finish(ctx, "success")
    return _default.emit(ctx)


def security(name: str, **attrs: _Any) -> str:
    ctx = _default.start_event(Params(event=name, kind="event", level="warn", message=name))
    _default.enrich(ctx, **attrs)
    _default.finish(ctx, "success")
    return _default.emit(ctx)


def metric(name: str, value: _Any, **attrs: _Any) -> str:
    ctx = _default.start_event(Params(event=name, kind="event", level="info", message=name))
    _default.enrich(ctx, metric_value=value, **attrs)
    _default.finish(ctx, "success")
    return _default.emit(ctx)


def count(name: str, value: int = 1, **attrs: _Any) -> str:
    ctx = _default.start_event(Params(event=name, kind="event", level="info", message=name))
    _default.enrich(ctx, metric_kind="count", count=value, **attrs)
    _default.finish(ctx, "success")
    return _default.emit(ctx)


def gauge(name: str, value: builtins.float, **attrs: _Any) -> str:
    ctx = _default.start_event(Params(event=name, kind="event", level="info", message=name))
    _default.enrich(ctx, metric_kind="gauge", gauge=value, **attrs)
    _default.finish(ctx, "success")
    return _default.emit(ctx)


def histogram(name: str, value: builtins.float, **attrs: _Any) -> str:
    ctx = _default.start_event(Params(event=name, kind="event", level="info", message=name))
    _default.enrich(ctx, metric_kind="histogram", histogram_value=value, **attrs)
    _default.finish(ctx, "success")
    return _default.emit(ctx)


def breadcrumb(name: str, **attrs: _Any) -> str:
    ctx = _default.start_event(Params(event=name, kind="checkpoint", level="debug", message=name))
    _default.enrich(ctx, **attrs)
    _default.finish(ctx, "success")
    return _default.emit(ctx)


def float(key: str, value: builtins.float) -> Attr:
    return Float64(key, value)


def json(key: str, value: object) -> Attr:
    return Any(key, value)


SanitizeEvent = sanitize_event
TestKit = testkit
ResetForTest = reset_for_test

list = list_
map = map_
enum = enum_
id = id_
hash = hash_
deploymentId = DeploymentID
httpRoute = HTTPRoute
httpMethod = HTTPMethod
httpPath = HTTPPath
httpUserAgent = HTTPUserAgent
httpReferer = HTTPReferer


def http_request(req: _Any) -> Attr:
    method = getattr(req, "method", "")
    path = getattr(req, "path", "") or getattr(getattr(req, "url", None), "path", "")
    return Map("http.request", {"method": method, "path": path})


def http_response(res: _Any) -> Attr:
    status = getattr(res, "status_code", None) or getattr(res, "status", None)
    return Map("http.response", {"status_code": status})


httpRequest = http_request
httpResponse = http_response


# ---------------------------------------------------------------------------
# Security / policy helpers
# ---------------------------------------------------------------------------
def max_attr_length(length: int) -> dict[str, object]:
    """Return a config dict with max field bytes set."""
    return {"max_field_bytes": length}


def max_attrs(count: int) -> dict[str, object]:
    """Return a config dict with max attr count set."""
    return {"max_attr_count": count}


def cardinality_policy(policy: dict[str, object]) -> dict[str, object]:
    """Pass-through cardinality policy config."""
    return policy


MaxAttrLength = max_attr_length
MaxAttrs = max_attrs
CardinalityPolicy = cardinality_policy


# --- Validate / Normalize / Sanitize event (top-level) ---
def validate_event(event: dict[str, object]) -> tuple[bool, builtins.list[str]]:
    """Validate an event map against the Loza spec contract."""
    from .core.spec_contract import validate_event_map

    return validate_event_map(event)


def normalize_event(event: dict[str, object]) -> dict[str, object]:
    """Normalize event field names (aliases → canonical)."""
    from .core.spec_contract import normalize_event_aliases

    return normalize_event_aliases(event)


ValidateEvent = validate_event
NormalizeEvent = normalize_event


# ---------------------------------------------------------------------------
# Lifecycle extras
# ---------------------------------------------------------------------------
def drop(ctx: EventContext, reason: str = "dropped", *attrs: Attr, **named: _Any) -> None:
    _default.drop(ctx, reason, *attrs, **named)


def cancel(ctx: EventContext, reason: str = "cancelled", *attrs: Attr, **named: _Any) -> None:
    _default.cancel(ctx, reason, *attrs, **named)


def abandon(ctx: EventContext, reason: str = "abandoned", *attrs: Attr, **named: _Any) -> None:
    _default.abandon(ctx, reason, *attrs, **named)


def retry(ctx: EventContext, *attrs: Attr, **named: _Any) -> None:
    _default.retry(ctx, *attrs, **named)


def partial(ctx: EventContext, reason: str = "partial", *attrs: Attr, **named: _Any) -> None:
    _default.partial(ctx, reason, *attrs, **named)


def clone_event(ctx: EventContext) -> EventContext:
    return _default.clone_event(ctx)


def link_event(parent: EventContext, child: EventContext) -> None:
    _default.link_event(parent, child)


def current_event() -> EventContext | None:
    return _default.current_event()


def bind_event(ctx: EventContext) -> Logger:
    return _default.bind_event(ctx)


def unbind_event() -> EventContext | None:
    return _default.unbind_event()


def wrap(ctx: EventContext, fn: Callable[..., _Any], *args: _Any, **kwargs: _Any) -> _Any:
    return _default.wrap(ctx, fn, *args, **kwargs)


def run_event(params: Params, fn: Callable[[EventContext], _Any], *attrs: Attr, **named: _Any) -> str:
    """Start, run, finish, and emit an event automatically."""
    ctx = _default.start_event(replace(params))
    try:
        fn(ctx)
        _default.finish(ctx, "success", *attrs, **named)
        return _default.emit(ctx)
    except BaseException as exc:
        _default.finish_error(ctx, exc if exc else Exception("unknown error"))
        emitted = _default.emit(ctx)
        # Always finish/emit the event first, but never swallow control-flow
        # exceptions (KeyboardInterrupt, SystemExit, GeneratorExit). Callers
        # rely on these reaching the interpreter so Ctrl+C / sys.exit() can
        # terminate the program. Ordinary Exception subclasses keep the
        # historical behavior of being recorded and returning the payload.
        if not isinstance(exc, Exception):
            raise
        return emitted


def run(ctx: EventContext, fn: Callable[[EventContext], _Any], *attrs: Attr, **named: _Any) -> str:
    """Run fn with existing event, auto finish/emit."""
    try:
        fn(ctx)
        _default.finish(ctx, "success", *attrs, **named)
        return _default.emit(ctx)
    except BaseException as exc:
        _default.finish_error(ctx, exc if exc else Exception("unknown error"))
        emitted = _default.emit(ctx)
        if not isinstance(exc, Exception):
            raise
        return emitted


def from_request(req: _Any, logger: Optional[Logger] = None) -> EventContext:
    """Create an event from a framework HTTP request object.

    Extracts method, path, route, headers, and creates an HTTP event.
    Cross-SDK parity with Go's StartHTTPEventFromRequest.
    """
    from .core.http_context import extract_headers
    from .core.w3c_trace import generate_span_id

    log = logger or _default
    req_dict = req if isinstance(req, dict) else None
    method = getattr(req, "method", None) or (req_dict.get("method", "GET") if req_dict is not None else "GET")
    path = (
        getattr(req, "path", None)
        or getattr(req, "url", None)
        or (req_dict.get("path", req_dict.get("url", "/")) if req_dict is not None else "/")
    )
    route = getattr(req, "route", None) or path or (req_dict.get("route", path) if req_dict is not None else path)
    request_id = ""
    trace_id = ""
    span_id = ""
    parent_id = ""
    trace_flags = ""
    tracestate = ""
    trace_version = ""
    user_agent = ""
    referer = ""
    headers = getattr(req, "headers", None) or (req_dict.get("headers", {}) if req_dict is not None else {})
    if isinstance(headers, dict):
        extracted = extract_headers(headers)
        request_id = extracted.get("request_id", "")
        trace_id = extracted.get("trace_id", "")
        trace_flags = extracted.get("trace_flags", "")
        tracestate = extracted.get("tracestate", "")
        trace_version = extracted.get("trace_version", "")
        if trace_flags:
            parent_id = extracted.get("span_id", "")
            span_id = generate_span_id()
        elif trace_id:
            span_id = extracted.get("span_id", "") or generate_span_id()
        lower = {k.lower(): v for k, v in headers.items() if isinstance(k, str)}
        user_agent = str(lower.get("user-agent", ""))
        referer = str(lower.get("referer", lower.get("referrer", "")))
    ctx = log.start_event(
        Params(
            event="http.request",
            kind="http",
            level="info",
            request_id=request_id,
            trace_id=trace_id,
            span_id=span_id,
            parent_id=parent_id,
            trace_flags=trace_flags,
            tracestate=tracestate,
            trace_version=trace_version,
        )
    )
    log.set(ctx, "http.method", str(method).upper())
    log.set(ctx, "http.path", str(path))
    log.set(ctx, "http.route", str(route))
    if request_id:
        log.set(ctx, "request.id", str(request_id))
    if trace_id:
        log.set(ctx, "trace.id", str(trace_id))
    if user_agent:
        log.set(ctx, "http.user_agent", str(user_agent)[:512])
    if referer:
        log.set(ctx, "http.referer", str(referer).split("?")[0])
    return ctx


# ---------------------------------------------------------------------------
# Go-style uppercase aliases — import loza as logger; logger.Enrich(...)
# ---------------------------------------------------------------------------
Configure = configure
Default = default
New = new
TryNew = try_new
NewClient = _new_client_core
Dev = dev
Production = production
Test = test

StartEvent = start_event_from  # backward compat: StartEvent(parent_ctx, params)


def StartHTTPEvent(ctx, params):
    return start_event_from(ctx, replace(params, kind="http"))


def StartJobEvent(ctx, params):
    return start_event_from(ctx, replace(params, kind="job"))


def StartQueueEvent(ctx, params):
    return start_event_from(ctx, replace(params, kind="queue"))


def StartCLIEvent(ctx, params):
    return start_event_from(ctx, replace(params, kind="cli"))


def StartCronEvent(ctx, params):
    return start_event_from(ctx, replace(params, kind="cron"))


Append = append
Enrich = enrich
Set = set
Merge = merge
Delete = delete
Get = get
GetGroup = get_group
Checkpoint = checkpoint
Process = process
StartProcess = start_process
FinishProcess = finish_process
FinishProcessError = finish_process_error
FinishGroup = finish_group
FinishGroupError = finish_group_error
StartTimer = start_timer
Timer = timer
StopTimer = stop_timer
StartGroup = start_group
Stopwatch = stopwatch
Finish = finish
FinishError = finish_error
Emit = emit
EmitEvent = emit_event
CreateLoza = create_loza
Alias = alias
Flush = flush
Shutdown = shutdown
Drain = drain
Pause = pause
Resume = resume
QueueSize = queue_size
Health = health
FromRequest = from_request
Run = run
RunEvent = run_event

Debug = debug
Info = info
Notice = notice
Warn = warn
Error = error
Fatal = fatal

Event = event
Track = track
Audit = audit
Security = security
Metric = metric
Count = count
Gauge = gauge
Histogram = histogram
Breadcrumb = breadcrumb
Float = float
Json = json

Drop = drop
Cancel = cancel
Abandon = abandon
Retry = retry
Partial = partial
CloneEvent = clone_event
LinkEvent = link_event
CurrentEvent = current_event
BindEvent = bind_event
UnbindEvent = unbind_event
Wrap = wrap
RunEvent = run_event
Run = run


# ---------------------------------------------------------------------------
# Attribute helpers — canonical LOZA keys
# ---------------------------------------------------------------------------
def UserID(value: str) -> Attr:
    return String("user.id", value)


def TenantID(value: str) -> Attr:
    return String("tenant.id", value)


def WorkspaceID(value: str) -> Attr:
    return String("tenant.workspace_id", value)


def OrganizationID(value: str) -> Attr:
    return String("tenant.organization_id", value)


def SessionID(value: str) -> Attr:
    return String("session.id", value)


def RequestID(value: str) -> Attr:
    return String("request_id", value)


def TraceID(value: str) -> Attr:
    return String("trace_id", value)


def SpanID(value: str) -> Attr:
    return String("span_id", value)


def FeatureFlag(name: str, value: _Any) -> Attr:
    return Any(f"feature.{name}", value)


def FeatureFlagBool(name: str, value: bool) -> Attr:
    return Bool(f"feature.{name}", value)


def Experiment(name: str, variant: str) -> Attr:
    return String(f"experiment.{name}", variant)


def OrderID(value: str) -> Attr:
    return String("order.id", value)


def CartID(value: str) -> Attr:
    return String("cart.id", value)


def ProductID(value: str) -> Attr:
    return String("product.id", value)


def CustomerID(value: str) -> Attr:
    return String("customer.id", value)


def Plan(value: str) -> Attr:
    return String("customer.plan", value)


def Currency(value: str) -> Attr:
    return String("payment.currency", value)


def Amount(value: _Any) -> Attr:
    return Any("payment.amount", value)


def Country(value: str) -> Attr:
    return String("geo.country", value)


def Device(value: str) -> Attr:
    return String("device.name", value)


def Platform(value: str) -> Attr:
    return String("device.platform", value)


def AppVersion(value: str) -> Attr:
    return String("app.version", value)


def ErrorType(value: str) -> Attr:
    return String("error.type", value)


def ErrorCode(value: str) -> Attr:
    return String("error.code", value)


def ErrorMessage(value: str) -> Attr:
    return String("error.message", value)


def ErrorStack(value: str) -> Attr:
    return String("error.stack", value)


def Retryable(value: bool) -> Attr:
    return Bool("error.retriable", value)


# ---------------------------------------------------------------------------
# Schema, sampler, redactor factories
# ---------------------------------------------------------------------------
def OTelSchema():
    return OTelLogSchema()


def CustomSchema(fn):
    return custom_schema(fn)


def SampleAll():
    return sample_all()


def SampleNone():
    return sample_none()


def SampleRandom(rate: builtins.float):
    return sample_random(rate)


def SampleRate(rate: builtins.float):
    return sample_rate(rate)


def Redact(*keys: str):
    return redact(*keys)


def SampleErrors():
    return sample_errors()


def SampleSlowRequests(duration):
    return sample_slow_requests(duration)


def SampleStatusCodes(*codes: int):
    return sample_status_codes(*codes)


def SampleRoutes(*routes: str):
    return sample_routes(*routes)


def SampleUsers(*ids: str):
    return sample_users(*ids)


def SampleTenants(*ids: str):
    return sample_tenants(*ids)


def SampleFeatureFlag(name: str, value):
    return sample_feature_flag(name, value)


def SampleByHeader(header: str, value: str):
    return sample_by_header(header, value)


def AnySampler(*samplers):
    return any_sampler(*samplers)


def AllSampler(*samplers):
    return all_sampler(*samplers)


def NotSampler(sampler):
    return not_sampler(sampler)


def SampleRateLimited(rate: builtins.float, window: builtins.float = 1.0):
    return sample_rate_limited(rate, window)


def DefaultRedactor():
    return default_redactor()


def NoopRedactor():
    return noop_redactor()


def RedactKeys(*keys: str):
    return redact_keys(*keys)


def HashKeys(*keys: str):
    return hash_keys(*keys)


def MaskKeys(*keys: str, prefix: int = 2, suffix: int = 2):
    return mask_keys(*keys, prefix=prefix, suffix=suffix)


def DropKeys(*keys: str):
    return drop_keys(*keys)


def RedactKeyPatterns(*patterns: str):
    return redact_key_patterns(*patterns)


def RedactValuePatterns(*patterns: str):
    return redact_value_patterns(*patterns)


def RedactPatterns(*patterns: str):
    return redact_patterns(*patterns)


def ComposeRedactors(*redactors):
    return compose_redactors(*redactors)


def NewMetricsCollector(namespace: str = "loza_sdk", *, buffer_capacity: int = 0):
    return MetricsCollector(namespace=namespace, buffer_capacity=buffer_capacity)


def RenderPrometheus(metrics):
    return metrics.render_prometheus()


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------
__all__ = [
    # Versions
    "LOZA_SPEC_VERSION",
    "LOZA_INGEST_API_VERSION",
    "LOZA_EVENT_VERSION",
    # Errors
    "DuplicateEmitError",
    "EventAlreadyFinishedError",
    "EventClosedError",
    "DeliveryError",
    "EventValidationError",
    "MAX_ERROR_STACK_LENGTH",
    "SinkTimeoutUnsupportedError",
    # Core types
    "Attr",
    "EventContext",
    "Params",
    "Config",
    "AsyncConfig",
    "SecurityConfig",
    "FieldNamingConfig",
    "TimeoutAwareSink",
    # Policies
    "CanonicalWins",
    "UserWins",
    "FirstWins",
    "LastWins",
    "KeepBoth",
    "ErrorOnDuplicate",
    "ExpandDotKeys",
    "PreserveDotKeys",
    "SnakeCaseKeys",
    "CamelCaseKeys",
    # Levels
    "LevelDebug",
    "LevelInfo",
    "LevelNotice",
    "LevelWarn",
    "LevelError",
    "LevelFatal",
    "ParseLevel",
    # Lowercase facade
    "configure",
    "reset",
    "default",
    "new",
    "create_loza",
    "alias",
    "dev",
    "production",
    "test",
    "start_event",
    "start_http_event",
    "start_job_event",
    "start_queue_event",
    "start_cli_event",
    "start_cron_event",
    "start_event_from",
    "append",
    "enrich",
    "set",
    "merge",
    "delete",
    "get",
    "get_group",
    "checkpoint",
    "process",
    "start_process",
    "finish_process",
    "finish_process_error",
    "start_group",
    "finish_group",
    "timer",
    "start_timer",
    "stop_timer",
    "stopwatch",
    "finish",
    "finish_error",
    "emit",
    "emit_event",
    "flush",
    "shutdown",
    "debug",
    "info",
    "notice",
    "warn",
    "error",
    "fatal",
    "event",
    "track",
    "audit",
    "security",
    "metric",
    "count",
    "gauge",
    "histogram",
    "breadcrumb",
    "float",
    "json",
    "list",
    "map",
    "enum",
    "id",
    "hash",
    "drop",
    "cancel",
    "abandon",
    "retry",
    "partial",
    "clone_event",
    "link_event",
    "current_event",
    "bind_event",
    "unbind_event",
    "wrap",
    "run_event",
    "run",
    "from_request",
    # Uppercase aliases
    "Configure",
    "Default",
    "New",
    "Dev",
    "Production",
    "Test",
    "TryNew",
    "NewClient",
    "CreateLoza",
    "Alias",
    "StartEvent",
    "StartHTTPEvent",
    "StartJobEvent",
    "StartQueueEvent",
    "StartCLIEvent",
    "StartCronEvent",
    "Append",
    "Enrich",
    "Set",
    "Merge",
    "Delete",
    "Get",
    "GetGroup",
    "Process",
    "StartProcess",
    "FinishProcess",
    "FinishProcessError",
    "FinishGroup",
    "FinishGroupError",
    "Timer",
    "StartTimer",
    "StopTimer",
    "StartGroup",
    "Stopwatch",
    "Checkpoint",
    "Finish",
    "FinishError",
    "Emit",
    "EmitEvent",
    "Flush",
    "Shutdown",
    "Debug",
    "Info",
    "Notice",
    "Warn",
    "Error",
    "Fatal",
    "Event",
    "Track",
    "Audit",
    "Security",
    "Metric",
    "Count",
    "Gauge",
    "Histogram",
    "Breadcrumb",
    "Float",
    "Json",
    "Drop",
    "Cancel",
    "Abandon",
    "Retry",
    "Partial",
    "CloneEvent",
    "LinkEvent",
    "CurrentEvent",
    "BindEvent",
    "UnbindEvent",
    "Wrap",
    "RunEvent",
    "Run",
    "FromRequest",
    "SanitizeEvent",
    "TestKit",
    "ResetForTest",
    # Attr constructors
    "String",
    "Int",
    "Int64",
    "Uint64",
    "Float64",
    "Bool",
    "Time",
    "Duration",
    "Any",
    "Null",
    "Group",
    "SensitiveString",
    "HashString",
    "MarkSensitive",
    # Canonical helpers
    "UserID",
    "TenantID",
    "WorkspaceID",
    "OrganizationID",
    "SessionID",
    "RequestID",
    "TraceID",
    "SpanID",
    "FeatureFlag",
    "FeatureFlagBool",
    "Experiment",
    "OrderID",
    "CartID",
    "ProductID",
    "CustomerID",
    "Plan",
    "Currency",
    "Amount",
    "Country",
    "Device",
    "Platform",
    "AppVersion",
    "ErrorType",
    "ErrorCode",
    "ErrorMessage",
    "ErrorStack",
    "Retryable",
    # Domain helpers
    "payment_id",
    "subscription_id",
    "invoice_id",
    "job_id",
    "message_id",
    "correlation_id",
    "commit_sha",
    "release",
    "PaymentID",
    "SubscriptionID",
    "InvoiceID",
    "JobID",
    "MessageID",
    "CorrelationID",
    "CommitSHA",
    "Release",
    "money",
    "percent",
    "bytes_attr",
    "http_status",
    "status_code",
    "error_code",
    "deployment_id",
    "http_route",
    "http_method",
    "http_path",
    "http_user_agent",
    "http_referer",
    "bucket",
    "tags",
    "masked",
    "url",
    "email_hash",
    "ip_hash",
    "region",
    "Money",
    "Percent",
    "Bytes",
    "HTTPStatus",
    "StatusCode",
    "ErrorCode",
    "DeploymentID",
    "HTTPRoute",
    "HTTPMethod",
    "HTTPPath",
    "HTTPUserAgent",
    "HTTPReferer",
    "Bucket",
    "Tags",
    "Masked",
    "URL",
    "EmailHash",
    "IPHash",
    "Region",
    # Domain packs
    "checkout_cart_item_count",
    "checkout_cart_total",
    "checkout_payment_method",
    "checkout_status",
    "payment_provider",
    "payment_method",
    "payment_intent_id",
    "payment_failure_code",
    "payment_retry_attempt",
    "billing_plan",
    "billing_subscription_id",
    "billing_invoice_id",
    "billing_amount",
    "billing_interval",
    "agent_name",
    "agent_provider",
    "agent_model",
    "agent_run_type",
    "agent_tool_name",
    "agent_tool_outcome",
    "agent_input_tokens",
    "agent_output_tokens",
    "agent_cost",
    "rag_index",
    "rag_embedding_model",
    "rag_chunks_retrieved",
    "rag_top_score",
    "rag_query_hash",
    "rag_citation_count",
    "rag_retrieval_latency",
    "CheckoutCartItemCount",
    "CheckoutCartTotal",
    "CheckoutPaymentMethod",
    "CheckoutStatus",
    "PaymentProvider",
    "PaymentMethod",
    "PaymentIntentID",
    "PaymentFailureCode",
    "PaymentRetryAttempt",
    "BillingPlan",
    "BillingSubscriptionID",
    "BillingInvoiceID",
    "BillingAmount",
    "BillingInterval",
    "AgentName",
    "AgentProvider",
    "AgentModel",
    "AgentRunType",
    "AgentToolName",
    "AgentToolOutcome",
    "AgentInputTokens",
    "AgentOutputTokens",
    "AgentCost",
    "RAGIndex",
    "RAGEmbeddingModel",
    "RAGChunksRetrieved",
    "RAGTopScore",
    "RAGQueryHash",
    "RAGCitationCount",
    "RAGRetrievalLatency",
    # Schema
    "Schema",
    "SchemaFunc",
    "EventView",
    "DefaultSchema",
    "FlatSchema",
    "NestedSchema",
    "ECSchema",
    "OTelLogSchema",
    "OTelSchema",
    "DatadogSchema",
    "CustomSchema",
    # Sampler
    "SampleAll",
    "SampleNone",
    "SampleRandom",
    "SampleErrors",
    "SampleSlowRequests",
    "SampleStatusCodes",
    "SampleRoutes",
    "SampleUsers",
    "SampleTenants",
    "SampleFeatureFlag",
    "SampleByHeader",
    "SampleRateLimited",
    "AnySampler",
    "AllSampler",
    "NotSampler",
    "sample_rate_limited",
    "SampleRate",
    "SampleByEvent",
    "SampleByOutcome",
    "ShouldSample",
    "AllowFields",
    "BlockFields",
    "sample_rate",
    "sample_by_event",
    "sample_by_outcome",
    "should_sample",
    "allow_fields",
    "block_fields",
    # Redactor
    "DefaultRedactor",
    "NoopRedactor",
    "noop_redactor",
    "Redact",
    "RedactKeys",
    "RedactKeyPatterns",
    "RedactValuePatterns",
    "redact_key_patterns",
    "redact_value_patterns",
    "RedactPatterns",
    "HashKeys",
    "MaskKeys",
    "DropKeys",
    "ComposeRedactors",
    # Metrics
    "MetricsCollector",
    "MetricsSnapshot",
    "NewMetricsCollector",
    "RenderPrometheus",
    # Sinks
    "StdoutSink",
    "StderrSink",
    "FileSink",
    "RotatingFileSink",
    "MemorySink",
    "NoopSink",
    "CollectorSink",
    "HTTPBatchSink",
    "MultiSink",
    "multi_sink",
    "MultiSinkFactory",
    "otlp_sink",
    "OTLPSink",
    "drain",
    "Drain",
    "pause",
    "Pause",
    "resume",
    "Resume",
    "queue_size",
    "QueueSize",
    "health",
    "Health",
    "kafka_sink",
    "KafkaSink",
    # Config options
    "WithService",
    "WithVersion",
    "WithEnvironment",
    "WithSink",
    "WithSampler",
    "WithRedactor",
    "WithMetrics",
    "WithSchema",
    "WithEventSchema",
    "WithAsync",
    "WithCollectorEndpoint",
    "WithDuplicatePolicy",
    "WithStatsHandler",
    "WithDeploymentID",
    "WithIncludeHost",
    "WithPanicRecovery",
    "WithExitOnFatal",
    "WithRelease",
    "WithNamespace",
    "WithApiKey",
    "WithOtelBridge",
    "WithRetry",
    "WithTimeout",
    "WithQueueSize",
    "WithFlushInterval",
    "WithBatchSize",
    "WithLogger",
    "with_service",
    "with_version",
    "with_environment",
    "with_sink",
    "with_sampler",
    "with_redactor",
    "with_metrics",
    "with_schema",
    "with_event_schema",
    "with_async",
    "with_collector_endpoint",
    "with_duplicate_policy",
    "with_stats_handler",
    "with_deployment_id",
    "with_include_host",
    "with_panic_recovery",
    "with_exit_on_fatal",
    "with_release",
    "with_namespace",
    "with_api_key",
    "with_otel_bridge",
    "with_retry",
    "with_timeout",
    "with_queue_size",
    "with_flush_interval",
    "with_batch_size",
    "with_logger",
    "Disabled",
    "disabled",
    "FromEnv",
    "from_env",
    # Timing
    "ProcessHandle",
    "TimerHandle",
    "GroupHandle",
    "StopwatchHandle",
    "with_process",
    "with_group",
    "with_timer",
    "finish_group_error",
    "measure",
    "step",
    "phase",
    "span",
    # Context helpers
    "FromContext",
    "HasEvent",
    "EventID",
    "RequestIDFromContext",
    "TraceIDFromContext",
    "SpanIDFromContext",
    # Sanitize
    "sanitize_event",
    # Testkit
    "TestLogger",
    "Capture",
    "AssertEvent",
    "AssertRedacted",
    "AssertHasCheckpoint",
    "DecodeEvents",
    "CapturingLogger",
    "testkit",
    "events",
    "last_event",
    "clear_events",
    "expect_event",
    "expect_attr",
    "snapshot_event",
    "golden_test",
    "conformance_suite",
    "mock_sink",
    "fake_clock",
    "set_clock",
    "set_id_generator",
    "reset_for_test",
    # Collector
    "CollectorClient",
    "QueryResult",
    "QueryValue",
    "LQLCompilationError",
    "query_lql",
    "query_sql",
    # Cortex
    "CortexClient",
    "IncidentContext",
    "GraphView",
    "Remediation",
    "RemediationFeedback",
]
