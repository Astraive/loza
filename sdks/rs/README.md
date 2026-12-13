# LOZA-RS

**Status**: STABLE (v0.4.1) - Production-ready, full feature conformance

`loza-rs` is a collector-first Rust SDK for wide events. It builds one structured event per operation (request, job, queue message, CLI run, cron run), then emits to your log/analytics backend.

## Credential transport security

API keys (`with_api_key` / `LOZA_API_KEY`) and Basic credentials require HTTPS
whenever the collector host is not loopback (`localhost`, `127.0.0.1`, `::1`).
Plaintext HTTP is only accepted for local development (`insecure` on loopback),
including DSNs with `tls=false`. A remote plaintext endpoint configured with a
credential is rejected before any request is sent.

## Quick Start

```rust,no_run
fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Configure the default logger
    loza::configure(
        loza::Config::production("checkout")
            .with_collector_endpoint("http://127.0.0.1:9308"),
    )?;

    // Lifecycle
    let mut ctx = loza::start_event(None, loza::Params::new("checkout.request").with_kind("http"));
    loza::enrich(&mut ctx, [loza::UserID("u_123")]);
    loza::enrich(&mut ctx, [loza::String("payment.provider", "stripe")]);
    loza::finish(&mut ctx);
    loza::emit(&mut ctx)?;
    loza::shutdown();
    Ok(())
}
```

## Core Lifecycle API

The main flow: `start_event` -> `enrich` -> `checkpoint` -> `finish`/`finish_error` -> `emit`

```rust,no_run
use loza::{EventContext, Params};

// Start an event
let mut ctx: EventContext = loza::start_event(
    None,
    Params::new("checkout.request")
        .with_kind("http")
        .with_route("/checkout"),
);

// Typed starters
let mut ctx = loza::start_http_event("POST", "/checkout");
let mut ctx = loza::start_job_event("job.send_email");
let mut ctx = loza::start_queue_event("queue.process");
let mut ctx = loza::start_cli_event("cli.run");
let mut ctx = loza::start_cron_event("cron.tick");

// Enrich (add attributes)
loza::enrich(&mut ctx, [loza::String("user.id", "u_123")]);
loza::enrich(&mut ctx, [loza::Int("cart.items", 3)]);

// Set (override)
loza::set(&mut ctx, "status", "processing");

// Merge a map of attributes
let mut payment = serde_json::Map::new();
payment.insert("payment.provider".into(), serde_json::json!("stripe"));
loza::merge(&mut ctx, payment);

// Delete
loza::delete(&mut ctx, "temp_field");

// Get
let val = loza::get(&ctx, "user.id");
let group = loza::get_group(&ctx, "payment");

// Checkpoint
loza::checkpoint(&mut ctx, "payment_started");
loza::checkpoint(&mut ctx, "payment_finished");

// Finish
loza::finish(&mut ctx);

// Finish with error
loza::finish_error(&mut ctx, "payment failed");

// Emit
loza::emit(&mut ctx).unwrap();

// Flush
loza::flush();

// Shutdown
loza::shutdown();
```

## Attribute Constructors

```rust
use loza::{
    Any, Bool, Duration, Float64, Group, Int, Int64, Null, String, Time, Uint64,
};
# let mut ctx = loza::start_event(None, loza::Params::new("checkout.request"));

loza::enrich(
    &mut ctx,
    [
        String("user.id", "u_123"),
        Int("cart.items", 3),
        Int64("big_number", 9999999999),
        Float64("price", 49.99),
        Bool("premium", true),
        Duration("timeout", std::time::Duration::from_secs(30)),
        Any("metadata", serde_json::json!({"key": "value"})),
        Null("optional_field"),
    ],
);

// Groups (nested objects)
loza::enrich(
    &mut ctx,
    [Group(
        "user",
        vec![
            String("id", "u_123"),
            String("email", "user@example.com"),
        ],
    )],
);
```

## Canonical Helpers

```rust
use loza::{
    Experiment, FeatureFlag, FeatureFlagBool, OrganizationID, RequestID, SessionID,
    SpanID, TenantID, TraceID, UserID, WorkspaceID,
};
# let mut ctx = loza::start_event(None, loza::Params::new("checkout.request"));

loza::enrich(
    &mut ctx,
    [
        UserID("u_123"),
        TenantID("t_456"),
        WorkspaceID("w_789"),
        OrganizationID("org_abc"),
        SessionID("sess_xyz"),
        RequestID("req_123"),
        TraceID("trace_abc"),
        SpanID("span_def"),
        FeatureFlag("checkout_v2", "enabled"),
        FeatureFlagBool("new_ui", true),
        Experiment("pricing_test", "variant_b"),
    ],
);
```

## Business/Domain Helpers

```rust
use loza::{
    Amount, AppVersion, CartID, Country, Currency, CustomerID, Device, OrderID,
    Plan, Platform, ProductID,
};
# let mut ctx = loza::start_event(None, loza::Params::new("checkout.request"));

loza::enrich(
    &mut ctx,
    [
        OrderID("ord_123"),
        CartID("cart_456"),
        ProductID("prod_789"),
        CustomerID("cust_abc"),
        Plan("pro"),
        Currency("INR"),
        Amount(4999.0),
        Country("IN"),
        Device("mobile"),
        Platform("ios"),
        AppVersion("2.1.0"),
    ],
);
```

## Error Helpers

```rust
use loza::{ErrorCode, ErrorMessage, ErrorStack, ErrorType, Retryable};
# let mut ctx = loza::start_event(None, loza::Params::new("checkout.request"));
# fn process() -> Result<(), &'static str> { Ok(()) }

match process() {
    Ok(_) => loza::finish(&mut ctx),
    Err(e) => {
        loza::finish_error(&mut ctx, &e.to_string());
        loza::enrich(
            &mut ctx,
            [
                ErrorType("ValidationError"),
                ErrorCode("INVALID_INPUT"),
                Retryable(false),
            ],
        );
    }
}
```

## Immediate Logs

One-shot events without requiring `start_event`:

```rust,no_run
loza::info("worker started");
loza::error("payment failed");
```

## Logger Instances

```rust,no_run
# fn main() -> Result<(), Box<dyn std::error::Error>> {
// Default API -- configure once, use everywhere
loza::configure(
    loza::Config::production("checkout")
        .with_collector_endpoint("http://127.0.0.1:9308"),
)?;
loza::info("server started");

// Custom instance
let logger = loza::create_loza(
    loza::Config::dev("checkout-api")
        .with_collector_endpoint("http://127.0.0.1:9308"),
);
logger.info("custom instance ready")?;

// Alias -- same config, loza.alias metadata
let audit = loza::alias("audit-service");
audit.info("audit trail started")?;

// Logger presets (return a configured Logger)
let dev_logger = loza::Dev("checkout");         // pretty JSON, stdout, sync, debug level
let prod_logger = loza::Production("checkout"); // compact JSON, stdout, async, info level
let test_logger = loza::Test("checkout");       // sync, no sinks, debug level

// Config presets (return a Config for further customization)
let dev_cfg = loza::Config::dev("checkout");
let prod_cfg = loza::Config::production("checkout");
let test_cfg = loza::Config::test("checkout");

// Get default
let logger = loza::default();

// Instance methods
let mut ctx = logger.start_event(loza::Params::new("checkout.request"));
logger.finish(&mut ctx, "success").unwrap();
logger.emit(&ctx).unwrap();
logger.flush().unwrap();
logger.shutdown().unwrap();
# Ok(())
# }
```

## Config API

```rust
use loza::{
    Config, Dev, Production, Test,
    WithAsync, WithDuplicatePolicy, WithEnvironment, WithRedactor, WithSampler,
    WithSchema, WithService, WithSink, WithVersion,
};

let cfg = Config::production("checkout")
    .with_version("0.0.2")
    .with_environment("prod")
    .with_sink(loza::StdoutSink())
    .with_sampler(loza::SampleErrors())
    .with_redactor(loza::DefaultRedactor())
    .with_async(true);
```

## Levels

```rust
use loza::{LevelDebug, LevelInfo, LevelWarn, LevelError, LevelFatal};
```

## Sinks

```rust
use loza::{Config, FileSink, HttpBatchSink, MemorySink, NoopSink, StderrSink, StdoutSink};

let cfg = Config::production("checkout").with_sink(StdoutSink());
let cfg = Config::production("checkout").with_sink(FileSink("/var/log/app.log"));
let cfg = Config::production("checkout").with_sink(HttpBatchSink("http://collector:9308/events"));
```

## Sampling

```rust
use loza::{
    AllSampler, AnySampler, Config, NotSampler, SampleAll, SampleErrors,
    SampleFeatureFlag, SampleNone, SampleRandom, SampleRoutes, SampleSlowRequests,
    SampleStatusCodes, SampleTenants, SampleUsers,
};

let cfg = Config::production("checkout").with_sampler(SampleAll());
let cfg = Config::production("checkout").with_sampler(SampleRandom(0.01));
let cfg = Config::production("checkout").with_sampler(SampleErrors());

// Combinators
let cfg = Config::production("checkout").with_sampler(
    AnySampler(&[SampleErrors(), SampleRandom(0.01)]),
);
```

## Redaction

```rust
use loza::{
    ComposeRedactors, Config, DefaultRedactor, DropKeys, HashKeys, HashString,
    MarkSensitive, RedactKeys, SensitiveString,
};
# let mut ctx = loza::start_event(None, loza::Params::new("checkout.request"));
# let email = "user@example.com";
# let ssn = "123-45-6789";

let cfg = Config::production("checkout").with_redactor(DefaultRedactor());
let cfg = Config::production("checkout").with_redactor(RedactKeys(&["password", "token"]));
let cfg = Config::production("checkout").with_redactor(HashKeys(&["user.email"]));

// Compose
let cfg = Config::production("checkout").with_redactor(
    ComposeRedactors(&[DefaultRedactor(), RedactKeys(&["password"])]),
);

// Mark fields
loza::enrich(&mut ctx, [SensitiveString("user.email", email)]);
loza::enrich(&mut ctx, [HashString("user.ssn", ssn)]);
```

## Schema

```rust
use loza::{Config, SchemaConfig};

let cfg = Config::production("checkout").with_schema(SchemaConfig::Default);
let cfg = Config::production("checkout").with_schema(SchemaConfig::Flat);
let cfg = Config::production("checkout").with_schema(SchemaConfig::OTel);
```

## Duplicate Policy

```rust
use loza::{CanonicalWins, Config, ErrorOnDuplicate, FirstWins, KeepBoth, LastWins, UserWins};

let cfg = Config::production("checkout").with_duplicate_policy(CanonicalWins);
let cfg = Config::production("checkout").with_duplicate_policy(LastWins);
```

## Context Helpers

```rust
use loza::{EventID, FromContext, HasEvent, RequestIDFromContext, TraceIDFromContext};
# let ctx = loza::start_event(None, loza::Params::new("checkout.request"));

let ev = loza::from_context(&ctx);
let has = loza::has_event(&ctx);
let eid = loza::event_id(&ctx);
let rid = loza::request_id_from_context(&ctx);
```

## Feature Flags

```rust
use loza::{Experiment, FeatureFlag, FeatureFlagBool};
# let mut ctx = loza::start_event(None, loza::Params::new("checkout.request"));

loza::enrich(&mut ctx, [FeatureFlag("checkout_v2", "enabled")]);
loza::enrich(&mut ctx, [FeatureFlagBool("new_ui", true)]);
loza::enrich(&mut ctx, [Experiment("pricing_test", "variant_b")]);
```

## Middleware

### Tower / Axum (feature-gated)

```toml
[dependencies]
loza = { version = "0.4.1", features = ["axum"] }
```

```rust
# #[cfg(feature = "axum")]
# {
use loza::middleware::axum::{loza_middleware, LozaLayer};
# let logger = loza::Test("checkout");

let layer = LozaLayer::new(logger, "checkout");
# }
```

### Actix-web (feature-gated)

```toml
[dependencies]
loza = { version = "0.4.1", features = ["actix"] }
```

```rust
# #[cfg(feature = "actix")]
# {
use actix_web::App;
use loza::middleware::actix::LozaMiddleware;
# let logger = loza::Test("checkout");

let _app = App::new()
    .wrap(LozaMiddleware::new(logger, "checkout"));
# }
```

### Tower (built-in)

```rust
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use loza::middleware::tower::{capture_request, LozaLayer, MiddlewareConfig};
# let logger = loza::Test("checkout");

let result = capture_request(&logger, "GET", "/health", 200)?;
# Ok(())
# }
```

## Testing

```rust
use loza::Params;
use loza::testkit::{
    assert_contains, assert_event, assert_has_checkpoint, assert_redacted, capture, test_logger,
};

// Test logger
let logger = test_logger("test");

// Capture events
let events = capture(|logger| {
    let mut ctx = logger.start_event(Params::new("test"));
    logger.enrich(&mut ctx, "password", "secret");
    logger.checkpoint(&mut ctx, "payment_started");
    logger.finish(&mut ctx, "success").unwrap();
    logger.emit(&ctx).unwrap();
});

// Assert
assert_contains(&events[0], "test");
assert_event(&events[0], "outcome", "success");
assert_redacted(&events[0], "attrs.password");
assert_has_checkpoint(&events[0], "payment_started");
```

## Cross-Language Parity

The same event lifecycle is available in every LOZA SDK:

| Operation | Rust | Go | Python | JavaScript |
|---|---|---|---|---|
| Configure | `loza::configure(config)` | `loza.Configure(config)` | `loza.configure(config)` | `loza.configure(config)` |
| Start event | `loza::start_event(None, params)` | `loza.StartEvent(ctx, params)` | `loza.start_event(params)` | `loza.startEvent(params)` |
| Enrich | `loza::enrich(&mut ctx, attrs)` | `loza.Enrich(ctx, attrs...)` | `loza.enrich(ctx, attrs...)` | `loza.enrich(ctx, attrs...)` |
| Checkpoint | `loza::checkpoint(&mut ctx, name)` | `loza.Checkpoint(ctx, name)` | `loza.checkpoint(ctx, name)` | `loza.checkpoint(ctx, name)` |
| Finish | `loza::finish(&mut ctx)` | `loza.Finish(ctx, outcome)` | `loza.finish(ctx, outcome)` | `loza.finish(ctx, outcome)` |
| Emit | `loza::emit(&mut ctx)` | `loza.Emit(ctx)` | `loza.emit(ctx)` | `await loza.emit(ctx)` |
| Info (immediate) | `loza::info("msg")` | `loza.Info("msg")` | `loza.info("msg")` | `await loza.info("msg")` |
| Custom instance | `loza::create_loza(config)` | `loza.New(config)` | `loza.create_loza(config)` | `createLoza(config)` |
| Alias | `loza::alias("name")` | `loza.Alias("name")` | `loza.alias("name")` | `loza.alias("name")` |

## Documentation

- [Instrumentation Guide](docs/business-instrumentation.md) -- instrumenting checkout, payments, auth, jobs, queues, cron
- [docs/SDK.md](docs/SDK.md)
- [docs/getting-started.md](docs/getting-started.md)

## Run Tests

```bash
cargo test
python ../../spec/conformance/runner.py --sdk rust --group all
```

## Scope

This crate emits events to the collector. Heavy delivery and storage remain collector-owned:

- Kafka
- OTLP fanout
- ClickHouse/Postgres/DuckDB ownership
- S3/GCS archival
