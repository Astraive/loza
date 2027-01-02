# Instrumentation Guide - loza

> A comprehensive, production-ready guide to instrumenting business workflows with the LOZA JS/TS SDK.

---

## Table of Contents

1. [Introduction](#1-introduction)
2. [Quick Start — Full Checkout Example](#2-quick-start--full-checkout-example)
3. [Core Lifecycle](#3-core-lifecycle)
4. [Timing Primitives](#4-timing-primitives)
5. [Attribute Constructors](#5-attribute-constructors)
6. [Canonical Helpers](#6-canonical-helpers)
7. [Business Helpers](#7-business-helpers)
8. [Error Handling](#8-error-handling)
9. [Middleware Integration](#9-middleware-integration)
10. [Configuration & Sinks](#10-configuration--sinks)
11. [Sampling & Redaction](#11-sampling--redaction)
12. [Testing](#12-testing)
13. [Real-World Examples](#13-real-world-examples)

---

## 1. Introduction

**loza** is the JavaScript/TypeScript SDK for the LOZA observability platform. It provides structured event lifecycle management, timing primitives, rich attribute typing, automatic redaction, and production-grade delivery — all designed for business-critical instrumentation.

### Why Structured Events?

Traditional logging emits flat text. LOZA emits **structured events** with:

- **Lifecycle tracking** — every event has a start, enrichment phase, checkpoint trail, and finish
- **Typed attributes** — not just strings; integers, floats, booleans, durations, groups
- **Timing primitives** — processes, timers, groups, and stopwatches with automatic duration tracking
- **Semantic helpers** — `userId`, `orderId`, `currency`, `amount` instead of raw key-value pairs
- **Production safety** — redaction, sampling, schema control, and async delivery out of the box

### Naming Convention

loza exports **camelCase** as the primary API and **PascalCase** aliases for every function:

```typescript
// These are identical — use whichever style you prefer
import { startEvent, userId, string } from "@astraive/loza";
import { StartEvent, UserID, String } from "@astraive/loza";
```

### Event Anatomy

```mermaid
graph LR
    A[startEvent] --> B[enrich / append]
    B --> C[checkpoint]
    C --> D[process / timer / group]
    D --> E[finish / finishError]
    E --> F[emit]
    F --> G[sink: HTTP / file / stdout]
```

Every event flows through this pipeline. You can add attributes at any point before `finish`, record checkpoints as breadcrumbs, and track timing with process handles.

---

## 2. Quick Start — Full Checkout Example

This example instruments a complete e-commerce checkout flow:

```typescript
import {
  configure,
  production,
  httpBatchSink,
  defaultRedactor,
  startEvent,
  append,
  checkpoint,
  process as startStep,
  finish,
  emit,
  userId,
  tenantId,
  sessionId,
  orderId,
  cartId,
  currency,
  amount,
  country,
  platform,
  int,
  float64,
  string,
} from "@astraive/loza";

interface CheckoutRequest {
  userId: string;
  tenantId: string;
  sessionId: string;
  orderId: string;
  cartId: string;
  currency: string;
  totalAmount: number;
  country: string;
  platform: string;
  paymentMethod: string;
  shippingAddress: string;
}

interface CheckoutResult {
  orderId: string;
  status: string;
}

// --- One-time setup ---
configure(
  production("checkout-service")
    .withVersion("1.2.0")
    .withSink(httpBatchSink({
      endpoint: "https://collector.example.com/events",
      apiKey: process.env.LOZA_API_KEY,
    }))
    .withRedactor(defaultRedactor())
);

// --- Instrument a checkout ---
async function handleCheckout(
  req: CheckoutRequest,
  deps: {
    validateCart: (cartId: string) => Promise<{ items: unknown[] }>;
    chargePayment: (cart: { items: unknown[] }, method: string) => Promise<{ provider: string }>;
    fulfillOrder: (cart: { items: unknown[] }, address: string) => Promise<void>;
  },
): Promise<CheckoutResult> {
  const ctx = startEvent({
    event: "checkout.request",
    kind: "http",
    method: "POST",
    path: "/api/checkout",
    route: "/api/checkout",
  });

  // Attach identity
  append(ctx,
    userId(req.userId),
    tenantId(req.tenantId),
    sessionId(req.sessionId),
  );

  // Attach business context
  append(ctx,
    orderId(req.orderId),
    cartId(req.cartId),
    currency(req.currency),
    amount(req.totalAmount),
    country(req.country),
    platform(req.platform),
  );

  // Step 1: Validate cart
  checkpoint(ctx, "cart.validated");
  const cart = await deps.validateCart(req.cartId);
  append(ctx, int("cart.item_count", cart.items.length));

  // Step 2: Process payment (timed)
  const payment = startStep(ctx, "payment.charge");
  try {
    const result = await deps.chargePayment(cart, req.paymentMethod);
    payment.finish(int("payment.status_code", 200));
    append(ctx, string("payment.provider", result.provider));
  } catch (err) {
    payment.finishError(err);
    throw err;
  }

  // Step 3: Fulfill order
  checkpoint(ctx, "order.fulfilling");
  await deps.fulfillOrder(cart, req.shippingAddress);

  // Done
  finish(ctx, "success",
    int("order.item_count", cart.items.length),
    float64("order.total", req.totalAmount),
  );
  await emit(ctx);

  return { orderId: req.orderId, status: "confirmed" };
}
```

**What the collector receives:**

```json
{
  "schema_version": "v1",
  "event_id": "01923a...",
  "event": "checkout.request",
  "kind": "http",
  "level": "info",
  "outcome": "success",
  "service": "checkout-service",
  "duration_ms": 847,
  "user": { "id": "u_abc123" },
  "tenant": { "id": "t_xyz" },
  "attrs": {
    "order.id": "ord_789",
    "cart.id": "cart_456",
    "payment.currency": "USD",
    "payment.amount": 149.99,
    "geo.country": "US",
    "device.platform": "ios",
    "cart.item_count": 3,
    "payment.provider": "stripe",
    "payment.status_code": 200,
    "order.total": 149.99
  },
  "checkpoints": [
    { "name": "cart.validated", "at_ms": 12 },
    { "name": "order.fulfilling", "at_ms": 534 }
  ],
  "processes": [
    { "step": 1, "name": "payment.charge", "started_at_ms": 13, "ended_at_ms": 533, "duration_ms": 520 }
  ]
}
```

---

## 3. Core Lifecycle

### 3.1 Starting Events

Every event begins with a `start*` call. Each returns an `Event` context you pass to every subsequent API.

| Function | Kind | Use Case |
|---|---|---|
| `startEvent(params)` | `"event"` | Generic business events |
| `startHttpEvent(params)` | `"http"` | HTTP request/response cycles |
| `startJobEvent(params)` | `"job"` | Background jobs (BullMQ, Agenda) |
| `startQueueEvent(params)` | `"queue"` | Queue consumer processing |
| `startCliEvent(params)` | `"cli"` | CLI command execution |
| `startCronEvent(params)` | `"cron"` | Scheduled/cron tasks |

```typescript
import {
  startEvent,
  startHttpEvent,
  startJobEvent,
  startQueueEvent,
  startCliEvent,
  startCronEvent,
} from "@astraive/loza";

// Generic event
const ctx = startEvent({ event: "user.signup" });

// HTTP event — automatically sets kind="http"
const httpCtx = startHttpEvent({
  event: "GET /api/users",
  method: "GET",
  path: "/api/users",
  route: "/api/users",
  statusCode: 200,
});

// Job event
const jobCtx = startJobEvent({ event: "email.send_welcome", name: "send-welcome-email" });

// Queue event
const queueCtx = startQueueEvent({ event: "order.process", name: "order-queue" });

// CLI event
const cliCtx = startCliEvent({ event: "db.migrate", name: "migrate" });

// Cron event
const cronCtx = startCronEvent({ event: "report.daily", name: "daily-report" });
```

**Params object fields:**

| Field | Type | Description |
|---|---|---|
| `event` | `string` | Event name (dot-separated, e.g. `checkout.request`) |
| `name` | `string` | Alias for `event` |
| `kind` | `string` | Event kind: `event`, `http`, `job`, `queue`, `cli`, `cron` |
| `message` | `string` | Human-readable message |
| `level` | `string` | `debug`, `info`, `warn`, `error`, `fatal` |
| `method` | `string` | HTTP method |
| `path` | `string` | HTTP path |
| `route` | `string` | HTTP route pattern |
| `statusCode` | `number` | HTTP status code |
| `userId` | `string` | Shorthand for `user.id` attr |
| `tenantId` | `string` | Shorthand for `tenant.id` attr |
| `sessionId` | `string` | Shorthand for `session.id` attr |
| `custom` | `Attr[]` | Additional attributes |

### 3.2 Enriching Events

Add attributes to an event at any point before `finish`:

```typescript
import {
  startEvent,
  append,
  enrich,
  set,
  merge,
  del,
  get,
  getGroup,
  string,
  int,
} from "@astraive/loza";

const ctx = startEvent({ event: "checkout.request" });

// append / enrich — add typed attributes (identical behavior)
append(ctx, string("payment.method", "card"));
enrich(ctx, int("cart.item_count", 5));

// set — set a single key (raw value, no type wrapper)
set(ctx, "custom.note", "rush delivery");

// merge — bulk-set from a plain object
merge(ctx, {
  "shipping.carrier": "fedex",
  "shipping.tracking": "1Z999...",
});

// del — remove a key
del(ctx, "temp.scratch");

// get — read a value back
const amount = get(ctx, "payment.amount");

// getGroup — read all attrs with a prefix, prefix stripped
const userInfo = getGroup(ctx, "user");
// { id: "u_123", plan: "pro", ... }
```

> **Note:** `append` and `enrich` are aliases. Use `append` as the v1-preferred name.

### 3.3 Checkpoints

Checkpoints are lightweight breadcrumbs that record "this point was reached" with a timestamp offset:

```typescript
import { startEvent, checkpoint } from "@astraive/loza";

const ctx = startEvent({ event: "order.process" });

checkpoint(ctx, "validation.passed");
checkpoint(ctx, "payment.charged", { provider: "stripe" });
checkpoint(ctx, "email.sent", { template: "order_confirmation" });
```

Checkpoints appear in the emitted event as:

```json
"checkpoints": [
  { "name": "validation.passed", "at_ms": 5 },
  { "name": "payment.charged", "at_ms": 312, "attrs": { "provider": "stripe" } },
  { "name": "email.sent", "at_ms": 890, "attrs": { "template": "order_confirmation" } }
]
```

### 3.4 Finishing Events

```typescript
import { startEvent, finish, finishError, int } from "@astraive/loza";

// Success
const ctx = startEvent({ event: "order.process" });
finish(ctx, "success");

// Custom outcome
const partialCtx = startEvent({ event: "order.ship" });
finish(partialCtx, "partial", int("items.shipped", 3));

// Error (see Section 8 for details)
const errorCtx = startEvent({ event: "payment.charge" });
finishError(errorCtx, new Error("payment declined"));
```

### 3.5 Emitting & Flushing

```typescript
import { startEvent, finish, emit, flush, shutdown } from "@astraive/loza";

const ctx = startEvent({ event: "order.process" });
finish(ctx, "success");

// Emit — encodes, applies redactor, delivers to sink
const json = await emit(ctx);

// Flush — force-deliver any buffered events in the sink
await flush();

// Shutdown — flush + close sink
await shutdown();
```

### 3.6 runEvent — One-Shot Pattern

For simple events that don't need fine-grained control:

```typescript
import { runEvent, append, string } from "@astraive/loza";

async function warmCache() {
  // populate cache entries
}

await runEvent(
  { event: "cache.warm" },
  async (ctx) => {
    append(ctx, string("cache.region", "us-east-1"));
    await warmCache();
    // finish is called automatically with "success"
  },
  [string("cache.strategy", "lru")], // optional finish attrs
);
```

### 3.7 Immediate Log Helpers

For fire-and-forget log lines (no lifecycle, auto-finished):

```typescript
import { loza, int, float64, string } from "@astraive/loza";

await loza.info("Server started", int("port", 3000));
await loza.warn("High memory usage", float64("memory.mb", 1024));
await loza.error("Database connection failed", string("db.host", "primary"));
await loza.fatal("Out of memory");
await loza.debug("Cache miss", string("key", "user:123"));
```

### 3.8 Event State Machine

```mermaid
stateDiagram-v2
    [*] --> created : startEvent
    created --> active : enrich/append/set
    active --> active : enrich/append/checkpoint
    active --> finished : finish/finishError
    finished --> emitting : emit()
    emitting --> emitted : delivery success
    emitting --> delivery_failed : delivery error
    emitting --> failed_validation : schema reject
```

---

## 4. Timing Primitives

loza provides four timing primitives, each suited to a different pattern.

### 4.1 Comparison Table

| Primitive | Returns | Tracks | Use Case |
|---|---|---|---|
| `process(ctx, name)` | `ProcessHandle` | Sequential steps with ordering | Multi-step pipelines |
| `startTimer(ctx, name)` | `TimerHandle` | Single elapsed duration | One-off measurements |
| `startGroup(ctx, name)` | `GroupHandle` | Named phase with start/end | Logical groupings |
| `stopwatch()` | `StopwatchHandle` | Standalone elapsed time | No event reference needed |

### 4.2 ProcessHandle

Processes are **ordered steps** in a pipeline. Each gets an auto-incremented step number.

```typescript
import { startEvent, process as startStep, int } from "@astraive/loza";

const ctx = startEvent({ event: "pipeline.run" });

async function runPipeline(
  data: unknown[],
  deps: {
    validateInput: (input: unknown[]) => Promise<void>;
    transform: (input: unknown[]) => Promise<unknown[]>;
    db: { insert: (rows: unknown[]) => Promise<void> };
  },
) {
  const step1 = startStep(ctx, "validate_input");
  await deps.validateInput(data);
  step1.finish();

  const step2 = startStep(ctx, "transform_data");
  const transformed = await deps.transform(data);
  step2.finish(int("records.processed", transformed.length));

  const step3 = startStep(ctx, "persist_to_db");
  try {
    await deps.db.insert(transformed);
    step3.finish();
  } catch (err) {
    step3.finishError(err);
    throw err;
  }
}
```

**ProcessHandle API:**

| Method | Description |
|---|---|
| `finish(...attrs)` | Mark step complete with optional attributes |
| `finishError(err, ...attrs)` | Mark step failed with error |
| `duration()` | Return elapsed ms since start |

**Emitted output:**

```json
"processes": [
  { "step": 1, "name": "validate_input", "started_at_ms": 0, "ended_at_ms": 12, "duration_ms": 12 },
  { "step": 2, "name": "transform_data", "started_at_ms": 13, "ended_at_ms": 89, "duration_ms": 76 },
  { "step": 3, "name": "persist_to_db", "started_at_ms": 90, "ended_at_ms": 245, "duration_ms": 155 }
]
```

### 4.3 TimerHandle

Timers measure a **single duration** without step ordering.

```typescript
import { startEvent, startTimer, int } from "@astraive/loza";

const ctx = startEvent({ event: "orders.list" });
const timer = startTimer(ctx, "db.query");
const result = [{ id: "ord_1" }, { id: "ord_2" }];
timer.stop(int("db.rows_returned", result.length));
```

**TimerHandle API:**

| Method | Description |
|---|---|
| `stop(...attrs)` | Stop the timer and record it |
| `duration()` | Return elapsed ms since start |

### 4.4 GroupHandle

Groups are **logical phases** that contain a start and end timestamp.

```typescript
import { startEvent, startGroup, string } from "@astraive/loza";

const ctx = startEvent({ event: "auth.check" });

const auth = startGroup(ctx, "authentication");
auth.finish(string("auth.method", "jwt"));

const authz = startGroup(ctx, "authorization");
authz.finish();
```

**GroupHandle API:**

| Method | Description |
|---|---|
| `finish(...attrs)` | Close the group and record it |
| `duration()` | Return elapsed ms since start |

### 4.5 StopwatchHandle

Stopwatches are **standalone** — they have no event reference and emit nothing. Use them for ad-hoc timing.

```typescript
import { stopwatch } from "@astraive/loza";

const sw = stopwatch();

await Promise.resolve();
console.log(`Step 1 took ${sw.elapsed()}ms`);

await Promise.resolve();
console.log(`Total: ${sw.elapsed()}ms`);
```

**StopwatchHandle API:**

| Method | Description |
|---|---|
| `elapsed()` | Return ms since creation |

---

## 5. Attribute Constructors

Attributes are typed key-value pairs attached to events. Each constructor returns an `Attr` object.

### 5.1 Primitive Types

| Constructor | Alias | Type | Example |
|---|---|---|---|
| `String(k, v)` | `string(k, v)` | `string` | `string("env", "prod")` |
| `Int(k, v)` | `int(k, v)` | `number` | `int("retries", 3)` |
| `Int64(k, v)` | `int64(k, v)` | `number` | `int64("seq", 9007199254740993)` |
| `Uint64(k, v)` | `uint64(k, v)` | `number` | `uint64("bytes", 1024)` |
| `Float64(k, v)` | `float64(k, v)` | `number` | `float64("latency_ms", 12.5)` |
| `Bool(k, v)` | `bool(k, v)` | `boolean` | `bool("cached", true)` |
| `Null(k)` | `null_(k)` | `null` | `null_("deprecated_field")` |
| `Any(k, v)` | `any(k, v)` | `any` | `any("metadata", { nested: true })` |
| `Time(k, v)` | `time(k, v)` | ISO string | `time("deadline", new Date())` |
| `Duration(k, v)` | `duration(k, v)` | `number` (ms) | `duration("timeout", 5000)` |

### 5.2 Group Constructor

Groups create nested attribute structures:

```typescript
import { startEvent, append, group, string, int } from "@astraive/loza";

const ctx = startEvent({ event: "http.request" });

append(ctx,
  group("request", [
    string("method", "POST"),
    string("path", "/api/orders"),
    int("status_code", 201),
  ])
);
```

### 5.3 Sensitive & Hashed Attributes

```typescript
import { startEvent, append, sensitiveString, hashString, markSensitive, string } from "@astraive/loza";

const ctx = startEvent({ event: "user.update" });

// Mark a value as sensitive (redacted by redactor)
append(ctx, sensitiveString("ssn", "123-45-6789"));
// Output: { "ssn": "[REDACTED]" }

// Hash a value (SHA-256, reversible for correlation only)
append(ctx, hashString("email", "user@example.com"));
// Output: { "email": "sha256:a1b2c3..." }

// Mark any attr as sensitive after creation
append(ctx, markSensitive(string("secret", "top-secret")));
```

---

## 6. Canonical Helpers

Canonical helpers map to **well-known attribute keys** used across the LOZA platform. They enable cross-service correlation, tenant isolation, and distributed tracing.

| Helper | Alias | Key | Description |
|---|---|---|---|
| `UserID(id)` | `userId(id)` | `user.id` | End-user identifier |
| `TenantID(id)` | `tenantId(id)` | `tenant.id` | Multi-tenant identifier |
| `WorkspaceID(id)` | `workspaceId(id)` | `workspace.id` | Workspace/team identifier |
| `OrganizationID(id)` | `organizationId(id)` | `organization.id` | Organization identifier |
| `SessionID(id)` | `sessionId(id)` | `session.id` | Session identifier |
| `RequestID(id)` | `requestId(id)` | `request_id` | HTTP request correlation |
| `TraceID(id)` | `traceId(id)` | `trace_id` | Distributed trace ID |
| `SpanID(id)` | `spanId(id)` | `span_id` | Trace span ID |
| `FeatureFlag(name, val)` | `featureFlag(name, val)` | `feature.{name}` | Feature flag value |
| `FeatureFlagBool(name, val)` | `featureFlagBool(name, val)` | `feature.{name}` | Boolean feature flag |
| `Experiment(name, variant)` | `experiment(name, variant)` | `experiment.{name}` | A/B test variant |

```typescript
import {
  startEvent,
  append,
  userId,
  tenantId,
  workspaceId,
  organizationId,
  sessionId,
  requestId,
  traceId,
  spanId,
  featureFlagBool,
  experiment,
} from "@astraive/loza";

const ctx = startEvent({ event: "checkout.request" });

append(ctx,
  userId("u_abc123"),
  tenantId("t_enterprise"),
  workspaceId("ws_main"),
  organizationId("org_acme"),
  sessionId("sess_xyz789"),
  requestId("req_001"),
  traceId("trace_abc"),
  spanId("span_def"),
  featureFlagBool("new_checkout", true),
  experiment("pricing_v2", "variant_b"),
);
```

> **Tip:** You can also pass canonical IDs directly in `startEvent` params: `loza.startEvent({ event: "x", userId: "u_123", tenantId: "t_456" })`.

---

## 7. Business Helpers

Business helpers provide **domain-specific attribute constructors** for e-commerce, SaaS, and application contexts.

### 7.1 Commerce

| Helper | Alias | Key | Type |
|---|---|---|---|
| `OrderID(id)` | `orderId(id)` | `order.id` | `string` |
| `CartID(id)` | `cartId(id)` | `cart.id` | `string` |
| `ProductID(id)` | `productId(id)` | `product.id` | `string` |
| `CustomerID(id)` | `customerId(id)` | `customer.id` | `string` |
| `Plan(name)` | `plan(name)` | `customer.plan` | `string` |
| `Currency(code)` | `currency(code)` | `payment.currency` | `string` |
| `Amount(val)` | `amount(val)` | `payment.amount` | `float64` |

```typescript
import {
  startEvent,
  append,
  orderId,
  cartId,
  productId,
  customerId,
  plan,
  currency,
  amount,
} from "@astraive/loza";

const ctx = startEvent({ event: "order.create" });

append(ctx,
  orderId("ord_2024_001"),
  cartId("cart_abc"),
  productId("prod_widget_v2"),
  customerId("cust_xyz"),
  plan("enterprise"),
  currency("USD"),
  amount(299.99),
);
```

### 7.2 Application

| Helper | Alias | Key | Type |
|---|---|---|---|
| `Country(code)` | `country(code)` | `geo.country` | `string` |
| `Device(name)` | `device(name)` | `device.name` | `string` |
| `Platform(name)` | `platform(name)` | `device.platform` | `string` |
| `AppVersion(ver)` | `appVersion(ver)` | `app.version` | `string` |

```typescript
import { startEvent, append, country, device, platform, appVersion } from "@astraive/loza";

const ctx = startEvent({ event: "app.launch" });

append(ctx,
  country("US"),
  device("iPhone 15"),
  platform("ios"),
  appVersion("3.1.0"),
);
```

---

## 8. Error Handling

### 8.1 The finishError Pattern

`finishError` extracts structured error information and sets `outcome: "error"`:

```typescript
import { startEvent, finish, finishError, emit } from "@astraive/loza";

const ctx = startEvent({ event: "payment.charge" });

try {
  // process payment
  finish(ctx, "success");
} catch (err) {
  finishError(ctx, err);
  // Automatically sets:
  //   outcome = "error"
  //   error.type = "Error" (constructor name)
  //   error.message = "Card declined"
  //   error.stack = "Error: Card declined\n    at ..."
}
await emit(ctx);
```

### 8.2 Error Attribute Helpers

For fine-grained error context, use the error attribute helpers:

```typescript
import {
  startEvent,
  finishError,
  errorType,
  errorCode,
  errorMessage,
  errorStack,
  retryable,
} from "@astraive/loza";

const ctx = startEvent({ event: "payment.charge" });
const err = new Error("Your card was declined");

finishError(ctx, err,
  errorType("PaymentDeclined"),
  errorCode("CARD_DECLINED"),
  errorMessage("Your card was declined"),
  errorStack(err.stack ?? ""),
  retryable(true),
);
```

| Helper | Alias | Key | Description |
|---|---|---|---|
| `ErrorType(t)` | `errorType(t)` | `error.type` | Error classification |
| `ErrorCode(c)` | `errorCode(c)` | `error.code` | Machine-readable code |
| `ErrorMessage(m)` | `errorMessage(m)` | `error.message` | Human-readable message |
| `ErrorStack(s)` | `errorStack(s)` | `error.stack` | Stack trace |
| `Retryable(v)` | `retryable(v)` | `error.retryable` | Whether the operation can be retried |

### 8.3 Error with Process Steps

```typescript
import {
  startEvent,
  process as startStep,
  finishError,
  emit,
  int,
  string,
  retryable,
  errorCode,
} from "@astraive/loza";

const ctx = startEvent({ event: "external.fetch" });
const step = startStep(ctx, "external_api_call");
try {
  const res = await fetch("https://api.example.com/data");
  step.finish(int("http.status", res.status));
} catch (err) {
  step.finishError(err,
    string("api.endpoint", "/data"),
    retryable(true),
  );
  finishError(ctx, err, errorCode("API_UNAVAILABLE"));
}
await emit(ctx);
```

### 8.4 Try-Catch with runEvent

The `runEvent` helper auto-catches and finishes with error:

```typescript
import { runEvent, append, string } from "@astraive/loza";

async function fetchReportData() {
  return { rows: 42 };
}

async function renderReport(_data: { rows: number }) {
  // render output
}

await runEvent(
  { event: "report.generate" },
  async (ctx) => {
    append(ctx, string("report.type", "monthly"));
    const data = await fetchReportData();
    await renderReport(data);
    // Auto-finishes with "success"
  },
  // If the function throws, auto-finishes with "error"
);
```

---

## 9. Middleware Integration

### 9.1 Express Middleware

loza includes a drop-in Express middleware that instruments every request:

```typescript no-run
import express from "express";
import { lozaMiddleware } from "@astraive/loza/middleware/express";

const app = express();

app.use(lozaMiddleware({
  service: "api-gateway",
  routeExtractor: (req) => req.route?.path || req.path,
}));

app.get("/api/users/:id", async (req, res) => {
  res.json({ id: req.params.id });
  // Middleware auto-emits: "GET /api/users/:id" with status, duration, user-agent
});
```

**What the middleware captures:**

| Field | Source |
|---|---|
| `event` | `"{METHOD} {route}"` |
| `kind` | `"http"` |
| `method` | `req.method` |
| `path` | `req.path` |
| `route` | `req.route.path` or `req.path` |
| `http.user_agent` | `req.headers['user-agent']` |
| `http.remote_ip` | `req.ip` |
| `outcome` | `"error"` if status >= 500, else `"success"` |
| `status_code` | `res.statusCode` |
| `duration_ms` | Time from request to response end |

### 9.2 Manual HTTP Instrumentation

For frameworks without middleware support (Fastify, Koa, Hono):

```typescript
import {
  startHttpEvent,
  append,
  startTimer,
  finish,
  finishError,
  emit,
  string,
  int,
} from "@astraive/loza";

async function handleRequest(
  req: Request,
  routeHandler: (request: Request) => Promise<Response>,
): Promise<Response> {
  const ctx = startHttpEvent({
    event: `${req.method} ${new URL(req.url).pathname}`,
    method: req.method,
    path: new URL(req.url).pathname,
  });

  append(ctx,
    string("http.user_agent", req.headers.get("user-agent") || ""),
  );

  const timer = startTimer(ctx, "handler.duration");

  try {
    const response = await routeHandler(req);
    timer.stop();
    finish(ctx, response.status >= 500 ? "error" : "success",
      int("status_code", response.status),
    );
    return response;
  } catch (err) {
    timer.stop();
    finishError(ctx, err);
    throw err;
  } finally {
    await emit(ctx);
  }
}
```

---

## 10. Configuration & Sinks

### 10.1 Configuration Presets

| Preset | Async | Strict | Environment | Use Case |
|---|---|---|---|---|
| `production(service)` | Yes | Yes | `"production"` | Live traffic |
| `dev(service)` | No | No | `"development"` | Local development |
| `test(service?)` | No | No | `"test"` | Unit/integration tests |

```typescript
import {
  configure,
  production,
  dev,
  test,
  httpBatchSink,
  stdoutSink,
  memorySink,
} from "@astraive/loza";

// Production — async delivery, strict validation
configure(
  production("order-service")
    .withVersion("2.1.0")
    .withSink(httpBatchSink({
      endpoint: "https://collector.example.com/events",
      apiKey: process.env.LOZA_API_KEY,
    }))
);

// Development — stdout, no batching
configure(
  dev("order-service")
    .withSink(stdoutSink())
);

// Test — memory capture
configure(
  test("order-service")
    .withSink(memorySink())
);
```

### 10.2 ConfigBuilder Methods

| Method | Description | Default |
|---|---|---|
| `.withService(name)` | Service name | `""` |
| `.withVersion(ver)` | Service version | `""` |
| `.withEnvironment(env)` | Environment name | `"development"` |
| `.withSink(sink)` | Primary event sink | `null` |
| `.withSinks(...sinks)` | Multiple sinks | `[]` |
| `.withSampler(sampler)` | Sampling policy | `sampleAll()` |
| `.withRedactor(redactor)` | Redaction policy | `null` |
| `.withSchema(schema)` | Output schema | `DefaultSchema` |
| `.withAsync(enabled)` | Async delivery | `false` (prod: `true`) |
| `.withCollectorUrl(url)` | Collector HTTP endpoint | `""` |
| `.withApiKey(key)` | API key for auth | `LOZA_API_KEY` env |
| `.withBatchSize(n)` | Events per batch | `50` |
| `.withFlushInterval(ms)` | Flush interval | `5000` |
| `.withStrict(bool)` | Strict validation | `false` (prod: `true`) |
| `.withDuplicatePolicy(p)` | Canonical field policy | `"canonical_wins"` |
| `.withIncludeHost(bool)` | Include hostname | `true` |

### 10.3 Available Sinks

| Sink | Factory | Description |
|---|---|---|
| **HTTPBatchSink** | `httpBatchSink(opts)` | Batched HTTP delivery to collector |
| **StdoutSink** | `stdoutSink()` | NDJSON to stdout |
| **StderrSink** | `stderrSink()` | NDJSON to stderr |
| **FileSink** | `fileSink(path)` | Append NDJSON to file |
| **RotatingFileSink** | `rotatingFileSink(path)` | File sink with rotation |
| **MemorySink** | `memorySink()` | In-memory capture (testing) |
| **NoopSink** | `noopSink()` | Discard all events |

### 10.4 HTTPBatchSink Options

```typescript
import { httpBatchSink } from "@astraive/loza";

const sink = httpBatchSink({
  endpoint: "https://collector.example.com/events",
  apiKey: process.env.LOZA_API_KEY,
  authHeader: "Authorization",       // default: "Authorization" → "Bearer {key}"
  service: "order-service",
  timeout: 2000,                     // ms per request
  retries: 3,                        // max retry attempts
  baseDelay: 100,                    // initial backoff ms
  maxDelay: 30000,                   // max backoff ms
  enableCompression: true,           // gzip compression
  batchSize: 50,                     // events per batch
  flushIntervalMs: 5000,             // max time between flushes
  ndjson: false,                     // true = NDJSON, false = JSON envelope
  statsHandler: {
    onCollectorAck({ acks, errors, requestId }) {
      console.log(`Batch ${requestId}: ${acks.length} accepted, ${errors?.length ?? 0} rejected`);
    },
  },
});
```

### 10.5 Auto-Wiring with collectorUrl

If you set `collectorUrl` in config, the SDK auto-creates an `HTTPBatchSink`:

```typescript
import { configure, production } from "@astraive/loza";

configure(
  production("my-service")
    .withCollectorUrl("https://collector.example.com")
    .withApiKey(process.env.LOZA_API_KEY!)
);
// No explicit .withSink() needed — HTTPBatchSink is auto-wired
```

---

## 11. Sampling & Redaction

### 11.1 Sampling Policies

Sampling controls **which events are emitted**. Dropped events are silently discarded before encoding.

| Sampler | Description |
|---|---|
| `sampleAll()` | Keep every event (default) |
| `sampleNone()` | Drop every event |
| `sampleRandom(rate)` | Keep `rate` fraction (0.0 to 1.0) |
| `sampleErrors()` | Keep only error events |
| `sampleSlowRequests(thresholdMs)` | Keep events with duration >= threshold |
| `sampleStatusCodes(...codes)` | Keep events with matching HTTP status codes |
| `sampleRoutes(...routes)` | Keep events matching route or path |
| `sampleUsers(...ids)` | Keep events for specific user IDs |
| `sampleTenants(...ids)` | Keep events for specific tenant IDs |
| `sampleFeatureFlag(name, value)` | Keep events matching a feature flag |
| `sampleRateLimited(rate, windowMs)` | Token-bucket rate limiter |
| `sampleByHeader(header, value?)` | Keep events where an HTTP header matches |

> **Rate validation:** `sampleRandom(rate)` and its alias `sampleRate(rate)` require a finite number in the inclusive range `0.0`–`1.0`. Out-of-range values throw a `RangeError`, and non-finite/non-numeric values throw a `TypeError` at sampler creation. Previously such values were accepted silently and changed sampling behavior; clamp or validate configuration values before passing them in.

**Combinators:**

| Combinator | Description |
|---|---|
| `anySampler(...samplers)` | Logical OR — keep if any sampler matches |
| `allSampler(...samplers)` | Logical AND — keep if all samplers match |
| `notSampler(sampler)` | Logical NOT — invert a sampler |

```typescript
import {
  configure,
  production,
  dev,
  anySampler,
  sampleErrors,
  sampleSlowRequests,
  sampleRandom,
  sampleUsers,
  sampleRateLimited,
} from "@astraive/loza";

// Production: keep errors + slow requests + 10% of everything else
configure(
  production("api-service")
    .withSampler(anySampler(
      sampleErrors(),
      sampleSlowRequests(2000),
      sampleRandom(0.1),
    ))
);

// Debug specific user
configure(
  dev("api-service")
    .withSampler(sampleUsers("u_debug_123"))
);

// Rate limit to 1000 events/sec
configure(
  production("high-volume-service")
    .withSampler(sampleRateLimited(1000, 1000))
);
```

### 11.2 Redaction Policies

Redaction transforms **event payloads** before encoding. It runs after schema encoding and before sink delivery.

| Redactor | Description |
|---|---|
| `defaultRedactor()` | Redact 14 sensitive keys (password, token, api_key, etc.) |
| `redactKeys(...keys)` | Replace matching values with `[REDACTED]` |
| `hashKeys(...keys)` | Replace matching values with `sha256:{hash}` |
| `maskKeys(...keys)` | Mask: first 2 + last 2 chars visible (`ab****yz`) |
| `dropKeys(...keys)` | Remove matching keys entirely |
| `composeRedactors(...redactors)` | Apply redactors in order (last wins on overlapping keys) |

`maskKeys` coerces non-string values to strings before masking (e.g. `1234` → `****`), so numeric, boolean, array, and object values never escape unmasked.

```typescript
import {
  configure,
  production,
  defaultRedactor,
  composeRedactors,
  redactKeys,
  hashKeys,
  maskKeys,
} from "@astraive/loza";

// Default redaction (passwords, tokens, secrets)
configure(
  production("auth-service")
    .withRedactor(defaultRedactor())
);

// Custom redaction
configure(
  production("payment-service")
    .withRedactor(composeRedactors(
      defaultRedactor(),
      redactKeys("card_number", "cvv", "ssn"),
      hashKeys("email", "phone"),
      maskKeys("account_number"),
    ))
);
```

### 11.3 Attribute-Level Redaction

Mark individual attributes as sensitive at construction time:

```typescript
import {
  startEvent,
  append,
  sensitiveString,
  hashString,
  markSensitive,
  string,
} from "@astraive/loza";

const ctx = startEvent({ event: "auth.login" });

// These are redacted by the redactor before emission
append(ctx,
  sensitiveString("password", "hunter2"),        // → [REDACTED]
  hashString("email", "user@example.com"),       // → sha256:...
  markSensitive(string("secret", "value")),      // → [REDACTED]
);
```

---

## 12. Testing

### 12.1 testLogger

Creates a logger with a `MemorySink` for capturing events in tests:

```typescript no-run
import { describe, it, expect } from "vitest";
import { testLogger, userId, orderId, amount } from "@astraive/loza";

describe("checkout flow", () => {
  it("should emit checkout event with correct attrs", async () => {
    const { logger, sink } = testLogger({ service: "test" });

    const ctx = logger.startEvent({ event: "checkout.request" });
    logger.append(ctx,
      userId("u_test"),
      orderId("ord_test"),
      amount(99.99),
    );
    logger.checkpoint(ctx, "validated");
    logger.finish(ctx, "success");
    await logger.emit(ctx);

    const events = sink.getEvents();
    expect(events).toHaveLength(1);

    const event = JSON.parse(events[0]);
    expect(event.event).toBe("checkout.request");
    expect(event.outcome).toBe("success");
    expect(event.user.id).toBe("u_test");
  });
});
```

### 12.2 capture

One-shot capture helper for quick assertions:

```typescript no-run
import { it, expect } from "vitest";
import { capture, assertEvent } from "@astraive/loza";

it("should track error outcome", async () => {
  const events = await capture(async (logger) => {
    const ctx = logger.startEvent({ event: "payment.charge" });
    logger.finishError(ctx, new Error("declined"));
    await logger.emit(ctx);
  });

  expect(events).toHaveLength(1);
  assertEvent(events[0], "outcome", "error");
  assertEvent(events[0], "error.type", "Error");
  assertEvent(events[0], "error.message", "declined");
});
```

### 12.3 Assertion Helpers

| Helper | Description |
|---|---|
| `assertEvent(json, key, expected)` | Assert a top-level or nested key equals expected value |
| `assertAttr(json, key, expected)` | Alias for `assertEvent` |
| `assertRedacted(json, key)` | Assert a key's value is `[REDACTED]` |
| `assertHasCheckpoint(json, name)` | Assert a checkpoint with the given name exists |

```typescript no-run
import { it } from "vitest";
import { capture, assertRedacted, assertHasCheckpoint, sensitiveString } from "@astraive/loza";

it("should redact sensitive fields", async () => {
  const events = await capture(async (logger) => {
    const ctx = logger.startEvent({ event: "auth.login" });
    logger.append(ctx, sensitiveString("password", "secret123"));
    logger.finish(ctx, "success");
    await logger.emit(ctx);
  });

  assertRedacted(events[0], "attrs.password");
});

it("should record checkpoints", async () => {
  const events = await capture(async (logger) => {
    const ctx = logger.startEvent({ event: "order.process" });
    logger.checkpoint(ctx, "validated");
    logger.checkpoint(ctx, "charged");
    logger.finish(ctx, "success");
    await logger.emit(ctx);
  });

  assertHasCheckpoint(events[0], "validated");
  assertHasCheckpoint(events[0], "charged");
});
```

### 12.4 Testing Patterns

**With Jest/Vitest:**

```typescript no-run
import { it, afterEach } from "vitest";
import { testLogger, assertEvent } from "@astraive/loza";

// In beforeEach or test setup
const { logger, sink } = testLogger();

afterEach(() => {
  sink.clear();
});

it("should instrument order creation", async () => {
  const ctx = logger.startEvent({ event: "order.create" });
  // ... instrument your code ...
  logger.finish(ctx, "success");
  await logger.emit(ctx);

  const events = sink.getEvents();
  assertEvent(events[0], "event", "order.create");
});
```

**With process timing:**

```typescript no-run
import { it, expect } from "vitest";
import { capture, process as startStep } from "@astraive/loza";

it("should track process steps", async () => {
  const events = await capture(async (logger) => {
    const ctx = logger.startEvent({ event: "pipeline.run" });

    const s1 = startStep(ctx, "extract");
    s1.finish();
    const s2 = startStep(ctx, "transform");
    s2.finish();
    const s3 = startStep(ctx, "load");
    s3.finish();

    logger.finish(ctx, "success");
    await logger.emit(ctx);
  });

  const event = JSON.parse(events[0]);
  expect(event.processes).toHaveLength(3);
  expect(event.processes[0].name).toBe("extract");
  expect(event.processes[1].name).toBe("transform");
  expect(event.processes[2].name).toBe("load");
});
```

---

## 13. Real-World Examples

### 13.1 E-Commerce Checkout Flow

```typescript
import {
  startEvent,
  append,
  checkpoint,
  process as startStep,
  finish,
  finishError,
  emit,
  userId,
  tenantId,
  orderId,
  cartId,
  currency,
  amount,
  country,
  platform,
  featureFlagBool,
  int,
  float64,
  string,
  errorCode,
} from "@astraive/loza";

interface CheckoutRequest {
  userId: string;
  tenantId: string;
  orderId: string;
  cartId: string;
  currency: string;
  total: number;
  country: string;
  platform: string;
  isExpress: boolean;
  paymentMethod: string;
  shippingAddress: string;
}

async function handleCheckout(
  req: CheckoutRequest,
  deps: {
    validateCart: (cartId: string) => Promise<{ items: unknown[] }>;
    reserveInventory: (items: unknown[]) => Promise<void>;
    releaseInventory: (items: unknown[]) => Promise<void>;
    chargePayment: (cart: { items: unknown[] }, method: string) => Promise<{ id: string; provider: string }>;
    createShipment: (cart: { items: unknown[] }, address: string) => Promise<void>;
  },
) {
  const ctx = startEvent({
    event: "checkout.complete",
    kind: "http",
    method: "POST",
    path: "/checkout",
  });

  append(ctx,
    userId(req.userId),
    tenantId(req.tenantId),
    orderId(req.orderId),
    cartId(req.cartId),
    currency(req.currency),
    amount(req.total),
    country(req.country),
    platform(req.platform),
    featureFlagBool("express_checkout", req.isExpress),
  );

  // Validate
  checkpoint(ctx, "cart.validated");
  const cart = await deps.validateCart(req.cartId);

  // Reserve inventory
  const reserve = startStep(ctx, "inventory.reserve");
  await deps.reserveInventory(cart.items);
  reserve.finish(int("items.reserved", cart.items.length));

  // Charge payment
  const pay = startStep(ctx, "payment.charge");
  try {
    const charge = await deps.chargePayment(cart, req.paymentMethod);
    pay.finish(string("payment.provider", charge.provider));
    append(ctx, string("payment.id", charge.id));
  } catch (err) {
    pay.finishError(err);
    await deps.releaseInventory(cart.items);
    finishError(ctx, err, errorCode("PAYMENT_FAILED"));
    await emit(ctx);
    throw err;
  }

  // Fulfill
  checkpoint(ctx, "order.fulfilling");
  await deps.createShipment(cart, req.shippingAddress);

  finish(ctx, "success",
    int("order.item_count", cart.items.length),
    float64("order.total", req.total),
  );
  await emit(ctx);
}
```

### 13.2 Payment Processing with Retry

```typescript
import {
  loza,
  startEvent,
  append,
  checkpoint,
  startTimer,
  finish,
  finishError,
  emit,
  orderId,
  customerId,
  currency,
  amount,
  int,
  string,
  errorType,
  errorMessage,
  errorCode,
  retryable,
} from "@astraive/loza";

interface Order {
  id: string;
  customerId: string;
  currency: string;
  total: number;
}

async function processPaymentWithRetry(
  order: Order,
  deps: {
    chargeCard: (o: Order) => Promise<{ provider: string }>;
    isRetryable: (err: unknown) => boolean;
  },
  maxRetries = 3,
) {
  const ctx = startEvent({
    event: "payment.process",
    kind: "job",
  });

  append(ctx,
    orderId(order.id),
    customerId(order.customerId),
    currency(order.currency),
    amount(order.total),
    int("payment.max_retries", maxRetries),
  );

  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    checkpoint(ctx, `attempt.${attempt}`);

    const timer = startTimer(ctx, `payment.attempt_${attempt}`);
    try {
      const result = await deps.chargeCard(order);
      timer.stop(int("payment.status_code", 200));

      finish(ctx, "success",
        int("payment.attempts", attempt),
        string("payment.provider", result.provider),
      );
      await emit(ctx);
      return result;
    } catch (err) {
      timer.stop();
      const e = err instanceof Error ? err : new Error(String(err));
      append(ctx,
        errorType(e.constructor.name),
        errorMessage(e.message),
        retryable(deps.isRetryable(err)),
      );

      if (!deps.isRetryable(err) || attempt === maxRetries) {
        finishError(ctx, err,
          int("payment.attempts", attempt),
          errorCode("PAYMENT_EXHAUSTED"),
        );
        await emit(ctx);
        throw err;
      }

      await loza.warn(`Payment attempt ${attempt} failed, retrying`, int("attempt", attempt));
    }
  }
}
```

### 13.3 Authentication Flow

```typescript
import {
  startHttpEvent,
  append,
  process as startStep,
  startTimer,
  finish,
  finishError,
  emit,
  string,
  bool,
  sessionId,
  userId,
  errorCode,
} from "@astraive/loza";

interface AuthRequest {
  method: string;
  provider: string;
  sessionId: string;
  ip: string;
  userAgent: string;
  email: string;
  password: string;
}

async function authenticateUser(
  req: AuthRequest,
  deps: {
    checkRateLimit: (ip: string) => Promise<boolean>;
    verifyCredentials: (email: string, password: string) => Promise<{ id: string; role: string }>;
    generateToken: (user: { id: string; role: string }) => Promise<string>;
  },
) {
  const ctx = startHttpEvent({
    event: "auth.login",
    method: "POST",
    path: "/auth/login",
  });

  append(ctx,
    string("auth.method", req.method),
    string("auth.provider", req.provider),
    sessionId(req.sessionId),
    string("http.remote_ip", req.ip),
    string("http.user_agent", req.userAgent),
  );

  // Rate limit check
  const rateLimit = startStep(ctx, "rate_limit.check");
  const allowed = await deps.checkRateLimit(req.ip);
  rateLimit.finish(bool("rate_limit.allowed", allowed));

  if (!allowed) {
    finish(ctx, "rejected", errorCode("RATE_LIMITED"));
    await emit(ctx);
    return { status: 429 };
  }

  // Credential verification
  const verify = startStep(ctx, "credentials.verify");
  let user: { id: string; role: string };
  try {
    user = await deps.verifyCredentials(req.email, req.password);
    verify.finish(string("user.role", user.role));
    append(ctx, userId(user.id), string("user.role", user.role));
  } catch (err) {
    verify.finishError(err);
    finishError(ctx, err, errorCode("INVALID_CREDENTIALS"));
    await emit(ctx);
    return { status: 401 };
  }

  // Token generation
  const tokenTimer = startTimer(ctx, "token.generate");
  const token = await deps.generateToken(user);
  tokenTimer.stop();

  finish(ctx, "success");
  await emit(ctx);
  return { status: 200, token };
}
```

### 13.4 Background Job Processing

```typescript
import {
  startJobEvent,
  append,
  checkpoint,
  process as startStep,
  finish,
  emit,
  string,
  int,
  userId,
  tenantId,
} from "@astraive/loza";

interface EmailJob {
  to: string;
  template: string;
  data: Record<string, unknown>;
  userId: string;
  tenantId: string;
}

async function processEmailJob(
  job: EmailJob,
  deps: {
    renderTemplate: (template: string, data: Record<string, unknown>) => Promise<string>;
    sendEmail: (to: string, html: string) => Promise<{ messageId: string }>;
  },
) {
  const ctx = startJobEvent({
    event: "email.send",
    name: "send-email",
  });

  append(ctx,
    string("email.to", job.to),
    string("email.template", job.template),
    string("email.provider", "sendgrid"),
    userId(job.userId),
    tenantId(job.tenantId),
  );

  // Render template
  const render = startStep(ctx, "template.render");
  const html = await deps.renderTemplate(job.template, job.data);
  render.finish(int("email.body_bytes", html.length));

  // Send
  const send = startStep(ctx, "email.deliver");
  try {
    const result = await deps.sendEmail(job.to, html);
    send.finish(string("email.message_id", result.messageId));
    checkpoint(ctx, "email.delivered");
  } catch (err) {
    send.finishError(err);
    throw err;
  }

  finish(ctx, "success");
  await emit(ctx);
}
```

### 13.5 Queue Consumer

```typescript
import {
  startQueueEvent,
  append,
  checkpoint,
  startGroup,
  process as startStep,
  finish,
  emit,
  orderId,
  string,
  int,
} from "@astraive/loza";

interface QueueMessage {
  id: string;
  orderId: string;
  attempt: number;
  payload: { items: unknown[] };
}

async function processOrderQueue(
  message: QueueMessage,
  deps: {
    validateOrder: (payload: { items: unknown[] }) => Promise<void>;
    processItems: (items: unknown[]) => Promise<void>;
    updateOrderStatus: (orderId: string, status: string) => Promise<void>;
  },
) {
  const ctx = startQueueEvent({
    event: "order.process",
    name: "order-queue",
  });

  append(ctx,
    orderId(message.orderId),
    string("queue.name", "orders"),
    string("queue.message_id", message.id),
    int("queue.attempt", message.attempt),
  );

  const grp = startGroup(ctx, "order_processing");

  // Validate
  checkpoint(ctx, "order.validated");
  await deps.validateOrder(message.payload);

  // Process items
  const items = startStep(ctx, "items.process");
  await deps.processItems(message.payload.items);
  items.finish(int("items.count", message.payload.items.length));

  // Update status
  await deps.updateOrderStatus(message.orderId, "completed");
  grp.finish();

  finish(ctx, "success");
  await emit(ctx);
}
```

### 13.6 Scheduled Cron Job

```typescript
import {
  startCronEvent,
  append,
  process as startStep,
  finish,
  emit,
  string,
  int,
} from "@astraive/loza";

async function generateDailyReport(deps: {
  fetchReportData: () => Promise<unknown[]>;
  generatePDF: (data: unknown[]) => Promise<Uint8Array>;
  sendReport: (pdf: Uint8Array, recipients: string[]) => Promise<void>;
}) {
  const ctx = startCronEvent({
    event: "report.daily",
    name: "daily-report",
  });

  append(ctx,
    string("report.type", "daily"),
    string("report.date", new Date().toISOString().split("T")[0]),
  );

  // Fetch data
  const fetchStep = startStep(ctx, "data.fetch");
  const data = await deps.fetchReportData();
  fetchStep.finish(int("report.rows", data.length));

  // Generate PDF
  const generate = startStep(ctx, "report.generate");
  const pdf = await deps.generatePDF(data);
  generate.finish(int("report.pdf_bytes", pdf.length));

  // Distribute
  const distribute = startStep(ctx, "report.distribute");
  await deps.sendReport(pdf, ["admin@example.com"]);
  distribute.finish(int("report.recipients", 1));

  finish(ctx, "success",
    int("report.rows", data.length),
    int("report.pdf_bytes", pdf.length),
  );
  await emit(ctx);
}
```

### 13.7 Multi-Tenant SaaS with Feature Flags

```typescript
import {
  startHttpEvent,
  append,
  finish,
  emit,
  userId,
  tenantId,
  workspaceId,
  organizationId,
  plan,
  featureFlag,
  featureFlagBool,
  experiment,
  string,
} from "@astraive/loza";

interface TenantRequest {
  method: string;
  path: string;
  route: string;
  userId: string;
  tenantId: string;
  workspaceId: string;
  orgId: string;
  tenantPlan: string;
  flags: { newDashboard: string; darkMode: boolean };
  experiments: { onboarding: string };
}

async function handleTenantRequest(req: TenantRequest) {
  const ctx = startHttpEvent({
    event: "api.request",
    method: req.method,
    path: req.path,
    route: req.route,
  });

  append(ctx,
    userId(req.userId),
    tenantId(req.tenantId),
    workspaceId(req.workspaceId),
    organizationId(req.orgId),
    plan(req.tenantPlan),
    featureFlag("new_dashboard", req.flags.newDashboard),
    featureFlagBool("dark_mode", req.flags.darkMode),
    experiment("onboarding_v2", req.experiments.onboarding),
  );

  // Tenant-aware sampling
  if (req.tenantPlan === "free") {
    append(ctx, string("sampling.tier", "reduced"));
  }

  // ... handle request ...

  finish(ctx, "success");
  await emit(ctx);
}
```

---

## Appendix: Schema Options

| Schema | Output Shape | Best For |
|---|---|---|
| `DefaultSchema` / `NestedSchema` | Canonical fields + grouped attrs | General use, LOZA collector |
| `FlatSchema` | All fields flattened with dot keys | Flat log aggregators |
| `OTelLogSchema` / `OTelSchema` | OpenTelemetry log format | OTel-compatible pipelines |
| `ECSchema` | Elastic Common Schema | Elasticsearch |
| `DatadogSchema` | Datadog JSON format | Datadog intake |
| `CustomSchema(fn)` | Your projection function | Custom integrations |

```typescript
import {
  configure,
  production,
  httpBatchSink,
  ECSchema,
  DatadogSchema,
  CustomSchema,
} from "@astraive/loza";

// Use ECSchema for Elasticsearch
configure(
  production("my-service")
    .withSink(httpBatchSink({ endpoint: "https://collector.example.com/events" }))
    .withSchema(new ECSchema())
);

// Use DatadogSchema for Datadog
configure(
  production("my-service")
    .withSink(httpBatchSink({ endpoint: "https://collector.example.com/events" }))
    .withSchema(new DatadogSchema())
);

// Custom schema
const mySchema = CustomSchema((view) => ({
  ts: view.timestamp,
  msg: view.event,
  lvl: view.level,
  data: view.attrs,
}));
```

---

## Appendix: Context API

For accessing the current event from deep call stacks without passing `ctx`:

```typescript
import { startEvent, getEvent, hasEvent, eventId, runWithEvent } from "@astraive/loza";

function deepFunction() {
  // Check if an event is in context
  if (hasEvent()) {
    const ev = getEvent();
    ev?.checkpoint("deep_function.reached");
  }

  // Get just the event ID
  const id = eventId();
  return id;
}

// Run a function with a specific event in context
const ctx = startEvent({ event: "request.handle" });
runWithEvent(ctx, () => {
  // Any code here can call getEvent() to access ctx
  deepFunction();
});
```

> **Note:** Context uses Node.js `AsyncLocalStorage.run()` via `runWithEvent`. It is available only inside the callback (and its async children) and is restored automatically when that work completes. `startEvent` does not install an ambient context, so wrap work in `runWithEvent` (or use `runEvent`) to expose the event through `getEvent()`. `withoutEvent(fn)` runs a callback with no event context. Context is deliberately scoped rather than installed with `enterWith`, which would leak across requests in long-lived processes.

---

*Generated for loza v0.0.1. See [public-api.md](./public-api.md) for the full API surface reference.*
