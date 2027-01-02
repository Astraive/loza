# loza

LOZA wide-event SDK for JavaScript/TypeScript — lightweight bridge connector to loza-collector.

**Status**: STABLE (v0.4.1) - Production-ready, full feature conformance

## Installation

```bash
npm install @astraive/loza
```

## Credential transport security

API keys (`withApiKey` / `LOZA_API_KEY`) and Basic credentials require HTTPS
whenever the collector host is not loopback (`localhost`, `127.0.0.1`, `::1`).
Plaintext HTTP is only accepted for local development, including DSNs with
`tls=false`. A remote plaintext endpoint configured with a credential is
rejected by `validateConfig` before any request is sent.

## Quick Start

```typescript
import {
  loza, configure, production, userId, cartId, featureFlag, int, retryable,
} from '@astraive/loza';

// Configure
configure(
  production('checkout')
    .withCollectorEndpoint('http://localhost:9308')
);

// Lifecycle
const ctx = loza.startEvent({
  event: 'checkout.request',
  kind: 'http',
  method: 'POST',
  path: '/checkout',
});

loza.append(ctx,
  userId('u_123'),
  cartId('cart_456'),
  featureFlag('checkout_v2', 'on'),
);

loza.checkpoint(ctx, 'payment_started');

try {
  loza.finish(ctx, 'success', int('status_code', 200));
} catch (err) {
  loza.finishError(ctx, err, retryable(true));
} finally {
  await loza.emit(ctx);
}

await loza.shutdown();
```

## Core Lifecycle API

The main flow: `startEvent` -> `enrich` -> `checkpoint` -> `finish`/`finishError` -> `emit`

```typescript
import {
  startEvent, startHttpEvent, startJobEvent, startQueueEvent,
  startCliEvent, startCronEvent,
  append, enrich, set, merge, del, get, getGroup, string, int,
  checkpoint, finish, finishError, emit, flush, shutdown,
} from '@astraive/loza';

// Start an event
const ctx = startEvent({
  event: 'checkout.request',
  kind: 'http',
  method: 'POST',
  path: '/checkout',
  service: 'checkout',
});

// Typed starters
const httpCtx = startHttpEvent({ event: 'http.request', method: 'GET', path: '/health' });
const jobCtx = startJobEvent({ event: 'job.send_email' });
const queueCtx = startQueueEvent({ event: 'queue.process' });
const cliCtx = startCliEvent({ event: 'cli.run' });
const cronCtx = startCronEvent({ event: 'cron.tick' });

// Enrich (add attributes)
enrich(ctx, string('user.id', 'u_123'), int('cart.items', 3));

// Append (alias for enrich)
append(ctx, string('key', 'value'));

// Set (override)
set(ctx, 'status', 'processing');

// Merge into group
merge(ctx, { payment: { provider: 'stripe', attempt: 1 } });

// Delete
del(ctx, 'temp_field');

// Get
const val = get(ctx, 'user.id');
const group = getGroup(ctx, 'payment');

// Checkpoint
checkpoint(ctx, 'payment_started');
checkpoint(ctx, 'payment_finished', { provider: 'stripe' });

// Finish
finish(ctx, 'success', int('status_code', 200));

// Finish with error
const paymentCtx = startEvent({ event: 'payment.charge' });
try {
  throw new Error('card declined');
} catch (err) {
  finishError(paymentCtx, err, int('status_code', 500));
}

// Emit
await emit(ctx);
await emit(paymentCtx);

// Flush
await flush();

// Shutdown
await shutdown();
```

## Attribute Constructors

```typescript
import {
  startEvent, enrich,
  string, int, int64, uint64, float64, bool, time, duration, any, group, nullAttr,
  String, Int, Int64, Uint64, Float64, Bool, Time, Duration, Any, Group, Null,
} from '@astraive/loza';

const ctx = startEvent({ event: 'checkout.request' });

enrich(ctx,
  string('user.id', 'u_123'),
  int('cart.items', 3),
  int64('big_number', 9999999999),
  float64('price', 49.99),
  bool('premium', true),
  duration('timeout', 30000),
  any('metadata', { key: 'value' }),
  nullAttr('optional_field'),
);

// Groups (nested objects)
enrich(ctx,
  group('user', [
    string('id', 'u_123'),
    string('email', 'user@example.com'),
  ]),
  group('payment', [
    string('provider', 'stripe'),
    int('attempt', 1),
  ]),
);
```

Both camelCase and PascalCase are exported. Use whichever fits your style.

## Canonical Helpers

```typescript
import {
  startEvent, enrich,
  userId, tenantId, workspaceId, organizationId, sessionId,
  requestId, traceId, spanId,
  featureFlag, featureFlagBool, experiment,
  // PascalCase aliases:
  UserID, TenantID, RequestID, TraceID, FeatureFlag, Experiment,
} from '@astraive/loza';

const ctx = startEvent({ event: 'checkout.request' });

enrich(ctx,
  userId('u_123'),
  tenantId('t_456'),
  workspaceId('w_789'),
  organizationId('org_abc'),
  sessionId('sess_xyz'),
  requestId('req_123'),
  traceId('trace_abc'),
  spanId('span_def'),
  featureFlag('checkout_v2', 'enabled'),
  featureFlagBool('new_ui', true),
  experiment('pricing_test', 'variant_b'),
);
```

## Business/Domain Helpers

```typescript
import {
  startEvent, enrich,
  orderId, cartId, productId, customerId,
  plan, currency, amount, country, device, platform, appVersion,
} from '@astraive/loza';

const ctx = startEvent({ event: 'checkout.request' });

enrich(ctx,
  orderId('ord_123'),
  cartId('cart_456'),
  productId('prod_789'),
  customerId('cust_abc'),
  plan('pro'),
  currency('INR'),
  amount(4999),
  country('IN'),
  device('mobile'),
  platform('ios'),
  appVersion('2.1.0'),
);
```

## Error Helpers

```typescript
import {
  startEvent, finishError, errorType, errorCode, errorMessage, errorStack, retryable,
} from '@astraive/loza';

const ctx = startEvent({ event: 'order.validate' });

try {
  throw new Error('invalid payload');
} catch (err) {
  finishError(ctx, err,
    errorType('ValidationError'),
    errorCode('INVALID_INPUT'),
    retryable(false),
  );
}
```

## Immediate Logs

One-shot events without requiring `startEvent`:

```typescript
import { loza, string } from '@astraive/loza';

await loza.info('worker started', string('queue', 'emails'));
await loza.error('payment failed', string('provider', 'stripe'));
```

## Logger Instances

```typescript
import {
  loza, createLoza, configure, production, dev, test, string,
} from '@astraive/loza';

// Default API — configure once, use everywhere
configure(production('checkout').withCollectorEndpoint('http://127.0.0.1:9308'));
loza.info('server started');

// Custom instance
const logger = createLoza({ service: 'checkout-api', collectorUrl: 'http://127.0.0.1:9308' });
logger.info('custom instance ready');

// Alias -- same config, loza.alias metadata
const audit = loza.alias('audit-service');
audit.info('audit trail started');

// Presets
const cfg = dev('checkout');       // pretty JSON, stdout, sync, debug level
const cfg2 = production('checkout'); // compact JSON, stdout, async, info level
const cfg3 = test('checkout');       // sync, no sinks, debug level

// Instance methods
const ctx = logger.startEvent({ event: 'checkout.request' });
logger.enrich(ctx, string('key', 'value'));
logger.finish(ctx, 'success');
await logger.emit(ctx);

// Immediate logs
await logger.info('started');
await logger.error('failed');

await logger.flush();
await logger.shutdown();
```

## Config API

```typescript
import {
  production, dev, test,
  stdoutSink, fileSink, memorySink, httpBatchSink,
  sampleAll, sampleErrors, sampleRandom, sampleSlowRequests,
  defaultRedactor, redactKeys, hashKeys, dropKeys,
} from '@astraive/loza';

const cfg = production('checkout')
  .withVersion('0.0.2')
  .withEnvironment('prod')
  .withSink(stdoutSink())
  .withSampler(sampleErrors())
  .withRedactor(defaultRedactor())
  .withAsync(true);
```

## Levels

```typescript
import { LevelDebug, LevelInfo, LevelWarn, LevelError, LevelFatal, parseLevel } from '@astraive/loza';

const level = parseLevel('info'); // LevelInfo
```

## Sinks

```typescript
import {
  production, createLoza,
  stdoutSink, stderrSink, fileSink, memorySink, noopSink, httpBatchSink,
} from '@astraive/loza';

const cfg = production('checkout').withSink(stdoutSink());
const cfg2 = production('checkout').withSink(fileSink('/var/log/app.log'));
const cfg3 = production('checkout').withSink(httpBatchSink({
  endpoint: 'http://collector:9308/events',
}));

// For testing
const sink = memorySink();
const logger = createLoza({ service: 'checkout', sink });
// ... use logger ...
const events = sink.getEvents();
```

### Bounded async buffer and overflow policy

`async.queueSize` (default `8192`) is a hard cap on the number of events the HTTP
batch sink holds while waiting for delivery. The buffer never grows past this
cap, including when a delivery fails and the failed batch is re-queued. Choose
what happens at capacity with `overflowPolicy`:

- `drop-oldest` (default) — evict the oldest buffered event to accept a new one.
- `drop-newest` — discard the incoming event; keep what is already buffered.
- `block` — apply backpressure and wait for a flush to free capacity, for at
  most `blockTimeoutMs` (default `1000` ms) before shedding the event.

```typescript
import { production } from '@astraive/loza';

const cfg = production('checkout')
  .withQueueSize(4096)
  .withOverflowPolicy('drop-oldest');
```

The same knobs can be set on a sink directly:

```typescript
import { httpBatchSink } from '@astraive/loza';

const sink = httpBatchSink({
  endpoint: 'http://collector:9308/events',
  maxQueueSize: 4096,      // `queueSize` is accepted as an alias
  overflowPolicy: 'drop-oldest',
  statsHandler: {
    onBufferOverflow({ dropped, policy }) { /* alert on shedding */ },
  },
});

sink.metrics;
// { queued, capacity, dropped, droppedOnOverflow, droppedOnDeliveryFailure }
```

In YAML, use `async.queue_size` (or top-level `max_buffer_size`) and
`async.overflow_policy`.

Dropped events are counted in `sink.metrics.dropped` (with separate
`droppedOnOverflow` / `droppedOnDeliveryFailure` counters) and reported through
`statsHandler.onBufferOverflow`.

## Sampling

```typescript
import {
  production,
  sampleAll, sampleNone, sampleRandom, sampleErrors,
  sampleSlowRequests, sampleStatusCodes, sampleRoutes,
  sampleUsers, sampleTenants, sampleFeatureFlag,
  sampleRateLimited, sampleByHeader,
  anySampler, allSampler, notSampler,
} from '@astraive/loza';

const cfg = production('checkout').withSampler(sampleAll());
const cfg2 = production('checkout').withSampler(sampleRandom(0.01));
const cfg3 = production('checkout').withSampler(sampleErrors());
const cfg4 = production('checkout').withSampler(sampleSlowRequests(500));
const cfg5 = production('checkout').withSampler(sampleStatusCodes(500, 502, 503));
const cfg6 = production('checkout').withSampler(sampleRateLimited(100, 1000));

// Combinators
const cfg7 = production('checkout').withSampler(
  anySampler(
    sampleErrors(),
    sampleSlowRequests(500),
    sampleRandom(0.01),
  )
);
```

## Redaction

```typescript
import {
  production, startEvent, enrich, string,
  defaultRedactor, redactKeys, redactPatterns, hashKeys, maskKeys, dropKeys,
  composeRedactors, sensitiveString, markSensitive, hashString,
} from '@astraive/loza';

const cfg = production('checkout').withRedactor(defaultRedactor());
const cfg2 = production('checkout').withRedactor(redactKeys('password', 'token'));
const cfg3 = production('checkout').withRedactor(hashKeys('user.email'));

// Compose
const cfg4 = production('checkout').withRedactor(
  composeRedactors(
    defaultRedactor(),
    redactKeys('password', 'token'),
    hashKeys('user.email'),
  )
);

// Mark fields
const ctx = startEvent({ event: 'user.register' });
enrich(ctx,
  sensitiveString('user.email', 'user@example.com'),
  markSensitive(string('credit_card', '4111-1111-1111-1111')),
  hashString('user.ssn', '123-45-6789'),
);
```

## Schema

```typescript
import {
  production, DefaultSchema, FlatSchema, NestedSchema, OTelLogSchema, ECSchema,
  DatadogSchema, CustomSchema,
} from '@astraive/loza';

const cfg = production('checkout').withSchema(new DefaultSchema());
const cfg2 = production('checkout').withSchema(new FlatSchema());
const cfg3 = production('checkout').withSchema(new OTelLogSchema());

// Custom schema
const cfg4 = production('checkout').withSchema(
  CustomSchema((ev) => ({
    ts: ev.timestamp,
    service: ev.service,
    requestId: ev.requestId,
    took: ev.durationMs,
    fields: ev.attrs,
  }))
);
```

## Duplicate Policy

```typescript
import { production } from '@astraive/loza';

const cfg = production('checkout').withDuplicatePolicy('canonical_wins');
const cfg2 = production('checkout').withDuplicatePolicy('last_wins');
```

## Context Mutation

```typescript
import { startEvent, append, enrich, set, merge, del, get, getGroup, string, int } from '@astraive/loza';

const ctx = startEvent({ event: 'checkout.request' });

append(ctx, string('user.id', 'u_123'), string('cart.id', 'cart_456'));
enrich(ctx, int('payment.attempt', 1));
set(ctx, 'status', 'processing');
merge(ctx, { payment: { provider: 'stripe' } });
del(ctx, 'temp_field');
const val = get(ctx, 'user.id');
const group = getGroup(ctx, 'payment');
```

## Middleware

```typescript no-run
// Express
import express from 'express';
import { lozaMiddleware } from '@astraive/loza/middleware/express';

const app = express();
app.use(lozaMiddleware({ service: 'checkout' }));
```

## Feature Flags

```typescript
import {
  startEvent, enrich, featureFlag, featureFlagBool, experiment,
} from '@astraive/loza';

const ctx = startEvent({ event: 'checkout.request' });

enrich(ctx,
  featureFlag('checkout_v2', 'enabled'),
  featureFlagBool('new_ui', true),
  experiment('pricing_test', 'variant_b'),
);
```

## Security

```typescript
import { startEvent, enrich, string, sensitiveString, markSensitive, hashString } from '@astraive/loza';

const ctx = startEvent({ event: 'user.register' });

enrich(ctx,
  sensitiveString('user.email', 'user@example.com'),
  markSensitive(string('credit_card', '4111-1111-1111-1111')),
  hashString('user.ssn', '123-45-6789'),
);
```

## Context Helpers

```typescript
import { getEvent, hasEvent, eventId } from '@astraive/loza';

const ev = getEvent();
if (hasEvent()) {
  const id = eventId();
}
```

## Testing

```typescript
import {
  testLogger, capture, assertEvent, assertRedacted, assertHasCheckpoint,
  userId, sensitiveString,
} from '@astraive/loza';

// Test logger with memory sink
const { logger, sink } = testLogger();

// Capture events
const events = await capture(async (logger) => {
  const ctx = logger.startEvent({ event: 'test' });
  logger.enrich(ctx, userId('u_123'), sensitiveString('password', 'secret'));
  logger.checkpoint(ctx, 'payment_started');
  logger.finish(ctx, 'success');
  await logger.emit(ctx);
});

// Assert
assertEvent(events[0], 'user.id', 'u_123');
assertRedacted(events[0], 'attrs.password');
assertHasCheckpoint(events[0], 'payment_started');
```

## HTTP Middleware

For HTTP server instrumentation, import one of the supported middleware subpaths:

- `@astraive/loza/middleware/express`
- `@astraive/loza/middleware/koa`
- `@astraive/loza/middleware/fastify`
- `@astraive/loza/middleware/hono`
- `@astraive/loza/middleware/next`
- `@astraive/loza/middleware/http`

See [docs/middleware.md](docs/middleware.md) for usage examples and options.

## Run Tests

```bash
bun run test
bun run build
python ../../spec/conformance/runner.py --sdk javascript --group all
```

## Documentation

- [Instrumentation Guide](docs/business-instrumentation.md) — instrumenting checkout, payments, auth, jobs, queues, cron
- [docs/public-api.md](docs/public-api.md)
- [docs/middleware.md](docs/middleware.md)
- [docs/integrations.md](docs/integrations.md)

## Architecture

```
SDK (`loza`) -> HTTP -> Collector -> gRPC -> Cortex
```

SDKs are lightweight bridge connectors. Heavy processing (dedup, schema validation, PII redaction, sampling) happens in the collector.

## License

MIT
