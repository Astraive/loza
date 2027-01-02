import { Logger } from '../../../sdks/js/src/core/logger.ts';
import { defaultConfig } from '../../../sdks/js/src/config/config.ts';
import {
  String as StringAttr,
  Int as IntAttr,
  Any as AnyAttr,
} from '../../../sdks/js/src/core/event.ts';
import type { Sink } from '../../../sdks/js/src/sinks/sink.ts';

class MemorySink implements Sink {
  events: string[] = [];
  name(): string { return 'memory'; }
  write(data: string): void { this.events.push(data); }
  flush(): void {}
  close(): void {}
  health(): boolean { return true; }
}

function buildDeepObject(levels: number): Record<string, any> {
  let cur: any = 'leaf';
  for (let i = levels; i >= 2; i--) {
    cur = { [`l${i}`]: cur };
  }
  return cur;
}

async function main() {
  const def = defaultConfig();

  // 1. Identical HTTP + timing + canonical fields fixture
  const httpSink = new MemorySink();
  const httpLogger = new Logger({
    ...defaultConfig(),
    service: 'parity-svc',
    version: '2.1.0',
    release: 'rel-2026-04-12',
    sink: httpSink,
  });
  const ev = httpLogger.startHTTPEvent({
    event: 'http.request',
    method: 'POST',
    path: '/v1/orders',
    route: '/v1/orders/:id',
    statusCode: 201,
    traceId: '0123456789abcdef0123456789abcdef',
    spanId: 'abcdef0123456789',
    parentId: '1122334455667788',
  });
  ev.checkpoint('validated', { step_tag: 'ok' });
  const proc = ev.startProcess('db_query');
  proc.finish(IntAttr('status_code', 200), StringAttr('table', 'orders'));
  const procErr = ev.startProcess('payment_charge');
  procErr.finishError(new Error('card declined'), StringAttr('provider', 'stripe'));
  const tmr = ev.startTimer('serialize');
  tmr.stop(StringAttr('format', 'json'));
  const grp = ev.startGroup('checkout');
  grp.finish(StringAttr('stage', 'final'));
  ev.finish('success');
  const httpRaw = await httpLogger.emit(ev);

  // 1b. Notice level
  const noticeSink = new MemorySink();
  const noticeLogger = new Logger({
    ...defaultConfig(),
    service: 'parity-svc',
    sink: noticeSink,
  });
  const noticeEv = noticeLogger.startEvent({ event: 'notice.check', level: 'notice' });
  noticeEv.finish('success');
  const noticeRaw = await noticeLogger.emit(noticeEv);

  // 1c. Tri-state error.retriable
  const retriableSink = new MemorySink();
  const retriableLogger = new Logger({
    ...defaultConfig(),
    service: 'parity-svc',
    sink: retriableSink,
  });
  const errUnsetEv = retriableLogger.startEvent({ event: 'err.unset' });
  errUnsetEv.finishError(new Error('unset'));
  const errUnsetRaw = await retriableLogger.emit(errUnsetEv);

  const errTrueEv = retriableLogger.startEvent({ event: 'err.true' });
  errTrueEv.finishError(Object.assign(new Error('retry'), { retriable: true }));
  const errTrueRaw = await retriableLogger.emit(errTrueEv);

  const errFalseEv = retriableLogger.startEvent({ event: 'err.false' });
  errFalseEv.finishError(Object.assign(new Error('noretry'), { retriable: false }));
  const errFalseRaw = await retriableLogger.emit(errFalseEv);

  // 2. Field truncation (> 4096 bytes)
  const truncSink = new MemorySink();
  const truncLogger = new Logger({
    ...defaultConfig(),
    service: 'parity-svc',
    sink: truncSink,
  });
  const truncEv = truncLogger.startEvent({ event: 'field.trunc' });
  truncEv.enrich(StringAttr('big_field', 'a'.repeat(5000)));
  truncEv.finish('success');
  const truncRaw = await truncLogger.emit(truncEv);

  // 3. Depth cap (12 levels -> <= 8)
  const depthSink = new MemorySink();
  const depthLogger = new Logger({
    ...defaultConfig(),
    service: 'parity-svc',
    sink: depthSink,
  });
  const depthEv = depthLogger.startEvent({ event: 'depth.cap' });
  depthEv.enrich(AnyAttr('deep', buildDeepObject(12)));
  depthEv.finish('success');
  const depthRaw = await depthLogger.emit(depthEv);

  // 4. Oversized event with default dropOversizedEvents=true
  const dropSink = new MemorySink();
  const dropLogger = new Logger({
    ...defaultConfig(),
    service: 'parity-svc',
    sink: dropSink,
  });
  const dropEv = dropLogger.startEvent({ event: 'oversized.drop' });
  for (let i = 0; i < 25; i++) {
    dropEv.enrich(StringAttr(`k${i}`, 'x'.repeat(4000)));
  }
  dropEv.finish('success');
  let dropErr = false;
  try {
    await dropLogger.emit(dropEv);
  } catch {
    dropErr = true;
  }

  // 5. Oversized event with dropOversizedEvents=false
  const noDropSink = new MemorySink();
  const noDropCfg = defaultConfig();
  noDropCfg.security.dropOversizedEvents = false;
  const noDropLogger = new Logger({
    ...noDropCfg,
    service: 'parity-svc',
    sink: noDropSink,
  });
  const noDropEv = noDropLogger.startEvent({ event: 'oversized.nodrop' });
  for (let i = 0; i < 25; i++) {
    noDropEv.enrich(StringAttr(`k${i}`, 'x'.repeat(4000)));
  }
  noDropEv.finish('success');
  let noDropErr = false;
  try {
    await noDropLogger.emit(noDropEv);
  } catch {
    noDropErr = true;
  }

  console.log(JSON.stringify({
    defaults: {
      max_event_bytes: def.security.maxEventBytes,
      max_field_bytes: def.security.maxFieldBytes,
      max_attrs_depth: def.security.maxAttrsDepth,
      drop_oversized_events: def.security.dropOversizedEvents,
    },
    http_timing_raw: httpRaw,
    notice_raw: noticeRaw,
    retriable_raw: {
      unset: errUnsetRaw,
      true: errTrueRaw,
      false: errFalseRaw,
    },
    field_truncation_raw: truncRaw,
    depth_cap_raw: depthRaw,
    oversized_drop: {
      emitted_count: dropSink.events.length,
      returned_error: dropErr,
    },
    oversized_no_drop: {
      emitted_count: noDropSink.events.length,
      returned_error: noDropErr,
    },
  }));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
