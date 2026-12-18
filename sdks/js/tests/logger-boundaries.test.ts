import { describe, it } from 'bun:test';
import assert from 'node:assert/strict';
import {
  Logger,
  New,
  bindEvent,
  wrap,
  fromRequest,
  run,
  TryNew,
  Default,
  configure,
  reset,
} from '../src/core/logger.ts';
// biome-ignore lint/suspicious/noShadowRestrictedNames: LOZA String Attr constructor API
import { Event, String, Int } from '../src/core/event.ts';
import { MemorySink } from '../src/sinks/standard-sinks.ts';
import { sampleNone } from '../src/sampling/sampler.ts';
import { redact } from '../src/redaction/redactor.ts';
import { runWithEvent } from '../src/core/context.ts';

class FullSink {
  events: string[] = [];
  paused = false;
  name() {
    return 'full';
  }
  write(encoded: string) {
    this.events.push(encoded);
  }
  flush() {}
  close() {}
  drain() {}
  pause() {
    this.paused = true;
  }
  resume() {
    this.paused = false;
  }
  queueSize() {
    return this.events.length;
  }
  health() {
    return this.events.length >= 0;
  }
}

class FailingSink {
  name() {
    return 'failing';
  }
  write() {
    throw new Error('write failed');
  }
  flush() {}
  close() {}
}

class FailingCloseDrainSink {
  closeAttempts = 0;
  constructor(private readonly drainError: Error) {}
  name() {
    return 'failing-close-drain';
  }
  write() {}
  flush() {}
  drain() {
    throw this.drainError;
  }
  close() {
    this.closeAttempts++;
    throw new Error('close failed');
  }
}

class FailingCloseFlushSink {
  closeAttempts = 0;
  name() {
    return 'failing-close-flush';
  }
  write() {}
  flush() {
    throw this.flushError;
  }
  constructor(private readonly flushError: Error) {}
  close() {
    this.closeAttempts++;
    throw new Error('close failed');
  }
}

describe('Logger close failures', () => {
  it('attempts close after a drain error and preserves the drain error', async () => {
    const drainError = new Error('drain failed');
    const sink = new FailingCloseDrainSink(drainError);
    const logger = new Logger({ service: 'svc', sink });
    await assert.rejects(logger.close(), (error) => error === drainError);
    assert.equal(sink.closeAttempts, 1);
  });

  it('attempts close after a fallback flush error and preserves the flush error', async () => {
    const flushError = new Error('flush failed');
    const sink = new FailingCloseFlushSink(flushError);
    const logger = new Logger({ service: 'svc', sink });
    await assert.rejects(logger.close(), (error) => error === flushError);
    assert.equal(sink.closeAttempts, 1);
  });

  it('propagates a close error when drain succeeds', async () => {
    const closeError = new Error('close failed');
    const sink = {
      name: () => 'failing-close',
      write: () => {},
      flush: () => {},
      drain: () => {},
      close: () => {
        throw closeError;
      },
    };
    const logger = new Logger({ service: 'svc', sink });
    await assert.rejects(logger.close(), (error) => error === closeError);
  });
});
describe('Logger boundaries', () => {
  it('covers child aliases, event accessors, timing handles, and sink controls', async () => {
    const sink = new FullSink();
    const logger = new Logger({ service: 'svc', sink });
    const child = logger.child({ alias: 'child', version: '1' });
    const aliased = logger.alias('alias');
    assert.equal(child.getConfig().alias, 'child');
    assert.equal(aliased.getConfig().alias, 'alias');
    const ctx = logger.startEvent({ event: 'event', custom: [String('custom', 'value')] });
    logger.enrich(ctx, String('k.key', 'value'));
    logger.append(ctx, String('append', 'value'));
    logger.set(ctx, 'set', true);
    logger.merge(ctx, { merged: 1 });
    assert.equal(logger.get(ctx, 'k.key'), 'value');
    assert.deepEqual(logger.getGroup(ctx, 'k'), { key: 'value' });
    logger.delete(ctx, 'set');
    const process = logger.startProcess(ctx, 'process');
    logger.finishProcess(process, Int('status_code', 200));
    const group = logger.startGroup(ctx, 'group');
    logger.finishGroupError(group, new Error('group error'));
    const timer = logger.startTimer(ctx, 'timer');
    logger.stopTimer(timer);
    logger.finish(ctx, 'success');
    const encoded = await logger.emit(ctx);
    assert.ok(encoded);
    assert.equal(sink.events.length, 1);
    assert.equal(
      runWithEvent(ctx, () => logger.currentEvent()),
      ctx,
    );
    await logger.flush();
    await logger.drain();
    logger.pause();
    assert.equal(sink.paused, true);
    logger.resume();
    assert.equal(sink.paused, false);
    assert.equal(logger.queueSize(), 1);
    assert.equal(await logger.health(), true);
    await logger.close();
    await logger.shutdown();
  });

  it('covers runEvent, run, lifecycle outcomes, logging helpers, and cloning', async () => {
    const sink = new MemorySink();
    const logger = new Logger({ service: 'svc', sink, redactor: redact('secret') });
    await logger.debug('debug');
    await logger.info('info');
    await logger.notice('notice');
    await logger.warn('warn');
    await logger.error('error');
    await logger.fatal('fatal');
    await logger.event('event');
    await logger.track('track');
    await logger.audit('audit');
    await logger.security('security');
    await logger.metric('metric', 1);
    await logger.count('count', 2);
    await logger.gauge('gauge', 3);
    await logger.histogram('histogram', 4);
    await logger.breadcrumb('breadcrumb');

    await logger.runEvent({ event: 'success' }, (event) => {
      event.enrich(String('secret', 'value'));
    });
    await assert.rejects(
      () =>
        logger.runEvent({ event: 'failure' }, () => {
          throw new Error('failure');
        }),
      /failure/,
    );
    const finished = logger.startEvent({ event: 'finished' });
    finished.finish('success');
    await logger.runEvent({ event: 'already' }, (event) => {
      event.finish('success');
    });
    await logger.run(finished, () => {});
    const existingError = logger.startEvent({ event: 'existing-error' });
    await assert.rejects(
      () =>
        logger.run(existingError, () => {
          throw new Error('run failure');
        }),
      /run failure/,
    );

    const source = logger.startEvent({ event: 'source', traceId: 'trace' });
    const cloned = logger.cloneEvent(source);
    const linked = logger.linkEvent(source, 'linked', String('key', 'value'));
    assert.notEqual(cloned, source);
    assert.equal(linked.event, 'linked');
    await logger.drop(logger.startEvent({ event: 'drop' }), 'test');
    await logger.cancel(logger.startEvent({ event: 'cancel' }), 'test');
    await logger.abandon(logger.startEvent({ event: 'abandon' }), 'test');
    await logger.retry(logger.startEvent({ event: 'retry' }));
    await logger.partial(logger.startEvent({ event: 'partial' }));
    assert.ok(sink.getLength() >= 20);
  });

  it('covers request extraction and static/global helper paths', async () => {
    await reset();
    const sink = new MemorySink();
    const logger = new Logger({ service: 'svc', sink });
    const requestEvent = fromRequest(
      {
        method: 'post',
        path: '/checkout',
        route: { path: '/checkout/:id' },
        headers: {
          'x-request-id': 'req',
          traceparent: 'trace',
          'user-agent': 'ua',
          referer: '/from?x=1',
        },
      },
      logger,
    );
    assert.equal(requestEvent.method, 'POST');
    assert.equal(requestEvent.route, '/checkout/:id');
    const fallbackEvent = fromRequest(
      { httpMethod: 'get', url: '/fallback', headers: { referrer: '/ref?x=1' } },
      logger,
    );
    assert.equal(fallbackEvent.path, '/fallback');
    await run(requestEvent, () => {});
    await assert.rejects(
      () =>
        run(fallbackEvent, () => {
          throw 'primitive';
        }),
      (err) => err === 'primitive',
    );
    await Logger.bindEvent({ event: 'bound' }, () => {});
    await Logger.wrap('wrapped', () => {});
    await bindEvent({ event: 'bound-function' }, () => {});
    await wrap('wrapped-function', () => {});
    assert.ok(New({ service: 'new' }) instanceof Logger);
    assert.ok(TryNew({ service: 'try' }) instanceof Logger);
    configure(logger.getConfig());
    const defaultLogger = Default();
    assert.ok(defaultLogger instanceof Logger);
    const currentConfig = defaultLogger.getConfig();
    assert.throws(
      () =>
        configure({
          ...currentConfig,
          collectorUrl: 'http://collector',
          apiKey: 'secret',
        }),
      /credentials require HTTPS/,
    );
    assert.equal(Default(), defaultLogger);
    assert.equal(defaultLogger.getConfig().service, currentConfig.service);
    await reset();
  });

  it('marks sink delivery failures and handles sampler drops and no sinks', async () => {
    const failingEventLogger = new Logger({ service: 'svc', sink: new FailingSink() });
    const failed = failingEventLogger.startEvent({ event: 'failed' });
    failed.finish('success');
    await assert.rejects(() => failingEventLogger.emit(failed), { name: 'DeliveryError' });
    assert.equal(failed.getEventState(), 'delivery_failed');
    const droppedLogger = new Logger({ sampler: sampleNone(), sink: new MemorySink() });
    const dropped = droppedLogger.startEvent({ event: 'dropped' });
    dropped.finish('success');
    assert.equal(await droppedLogger.emit(dropped), null);
    const noSink = new Logger();
    assert.equal(await noSink.health(), true);
    await noSink.flush();
    await noSink.close();
    await noSink.drain();
    noSink.pause();
    noSink.resume();
    assert.equal(noSink.queueSize(), 0);
  });
});
