import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { Logger } from '../src/core/logger.ts';
import {
  loza,
  configure,
  reset,
  startEvent,
  append,
  enrich,
  finish,
  finishError,
  emit,
  checkpoint,
  set,
  get,
  del,
  getGroup,
  merge,
  shutdown,
  startProcess,
  finishProcess,
  finishProcessError,
  startGroup,
  finishGroup,
  finishGroupError,
  groupHandle,
  timer,
  stopTimer,
  defaultLogger,
  Default,
  MemorySink,
  production,
  dev,
  test as testPreset,
  stdoutSink,
  memorySink,
  noopSink,
  userId,
  cartId,
  featureFlag,
  int,
  group,
  EventView,
  ConfigBuilder,
  createLoza,
  alias,
} from '../src/index.ts';

describe('Facade', () => {
  afterEach(async () => {
    await reset();
  });

  it('configure + startEvent + append + finish + emit works', async () => {
    const sink = memorySink();
    configure(production('checkout').withSink(sink));

    const ctx = startEvent({ event: 'checkout.request' });
    append(ctx, userId('u_123'), cartId('cart_456'));
    finish(ctx, 'success', int('status_code', 200));
    const encoded = await emit(ctx);

    assert.ok(encoded);
    assert.equal(sink.getLength(), 1);
    const parsed = JSON.parse(sink.getEvents()[0]);
    assert.equal(parsed.event, 'checkout.request');
    assert.equal(parsed.outcome, 'success');
    assert.equal(parsed.user.id, 'u_123');
    assert.equal(parsed.attrs.cart.id, 'cart_456');
    assert.equal(parsed.attrs.status_code, 200);
  });

  it('enrich works like append', async () => {
    const sink = memorySink();
    configure(dev('test').withSink(sink));

    const ctx = startEvent({ event: 'test' });
    enrich(ctx, userId('u1'));
    finish(ctx, 'success');
    await emit(ctx);

    const parsed = JSON.parse(sink.getEvents()[0]);
    assert.equal(parsed.user.id, 'u1');
  });

  it('set/get/delete/merge/getGroup work', () => {
    configure(dev('test'));
    const ctx = startEvent({ event: 'test' });
    set(ctx, 'user.id', 'u123');
    set(ctx, 'user.name', 'Alice');
    assert.equal(get(ctx, 'user.id'), 'u123');
    const group = getGroup(ctx, 'user');
    assert.equal(group.id, 'u123');
    assert.equal(group.name, 'Alice');
    del(ctx, 'user.id');
    assert.equal(get(ctx, 'user.id'), undefined);
    merge(ctx, { extra: 'value' });
    assert.equal(get(ctx, 'extra'), 'value');
  });

  it('checkpoint works', async () => {
    const sink = memorySink();
    configure(dev('test').withSink(sink));

    const ctx = startEvent({ event: 'test' });
    checkpoint(ctx, 'step1');
    checkpoint(ctx, 'step2', { key: 'value' });
    finish(ctx, 'success');
    await emit(ctx);

    const parsed = JSON.parse(sink.getEvents()[0]);
    assert.equal(parsed.checkpoints.length, 2);
    assert.equal(parsed.checkpoints[0].name, 'step1');
    assert.equal(parsed.checkpoints[1].name, 'step2');
  });

  it('finishError works', async () => {
    const sink = memorySink();
    configure(dev('test').withSink(sink));

    const ctx = startEvent({ event: 'test' });
    finishError(ctx, new Error('boom'));
    await emit(ctx);

    const parsed = JSON.parse(sink.getEvents()[0]);
    assert.equal(parsed.outcome, 'error');
    assert.ok(parsed.error);
    assert.equal(parsed.error.message, 'boom');
  });

  it('shutdown works', async () => {
    configure(dev('test'));
    await shutdown(); // should not throw
  });

  it('process/group/timer facade compatibility methods work', () => {
    configure(dev('test'));
    const ctx = startEvent({ event: 'test' });
    const p1 = startProcess(ctx, 'process.1');
    finishProcess(p1);
    const p2 = startProcess(ctx, 'process.2');
    finishProcessError(p2, new Error('boom'));
    const g1 = startGroup(ctx, 'group.1');
    finishGroup(g1);
    const g2 = startGroup(ctx, 'group.2');
    finishGroupError(g2, new Error('group-boom'));
    const t1 = timer(ctx, 'timer.1');
    stopTimer(t1);
    assert.equal(ctx.processes.length, 2);
    assert.equal(ctx.groups.length, 2);
    assert.equal(ctx.timers.length, 1);
  });

  it('group facade helper is reachable from the package root via groupHandle', () => {
    configure(dev('test'));
    const ctx = startEvent({ event: 'test' });
    const handle = groupHandle(ctx, 'public.group', int('n', 1));
    assert.ok(handle);
    assert.equal(typeof handle.finish, 'function');
    finishGroup(handle);
    assert.equal(ctx.groups.length, 1);
    assert.equal(ctx.groups[0].name, 'public.group');
    // The root-level `group` remains the Attr constructor, not the facade helper.
    assert.equal(group('k', []).kind, 'group');
  });

  it('defaultLogger returns Logger instance', () => {
    configure(dev('test'));
    const logger = defaultLogger();
    assert.ok(logger instanceof Logger);
  });
  it('Default shares the facade-configured logger', async () => {
    const sink = memorySink();
    configure(production('configured-service').withSink(sink));

    assert.equal(Default(), defaultLogger());
    await Default().info('through Default');

    assert.equal(sink.getLength(), 1);
    const parsed = JSON.parse(sink.getEvents()[0]);
    assert.equal(parsed.service, 'configured-service');
  });

  it('reset clears facade configuration and closes the previous sink', async () => {
    const events: string[] = [];
    let drained = false;
    let closed = false;
    const sink = {
      name: () => 'reset-test',
      write: (encoded: string) => {
        events.push(encoded);
      },
      flush: () => {},
      drain: () => {
        drained = true;
      },
      close: () => {
        closed = true;
      },
    };
    configure(production('configured-service').withSink(sink));
    const logger = defaultLogger();

    await Default().info('before reset');
    assert.equal(events.length, 1);

    await reset();

    assert.equal(drained, true);
    assert.equal(closed, true);
    assert.equal(defaultLogger(), logger);
    assert.notEqual(defaultLogger().getConfig().service, 'configured-service');
    await Default().info('after reset');
    assert.equal(events.length, 1);
  });

  it('production preset supports fluent builder', () => {
    const cfg = production('checkout').withVersion('1.2.0').withEnvironment('prod').withSink(memorySink()).build();
    assert.equal(cfg.service, 'checkout');
    assert.equal(cfg.version, '1.2.0');
    assert.equal(cfg.environment, 'prod');
  });

  it('ConfigBuilder implements Config', () => {
    const builder = dev('test');
    assert.ok(builder instanceof ConfigBuilder);
    // Can be passed directly to configure()
    configure(builder);
    const logger = defaultLogger();
    assert.equal(logger.getConfig().service, 'test');
  });

  it('sink factories work', () => {
    assert.equal(stdoutSink().name(), 'stdout');
    assert.equal(noopSink().name(), 'noop');
    assert.equal(memorySink().name(), 'memory');
  });

  it('EventView is exported', () => {
    assert.ok(EventView);
  });
});

describe('loza default instance', () => {
  afterEach(async () => {
    await reset();
  });

  it('loza is exported as a Logger instance', () => {
    assert.ok(loza instanceof Logger);
  });

  it('loza.configure + loza.startEvent + loza.finish + loza.emit works', async () => {
    const sink = memorySink();
    configure(production('checkout').withSink(sink));

    const ctx = loza.startEvent({ event: 'checkout.request' });
    loza.append(ctx, userId('u_123'));
    loza.finish(ctx, 'success', int('status_code', 200));
    const encoded = await loza.emit(ctx);

    assert.ok(encoded);
    assert.equal(sink.getLength(), 1);
    const parsed = JSON.parse(sink.getEvents()[0]);
    assert.equal(parsed.event, 'checkout.request');
    assert.equal(parsed.outcome, 'success');
    assert.equal(parsed.user.id, 'u_123');
  });

  it('loza.info works for immediate logs', async () => {
    const sink = memorySink();
    configure(dev('test').withSink(sink));

    await loza.info('server started');

    assert.equal(sink.getLength(), 1);
    const parsed = JSON.parse(sink.getEvents()[0]);
    assert.equal(parsed.event, 'server started');
  });

  it('loza.createLoza returns independent instance', () => {
    const logger = createLoza({ service: 'custom' });
    assert.ok(logger instanceof Logger);
    assert.equal(logger.getConfig().service, 'custom');
    assert.notEqual(logger, loza);
  });

  it('loza.alias creates same-service child with alias metadata', () => {
    configure(production('api').withSink(memorySink()));
    const audit = loza.alias('audit');
    assert.ok(audit instanceof Logger);
    assert.equal(audit.getConfig().service, 'api');
    assert.equal(audit.getConfig().alias, 'audit');
    assert.notEqual(audit, loza);
  });

  it('configure updates loza instance in-place', () => {
    configure(dev('first'));
    assert.equal(loza.getConfig().service, 'first');
    configure(dev('second'));
    assert.equal(loza.getConfig().service, 'second');
  });
});

describe('createLoza and alias', () => {
  afterEach(async () => {
    await reset();
  });

  it('createLoza returns independent Logger', () => {
    const logger = createLoza({ service: 'test-svc' });
    assert.ok(logger instanceof Logger);
    assert.equal(logger.getConfig().service, 'test-svc');
  });

  it('alias creates same-service Logger with alias metadata', () => {
    configure(production('api').withSink(memorySink()));
    const audit = alias('audit');
    assert.ok(audit instanceof Logger);
    assert.equal(audit.getConfig().service, 'api');
    assert.equal(audit.getConfig().alias, 'audit');
  });

  it('Logger.alias preserves service and does not mutate original', () => {
    const logger = new Logger({ service: 'api' });
    const child = logger.alias('child-svc');
    assert.equal(child.getConfig().service, 'api');
    assert.equal(child.getConfig().alias, 'child-svc');
    assert.equal(logger.getConfig().service, 'api');
    assert.equal(logger.getConfig().alias, '');
  });

  it('alias emits loza.alias without changing service', async () => {
    const sink = memorySink();
    const logger = new Logger({ service: 'api', sink });
    const audit = logger.alias('audit');
    await audit.info('permission changed');
    const parsed = JSON.parse(sink.getEvents()[0]);
    assert.equal(parsed.service, 'api');
    assert.equal(parsed.attrs.loza.alias, 'audit');
  });
});
