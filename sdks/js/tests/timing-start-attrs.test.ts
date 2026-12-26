import { afterEach, it } from 'node:test';
import assert from 'node:assert/strict';
import * as loza from '../src/index.ts';

afterEach(async () => {
  await loza.reset();
});

function newContext(): any {
  const sink = new loza.MemorySink();
  loza.configure(loza.test('catalog').withSink(sink));
  const logger = loza.createLoza({ service: 'catalog', sink });
  return logger.startEvent({ event: 'timing.start.attrs', kind: 'test' });
}

it('persists start-time attrs passed through withProcess/withGroup/withTimer', () => {
  const ctx = newContext();

  loza.withProcess(ctx, 'wrapped.process', () => {}, loza.string('phase', 'init'), loza.int('attempt', 2));
  loza.withGroup(ctx, 'wrapped.group', () => {}, loza.string('phase', 'group-init'));
  loza.withTimer(ctx, 'wrapped.timer', () => {}, loza.string('cache', 'miss'));

  assert.equal(ctx.processes.length, 1);
  assert.equal(ctx.processes[0].phase, 'init');
  assert.equal(ctx.processes[0].attempt, 2);
  assert.equal('attrs' in ctx.processes[0], false);

  assert.equal(ctx.groups.length, 1);
  assert.equal(ctx.groups[0].phase, 'group-init');
  assert.equal('attrs' in ctx.groups[0], false);

  assert.equal(ctx.timers.length, 1);
  assert.equal(ctx.timers[0].cache, 'miss');
  assert.equal('attrs' in ctx.timers[0], false);
});

it('persists start-time attrs passed through the step/phase/span aliases', () => {
  const ctx = newContext();

  loza.step(ctx, 'alias.step', loza.string('src', 'step')).finish();
  loza.phase(ctx, 'alias.phase', loza.string('src', 'phase')).finish();
  loza.span(ctx, 'alias.span', loza.string('src', 'span')).stop();

  assert.equal(ctx.processes[0].src, 'step');
  assert.equal('attrs' in ctx.processes[0], false);
  assert.equal(ctx.groups[0].src, 'phase');
  assert.equal('attrs' in ctx.groups[0], false);
  assert.equal(ctx.timers[0].src, 'span');
  assert.equal('attrs' in ctx.timers[0], false);
});

it('extracts status_code from start attrs and lets finish attrs override start attrs', () => {
  const ctx = newContext();

  loza.withProcess(ctx, 'wrapped.status', () => {}, loza.httpStatus(201), loza.string('k', 'start'));

  assert.equal(ctx.processes[0].status_code, 201);
  assert.equal(ctx.processes[0].k, 'start');
  assert.equal('attrs' in ctx.processes[0], false);

  const handle = loza.startProcess(ctx, 'override.process', loza.string('k', 'start'), loza.string('only_start', 1));
  handle.finish(loza.string('k', 'finish'));

  const entry = ctx.processes[1];
  assert.equal(entry.k, 'finish');
  assert.equal(entry.only_start, 1);
  assert.equal('attrs' in entry, false);
});
