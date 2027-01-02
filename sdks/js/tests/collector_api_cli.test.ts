import { afterEach, it } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import * as loza from '../src/index.ts';

afterEach(async () => {
  await loza.reset();
});

it('covers collector and cortex client families', async () => {
  const collectorServer = http.createServer((req, res) => {
    const url = new URL(req.url || '/', 'http://localhost');
    const path = url.pathname;
    const method = req.method || 'GET';
    const writeJson = (status: number, obj: any) => {
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(obj));
    };
    if (path === '/health' || path === '/ready') return writeJson(200, { status: 'ok' });
    if (path === '/version') return writeJson(200, { version: '0.2.0', ingest_api_version: 'v1', schema_version: 'v1', event_version: 'v1' });
    if (path === '/validate') return writeJson(200, { valid: true });
    if (path === '/events' && method === 'POST') return writeJson(200, { accepted: 1, rejected: 0, invalid: 0 });
    if (path === '/query') return writeJson(200, { rows: [] });
    if (path === '/tail' && method === 'GET') return writeJson(200, { events: [] });
    if (path.match(/^\/events\/[^/]+$/) && method === 'DELETE') return writeJson(200, { deleted: 1 });
    if (path.match(/^\/events\/by-tenant\/[^/]+$/) && method === 'DELETE') return writeJson(200, { deleted: 1 });
    if (path.match(/^\/events\/by-user\/[^/]+$/) && method === 'DELETE') return writeJson(200, { deleted: 1 });
    if (path === '/replay') return writeJson(202, { replayed: 1 });
    if (path === '/dlq') return writeJson(200, { events: [] });
    if (path.match(/^\/dlq\/[^/]+$/) && !path.endsWith('/replay')) return writeJson(200, { entry: {} });
    if (path.match(/^\/dlq\/[^/]+\/replay$/)) return writeJson(200, { replayed: 1 });
    if (path === '/keys' && method === 'POST') return writeJson(201, { id: 'k_1' });
    if (path.match(/^\/keys\/[^/]+$/) && method === 'DELETE') return writeJson(200, { revoked: true });
    if (path.match(/^\/keys\/[^/]+\/rotate$/)) return writeJson(200, { rotated: true });
    if (path === '/sinks') return writeJson(200, { sinks: [] });
    if (path.match(/^\/sinks\/[^/]+\/test$/)) return writeJson(200, { status: 'healthy' });
    if (path === '/policy/validate') return writeJson(200, { valid: true, errors: [] });
    if (path === '/schema/check') return writeJson(200, { valid: true });
    if (path === '/schema/publish') return writeJson(200, { published: true });
    if (path === '/retention/apply') return writeJson(200, { applied: true });
    writeJson(404, { error: 'not_found' });
  });
  await new Promise<void>((resolve) => collectorServer.listen(0, resolve));
  const collectorPort = (collectorServer.address() as any).port;
  const collector = new loza.CollectorClient({ url: `http://127.0.0.1:${collectorPort}`, enableCompression: false });

  assert.equal(await collector.health(), true);
  assert.equal(await collector.ready(), true);
  assert.equal((await collector.version()).version, '0.2.0');
  assert.equal((await collector.validate({ event: 'catalog.validate' })).valid, true);
  await collector.ingest([{ event_id: 'evt_1', event: 'catalog.ingest' }]);
  await collector.query({ query: 'select 1' });
  await collector.tail({ limit: 1 });
  await collector.delete({ event_id: 'evt_1' });
  await collector.delete({ tenant_id: 't_1' });
  await collector.delete({ user_id: 'u_1' });
  await collector.replay({ event_ids: ['evt_1'] });
  await collector.dlqList({ limit: 1 });
  await collector.dlqRead('dlq_1');
  await collector.dlqReplay('dlq_1');
  await collector.keysCreate('catalog');
  await collector.keysRevoke('key_1');
  await collector.keysRotate('key_1');
  await collector.sinksList();
  await collector.sinksTest('stdout');
  assert.equal((await collector.policyValidate({ sample_rate: 1.0 })).valid, true);
  assert.equal((await collector.schemaCheck({ event: 'verification' })).valid, true);
  assert.equal((await collector.schemaPublish({ schema: 'v1' })).published, true);
  assert.equal((await collector.retentionApply({ days: 7 })).applied, true);
  await new Promise<void>((resolve) => collectorServer.close(() => resolve()));

  const cortexServer = http.createServer((req, res) => {
    const path = req.url || '/';
    const writeJson = (status: number, obj: any) => {
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(obj));
    };
    if (path === '/healthz' || path === '/readyz') return writeJson(200, { status: 'ok', ready: true });
    if (path.startsWith('/graph/')) return writeJson(200, { nodes: [{ id: 'checkout' }], edges: [] });
    writeJson(200, {
      incident_id: 'inc_123',
      timestamp: '2026-05-23T00:00:00Z',
      confidence: 0.9,
      related_services: ['checkout'],
      related_events: [],
      causal_chain: [],
      similar_past_incidents: [],
      suggested_remediations: [],
      symptoms: [],
      explain: 'ok',
    });
  });
  await new Promise<void>((resolve) => cortexServer.listen(0, resolve));
  const cortexPort = (cortexServer.address() as any).port;
  const cortex = new loza.CortexClient({ url: `http://127.0.0.1:${cortexPort}` });

  assert.equal(await cortex.health(), true);
  assert.equal(await cortex.ready(), true);
  assert.equal((await cortex.reconstruct('inc_123')).incident_id, 'inc_123');
  assert.equal((await cortex.similarIncidents('inc_123')).length, 0);
  assert.equal((await cortex.serviceGraph('checkout')).nodes[0].id, 'checkout');
  assert.equal((await cortex.incidentGraph('inc_123')).nodes[0].id, 'checkout');
  await cortex.recordRemediation({ incident_id: 'inc_123', action: 'restart' });
  await cortex.recordFeedback({ incident_id: 'inc_123', outcome: 'success' });
  await cortex.ingestBatch([{ event: 'catalog' }]);
  await cortex.ingestJsonl([{ event: 'catalog' }]);
  await new Promise<void>((resolve) => cortexServer.close(() => resolve()));
});

it('scopes data routes, keeps global routes unscoped, sets JSON Content-Type, throws on 4xx/5xx, and caps response size', async () => {
  const seen: Array<{ method: string; path: string; contentType: string | undefined }> = [];
  const server = http.createServer((req, res) => {
    const url = new URL(req.url || '/', 'http://localhost');
    seen.push({
      method: req.method || 'GET',
      path: url.pathname,
      contentType: req.headers['content-type'],
    });
    if (url.pathname === '/collectors/prod-east/events' && req.method === 'POST') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ accepted: 1, rejected: 0, invalid: 0 }));
      return;
    }
    if (url.pathname === '/dlq/replay' && req.method === 'POST') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ replayed: 2 }));
      return;
    }
    if (url.pathname === '/dlq/dlq_1/replay' && req.method === 'POST') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ replayed: 1 }));
      return;
    }
    if (url.pathname === '/collectors/prod-east/keys/key_1' && req.method === 'DELETE') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ revoked: true }));
      return;
    }
    if (url.pathname === '/collectors/prod-east/sinks' && req.method === 'GET') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ sinks: [] }));
      return;
    }
    if (url.pathname === '/collectors/prod-east/query' && req.method === 'POST') {
      res.writeHead(500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'internal_error' }));
      return;
    }
    if (url.pathname === '/collectors/prod-east/status' && req.method === 'GET') {
      const oversized = Buffer.alloc(10 * 1024 * 1024 + 64, 0x61);
      res.writeHead(200, { 'Content-Type': 'application/json', 'Content-Length': String(oversized.length) });
      res.end(oversized);
      return;
    }
    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'not_found' }));
  });
  await new Promise<void>((resolve) => server.listen(0, resolve));
  const port = (server.address() as any).port;
  try {
    const client = new loza.CollectorClient({
      url: `http://127.0.0.1:${port}`,
      collectorName: 'prod-east',
      enableCompression: false,
    });

    await client.ingest([{ event_id: 'evt_1', event: 'test.event' }]);
    await client.dlqReplay('dlq_1');
    await client.dlqReplayAll();
    await client.keysRevoke('key_1');
    await client.sinksList();

    const ingestReq = seen.find((r) => r.path === '/collectors/prod-east/events');
    assert.ok(ingestReq, 'expected scoped /collectors/prod-east/events');
    assert.equal(ingestReq?.contentType, 'application/json');
    assert.ok(seen.some((r) => r.method === 'DELETE' && r.path === '/collectors/prod-east/keys/key_1'), 'expected scoped DELETE /collectors/prod-east/keys/key_1');
    assert.ok(seen.some((r) => r.method === 'GET' && r.path === '/collectors/prod-east/sinks'), 'expected scoped GET /collectors/prod-east/sinks');
    assert.ok(seen.some((r) => r.method === 'POST' && r.path === '/dlq/dlq_1/replay'), 'expected unscoped POST /dlq/dlq_1/replay');
    assert.ok(seen.some((r) => r.method === 'POST' && r.path === '/dlq/replay'), 'expected unscoped POST /dlq/replay');

    await assert.rejects(
      () => client.query({ query: 'select 1' }),
      (err: any) => err && err.statusCode === 500,
    );

    await assert.rejects(
      () => client.status(),
      /exceeds 10485760 bytes/,
    );
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

