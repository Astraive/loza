import * as loza from '../src/index.ts';

function getArg(name: string): string {
  const idx = process.argv.indexOf(name);
  if (idx === -1 || idx + 1 >= process.argv.length) return '';
  return process.argv[idx + 1] || '';
}

async function main() {
  const url = getArg('--url');
  const collector = getArg('--collector');
  if (!url) {
    console.error('missing --url');
    process.exit(2);
  }

  const client = new loza.CollectorClient({
    url,
    collectorName: collector || undefined,
    service: 'conformance',
    enableCompression: false,
  });

  // Public routes
  if (!(await client.health())) throw new Error('expected health=true');
  if (!(await client.ready())) throw new Error('expected ready=true');
  await client.version();

  // Data routes
  await client.status();
  await client.ingest([
    {
      schema_version: 'v1',
      event_version: 'v1',
      event_id: 'evt_1',
      timestamp: '2026-05-24T00:00:00Z',
      service: 'conformance',
      event: 'conformance.event',
      kind: 'event',
      level: 'info',
      outcome: 'success',
      event_state: 'finished',
    },
  ]);
  await client.validate({ event: 'conformance.event' });
  await client.query({ query: 'select 1' });
  await client.queryLql("service = 'conformance'", { limit: 10 });
  await client.tail({ limit: 5 });
  await client.delete({ event_id: 'evt_1' });
  await client.deleteByTenant('ten_1');
  await client.deleteByUser('usr_1');
  await client.keysCreate('conformance-key');
  await client.keysRevoke('key_1');
  await client.keysRotate('key_1');
  await client.sinksList();
  await client.policyValidate({ sample_rate: 1.0 });
  await client.schemaCheck({ event: 'conformance.event' });

  // Global routes
  await client.replay({ event_ids: ['evt_1'] });
  await client.dlqList({ limit: 5 });
  await client.dlqRead('dlq_1');
  await client.dlqReplay('dlq_1');
  await client.dlqReplayAll();
  await client.sinksTest('stdout');
  await client.schemaPublish({ schema: 'v1' });
  await client.retentionApply({ days: 7 });

  // Verify 5xx error is thrown (not swallowed)
  const failRes = await fetch(`${url}/__conformance/fail-next?status=500`, { method: 'POST' });
  if (!failRes.ok) throw new Error(`fail-next returned ${failRes.status}`);
  let threw = false;
  try {
    await client.query({ query: 'select 1' });
  } catch (err: any) {
    threw = err && err.statusCode === 500;
  }
  if (!threw) {
    throw new Error('expected JS CollectorClient to throw CollectorHttpError with statusCode=500');
  }
}

main().catch((err) => {
  console.error('js conformance failed:', err);
  process.exit(1);
});
