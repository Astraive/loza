import { CortexClient } from '../../../sdks/js/src/cortex/client.ts';

function getArg(flag: string): string {
  const idx = process.argv.indexOf(flag);
  if (idx === -1 || idx + 1 >= process.argv.length) {
    throw new Error(`missing required argument ${flag}`);
  }
  return process.argv[idx + 1];
}

async function runScenario(fn: () => Promise<unknown>): Promise<{ ok: boolean; value?: unknown; error?: string }> {
  try {
    const value = await fn();
    return { ok: true, value };
  } catch (err: unknown) {
    return { ok: false, error: err instanceof Error ? err.message : String(err) };
  }
}

async function expectError(fn: () => Promise<unknown> | unknown): Promise<boolean> {
  try {
    await fn();
    return false;
  } catch {
    return true;
  }
}

async function main() {
  const url = getArg('--url');
  const unhealthyUrl = getArg('--unhealthy-url');
  const malformedUrl = getArg('--malformed-url');
  const apiKey = getArg('--api-key');

  const client = new CortexClient({ url, apiKey });
  const unauthClient = new CortexClient({ url });
  const bearerClient = new CortexClient({ url, apiKey, authHeader: 'Authorization' });
  const unhealthyClient = new CortexClient({ url: unhealthyUrl, apiKey });
  const malformedClient = new CortexClient({ url: malformedUrl, apiKey });

  const results: Record<string, unknown> = {};
  results.health_ok = await runScenario(() => client.health());
  results.ready_ok = await runScenario(() => client.ready());
  results.health_unhealthy_503 = await runScenario(() => unhealthyClient.health());
  results.ready_unhealthy_503 = await runScenario(() => unhealthyClient.ready());
  results.health_malformed_json = await runScenario(() => malformedClient.health());
  results.ready_malformed_legacy = await runScenario(() => malformedClient.ready());
  results.metrics_authenticated = await runScenario(() => client.metrics());
  results.metrics_unauthenticated = await runScenario(() => unauthClient.metrics());
  results.bearer_auth_health = await runScenario(() => bearerClient.health());
  results.reconstruct = await runScenario(async () => {
    const ctx = await client.reconstruct('inc-100', 'fast');
    return { incident_id: ctx.incident_id, confidence: ctx.confidence };
  });
  results.reconstruct_incident_mode = await runScenario(async () => {
    const ctx = await client.reconstructIncident('inc-100', 'deep');
    return { incident_id: ctx.incident_id, confidence: ctx.confidence };
  });
  results.similar_incidents_limit = await runScenario(async () => {
    const items = await client.similarIncidents('inc-100', 2);
    return { count: items.length };
  });
  results.service_graph_canonical = await runScenario(async () => {
    const graph = await client.serviceGraph('checkout', 2);
    return { nodes: graph.nodes.length, edges: graph.edges.length };
  });
  results.incident_graph_canonical = await runScenario(async () => {
    const graph = await client.incidentGraph('inc-100', 3);
    return { nodes: graph.nodes.length, edges: graph.edges.length };
  });
  results.record_remediation_204 = await runScenario(async () => {
    await client.recordRemediation({ incident_id: 'inc-100', action: 'rollback' });
    return true;
  });
  results.record_feedback_200_empty = await runScenario(async () => {
    await client.recordFeedback({ remediation_id: 'rem-1', incident_id: 'inc-100', outcome: 'success' });
    return true;
  });
  results.ingest_batch_202 = await runScenario(async () => {
    await client.ingestBatch([{ event_id: 'e1', event: 'test', kind: 'event', service: 'checkout' }]);
    return true;
  });
  results.reject_insecure_http_with_key = {
    ok: true,
    value: await expectError(() => new CortexClient({ url: 'http://cortex.example:9308', apiKey })),
  };
  results.reject_non_http_scheme = {
    ok: true,
    value: await expectError(() => new CortexClient({ url: 'ftp://cortex.example' })),
  };
  results.reject_embedded_credentials = {
    ok: true,
    value: await expectError(() => new CortexClient({ url: 'https://user:pass@cortex.example' })),
  };

  console.log(JSON.stringify(results));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
