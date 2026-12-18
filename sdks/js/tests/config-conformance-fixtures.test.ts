import { describe, it } from 'bun:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { fromEnv, newClient } from '../src/index.ts';
import type { Config } from '../src/index.ts';

const MANAGED_ENV_VARS = [
  'HOME',
  'LOZA_JS_DEFAULTS',
  'LOZA_JS_CONFIG',
  'LOZA_DSN',
  'LOZA_SERVICE_NAME',
  'LOZA_SERVICE',
  'LOZA_SERVICE_VERSION',
  'LOZA_VERSION',
  'LOZA_ENVIRONMENT',
  'LOZA_ENV',
  'LOZA_RELEASE',
  'LOZA_NAMESPACE',
  'LOZA_LOG_LEVEL',
  'LOZA_LEVEL',
  'LOZA_API_KEY',
  'LOZA_COLLECTOR_API_KEY',
  'LOZA_COLLECTOR_URL',
  'LOZA_COLLECTOR_ENDPOINT',
  'LOZA_TIMEOUT',
  'SERVICE',
  'LOG_LEVEL',
  'API_KEY',
  'COLLECTOR_URL',
  'VERSION',
  'ENVIRONMENT',
  'RELEASE',
  'NAMESPACE',
];

const HERE = dirname(fileURLToPath(import.meta.url));
const SPEC_DIR = resolve(HERE, '..', '..', '..', 'spec');

function loadFixture<T>(relativePath: string): T {
  const raw = readFileSync(join(SPEC_DIR, relativePath), 'utf-8');
  return JSON.parse(raw) as T;
}

function writeYamlMap(filePath: string, data: Record<string, unknown>): void {
  mkdirSync(dirname(filePath), { recursive: true });
  const lines: string[] = [];
  for (const [k, v] of Object.entries(data)) {
    if (typeof v === 'string') {
      lines.push(`${k}: "${v}"`);
    } else if (typeof v === 'number' || typeof v === 'boolean') {
      lines.push(`${k}: ${v}`);
    }
  }
  writeFileSync(filePath, `${lines.join('\n')}\n`, 'utf-8');
}

function withIsolatedEnv(fn: (workDir: string, homeDir: string) => void): void {
  const savedEnv = new Map<string, string | undefined>();
  for (const key of MANAGED_ENV_VARS) {
    savedEnv.set(key, process.env[key]);
    delete process.env[key];
  }
  const savedCwd = process.cwd();
  const workDir = mkdtempSync(join(tmpdir(), 'loza-js-conformance-'));
  const homeDir = join(workDir, 'home');
  mkdirSync(homeDir, { recursive: true });

  try {
    process.env.HOME = homeDir;
    process.chdir(workDir);
    fn(workDir, homeDir);
  } finally {
    process.chdir(savedCwd);
    for (const [key, val] of savedEnv.entries()) {
      if (val === undefined) delete process.env[key];
      else process.env[key] = val;
    }
    rmSync(workDir, { recursive: true, force: true });
  }
}

describe('config conformance fixtures', () => {
  it('enforces four-layer precedence (env > code > file > defaults)', () => {
    interface PrecedenceFixture {
      cases: Array<{
        id: string;
        file_config: Record<string, unknown>;
        code_config: Record<string, string>;
        env: Record<string, string>;
        expected: Record<string, string>;
      }>;
    }

    const fixture = loadFixture<PrecedenceFixture>('fixtures/config/precedence.json');

    for (const tc of fixture.cases) {
      withIsolatedEnv((workDir) => {
        if (Object.keys(tc.file_config).length > 0) {
          writeYamlMap(join(workDir, 'loza.yaml'), tc.file_config);
        }
        for (const [k, v] of Object.entries(tc.env)) {
          process.env[k] = v;
        }

        const codeCfg: Partial<Config> = {};
        if (tc.code_config.service) codeCfg.service = tc.code_config.service;
        if (tc.code_config.collector_url) codeCfg.collectorUrl = tc.code_config.collector_url;
        if (tc.code_config.environment) codeCfg.environment = tc.code_config.environment;
        if (tc.code_config.level) codeCfg.level = tc.code_config.level;

        const resolved = fromEnv(Object.keys(codeCfg).length > 0 ? codeCfg : undefined);
        if (tc.expected.service) assert.equal(resolved.service, tc.expected.service, tc.id);
        if (tc.expected.collector_url) assert.equal(resolved.collectorUrl, tc.expected.collector_url, tc.id);
        if (tc.expected.environment) assert.equal(resolved.environment, tc.expected.environment, tc.id);
        if (tc.expected.level) assert.equal(resolved.level, tc.expected.level, tc.id);

        // Verify newClient also succeeds with the same precedence
        const client = newClient(Object.keys(codeCfg).length > 0 ? codeCfg : undefined);
        assert.ok(client);
      });
    }
  });

  it('discovers ~/.loza/config.yaml and prefers working-directory loza.yaml', () => {
    interface HomeDiscoveryFixture {
      home_relative_path: string;
      home_config: Record<string, unknown>;
      cwd_config: Record<string, unknown>;
      expected_home_only: Record<string, string>;
      expected_with_cwd: Record<string, string>;
    }

    const fixture = loadFixture<HomeDiscoveryFixture>('fixtures/config/home_config_discovery.json');

    withIsolatedEnv((_workDir, homeDir) => {
      writeYamlMap(join(homeDir, fixture.home_relative_path), fixture.home_config);
      const cfg = fromEnv();
      assert.equal(cfg.service, fixture.expected_home_only.service);
      assert.equal(cfg.collectorUrl, fixture.expected_home_only.collector_url);
      assert.equal(cfg.environment, fixture.expected_home_only.environment);
    });

    withIsolatedEnv((workDir, homeDir) => {
      writeYamlMap(join(homeDir, fixture.home_relative_path), fixture.home_config);
      writeYamlMap(join(workDir, 'loza.yaml'), fixture.cwd_config);
      const cfg = fromEnv();
      assert.equal(cfg.service, fixture.expected_with_cwd.service);
      assert.equal(cfg.collectorUrl, fixture.expected_with_cwd.collector_url);
    });
  });

  it('reads canonical LOZA_* env vars and ignores unprefixed env vars', () => {
    interface CanonicalEnvFixture {
      canonical_env: Record<string, string>;
      expected_canonical: Record<string, string>;
      unprefixed_env: Record<string, string>;
    }

    const fixture = loadFixture<CanonicalEnvFixture>('fixtures/config/canonical_env_vars.json');

    withIsolatedEnv(() => {
      for (const [k, v] of Object.entries(fixture.canonical_env)) {
        process.env[k] = v;
      }
      const cfg = fromEnv();
      assert.equal(cfg.service, fixture.expected_canonical.service);
      assert.equal(cfg.level, fixture.expected_canonical.level);
      assert.equal(cfg.apiKey, fixture.expected_canonical.api_key);
      assert.equal(cfg.collectorUrl, fixture.expected_canonical.collector_url);
    });

    withIsolatedEnv(() => {
      for (const [k, v] of Object.entries(fixture.unprefixed_env)) {
        process.env[k] = v;
      }
      const cfg = fromEnv();
      assert.notEqual(cfg.service, fixture.unprefixed_env.SERVICE);
      assert.notEqual(cfg.level, fixture.unprefixed_env.LOG_LEVEL);
      assert.notEqual(cfg.apiKey, fixture.unprefixed_env.API_KEY);
      assert.notEqual(cfg.collectorUrl, fixture.unprefixed_env.COLLECTOR_URL);
      assert.notEqual(cfg.version, fixture.unprefixed_env.VERSION);
      assert.notEqual(cfg.environment, fixture.unprefixed_env.ENVIRONMENT);
      assert.notEqual(cfg.release, fixture.unprefixed_env.RELEASE);
      assert.notEqual(cfg.namespace, fixture.unprefixed_env.NAMESPACE);
    });
  });

  it('defaults HTTP timeout to 5000ms', () => {
    interface DefaultTimeoutFixture {
      expected_timeout_ms: number;
    }

    const fixture = loadFixture<DefaultTimeoutFixture>('fixtures/config/default_timeout.json');

    withIsolatedEnv(() => {
      const cfg = fromEnv();
      assert.equal(cfg.timeoutMs, fixture.expected_timeout_ms);
    });
  });

  it('throws on malformed LOZA_DSN in fromEnv and newClient', () => {
    interface MalformedDsnFixture {
      invalid_dsns: string[];
    }

    const fixture = loadFixture<MalformedDsnFixture>('fixtures/config/malformed_dsn.json');

    for (const dsn of fixture.invalid_dsns) {
      withIsolatedEnv(() => {
        process.env.LOZA_DSN = dsn;
        assert.throws(() => fromEnv(), `fromEnv() should throw for LOZA_DSN=${dsn}`);
        assert.throws(() => newClient(), `newClient() should throw for LOZA_DSN=${dsn}`);
      });
    }
  });

  it('merges nested codeConfig async, security, collectorUrl, and LOZA_* env var overrides', () => {
    withIsolatedEnv(() => {
      process.env.LOZA_SERVICE_VERSION = '2.3.4';
      process.env.LOZA_ENV = 'staging';
      process.env.LOZA_RELEASE = 'rel-42';
      process.env.LOZA_NAMESPACE = 'payments';
      process.env.LOZA_COLLECTOR_ENDPOINT = 'https://endpoint.example.com';
      process.env.LOZA_COLLECTOR_API_KEY = 'secret-fallback-key';
      process.env.LOZA_LEVEL = 'debug';
      process.env.LOZA_TIMEOUT = '7500';

      const cfg = fromEnv({
        service: 'code-svc',
        collectorUrl: '',
        version: undefined,
        async: {
          enabled: true,
          queueSize: 1024,
          overflowPolicy: 'drop-oldest',
          workers: 2,
          maxBatchBytes: 65536,
          flushIntervalMs: 50,
        },
        security: {
          redactByDefault: false,
          allowPII: true,
          maxFieldBytes: 2048,
          maxEventBytes: 131072,
          maxAttrCount: 256,
          dropOversizedEvents: false,
        },
      });

      assert.equal(cfg.service, 'code-svc');
      assert.equal(cfg.version, '2.3.4');
      assert.equal(cfg.environment, 'staging');
      assert.equal(cfg.release, 'rel-42');
      assert.equal(cfg.namespace, 'payments');
      assert.equal(cfg.collectorUrl, 'https://endpoint.example.com');
      assert.equal(cfg.apiKey, 'secret-fallback-key');
      assert.equal(cfg.level, 'debug');
      assert.equal(cfg.timeoutMs, 7500);
      assert.equal(cfg.async.enabled, true);
      assert.equal(cfg.async.queueSize, 1024);
      assert.equal(cfg.security.redactByDefault, false);
      assert.equal(cfg.security.allowPII, true);
    });

    withIsolatedEnv(() => {
      process.env.LOZA_VERSION = '1.0.1';
      process.env.LOZA_TIMEOUT = 'not-a-number';
      const cfg = fromEnv({
        collectorUrl: 'loza://collector.example.com/my-app?env=prod&service=dsn-code-svc',
      });
      assert.equal(cfg.collectorUrl, 'https://collector.example.com:443');
      assert.equal(cfg.service, 'dsn-code-svc');
      assert.equal(cfg.environment, 'prod');
      assert.equal(cfg.version, '1.0.1');
      assert.equal(cfg.timeoutMs, 5000);
    });
  });
});
