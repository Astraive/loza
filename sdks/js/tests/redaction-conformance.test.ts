import { describe, it } from 'bun:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import {
  createLoza,
  MemorySink,
  String as AttrString,
  production,
  defaultRedactor,
  noopRedactor,
  redactKeys,
  hashKeys,
  hashKeysWithSecret,
  HashKeys,
  HashKeysWithSecret,
  redactKeyPatterns,
  RedactKeyPatterns,
  redactValuePatterns,
  RedactValuePatterns,
  redactPatterns,
} from '../src/index.ts';

const fixturePath = fileURLToPath(new URL('../../../spec/fixtures/redaction/redaction-contract.json', import.meta.url));
const fixture = JSON.parse(fs.readFileSync(fixturePath, 'utf8'));

describe('Redaction Contract Conformance (JS)', () => {
  it('production() redacts all 14 default keys and compound keys by default', async () => {
    const sink = new MemorySink();
    const cfg = production('billing').withSink(sink).withAsync(false).build();
    const logger = createLoza(cfg);
    const ctx = logger.startEvent({ event: 'user.login' });
    for (const key of fixture.default_keys as string[]) {
      logger.enrich(ctx, AttrString(key, `secret-${key}`));
    }
    logger.enrich(
      ctx,
      AttrString('user_api_key', 'sk-live-123'),
      AttrString('x-api-key', 'sk-live-456'),
      AttrString('user.password', 'hunter2'),
      AttrString('db.password.reset', 'reset-tok'),
      AttrString('tokenizer_mode', 'bpe'),
    );
    logger.finish(ctx, 'success');
    await logger.emit(ctx);

    const emitted = JSON.parse(sink.getEvents()[0]);
    for (const key of fixture.default_keys as string[]) {
      assert.equal(emitted.attrs[key], fixture.redacted_value, `expected ${key} redacted`);
    }
    assert.equal(emitted.attrs.user_api_key, fixture.redacted_value);
    assert.equal(emitted.attrs['x-api-key'], fixture.redacted_value);
    assert.equal(emitted.user.password, fixture.redacted_value);
    assert.equal(emitted.attrs.db.password, fixture.redacted_value);
    assert.equal(emitted.attrs.tokenizer_mode, 'bpe');
  });

  it('supports explicit opt-out via allowPII, redactByDefault=false, and noopRedactor', async () => {
    for (const mode of ['allowPII', 'redactByDefault', 'noop'] as const) {
      const sink = new MemorySink();
      const cfg = production('billing').withSink(sink).withAsync(false).build();
      if (mode === 'allowPII') {
        cfg.security.allowPII = true;
      } else if (mode === 'redactByDefault') {
        cfg.security.redactByDefault = false;
      } else {
        cfg.redactor = noopRedactor();
      }
      const logger = createLoza(cfg);
      const ctx = logger.startEvent({ event: 'opt.out' });
      logger.enrich(ctx, AttrString('password', 'cleartext'));
      logger.finish(ctx, 'success');
      await logger.emit(ctx);

      const emitted = JSON.parse(sink.getEvents()[0]);
      assert.equal(emitted.attrs.password, 'cleartext', `expected opt-out mode ${mode} to preserve value`);
    }
  });

  it('matches all positive and negative key cases from shared fixture', () => {
    const r = defaultRedactor();
    for (const key of fixture.key_matching.default_redactor_positive as string[]) {
      const out = r({ [key]: 'sensitive' });
      assert.equal(out[key], fixture.redacted_value, `expected positive key ${key} to match`);
    }
    for (const key of fixture.key_matching.default_redactor_negative as string[]) {
      const out = r({ [key]: 'safe' });
      assert.equal(out[key], 'safe', `expected negative key ${key} NOT to match`);
    }
    for (const tc of fixture.key_matching.custom_key_cases) {
      const cr = redactKeys(...tc.wanted);
      for (const key of tc.match as string[]) {
        assert.equal(cr({ [key]: 'v' })[key], fixture.redacted_value, `expected ${key} to match ${tc.wanted}`);
      }
      for (const key of tc.no_match as string[]) {
        assert.equal(cr({ [key]: 'v' })[key], 'v', `expected ${key} NOT to match ${tc.wanted}`);
      }
    }
  });

  it('RedactKeyPatterns matches keys case-insensitively and rejects invalid regexes', () => {
    const r = RedactKeyPatterns(...fixture.key_patterns.patterns);
    assert.deepEqual(r(fixture.key_patterns.input), fixture.key_patterns.expected);
    for (const invalid of fixture.key_patterns.invalid_patterns as string[]) {
      assert.throws(() => redactKeyPatterns(invalid));
    }
    // Deprecated redactPatterns preserves key-matching behavior in JS.
    const legacy = redactPatterns(...fixture.key_patterns.patterns);
    assert.deepEqual(legacy(fixture.key_patterns.input), fixture.key_patterns.expected);
  });

  it('RedactValuePatterns matches string values case-sensitively and rejects invalid regexes', () => {
    const r = RedactValuePatterns(...fixture.value_patterns.patterns);
    assert.deepEqual(r(fixture.value_patterns.input), fixture.value_patterns.expected);
    for (const invalid of fixture.value_patterns.invalid_patterns as string[]) {
      assert.throws(() => redactValuePatterns(invalid));
    }
  });

  it('HashKeys uses LOZA_HASH_SECRET and outputs raw 64-char lowercase HMAC-SHA256 hex', () => {
    const prev = process.env[fixture.hashing.env_var];
    process.env[fixture.hashing.env_var] = fixture.hashing.secret;
    try {
      const out = HashKeys(fixture.hashing.key)({ [fixture.hashing.key]: fixture.hashing.value });
      assert.equal(out[fixture.hashing.key], fixture.hashing.expected_hmac_sha256);
      assert.notEqual(out[fixture.hashing.key], fixture.hashing.bare_sha256);
      assert.equal(out[fixture.hashing.key].length, 64);

      const explicit = HashKeysWithSecret(
        fixture.hashing.secret,
        fixture.hashing.key,
      )({
        [fixture.hashing.key]: fixture.hashing.value,
        safe_field: 'unchanged',
      });
      assert.equal(explicit[fixture.hashing.key], fixture.hashing.expected_hmac_sha256);
      assert.equal(explicit.safe_field, 'unchanged');

      const explicitBytes = hashKeysWithSecret(
        new TextEncoder().encode(fixture.hashing.secret),
        fixture.hashing.key,
      )({
        [fixture.hashing.key]: fixture.hashing.value,
        safe_field: 'unchanged',
      });
      assert.equal(explicitBytes[fixture.hashing.key], fixture.hashing.expected_hmac_sha256);
      assert.equal(explicitBytes.safe_field, 'unchanged');

      const emptyBytes = hashKeysWithSecret(
        new Uint8Array(0),
        fixture.hashing.key,
      )({
        [fixture.hashing.key]: fixture.hashing.value,
      });
      assert.equal(emptyBytes[fixture.hashing.key], fixture.hashing.expected_hmac_sha256);
    } finally {
      if (prev === undefined) delete process.env[fixture.hashing.env_var];
      else process.env[fixture.hashing.env_var] = prev;
    }

    // Delimiter-only wanted terms and keys are ignored safely without redacting.
    const delimRedactor = redactKeys('___', 'secret');
    assert.deepEqual(delimRedactor({ ___: 'keep', secret: 'hide' }), {
      ___: 'keep',
      secret: fixture.redacted_value,
    });

    // When LOZA_HASH_SECRET is unset, must use per-process random key, never bare SHA-256.
    const saved = process.env[fixture.hashing.env_var];
    delete process.env[fixture.hashing.env_var];
    try {
      const out1 = hashKeys(fixture.hashing.key)({ [fixture.hashing.key]: fixture.hashing.value });
      const out2 = hashKeysWithSecret('', fixture.hashing.key)({ [fixture.hashing.key]: fixture.hashing.value });
      assert.equal(out1[fixture.hashing.key], out2[fixture.hashing.key]);
      assert.notEqual(out1[fixture.hashing.key], fixture.hashing.bare_sha256);
      assert.match(out1[fixture.hashing.key], /^[a-f0-9]{64}$/);
    } finally {
      if (saved !== undefined) process.env[fixture.hashing.env_var] = saved;
    }
  });
});
