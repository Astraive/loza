# LOZA authentication and authorization

LOZA supports scoped API keys and opaque bearer tokens through `Authorization: Bearer`. Credentialed DSNs may use HTTP Basic authentication. Use the mechanism documented by the installed release; do not infer a custom header.

## Bearer API keys

The common key shape is:

```text
lz_{kind}_{env}_{key_id}_{secret}
```

- `sec`: backend/server credential.
- `pub`: browser/client credential with origin and reduced-permission restrictions.
- `local`: local development only; never use in production.

A bearer request typically includes the collector and environment scopes:

```bash
curl --fail-with-body -X POST "$COLLECTOR_URL/collectors/checkout/events" \
  -H "Authorization: Bearer ${LOZA_INGEST_TOKEN}" \
  -H "X-Loza-Env: prod" \
  -H 'Content-Type: application/json' \
  --data '[{"event":"checkout.request","kind":"http","service":"checkout","outcome":"success"}]'
```

The exact path, environment header, token shape, and accepted permissions are release-specific. Use `loza config print`, the installed API reference, and a disposable credential to verify them.

## Credentialed DSNs

A credentialed DSN places the Collector `key_id` and secret in URL userinfo and is converted to Basic auth by the SDK. Reserved characters in userinfo must be percent-encoded. DSN passwords must never appear in resolved URLs, debug output, logs, shell history, or committed configuration. Plain HTTP with credentials should be rejected except for explicitly local/insecure development.

## Scope and roles

Grant the minimum exact permission needed:

- `events:write` for ingestion;
- `events:read` for query, status (canonical), or tail access;
- `events:delete` for destructive deletion workflows;
- `schema:write` or `project:admin` for schema/admin operations;
- separate permissions for logs (`logs:read`, `logs:write`, `logs:edit`, `logs:delete`), traces (`traces:read`, `traces:write`), or metrics (`metrics:read`, `metrics:write`) when supported.

Constrain credentials by collector, environment, service, origin/source IP, payload size, request rate, and event rate where supported. Public credentials require an origin allowlist and must not receive administrative roles. Never use a browser key for a server or query credential.

### Canonical paths, `routePerm` vs `collectorPerm`, and global-only routes

- **Canonical collector-scoped paths**: New clients should call `/collectors/{collector}/...` with `X-Loza-Env` and a credential whose `CollectorGrants` match the target collector, environment, and required canonical permission (`collectorPerm`). Legacy unscoped root paths (`/<route>`) are registered only when `auth.default_collector` is configured.
- **`routePerm` vs `collectorPerm` differences**: Legacy root routes enforce `routePerm`, whereas canonical `/collectors/{collector}/...` routes enforce `collectorPerm` against `CollectorGrants`. Twelve routes use different permissions between the two modes — for example, `GET /status`, `POST /validate`, `GET /schema`, `GET /schema/fields`, `POST /schema/check`, `POST /schema/diff`, and `GET /schema/blueprint` require `status:read` or `schema:read` (`routePerm`) on legacy routes but `events:read` (`collectorPerm`) on canonical routes, while `PUT /error-groups/{fingerprint}/triage` and `POST /policy/validate` require `schema:write`/`schema:read` (`routePerm`) on legacy routes but `project:admin` (`collectorPerm`) on canonical routes.
- **Global-only routes (`scoped_operation_unsupported`)**: Eleven process-wide operations (`POST /sinks/{name}/test`, `POST /schema/publish`, `POST /schema/blueprint`, `POST /replay`, `POST /audit/pii`, `POST /retention/apply`, `GET /dlq`, `POST /dlq/replay`, `GET /dlq/{id}`, `POST /dlq/{id}/replay`, `DELETE /dlq/{id}`) return **HTTP `400`** with `{"error":"scoped_operation_unsupported"}` whenever called on `/collectors/{collector}/...` or by any principal carrying `CollectorGrants`. Provision an unscoped key (empty `CollectorGrants`) and call the legacy root route for these operations. See `docs/authorization.md` for the full matrix and route table.

## Credential precedence

For SDK credentials, the usual precedence is explicit code credentials, explicitly supplied DSN credentials, then environment credentials such as `LOZA_API_KEY` or `LOZA_DSN`. Confirm the installed SDK's release behavior before relying on precedence during rotation.

## Secret-handling rules

- Never send credentials in query parameters or event bodies.
- Never log `Authorization`, DSN userinfo, or raw tokens.
- Keep bearer and Basic credentials on TLS or a private authenticated channel.
- Rotate keys with an overlap window only when both old and new scopes are known.
- Use separate Collector auth and storage-encryption secrets.
- Validate both rejection without credentials and acceptance with a disposable least-privilege credential.
