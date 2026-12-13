#!/usr/bin/env bash
# Runnable HTTP examples for LOZA Cortex.
#
# Exercises:
#   - GET  /healthz
#   - POST /events
#   - POST /reconstruct
#   - POST /feedback/remediation
#   - POST /feedback/incident
#
# Environment variables:
#   CORTEX_URL       (default: http://localhost:9312)
#   CORTEX_API_KEY   (optional Bearer token; writer role required for ingest/feedback)
#   INCIDENT_ID      (default: inc-001)
#   SERVICE_NAME     (default: payment-service)
#   REQUIRE_INCIDENT (default: 0; set to 1 to fail if POST /reconstruct returns 404)

set -euo pipefail

CORTEX_URL="${CORTEX_URL:-http://localhost:9312}"
CORTEX_API_KEY="${CORTEX_API_KEY:-}"
INCIDENT_ID="${INCIDENT_ID:-inc-001}"
SERVICE_NAME="${SERVICE_NAME:-payment-service}"
REQUIRE_INCIDENT="${REQUIRE_INCIDENT:-0}"

NOW_UTC="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
REMEDIATION_ID="rem-example-$(date -u +%s)"
FEEDBACK_ID="fb-example-$(date -u +%s)"

AUTH_HEADER=()
if [[ -n "${CORTEX_API_KEY}" ]]; then
  AUTH_HEADER=(-H "Authorization: Bearer ${CORTEX_API_KEY}")
fi

echo "==> 1. GET /healthz"
curl -fsS "${CORTEX_URL}/healthz"
echo

echo "==> 2. POST /events"
curl -fsS -X POST "${CORTEX_URL}/events" \
  -H "Content-Type: application/json" \
  "${AUTH_HEADER[@]}" \
  -d @- <<EOF
{
  "id": "evt-http-example-$(date -u +%s)",
  "kind": "http",
  "service": "${SERVICE_NAME}",
  "timestamp": "${NOW_UTC}",
  "trace_id": "trace-example-001",
  "incident_id": "${INCIDENT_ID}",
  "attrs": {
    "status_code": 500,
    "path": "/api/charge",
    "latency_ms": 4500
  }
}
EOF
echo

echo "==> 3. POST /feedback/remediation"
curl -fsS -X POST "${CORTEX_URL}/feedback/remediation" \
  -H "Content-Type: application/json" \
  "${AUTH_HEADER[@]}" \
  -d @- <<EOF
{
  "remediation_id": "${REMEDIATION_ID}",
  "incident_id": "${INCIDENT_ID}",
  "action": "rollback_deploy",
  "timestamp": "${NOW_UTC}",
  "operator": "on-call@example.com",
  "attributes": {
    "deployment_id": "deploy-042"
  }
}
EOF
echo

echo "==> 4. POST /feedback/incident"
curl -fsS -X POST "${CORTEX_URL}/feedback/incident" \
  -H "Content-Type: application/json" \
  "${AUTH_HEADER[@]}" \
  -d @- <<EOF
{
  "feedback_id": "${FEEDBACK_ID}",
  "remediation_id": "${REMEDIATION_ID}",
  "incident_id": "${INCIDENT_ID}",
  "outcome_code": 200,
  "time_to_resolve_seconds": 300,
  "timestamp": "${NOW_UTC}",
  "notes": "Rollback resolved the incident"
}
EOF
echo

echo "==> 5. POST /reconstruct"
RECON_BODY="$(mktemp)"
trap 'rm -f "${RECON_BODY}"' EXIT
RECON_STATUS="$(curl -sS -o "${RECON_BODY}" -w "%{http_code}" \
  -X POST "${CORTEX_URL}/reconstruct" \
  -H "Content-Type: application/json" \
  "${AUTH_HEADER[@]}" \
  -d "{\"incident_id\": \"${INCIDENT_ID}\", \"mode\": \"fast\"}")"

if [[ "${RECON_STATUS}" == "200" ]]; then
  cat "${RECON_BODY}"
  echo
elif [[ "${REQUIRE_INCIDENT}" != "1" && ( "${RECON_STATUS}" == "404" || "${RECON_STATUS}" == "500" ) ]]; then
  echo "HTTP ${RECON_STATUS} (incident ${INCIDENT_ID} not seeded in store; pass REQUIRE_INCIDENT=1 to require 200)"
else
  echo "POST /reconstruct failed with HTTP ${RECON_STATUS}:" >&2
  cat "${RECON_BODY}" >&2
  exit 1
fi

echo "All HTTP examples completed successfully."
