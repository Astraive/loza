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
#   REQUIRE_INCIDENT (default: 0; set to 1 to fail if incident-scoped calls do not return 200)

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
INGEST_BODY="$(mktemp)"
REM_BODY="$(mktemp)"
FB_BODY="$(mktemp)"
RECON_BODY="$(mktemp)"
trap 'rm -f "${INGEST_BODY}" "${REM_BODY}" "${FB_BODY}" "${RECON_BODY}"' EXIT
INGEST_STATUS="$(curl -sS -o "${INGEST_BODY}" -w "%{http_code}" \
  -X POST "${CORTEX_URL}/events" \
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
)"
if [[ "${INGEST_STATUS}" != "202" ]]; then
  echo "POST /events failed with HTTP ${INGEST_STATUS}:" >&2
  cat "${INGEST_BODY}" >&2
  if [[ "${INGEST_STATUS}" == "500" ]]; then
    echo "Hint: Cortex defaults to collector.source_of_truth=true (read-only event store). For standalone examples, start Cortex with CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false." >&2
  fi
  exit 1
fi
cat "${INGEST_BODY}"
echo

echo "==> 3. POST /feedback/remediation"
REM_STATUS="$(curl -sS -o "${REM_BODY}" -w "%{http_code}" \
  -X POST "${CORTEX_URL}/feedback/remediation" \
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
)"
if [[ "${REM_STATUS}" == "200" ]]; then
  cat "${REM_BODY}"
  echo
elif [[ "${REQUIRE_INCIDENT}" != "1" && ( "${REM_STATUS}" == "404" || "${REM_STATUS}" == "500" ) ]]; then
  echo "HTTP ${REM_STATUS} (incident ${INCIDENT_ID} not seeded in store; pass REQUIRE_INCIDENT=1 to require 200)"
else
  echo "POST /feedback/remediation failed with HTTP ${REM_STATUS}:" >&2
  cat "${REM_BODY}" >&2
  exit 1
fi

echo "==> 4. POST /feedback/incident"
FB_STATUS="$(curl -sS -o "${FB_BODY}" -w "%{http_code}" \
  -X POST "${CORTEX_URL}/feedback/incident" \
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
)"
if [[ "${FB_STATUS}" == "200" ]]; then
  cat "${FB_BODY}"
  echo
elif [[ "${REQUIRE_INCIDENT}" != "1" && ( "${FB_STATUS}" == "404" || "${FB_STATUS}" == "500" ) ]]; then
  echo "HTTP ${FB_STATUS} (incident ${INCIDENT_ID} not seeded in store; pass REQUIRE_INCIDENT=1 to require 200)"
else
  echo "POST /feedback/incident failed with HTTP ${FB_STATUS}:" >&2
  cat "${FB_BODY}" >&2
  exit 1
fi

echo "==> 5. POST /reconstruct"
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
