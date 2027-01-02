"""Cortex HTTP client for incident intelligence operations."""

from __future__ import annotations

import json
import urllib.request
from dataclasses import replace
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode

from loza.core.http_client import _validate_auth_requires_https, _validate_collector_endpoint
from .contract import (
    CORTEX_BEARER_AUTH_HEADER,
    CORTEX_BEARER_AUTH_PREFIX,
    CORTEX_DEFAULT_AUTH_HEADER,
    CORTEX_DEFAULT_ENDPOINT,
    CORTEX_DEFAULT_TIMEOUT_SECONDS,
    CORTEX_HEALTH_EXPECTED_BODY,
    CORTEX_HEALTH_PATH,
    CORTEX_INGEST_BATCH_PATH,
    CORTEX_MAX_RESPONSE_BYTES,
    CORTEX_METRICS_PATH,
    CORTEX_READY_EXPECTED_STATUS,
    CORTEX_READY_PATH,
    CORTEX_RECONSTRUCT_PATH,
    CORTEX_RECORD_FEEDBACK_PATH,
    CORTEX_RECORD_REMEDIATION_PATH,
)
from .models import GraphView, IncidentContext, Remediation, RemediationFeedback
from .normalize import (
    normalize_graph_view,
    normalize_incident_context,
    normalize_remediation,
    normalize_remediation_feedback,
)
from .validate import (
    validate_graph_view,
    validate_incident_context,
    validate_remediation,
    validate_remediation_feedback,
)

MAX_RESPONSE_BYTES = CORTEX_MAX_RESPONSE_BYTES


class CortexClient:
    """Client for the Cortex incident intelligence API.

    Provides methods for incident reconstruction, graph queries,
    similar incident lookup, and remediation recording.

    Example::

        from loza.cortex import CortexClient

        cortex = CortexClient("http://localhost:9312")
        if cortex.health():
            ctx = cortex.reconstruct("inc-123")
            print(ctx.causal_chain)
    """

    def __init__(
        self,
        endpoint: str = CORTEX_DEFAULT_ENDPOINT,
        api_key: str = "",
        auth_header: str = CORTEX_DEFAULT_AUTH_HEADER,
        timeout: float = CORTEX_DEFAULT_TIMEOUT_SECONDS,
        max_response_bytes: int = MAX_RESPONSE_BYTES,
    ) -> None:
        _validate_collector_endpoint(endpoint)
        _validate_auth_requires_https(endpoint, api_key=api_key)
        self.endpoint = endpoint.rstrip("/")
        self.api_key = api_key
        self.auth_header = auth_header or CORTEX_DEFAULT_AUTH_HEADER
        self.timeout = timeout
        self.max_response_bytes = max(1, max_response_bytes)

    def _headers(self) -> dict[str, str]:
        headers = {"content-type": "application/json"}
        if self.api_key:
            if self.auth_header.lower() == CORTEX_BEARER_AUTH_HEADER.lower():
                if self.api_key.lower().startswith(CORTEX_BEARER_AUTH_PREFIX.lower()):
                    headers[self.auth_header] = self.api_key
                else:
                    headers[self.auth_header] = f"{CORTEX_BEARER_AUTH_PREFIX}{self.api_key}"
            else:
                headers[self.auth_header] = self.api_key
        return headers

    def _get(self, path: str) -> dict:
        url = f"{self.endpoint}{path}"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return json.loads(self._read_response(resp))

    def _get_text(self, path: str) -> tuple[int, str]:
        url = f"{self.endpoint}{path}"
        req = urllib.request.Request(url, headers=self._headers(), method="GET")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            status = getattr(resp, "status", 200)
            return int(status), self._read_response(resp).decode("utf-8")

    def _post(self, path: str, body: dict | None = None) -> dict:
        url = f"{self.endpoint}{path}"
        data = json.dumps(body or {}).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=self._headers(), method="POST")
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            raw = self._read_response(resp)
            if raw.strip():
                return json.loads(raw)
            return {}

    def _read_response(self, resp) -> bytes:
        raw = resp.read(self.max_response_bytes + 1)
        if len(raw) > self.max_response_bytes:
            raise ValueError(f"response exceeds {self.max_response_bytes} bytes")
        return raw

    def health(self) -> bool:
        """Check if cortex is healthy."""
        try:
            status, body = self._get_text(CORTEX_HEALTH_PATH)
            return status == 200 and body.strip() == CORTEX_HEALTH_EXPECTED_BODY
        except (URLError, HTTPError, OSError, ValueError, UnicodeDecodeError):
            return False

    def ready(self) -> bool:
        """Check if cortex is ready to accept requests."""
        try:
            status, body = self._get_text(CORTEX_READY_PATH)
            if status != 200:
                return False
            parsed = json.loads(body)
            return isinstance(parsed, dict) and parsed.get("status") == CORTEX_READY_EXPECTED_STATUS
        except (URLError, HTTPError, OSError, ValueError, UnicodeDecodeError):
            return False

    def metrics(self) -> str:
        """Fetch Prometheus metrics from cortex."""
        _, body = self._get_text(CORTEX_METRICS_PATH)
        return body

    @staticmethod
    def _to_incident_context(resp: dict, incident_id: str) -> IncidentContext:
        """Map a reconstruct response payload to a normalized, validated ``IncidentContext``."""
        if not isinstance(resp, dict):
            raise ValueError("cortex: incident context response must be a JSON object")
        ctx = IncidentContext(
            incident_id=resp.get("incident_id", incident_id),
            timestamp=resp.get("timestamp", ""),
            causal_chain=resp.get("causal_chain", []),
            related_services=resp.get("related_services", []),
            symptoms=resp.get("symptoms", []),
            suggested_actions=resp.get("suggested_actions", []),
            confidence=resp.get("confidence", 0.0),
            similar_incidents=resp.get("similar_incidents"),
            explain=resp.get("explain", ""),
            explain_report=resp.get("explain_report"),
        )
        normalize_incident_context(ctx)
        validate_incident_context(ctx)
        return ctx

    def reconstruct(
        self,
        incident_id: str,
        mode: str = "fast",
    ) -> IncidentContext:
        """Reconstruct an incident timeline with root cause analysis.

        Args:
            incident_id: The incident to reconstruct.
            mode: Reconstruction mode - "fast" (pattern match) or "deep" (full causal analysis).
        """
        resp = self._post(CORTEX_RECONSTRUCT_PATH, {"incident_id": incident_id, "mode": mode})
        return self._to_incident_context(resp, incident_id)

    def reconstruct_incident(
        self,
        incident_id: str,
        mode: str = "fast",
    ) -> IncidentContext:
        """Reconstruct an incident using the URL-param variant."""
        query = urlencode({"mode": mode})
        resp = self._post(
            f"/incidents/{quote(incident_id, safe='')}/reconstruct?{query}",
            {"mode": mode},
        )
        return self._to_incident_context(resp, incident_id)

    def service_graph(
        self,
        service: str,
        depth: int = 3,
    ) -> GraphView:
        """Fetch the dependency graph for a service."""
        depth = _clamp_positive_int(depth, 3, 100)
        resp = self._get(f"/graph/service/{quote(service, safe='')}?{urlencode({'depth': depth})}")
        if not isinstance(resp, dict):
            raise ValueError("cortex: graph view response must be a JSON object")
        graph = GraphView(
            nodes=resp.get("nodes", []),
            edges=resp.get("edges", []),
        )
        normalize_graph_view(graph)
        validate_graph_view(graph)
        return graph

    def incident_graph(
        self,
        incident_id: str,
        depth: int = 3,
    ) -> GraphView:
        """Fetch the graph for a specific incident."""
        depth = _clamp_positive_int(depth, 3, 100)
        resp = self._get(f"/graph/incident/{quote(incident_id, safe='')}?{urlencode({'depth': depth})}")
        if not isinstance(resp, dict):
            raise ValueError("cortex: graph view response must be a JSON object")
        graph = GraphView(
            nodes=resp.get("nodes", []),
            edges=resp.get("edges", []),
        )
        normalize_graph_view(graph)
        validate_graph_view(graph)
        return graph

    def record_remediation(self, remediation: Remediation) -> None:
        """Record a remediation action taken for an incident."""
        normalized = normalize_remediation(replace(remediation))
        validate_remediation(normalized)
        self._post(
            CORTEX_RECORD_REMEDIATION_PATH,
            {
                "remediation_id": normalized.remediation_id,
                "incident_id": normalized.incident_id,
                "action": normalized.action,
                "timestamp": normalized.timestamp,
                "operator": normalized.operator,
                "attributes": normalized.attributes,
            },
        )

    def record_feedback(self, feedback: RemediationFeedback) -> None:
        """Record feedback on whether a remediation was successful."""
        normalized = normalize_remediation_feedback(replace(feedback))
        validate_remediation_feedback(normalized)
        self._post(
            CORTEX_RECORD_FEEDBACK_PATH,
            {
                "feedback_id": normalized.feedback_id,
                "remediation_id": normalized.remediation_id,
                "incident_id": normalized.incident_id,
                "outcome": normalized.outcome,
                "time_to_resolve_seconds": normalized.time_to_resolve_seconds,
                "timestamp": normalized.timestamp,
                "notes": normalized.notes,
            },
        )

    def similar_incidents(self, incident_id: str, limit: int = 10) -> list[dict]:
        """Find incidents similar to the given one."""
        limit = _clamp_positive_int(limit, 10, 1000)
        resp = self._post(
            CORTEX_RECONSTRUCT_PATH,
            {
                "incident_id": incident_id,
                "mode": "fast",
                "limit": limit,
            },
        )
        ctx = self._to_incident_context(resp, incident_id)
        results = ctx.similar_incidents or []
        return results[:limit] if limit > 0 else results

    def ingest_batch(self, events: list[dict]) -> None:
        """Ingest a batch of events directly into cortex."""
        self._post(CORTEX_INGEST_BATCH_PATH, {"events": events})

    def ingest_event(self, event: dict) -> None:
        """Ingest a single event directly into cortex."""
        self._post("/events", event)

    def ingest_jsonl(self, events: list[dict]) -> None:
        """Ingest events as a JSONL stream into cortex."""
        url = f"{self.endpoint}/events/jsonl"
        data = "\n".join(json.dumps(e, separators=(",", ":")) for e in events).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data,
            headers={**self._headers(), "content-type": "application/x-ndjson"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            self._read_response(resp)


def _clamp_positive_int(value: int, default: int, maximum: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    if parsed <= 0:
        return default
    return min(parsed, maximum)
