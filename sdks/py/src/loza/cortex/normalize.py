"""Cortex model and event normalizers."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

from .models import GraphView, IncidentContext, Remediation, RemediationFeedback


def normalize_cortex_event(event: dict[str, Any]) -> dict[str, Any]:
    """Normalize an event for cortex ingestion."""
    return dict(event)


def _normalize_timestamp(ts: str) -> str:
    trimmed = ts.strip() if isinstance(ts, str) else ""
    if not trimmed:
        return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return trimmed


def normalize_incident_context(ctx: IncidentContext) -> IncidentContext:
    """Normalize an IncidentContext in place and return it."""
    ctx.incident_id = ctx.incident_id.strip() if isinstance(ctx.incident_id, str) else ""
    ctx.timestamp = _normalize_timestamp(ctx.timestamp)
    if isinstance(ctx.confidence, bool) or not isinstance(ctx.confidence, (int, float)):
        ctx.confidence = 0.0
    elif math.isnan(ctx.confidence) or ctx.confidence < 0.0:
        ctx.confidence = 0.0
    elif ctx.confidence > 1.0:
        ctx.confidence = 1.0
    else:
        ctx.confidence = float(ctx.confidence)
    ctx.related_services = [
        service.strip() for service in ctx.related_services if isinstance(service, str) and service.strip()
    ]
    return ctx


def normalize_graph_view(graph: GraphView) -> GraphView:
    """Normalize node IDs in a GraphView in place and return it."""
    for node in graph.nodes:
        if isinstance(node, dict) and isinstance(node.get("id"), str):
            node["id"] = node["id"].strip()
    return graph


def normalize_remediation(remediation: Remediation) -> Remediation:
    """Normalize a Remediation in place and return it."""
    remediation.remediation_id = (
        remediation.remediation_id.strip() if isinstance(remediation.remediation_id, str) else ""
    )
    remediation.incident_id = remediation.incident_id.strip() if isinstance(remediation.incident_id, str) else ""
    remediation.action = remediation.action.strip() if isinstance(remediation.action, str) else ""
    remediation.operator = remediation.operator.strip() if isinstance(remediation.operator, str) else ""
    remediation.timestamp = _normalize_timestamp(remediation.timestamp)
    return remediation


def normalize_remediation_feedback(feedback: RemediationFeedback) -> RemediationFeedback:
    """Normalize a RemediationFeedback in place and return it."""
    feedback.feedback_id = feedback.feedback_id.strip() if isinstance(feedback.feedback_id, str) else ""
    feedback.remediation_id = feedback.remediation_id.strip() if isinstance(feedback.remediation_id, str) else ""
    feedback.incident_id = feedback.incident_id.strip() if isinstance(feedback.incident_id, str) else ""
    feedback.outcome = feedback.outcome.strip() if isinstance(feedback.outcome, str) else ""
    feedback.notes = feedback.notes.strip() if isinstance(feedback.notes, str) else ""
    feedback.timestamp = _normalize_timestamp(feedback.timestamp)
    return feedback
