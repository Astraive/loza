"""Cortex model and event validators."""

from __future__ import annotations

import math
from typing import Any

from .models import GraphView, IncidentContext, Remediation, RemediationFeedback


def validate_cortex_event(event: dict[str, Any], strict: bool = False) -> list[str]:
    """Validate an event for cortex ingestion.

    Cortex events are identified by ``incident_id`` (see ``CortexEventSchema``
    and the cortex API models). ``event_id`` is accepted as a legacy alias so
    existing callers that still use it are not broken; ``incident_id`` is the
    documented, schema-aligned field.
    """
    errors: list[str] = []
    if not (event.get("incident_id") or event.get("event_id")):
        errors.append("missing incident_id")
    return errors


def is_valid_cortex_event(event: dict[str, Any]) -> bool:
    return len(validate_cortex_event(event)) == 0


def _valid_identifier(obj: Any, key: str) -> bool:
    if not isinstance(obj, dict):
        return False
    value = obj.get(key)
    return isinstance(value, str) and bool(value.strip())


def validate_incident_context(ctx: IncidentContext) -> None:
    """Validate required fields and confidence bounds on an IncidentContext."""
    if not isinstance(ctx.incident_id, str) or not ctx.incident_id.strip():
        raise ValueError("cortex: incident_id is required")
    if not isinstance(ctx.timestamp, str) or not ctx.timestamp.strip():
        raise ValueError("cortex: timestamp is required")
    if (
        isinstance(ctx.confidence, bool)
        or not isinstance(ctx.confidence, (int, float))
        or math.isnan(ctx.confidence)
        or ctx.confidence < 0.0
        or ctx.confidence > 1.0
    ):
        raise ValueError(f"cortex: confidence must be in [0.0, 1.0], got {ctx.confidence}")


def validate_graph_view(graph: GraphView) -> None:
    """Validate nodes and edges on a GraphView (supports canonical and legacy edge keys)."""
    for idx, node in enumerate(graph.nodes):
        if not _valid_identifier(node, "id"):
            raise ValueError(f"cortex: node {idx} missing or invalid 'id'")
    for idx, edge in enumerate(graph.edges):
        has_source = _valid_identifier(edge, "from_node_id") or _valid_identifier(edge, "source")
        has_target = _valid_identifier(edge, "to_node_id") or _valid_identifier(edge, "target")
        if not has_source:
            raise ValueError(f"cortex: edge {idx} missing 'from_node_id' or 'source'")
        if not has_target:
            raise ValueError(f"cortex: edge {idx} missing 'to_node_id' or 'target'")


def validate_remediation(remediation: Remediation) -> None:
    """Validate required fields on a Remediation."""
    if not isinstance(remediation.incident_id, str) or not remediation.incident_id.strip():
        raise ValueError("cortex: incident_id is required")
    if not isinstance(remediation.action, str) or not remediation.action.strip():
        raise ValueError("cortex: action is required")


def validate_remediation_feedback(feedback: RemediationFeedback) -> None:
    """Validate required fields on a RemediationFeedback."""
    if not isinstance(feedback.remediation_id, str) or not feedback.remediation_id.strip():
        raise ValueError("cortex: remediation_id is required")
    if not isinstance(feedback.incident_id, str) or not feedback.incident_id.strip():
        raise ValueError("cortex: incident_id is required")
    if not isinstance(feedback.outcome, str) or not feedback.outcome.strip():
        raise ValueError("cortex: outcome is required")
