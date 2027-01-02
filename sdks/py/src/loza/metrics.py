"""Compatibility shim re-exporting metrics symbols from ``loza.core.metric``."""

from __future__ import annotations

from .core.metric import (
    DEFAULT_HISTOGRAM_BUCKETS,
    MetricsCollector,
    MetricsSnapshot,
    NewMetricsCollector,
    PrometheusMetrics,
    RenderPrometheus,
)
from .core.metric import (
    _escape_label_value as _escape_label_value,
)
from .core.metric import (
    _format_labels as _format_labels,
)
from .core.metric import (
    _Histogram as _Histogram,
)

__all__ = [
    "DEFAULT_HISTOGRAM_BUCKETS",
    "MetricsCollector",
    "MetricsSnapshot",
    "NewMetricsCollector",
    "PrometheusMetrics",
    "RenderPrometheus",
]
