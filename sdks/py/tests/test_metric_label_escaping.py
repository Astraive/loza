"""Regression tests for Prometheus label-value escaping (issue #234)."""

from __future__ import annotations

import pytest


from loza import metrics as legacy_metrics
from loza.core import metric


@pytest.mark.parametrize("module", [metric, legacy_metrics])
def test_escape_label_value_preserves_literal_carriage_return(module) -> None:
    assert module._escape_label_value("a\rb") == "a\rb"
    # Existing escapes remain intact and introduced backslashes are not re-escaped.
    assert module._escape_label_value('a\\b\nc\r\n"d') == 'a\\\\b\\nc\r\\n\\"d'


@pytest.mark.parametrize("module", [metric, legacy_metrics])
def test_dropped_reason_preserves_literal_carriage_return_in_exposition(module) -> None:
    collector = module.MetricsCollector("checkout")
    collector.on_event_dropped("bad\rreason")

    rendered = collector.render_prometheus()

    assert 'checkout_events_dropped_total{reason="bad\rreason"} 1' in rendered


def test_legacy_metrics_shim_reexports_core_metric_symbols() -> None:
    assert legacy_metrics.__all__ == metric.__all__
    for name in metric.__all__:
        assert getattr(legacy_metrics, name) is getattr(metric, name)
    assert legacy_metrics._Histogram is metric._Histogram
    assert legacy_metrics._escape_label_value is metric._escape_label_value
    assert legacy_metrics._format_labels is metric._format_labels
