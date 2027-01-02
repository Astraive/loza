from __future__ import annotations

# This module acts as a compatibility layer and re-exports from the authoritative loza-spec contract.
# Do NOT add new constants here—all definitions come from loza-spec/generated/python/loza_contract.py

import sys
import logging
import importlib.machinery
import importlib.util
from pathlib import Path

logger = logging.getLogger(__name__)


def _validate_flexible_json_bytes_unavailable(raw: bytes, strict: bool) -> None:
    """Callable fallback for backup contracts that omit ``validate_flexible_json_bytes``.

    The symbol is part of this module's public ``__all__``. Resolving it to ``None``
    would leave an exported-but-uncallable name that raises ``TypeError`` at call
    time. Keeping a real callable preserves the API and fails with an actionable
    error instead.
    """
    raise NotImplementedError(
        "validate_flexible_json_bytes is not available in the bundled backup contract; "
        "install loza-spec to enable flexible JSON byte validation."
    )


# Only a genuinely missing dependency may trigger fallback. Any other
# import-time failure (NameError, bad constant, validation error, ...) must
# propagate instead of silently running against a stale contract.
try:
    from loza_contract import (
        LOZA_SPEC_VERSION,
        LOZA_INGEST_API_VERSION,
        LOZA_EVENT_VERSION,
        MAX_EVENT_BYTES,
        MAX_BATCH_EVENTS,
        MAX_BATCH_BYTES,
        MAX_ATTRS_DEPTH,
        MAX_ATTR_KEY_LENGTH,
        MAX_ATTR_VALUE_LENGTH,
        MAX_ERROR_STACK_LENGTH,
        TRANSPORT_DEFAULTS,
        DEFAULT_CONTENT_TYPE,
        DEFAULT_ENCODING,
        DEFAULT_COMPRESSION,
        DEFAULT_NDJSON,
        DEFAULT_BATCH_SIZE,
        DEFAULT_FLUSH_INTERVAL_MS,
        DEFAULT_MAX_RETRIES,
        DEFAULT_TOTAL_ATTEMPTS,
        DEFAULT_BASE_DELAY_MS,
        DEFAULT_MAX_DELAY_MS,
        DEFAULT_TIMEOUT_MS,
        DEFAULT_MAX_QUEUE_SIZE,
        DEFAULT_BLOCK_TIMEOUT_MS,
        OVERFLOW_POLICIES,
        BACKOFF_JITTER_RATIO,
        RETRYABLE_HTTP_STATUSES,
        ALLOWED_TOP_LEVEL_FIELDS,
        CANONICAL_FIELDS,
        ALLOWED_KINDS,
        ALLOWED_LEVELS,
        ALLOWED_OUTCOMES,
        ALLOWED_PARTIAL_REASONS,
        ALLOWED_EVENT_STATES,
        CollectorAck,
        CollectorError,
        CollectorResponse,
        clamp_retry_delay_ms,
        classify_collector_response,
        parse_collector_response,
        looks_like_loza_event,
        normalize_event_aliases,
        build_ingest_envelope,
        validate_event_payload,
        validate_event_payload_detailed,
        validate_flexible_json_bytes,
        ValidationError,
        ValidationErrors,
    )
except ImportError:
    logger.warning(
        "Could not import the authoritative loza contract; falling back to the "
        "monorepo/backup contract, which may omit spec/security fixes.",
        exc_info=True,
    )
    # Fallback: import from a sibling loza-spec checkout (development/monorepo).
    # The temporary sys.path entry keeps the normal import machinery (including
    # meta path hooks) in play, but is always restored so this development copy
    # cannot shadow other installed modules for the rest of the process.
    spec_dir = Path(__file__).parent.parent.parent.parent.parent.parent / "spec" / "generated" / "python"
    contract_path = spec_dir / "loza_contract.py"
    loaded_from_monorepo = False
    if contract_path.exists():
        original_path = list(sys.path)
        try:
            sys.path.insert(0, str(spec_dir))
            from loza_contract import (
                LOZA_SPEC_VERSION,
                LOZA_INGEST_API_VERSION,
                LOZA_EVENT_VERSION,
                MAX_EVENT_BYTES,
                MAX_BATCH_EVENTS,
                MAX_BATCH_BYTES,
                MAX_ATTRS_DEPTH,
                MAX_ATTR_KEY_LENGTH,
                MAX_ATTR_VALUE_LENGTH,
                MAX_ERROR_STACK_LENGTH,
                TRANSPORT_DEFAULTS,
                DEFAULT_CONTENT_TYPE,
                DEFAULT_ENCODING,
                DEFAULT_COMPRESSION,
                DEFAULT_NDJSON,
                DEFAULT_BATCH_SIZE,
                DEFAULT_FLUSH_INTERVAL_MS,
                DEFAULT_MAX_RETRIES,
                DEFAULT_TOTAL_ATTEMPTS,
                DEFAULT_BASE_DELAY_MS,
                DEFAULT_MAX_DELAY_MS,
                DEFAULT_TIMEOUT_MS,
                DEFAULT_MAX_QUEUE_SIZE,
                DEFAULT_BLOCK_TIMEOUT_MS,
                OVERFLOW_POLICIES,
                BACKOFF_JITTER_RATIO,
                RETRYABLE_HTTP_STATUSES,
                ALLOWED_TOP_LEVEL_FIELDS,
                CANONICAL_FIELDS,
                ALLOWED_KINDS,
                ALLOWED_LEVELS,
                ALLOWED_OUTCOMES,
                ALLOWED_PARTIAL_REASONS,
                ALLOWED_EVENT_STATES,
                CollectorAck,
                CollectorError,
                CollectorResponse,
                clamp_retry_delay_ms,
                classify_collector_response,
                parse_collector_response,
                looks_like_loza_event,
                normalize_event_aliases,
                build_ingest_envelope,
                validate_event_payload,
                validate_event_payload_detailed,
                validate_flexible_json_bytes,
                ValidationError,
                ValidationErrors,
            )

            loaded_from_monorepo = True
        except ImportError:
            logger.warning(
                "Could not import the loza contract from the monorepo path; falling "
                "back to the backup contract, which may omit spec/security fixes.",
                exc_info=True,
            )
        finally:
            sys.path[:] = original_path

    if not loaded_from_monorepo:
        # Last resort: load the bundled backup contract directly from its file
        # path. Never leave a development directory on sys.path.
        backup_path = Path(__file__).with_name("spec_contract.py.bak")
        if not backup_path.exists():
            raise ImportError(
                "Cannot import loza contract. Install loza-spec as a dependency or ensure it's available at spec/generated/python/"
            )
        loader = importlib.machinery.SourceFileLoader("loza_generated_spec_contract_backup", str(backup_path))
        spec = importlib.util.spec_from_loader(loader.name, loader)
        if spec is None:
            raise ImportError(f"Cannot load fallback contract module from {backup_path}")
        backup = importlib.util.module_from_spec(spec)
        sys.modules[loader.name] = backup
        loader.exec_module(backup)

        globals().update(
            {
                "LOZA_SPEC_VERSION": backup.LOZA_SPEC_VERSION,
                "LOZA_INGEST_API_VERSION": backup.LOZA_INGEST_API_VERSION,
                "LOZA_EVENT_VERSION": backup.LOZA_EVENT_VERSION,
                "MAX_EVENT_BYTES": getattr(backup, "MAX_EVENT_BYTES", 65536),
                "MAX_BATCH_EVENTS": getattr(backup, "MAX_BATCH_EVENTS", 1000),
                "MAX_BATCH_BYTES": getattr(backup, "MAX_BATCH_BYTES", 1048576),
                "MAX_ATTRS_DEPTH": getattr(backup, "MAX_ATTRS_DEPTH", 8),
                "MAX_ATTR_KEY_LENGTH": getattr(backup, "MAX_ATTR_KEY_LENGTH", 128),
                "MAX_ATTR_VALUE_LENGTH": getattr(backup, "MAX_ATTR_VALUE_LENGTH", 4096),
                "MAX_ERROR_STACK_LENGTH": getattr(backup, "MAX_ERROR_STACK_LENGTH", 16384),
                "TRANSPORT_DEFAULTS": getattr(backup, "TRANSPORT_DEFAULTS", {}),
                "DEFAULT_CONTENT_TYPE": getattr(backup, "DEFAULT_CONTENT_TYPE", "application/json"),
                "DEFAULT_ENCODING": getattr(backup, "DEFAULT_ENCODING", "gzip"),
                "DEFAULT_COMPRESSION": getattr(backup, "DEFAULT_COMPRESSION", True),
                "DEFAULT_NDJSON": getattr(backup, "DEFAULT_NDJSON", False),
                "DEFAULT_BATCH_SIZE": getattr(backup, "DEFAULT_BATCH_SIZE", 100),
                "DEFAULT_FLUSH_INTERVAL_MS": getattr(backup, "DEFAULT_FLUSH_INTERVAL_MS", 5000),
                "DEFAULT_MAX_RETRIES": getattr(backup, "DEFAULT_MAX_RETRIES", 3),
                "DEFAULT_TOTAL_ATTEMPTS": getattr(backup, "DEFAULT_TOTAL_ATTEMPTS", 4),
                "DEFAULT_BASE_DELAY_MS": getattr(backup, "DEFAULT_BASE_DELAY_MS", 100),
                "DEFAULT_MAX_DELAY_MS": getattr(backup, "DEFAULT_MAX_DELAY_MS", 30000),
                "DEFAULT_TIMEOUT_MS": getattr(backup, "DEFAULT_TIMEOUT_MS", 5000),
                "DEFAULT_MAX_QUEUE_SIZE": getattr(backup, "DEFAULT_MAX_QUEUE_SIZE", 8192),
                "DEFAULT_BLOCK_TIMEOUT_MS": getattr(backup, "DEFAULT_BLOCK_TIMEOUT_MS", 1000),
                "OVERFLOW_POLICIES": getattr(
                    backup, "OVERFLOW_POLICIES", frozenset({"drop-oldest", "drop-newest", "block", "error"})
                ),
                "BACKOFF_JITTER_RATIO": getattr(backup, "BACKOFF_JITTER_RATIO", 0.25),
                "RETRYABLE_HTTP_STATUSES": getattr(backup, "RETRYABLE_HTTP_STATUSES", frozenset({429, 503})),
                "ALLOWED_TOP_LEVEL_FIELDS": backup.ALLOWED_TOP_LEVEL_FIELDS,
                "CANONICAL_FIELDS": backup.CANONICAL_FIELDS,
                "ALLOWED_KINDS": backup.ALLOWED_KINDS,
                "ALLOWED_LEVELS": backup.ALLOWED_LEVELS,
                "ALLOWED_OUTCOMES": backup.ALLOWED_OUTCOMES,
                "ALLOWED_PARTIAL_REASONS": backup.ALLOWED_PARTIAL_REASONS,
                "ALLOWED_EVENT_STATES": backup.ALLOWED_EVENT_STATES,
                "CollectorAck": backup.CollectorAck,
                "CollectorError": backup.CollectorError,
                "CollectorResponse": backup.CollectorResponse,
                "clamp_retry_delay_ms": getattr(
                    backup,
                    "clamp_retry_delay_ms",
                    lambda delay_ms, max_delay_ms: max(0.0, min(float(delay_ms), float(max_delay_ms))),
                ),
                "classify_collector_response": getattr(backup, "classify_collector_response", None),
                "parse_collector_response": backup.parse_collector_response,
                "looks_like_loza_event": backup.looks_like_loza_event,
                "normalize_event_aliases": backup.normalize_event_aliases,
                "build_ingest_envelope": backup.build_ingest_envelope,
                "validate_event_payload": backup.validate_event_payload,
                "validate_event_payload_detailed": getattr(
                    backup, "validate_event_payload_detailed", backup.validate_event_payload
                ),
                "validate_flexible_json_bytes": getattr(
                    backup, "validate_flexible_json_bytes", _validate_flexible_json_bytes_unavailable
                ),
                "ValidationError": getattr(backup, "ValidationError", ValueError),
                "ValidationErrors": getattr(backup, "ValidationErrors", list),
            }
        )

__all__ = [
    "LOZA_SPEC_VERSION",
    "LOZA_INGEST_API_VERSION",
    "LOZA_EVENT_VERSION",
    "MAX_EVENT_BYTES",
    "MAX_BATCH_EVENTS",
    "MAX_BATCH_BYTES",
    "MAX_ATTRS_DEPTH",
    "MAX_ATTR_KEY_LENGTH",
    "MAX_ATTR_VALUE_LENGTH",
    "MAX_ERROR_STACK_LENGTH",
    "TRANSPORT_DEFAULTS",
    "DEFAULT_CONTENT_TYPE",
    "DEFAULT_ENCODING",
    "DEFAULT_COMPRESSION",
    "DEFAULT_NDJSON",
    "DEFAULT_BATCH_SIZE",
    "DEFAULT_FLUSH_INTERVAL_MS",
    "DEFAULT_MAX_RETRIES",
    "DEFAULT_TOTAL_ATTEMPTS",
    "DEFAULT_BASE_DELAY_MS",
    "DEFAULT_MAX_DELAY_MS",
    "DEFAULT_TIMEOUT_MS",
    "DEFAULT_MAX_QUEUE_SIZE",
    "DEFAULT_BLOCK_TIMEOUT_MS",
    "OVERFLOW_POLICIES",
    "BACKOFF_JITTER_RATIO",
    "RETRYABLE_HTTP_STATUSES",
    "ALLOWED_TOP_LEVEL_FIELDS",
    "CANONICAL_FIELDS",
    "ALLOWED_KINDS",
    "ALLOWED_LEVELS",
    "ALLOWED_OUTCOMES",
    "ALLOWED_PARTIAL_REASONS",
    "ALLOWED_EVENT_STATES",
    "CollectorAck",
    "CollectorError",
    "CollectorResponse",
    "clamp_retry_delay_ms",
    "classify_collector_response",
    "parse_collector_response",
    "looks_like_loza_event",
    "normalize_event_aliases",
    "build_ingest_envelope",
    "validate_event_payload",
    "validate_event_payload_detailed",
    "validate_flexible_json_bytes",
    "ValidationError",
    "ValidationErrors",
]
