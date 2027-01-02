from __future__ import annotations

import base64
from collections import deque
import gzip as gzip_mod
import json
import threading
import time
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Iterable
from urllib.error import HTTPError, URLError

# TimeoutError was added in Python 3.11; define fallback for older versions
try:
    TimeoutError
except NameError:
    TimeoutError = OSError  # type: ignore[assignment,misc]

from ...core.http_client import (
    _build_ingest_body,
    _collector_response_outcome,
    _extract_retry_after_seconds,
    _open_with_redirect_guard,
    _decode_event,
    _parse_collector_response_body,
    _retry_delay,
    _validate_auth_requires_https,
    _validate_basic_auth_endpoint,
    _validate_credentialed_endpoint,
    _validate_collector_endpoint,
)
from ...generated.spec_contract import (
    CollectorResponse,
    DEFAULT_BASE_DELAY_MS,
    DEFAULT_BATCH_SIZE,
    DEFAULT_BLOCK_TIMEOUT_MS,
    DEFAULT_COMPRESSION,
    DEFAULT_FLUSH_INTERVAL_MS,
    DEFAULT_MAX_DELAY_MS,
    DEFAULT_MAX_QUEUE_SIZE,
    DEFAULT_MAX_RETRIES,
    DEFAULT_NDJSON,
    DEFAULT_TIMEOUT_MS,
    OVERFLOW_POLICIES,
)
from ...version import SDK_VERSION

VALID_OVERFLOW_POLICIES = OVERFLOW_POLICIES


@dataclass(slots=True)
class HTTPBatchSink:
    """Collector HTTP batch sink.

    The SDK stays lightweight: this sink buffers and serializes batch envelopes
    and posts them to a collector endpoint with contract-driven retry handling.
    """

    endpoint: str
    api_key: str = ""
    username: str = ""
    password: str = ""
    auth_header: str = "Authorization"
    sdk_name: str = "loza-py"
    sdk_version: str = SDK_VERSION
    service: str = ""
    timeout: float = DEFAULT_TIMEOUT_MS / 1000.0
    retries: int = DEFAULT_MAX_RETRIES
    base_delay: float = DEFAULT_BASE_DELAY_MS / 1000.0
    max_delay: float = DEFAULT_MAX_DELAY_MS / 1000.0
    enable_compression: bool = DEFAULT_COMPRESSION
    ndjson: bool = DEFAULT_NDJSON
    headers: dict[str, str] = field(default_factory=dict)
    batch_size: int = DEFAULT_BATCH_SIZE
    flush_interval_ms: int = DEFAULT_FLUSH_INTERVAL_MS
    max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE
    overflow_policy: str = "drop-oldest"
    block_timeout_ms: int = DEFAULT_BLOCK_TIMEOUT_MS
    stats_handler: Any = None
    _handles_retries: bool = field(default=True, init=False, repr=False)
    _last_response: dict | None = field(default=None, init=False, repr=False)
    _buffer: deque[str] = field(default_factory=deque, init=False, repr=False)
    _lock: threading.RLock = field(default_factory=threading.RLock, init=False, repr=False)
    _space_cond: threading.Condition = field(init=False, repr=False)
    _timer: threading.Timer | None = field(default=None, init=False, repr=False)
    _closed: bool = field(default=False, init=False, repr=False)
    _dropped_events: int = field(default=0, init=False, repr=False)
    _dropped_on_overflow: int = field(default=0, init=False, repr=False)
    _dropped_on_delivery_failure: int = field(default=0, init=False, repr=False)

    def __post_init__(self) -> None:
        _validate_collector_endpoint(self.endpoint)
        _validate_basic_auth_endpoint(self.endpoint, self.username, self.password)
        _validate_auth_requires_https(
            self.endpoint, api_key=self.api_key, username=self.username, password=self.password
        )
        # A negative count makes range(retries + 1) empty, sending no request and
        # silently dropping the batch. Treat it as "no retries" instead.
        self.retries = max(0, self.retries)
        self.batch_size = max(1, self.batch_size)
        self.flush_interval_ms = max(0, self.flush_interval_ms)
        self.max_queue_size = max(1, int(self.max_queue_size))
        if self.overflow_policy not in VALID_OVERFLOW_POLICIES:
            raise ValueError(
                f"invalid overflow_policy {self.overflow_policy!r}; expected one of {sorted(VALID_OVERFLOW_POLICIES)}"
            )
        self.block_timeout_ms = max(1, int(self.block_timeout_ms))
        self._space_cond = threading.Condition(self._lock)
        _validate_credentialed_endpoint(self.endpoint, self.api_key, self.username, self.password)

    def _auth_headers(self) -> dict[str, str]:
        if self.api_key:
            if self.auth_header.lower() == "authorization":
                return {self.auth_header: f"Bearer {self.api_key}"}
            return {self.auth_header: self.api_key}
        if self.username or self.password:
            token = base64.b64encode(f"{self.username}:{self.password}".encode("utf-8")).decode("ascii")
            return {self.auth_header: f"Basic {token}"}
        return {}

    def _schedule_timer_locked(self) -> None:
        if self._closed or self._timer is not None or self.flush_interval_ms <= 0 or not self._buffer:
            return
        timer = threading.Timer(self.flush_interval_ms / 1000.0, self._timer_flush)
        timer.daemon = True
        self._timer = timer
        timer.start()

    def _cancel_timer_locked(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _record_drop_locked(self, count: int, source: str) -> None:
        if count <= 0:
            return
        self._dropped_events += count
        if source == "overflow":
            self._dropped_on_overflow += count
        else:
            self._dropped_on_delivery_failure += count
        if self.stats_handler is not None:
            callback = getattr(self.stats_handler, "on_buffer_overflow", None)
            if callable(callback):
                try:
                    callback(dropped=count, policy=self.overflow_policy)
                except Exception:
                    pass

    def _restore_failed_batch(self, events: list[str]) -> int:
        if not events:
            return 0
        with self._lock:
            combined = list(events) + list(self._buffer)
            if len(combined) <= self.max_queue_size:
                self._buffer = deque(combined)
                dropped = 0
            else:
                dropped = len(combined) - self.max_queue_size
                if self.overflow_policy in {"drop-newest", "error"}:
                    combined = combined[: self.max_queue_size]
                else:
                    combined = combined[dropped:]
                self._buffer = deque(combined)
            if dropped > 0:
                self._record_drop_locked(dropped, "delivery-failure")
            if self._buffer and not self._closed:
                self._schedule_timer_locked()
            return dropped

    def _timer_flush(self) -> None:
        try:
            self.flush()
        except Exception as exc:
            if self.stats_handler is not None:
                on_delivery_failed = getattr(self.stats_handler, "on_delivery_failed", None)
                if callable(on_delivery_failed):
                    try:
                        on_delivery_failed(None, exc)
                    except Exception:
                        pass

    def write(self, encoded: str) -> None:
        if self.batch_size <= 1:
            with self._lock:
                if self._closed:
                    raise RuntimeError("httpbatch sink is closed")
            batch = [encoded]
            try:
                self.write_batch(batch)
            except Exception:
                self._restore_failed_batch(batch)
                raise
            return
        batch_to_send: list[str] | None = None
        with self._lock:
            if self._closed:
                raise RuntimeError("httpbatch sink is closed")
            if len(self._buffer) >= self.max_queue_size:
                if self.overflow_policy == "error":
                    self._record_drop_locked(1, "overflow")
                    raise RuntimeError("httpbatch buffer is full")
                if self.overflow_policy == "block":
                    deadline = time.monotonic() + (self.block_timeout_ms / 1000.0)
                    while len(self._buffer) >= self.max_queue_size and not self._closed:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        self._space_cond.wait(timeout=remaining)
                    if self._closed or len(self._buffer) >= self.max_queue_size:
                        self._record_drop_locked(1, "overflow")
                    else:
                        self._buffer.append(encoded)
                elif self.overflow_policy == "drop-newest":
                    self._record_drop_locked(1, "overflow")
                else:
                    # drop-oldest
                    self._buffer.popleft()
                    self._buffer.append(encoded)
                    self._record_drop_locked(1, "overflow")
            else:
                self._buffer.append(encoded)

            if len(self._buffer) >= self.batch_size:
                self._cancel_timer_locked()
                batch_to_send = list(self._buffer)
                self._buffer.clear()
                self._space_cond.notify_all()
            else:
                self._schedule_timer_locked()
        if batch_to_send is not None:
            try:
                self.write_batch(batch_to_send)
            except Exception:
                self._restore_failed_batch(batch_to_send)
                raise

    def write_batch(self, encoded_events: Iterable[str]) -> None:
        events_list = list(encoded_events)
        headers: dict[str, str] = dict(self.headers)

        if self.ndjson:
            if not events_list:
                raise ValueError("collector batch must contain at least one event")
            # NDJSON sends raw lines rather than an envelope, but must reject
            # empty batches and malformed events just like the JSON path so
            # invalid payloads are not silently shipped to the collector.
            for encoded in events_list:
                _decode_event(encoded)
            payload = "\n".join(e.rstrip() for e in events_list).encode("utf-8")
            headers["content-type"] = "application/x-ndjson"
        else:
            payload = _build_ingest_body(events_list, self.sdk_name, self.sdk_version, self.service)
            headers["content-type"] = "application/json"

        if self.enable_compression:
            payload = gzip_mod.compress(payload)
            headers["content-encoding"] = "gzip"

        headers.update(self._auth_headers())

        req = urllib.request.Request(self.endpoint, data=payload, headers=headers, method="POST")
        last_error: Exception | None = None
        for attempt in range(self.retries + 1):
            try:
                try:
                    with _open_with_redirect_guard(req, self.timeout, self.endpoint) as response:
                        status = getattr(response, "status", response.getcode())
                        headers_obj = getattr(response, "headers", None)
                        raw = response.read()
                except HTTPError as exc:
                    status = exc.code
                    headers_obj = exc.headers
                    raw = exc.read()
                try:
                    payload_dict, parsed = _parse_collector_response_body(raw)
                except (json.JSONDecodeError, ValueError) as exc:
                    if 200 <= status < 300:
                        raise RuntimeError(f"collector response decode failed: {exc}") from exc
                    summary = raw.decode("utf-8", errors="replace").strip()[:512]
                    payload_dict = {}
                    parsed = CollectorResponse(
                        status="rejected",
                        rejected=1,
                        error=summary or f"HTTP {status}",
                    )
                self._last_response = payload_dict or None
                self._notify_collector_ack(parsed)
                outcome, reason = _collector_response_outcome(status, parsed)
                if outcome == "success":
                    return
                retry_after = _extract_retry_after_seconds(headers_obj, parsed)
                last_error = RuntimeError(
                    f"collector reported {'retryable batch errors' if outcome == 'retryable' else 'batch failure'}: {reason}"
                )
                if outcome == "retryable" and attempt < self.retries:
                    time.sleep(_retry_delay(attempt, self.base_delay, self.max_delay, retry_after))
                    continue
                raise last_error
            except (URLError, TimeoutError, OSError) as exc:
                last_error = exc
                if attempt < self.retries:
                    time.sleep(_retry_delay(attempt, self.base_delay, self.max_delay))
                    continue
                raise RuntimeError(f"collector send failed: {exc}") from exc
        if last_error is not None:
            raise RuntimeError(f"collector send failed: {last_error}") from last_error

    def _notify_collector_ack(self, parsed: Any) -> None:
        if self.stats_handler is None or parsed is None:
            return
        callback = getattr(self.stats_handler, "on_collector_ack", None)
        if callback is None:
            return
        try:
            callback(
                acks=getattr(parsed, "acks", []),
                errors=getattr(parsed, "errors", []),
                request_id=getattr(parsed, "request_id", ""),
                deduped=getattr(parsed, "deduped", 0),
            )
        except Exception:
            pass

    @property
    def last_collector_response(self) -> dict | None:
        return self._last_response

    def queue_size(self) -> int:
        with self._lock:
            return len(self._buffer)

    @property
    def dropped_events(self) -> int:
        with self._lock:
            return self._dropped_events

    @property
    def dropped_on_overflow(self) -> int:
        with self._lock:
            return self._dropped_on_overflow

    @property
    def dropped_on_delivery_failure(self) -> int:
        with self._lock:
            return self._dropped_on_delivery_failure

    def flush(self) -> None:
        with self._lock:
            self._cancel_timer_locked()
            if not self._buffer:
                return None
            batch = list(self._buffer)
            self._buffer.clear()
            self._space_cond.notify_all()
        try:
            self.write_batch(batch)
        except Exception:
            self._restore_failed_batch(batch)
            raise
        return None

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._cancel_timer_locked()
            self._space_cond.notify_all()
        self.flush()
        return None


class NoopSink:
    def write(self, encoded: str) -> None:
        return None

    def flush(self) -> None:
        return None

    def close(self) -> None:
        return None


__all__ = ["HTTPBatchSink", "NoopSink"]
