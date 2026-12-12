from __future__ import annotations

import base64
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
from ...generated.spec_contract import DEFAULT_FLUSH_INTERVAL_MS, DEFAULT_MAX_RETRIES
from ...version import SDK_VERSION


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
    timeout: float = 2.0
    retries: int = DEFAULT_MAX_RETRIES
    base_delay: float = 0.1
    max_delay: float = 30.0
    enable_compression: bool = True
    ndjson: bool = False
    headers: dict[str, str] = field(default_factory=dict)
    batch_size: int = 1
    flush_interval_ms: int = DEFAULT_FLUSH_INTERVAL_MS
    stats_handler: Any = None
    _handles_retries: bool = field(default=True, init=False, repr=False)
    _last_response: dict | None = field(default=None, init=False, repr=False)
    _buffer: list[str] = field(default_factory=list, init=False, repr=False)
    _lock: threading.RLock = field(default_factory=threading.RLock, init=False, repr=False)
    _timer: threading.Timer | None = field(default=None, init=False, repr=False)
    _closed: bool = field(default=False, init=False, repr=False)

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
            self.write_batch([encoded])
            return
        batch_to_send: list[str] | None = None
        with self._lock:
            self._buffer.append(encoded)
            if len(self._buffer) >= self.batch_size:
                self._cancel_timer_locked()
                batch_to_send = self._buffer
                self._buffer = []
            else:
                self._schedule_timer_locked()
        if batch_to_send is not None:
            self.write_batch(batch_to_send)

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
                payload_dict, parsed = _parse_collector_response_body(raw)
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
            except (URLError, TimeoutError, OSError, json.JSONDecodeError, ValueError) as exc:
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

    def flush(self) -> None:
        with self._lock:
            self._cancel_timer_locked()
            if not self._buffer:
                return None
            batch = self._buffer
            self._buffer = []
        self.write_batch(batch)
        return None

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._cancel_timer_locked()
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
