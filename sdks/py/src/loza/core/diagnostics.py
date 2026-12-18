from __future__ import annotations

import os
import re
import sys
import time
from threading import Lock
from typing import Callable, TextIO

DEFAULT_DIAGNOSTIC_INTERVAL_SECONDS = 30.0
MAX_DIAGNOSTIC_ERROR_LEN = 256

_AUTH_TOKEN_RE = re.compile(r"(?i)\b(Bearer|Basic)\s+[^\s,;]+")


def is_silent_errors_env() -> bool:
    val = os.getenv("LOZA_SILENT_ERRORS", "").strip().lower()
    return val in {"1", "true", "yes", "on"}


def should_emit_stderr_diagnostics(environment: str, silent: bool) -> bool:
    if silent or is_silent_errors_env():
        return False
    return environment.strip().lower() != "test"


def sanitize_diagnostic_error(error: BaseException | str) -> str:
    msg = str(error) if error is not None else "unknown error"
    msg = msg.replace("\r", " ").replace("\n", " ")
    msg = _AUTH_TOKEN_RE.sub(r"\1 <redacted>", msg)
    api_key = os.getenv("LOZA_API_KEY", "").strip()
    if api_key:
        msg = msg.replace(api_key, "<redacted>")
    msg = msg.strip()
    if len(msg) > MAX_DIAGNOSTIC_ERROR_LEN:
        msg = msg[:MAX_DIAGNOSTIC_ERROR_LEN] + "..."
    return msg


def diagnostic_remediation_hint(message: str) -> str:
    lower = message.lower()
    if any(token in lower for token in ("401", "403", "unauthorized", "forbidden")):
        return "check LOZA_API_KEY or collector authentication settings"
    if any(
        token in lower
        for token in (
            "connection refused",
            "failed to establish",
            "name or service not known",
            "nodename nor servname",
            "unreachable",
            "timed out",
            "timeout",
            "urlopen error",
        )
    ):
        return "verify the collector is running and reachable"
    if any(token in lower for token in ("429", "500", "502", "503", "504")):
        return "collector is overloaded or unavailable; check collector health"
    return (
        "configure error_handler or stats_handler to handle delivery errors or set LOZA_SILENT_ERRORS=true to silence"
    )


class StderrDiagnostics:
    """Rate-limited stderr diagnostic reporter for unhandled async delivery errors."""

    def __init__(
        self,
        *,
        environment: str = "",
        silent: bool = False,
        interval_seconds: float = DEFAULT_DIAGNOSTIC_INTERVAL_SECONDS,
        sdk_name: str = "loza-py",
        stream: TextIO | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._lock = Lock()
        self._environment = environment
        self._silent = silent
        self._interval = interval_seconds if interval_seconds > 0 else DEFAULT_DIAGNOSTIC_INTERVAL_SECONDS
        self._sdk_name = sdk_name or "loza-py"
        self._stream = stream
        self._clock = clock or time.monotonic
        self._last_emitted: float | None = None
        self._suppressed = 0

    def report(self, error: BaseException | str) -> None:
        if error is None:
            return
        if not should_emit_stderr_diagnostics(self._environment, self._silent):
            return

        now = self._clock()
        with self._lock:
            if self._last_emitted is not None and (now - self._last_emitted) < self._interval:
                self._suppressed += 1
                return
            suppressed = self._suppressed
            self._suppressed = 0
            self._last_emitted = now

        summary = sanitize_diagnostic_error(error)
        hint = diagnostic_remediation_hint(summary)
        if suppressed > 0:
            line = (
                f"[{self._sdk_name}] collector delivery failed: {summary} "
                f"({suppressed} failures suppressed since last warning; hint: {hint})\n"
            )
        else:
            line = f"[{self._sdk_name}] collector delivery failed: {summary} (hint: {hint})\n"

        target = self._stream if self._stream is not None else sys.stderr
        try:
            target.write(line)
            target.flush()
        except Exception:
            # Never fail or block application code on stderr write errors.
            pass
