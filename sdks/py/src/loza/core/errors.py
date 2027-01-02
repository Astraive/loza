from __future__ import annotations

import traceback
from dataclasses import dataclass
from typing import Any

MAX_ERROR_STACK_LENGTH = 16384  # UTF-8 bytes


def truncate_error_stack(stack: str) -> str:
    encoded = stack.encode("utf-8", errors="replace")
    if len(encoded) <= MAX_ERROR_STACK_LENGTH:
        return stack
    cut = MAX_ERROR_STACK_LENGTH
    while cut > 0 and (encoded[cut] & 0xC0) == 0x80:
        cut -= 1
    return encoded[:cut].decode("utf-8")


def normalize_error_dict(error: dict[str, object], *, include_stack: bool = True) -> dict[str, object]:
    out = dict(error)
    if "retryable" in out and "retriable" not in out:
        out["retriable"] = out.pop("retryable")
    else:
        out.pop("retryable", None)
    if not include_stack:
        out.pop("stack", None)
    else:
        stack = out.get("stack")
        if isinstance(stack, str):
            if stack:
                out["stack"] = truncate_error_stack(stack)
            else:
                out.pop("stack", None)
    return out


def normalize_error_info(raw: Any, *, include_stack: bool = True) -> dict[str, object]:
    if isinstance(raw, ErrorInfo):
        data: dict[str, object] = {
            "type": raw.type,
            "message": raw.message,
        }
        if raw.code:
            data["code"] = raw.code
        if raw.retriable:
            data["retriable"] = raw.retriable
        if raw.cause:
            data["cause"] = raw.cause
        if raw.stack:
            data["stack"] = raw.stack
        return normalize_error_dict(data, include_stack=include_stack)
    if isinstance(raw, dict):
        return normalize_error_dict(raw, include_stack=include_stack)
    return normalize_error_dict(
        {"type": type(raw).__name__, "message": str(raw)},
        include_stack=include_stack,
    )


@dataclass(slots=True)
class ErrorInfo:
    type: str
    message: str
    code: str = ""
    retriable: bool = False
    cause: str = ""
    stack: str = ""


def extract_error(error: BaseException, *, include_stack: bool = True) -> dict[str, object]:
    info: dict[str, object] = {
        "type": error.__class__.__name__,
        "message": str(error),
    }

    code = getattr(error, "code", None)
    if isinstance(code, str) and code:
        info["code"] = code

    retriable = getattr(error, "retriable", None)
    if not isinstance(retriable, bool):
        retriable = getattr(error, "retryable", None)
    if isinstance(retriable, bool):
        info["retriable"] = retriable

    cause_exc = getattr(error, "__cause__", None)
    if cause_exc is None and not getattr(error, "__suppress_context__", False):
        cause_exc = getattr(error, "__context__", None)
    if cause_exc is not None:
        info["cause"] = str(cause_exc)
    else:
        explicit_cause = getattr(error, "cause", None)
        if explicit_cause is not None and str(explicit_cause):
            info["cause"] = str(explicit_cause)

    if include_stack:
        explicit_stack = getattr(error, "stack", None)
        if isinstance(explicit_stack, str) and explicit_stack:
            info["stack"] = truncate_error_stack(explicit_stack)
        elif error.__traceback__ is not None:
            formatted = "".join(traceback.format_exception(type(error), error, error.__traceback__))
            if formatted:
                info["stack"] = truncate_error_stack(formatted)

    return info


class LozaError(Exception):
    """Base class for typed LOZA lifecycle errors."""


class DeliveryError(LozaError):
    """Raised when synchronous sink delivery fails."""


class DuplicateEmitError(LozaError):
    """Raised when Emit is called after an event reached emitted."""


class EventClosedError(LozaError):
    """Raised when a closed event is mutated or finished."""


class EventAlreadyFinishedError(LozaError):
    """Raised when Finish or FinishError is called more than once."""


class EventValidationError(LozaError, ValueError):
    """Raised when strict validation rejects an event."""
