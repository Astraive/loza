from __future__ import annotations

import traceback
from dataclasses import dataclass

MAX_ERROR_STACK_LENGTH = 16384


def truncate_error_stack(stack: str) -> str:
    if len(stack) <= MAX_ERROR_STACK_LENGTH:
        return stack
    return stack[:MAX_ERROR_STACK_LENGTH]


def normalize_error_dict(error: dict[str, object]) -> dict[str, object]:
    out = dict(error)
    if "retryable" in out and "retriable" not in out:
        out["retriable"] = out.pop("retryable")
    else:
        out.pop("retryable", None)
    stack = out.get("stack")
    if isinstance(stack, str):
        out["stack"] = truncate_error_stack(stack)
    return out


@dataclass(slots=True)
class ErrorInfo:
    type: str
    message: str
    code: str = ""
    retriable: bool = False
    cause: str = ""
    stack: str = ""


def extract_error(error: BaseException) -> dict[str, object]:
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
