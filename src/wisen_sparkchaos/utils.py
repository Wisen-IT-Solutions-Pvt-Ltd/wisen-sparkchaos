"""Small shared helpers: identifiers, canonical hashing, time and text."""

from __future__ import annotations

import hashlib
import inspect
import json
import uuid
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Any


def new_id(prefix: str) -> str:
    return f"{prefix}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="milliseconds")


def canonical(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str, ensure_ascii=False)


def fingerprint(obj: Any) -> str:
    return hashlib.sha256(canonical(obj).encode("utf-8")).hexdigest()


def callable_identity(fn: Callable[..., Any]) -> str:
    """Name plus a hash of the source, so an approval does not survive an edited workload."""
    target = inspect.unwrap(fn)
    name = f"{getattr(target, '__module__', '?')}.{getattr(target, '__qualname__', type(target).__name__)}"
    try:
        source = inspect.getsource(target if inspect.isroutine(target) else type(target))
    except (OSError, TypeError):
        return f"{name}#source-unavailable"
    return f"{name}#{hashlib.sha256(source.encode('utf-8')).hexdigest()[:16]}"


def human(value: Any) -> str:
    if value is None:
        return "not measured"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float):
        return f"{value:.3f}".rstrip("0").rstrip(".")
    return str(value)
