"""Redaction, bounded parsing of untrusted files, and path containment."""

from __future__ import annotations

import importlib
import json
import re
from pathlib import Path, PureWindowsPath
from typing import Any

import yaml

from .exceptions import ConfigurationError

MAX_DEFINITION_BYTES = 1_000_000
_MASK = "***"
_SECRET_KEY = re.compile(
    r"(?i)(password|passwd|pwd$|secret|token|api[_.-]?key|access[_.-]?key|credential|private[_.-]?key|sas[_.-]?key)"
)
_PATTERNS = [
    (re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}"), r"\1 ***"),
    (re.compile(r"\b(AKIA|ASIA)[A-Z0-9]{16}\b"), _MASK),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*"), _MASK),
    (re.compile(r"\b(sk|ghp|gho|xox[abp]|dapi|pypi)[-_][A-Za-z0-9_-]{12,}"), _MASK),
    (re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^\s:/@]+):[^\s@/]+@"), r"\1:***@"),
    (
        re.compile(r"(?i)((?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key)[\"']?\s*[=:]\s*[\"']?)[^\s\"',;&}]+"),
        r"\1***",
    ),
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?(-----END [A-Z ]*PRIVATE KEY-----|\Z)", re.S), _MASK),
]


def redact_text(text: str, limit: int = 4000) -> str:
    for pattern, repl in _PATTERNS:
        text = pattern.sub(repl, text)
    return text if len(text) <= limit else text[:limit] + "... [truncated]"


def redact(obj: Any) -> Any:
    """Mask secrets in nested data, by key name and by value shape."""
    if isinstance(obj, dict):
        return {
            k: (_MASK if isinstance(k, str) and _SECRET_KEY.search(k) and isinstance(v, str) else redact(v))
            for k, v in obj.items()
        }
    if isinstance(obj, (list, tuple)):
        return [redact(v) for v in obj]
    return redact_text(obj) if isinstance(obj, str) else obj


class _Loader(yaml.SafeLoader):
    """Safe loader that also refuses aliases (expansion bombs) and duplicate keys (hidden overrides)."""

    def compose_node(self, parent: Any, index: Any) -> Any:
        if self.check_event(yaml.AliasEvent):
            raise ConfigurationError("YAML aliases are not accepted in chaos definitions")
        return super().compose_node(parent, index)

    def construct_mapping(self, node: Any, deep: bool = False) -> Any:
        seen: set[Any] = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=True)  # type: ignore[no-untyped-call]
            if not isinstance(key, (str, int, float, bool)):
                raise ConfigurationError("YAML mapping keys must be plain values")
            if key in seen:
                raise ConfigurationError(f"duplicate key {key!r} in YAML")
            seen.add(key)
        return super().construct_mapping(node, deep)


def parse_document(text: str, kind: str = "yaml") -> dict[str, Any]:
    if len(text.encode("utf-8")) > MAX_DEFINITION_BYTES:
        raise ConfigurationError(f"definition is larger than {MAX_DEFINITION_BYTES} bytes")
    data: Any
    try:
        if kind == "json":
            data = json.loads(text)
        elif kind == "toml":
            try:
                toml: Any = importlib.import_module("tomllib")
            except ImportError:  # Python 3.10
                toml = importlib.import_module("tomli")
            data = toml.loads(text)
        else:
            data = yaml.load(text, Loader=_Loader)  # noqa: S506  # nosec B506 - subclass of SafeLoader
    except ConfigurationError:
        raise
    except (ValueError, yaml.YAMLError, RecursionError) as exc:
        raise ConfigurationError(f"cannot parse {kind}: {exc}") from exc
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ConfigurationError("the document must be a mapping at the top level")
    return data


def load_document(path: str | Path) -> dict[str, Any]:
    p = Path(path)
    if not p.is_file():
        raise ConfigurationError(f"file not found: {p}")
    if p.stat().st_size > MAX_DEFINITION_BYTES:
        raise ConfigurationError(f"{p} is larger than {MAX_DEFINITION_BYTES} bytes")
    kind = {".json": "json", ".toml": "toml"}.get(p.suffix.lower(), "yaml")
    try:
        return parse_document(p.read_text(encoding="utf-8"), kind)
    except UnicodeDecodeError as exc:
        raise ConfigurationError(f"{p} is not UTF-8 text") from exc
    except ConfigurationError as exc:
        raise ConfigurationError(f"{p}: {exc}") from exc


def contained(root: Path, candidate: str | Path) -> Path:
    """Resolve ``candidate`` below ``root``; reject traversal and symlinks that lead outside."""
    base = root.resolve()
    target = (base / candidate).resolve()
    foreign = not base.drive and PureWindowsPath(candidate).drive  # "C:/x" is an ordinary name outside Windows
    if foreign or target == base or not target.is_relative_to(base):
        raise ConfigurationError(f"path {str(candidate)!r} is outside {base}")
    return target
