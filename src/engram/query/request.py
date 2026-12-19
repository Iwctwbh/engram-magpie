"""Shared explicit scope/validity inputs for agent-facing consumers.

Scopes are exact existing namespaces; optional prefixes include slash-delimited
descendants. Neither is inferred from a project or working directory. ``as_of``
evaluates validity on the current projection; it is not historical replay.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

from ..domain.times import parse_ts
from .scoring import normalize_as_of


def normalize_scope_prefixes(prefixes) -> tuple[str, ...] | None:
    """Normalize explicit namespace roots without wildcard/case expansion."""
    if prefixes is not None and not isinstance(prefixes, (list, tuple)):
        raise TypeError("scope_prefixes must be a sequence of namespaces")
    normalized = []
    for prefix in prefixes or ():
        if not isinstance(prefix, str):
            raise TypeError("scope prefix must be a string")
        prefix = prefix.strip().rstrip("/")
        if not prefix:
            raise ValueError("scope prefix must be a nonempty namespace")
        normalized.append(prefix)
    return tuple(dict.fromkeys(normalized)) or None


@dataclass(frozen=True)
class QueryContext:
    scopes: tuple[str, ...] | None
    validity: str
    as_of: datetime
    scope_prefixes: tuple[str, ...] | None = None

    @classmethod
    def from_inputs(cls, *, scopes=None, scope_prefixes=None, validity="all", as_of=None,
                    default_as_of=None):
        if validity not in ("all", "at"):
            raise ValueError("validity must be all or at")
        if isinstance(scopes, str):
            raise TypeError("scopes must be a sequence of exact namespaces")
        normalized = []
        for scope in scopes or ():
            if not isinstance(scope, str) or not scope.strip():
                raise ValueError("scope must be a nonempty namespace")
            normalized.append(scope.strip())
        scopes = tuple(dict.fromkeys(normalized)) or None
        scope_prefixes = normalize_scope_prefixes(scope_prefixes)
        instant = as_of if as_of is not None else default_as_of
        if as_of is not None:
            instant = parse_ts(as_of.isoformat() if isinstance(as_of, datetime)
                               else as_of, field="as_of")
        instant = normalize_as_of(instant) if instant is not None else datetime.now(UTC)
        return cls(scopes, validity, instant, scope_prefixes)

    def metadata(self) -> dict:
        result = {"scopes": list(self.scopes) if self.scopes is not None else None,
                  "validity": self.validity,
                  "as_of": self.as_of.isoformat()}
        if self.scope_prefixes:
            result["scope_prefixes"] = list(self.scope_prefixes)
        return result
