"""Bounded LRU cache and canonical content fingerprints for order-independent caching.

The feature services previously kept unbounded ``dict`` caches keyed only by
request/observation identifiers.  Under sustained peak traffic (many unique
batches over a long-running process) those caches grew without bound and made
peak memory track total traffic rather than working set.  ``BoundedLRUCache``
keeps the hot working set with O(1) access and deterministic eviction.

Cache keys that carry computed results must include the *content* of the
inputs, not only their identifiers: a backfill or a corrected re-report can
reuse the same ``request_id`` / ``frame_id`` while changing the values, and a
content-addressed key makes stale reuse impossible.
"""

from __future__ import annotations

from collections import OrderedDict
import hashlib
import json
import math
from typing import Any, Iterable


DEFAULT_CACHE_MAX_ENTRIES = 4096


class BoundedLRUCache:
    """Thread-agnostic bounded LRU mapping (callers may hold their own lock)."""

    def __init__(self, maxsize: int | None = DEFAULT_CACHE_MAX_ENTRIES) -> None:
        if maxsize is not None and (not isinstance(maxsize, int) or isinstance(maxsize, bool) or maxsize <= 0):
            raise ValueError("maxsize must be a positive integer or None (unbounded).")
        self._maxsize = maxsize
        self._data: "OrderedDict[Any, Any]" = OrderedDict()

    @property
    def maxsize(self) -> int | None:
        return self._maxsize

    def get(self, key: Any, default: Any = None) -> Any:
        if key in self._data:
            self._data.move_to_end(key)
            return self._data[key]
        return default

    def __contains__(self, key: Any) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def set(self, key: Any, value: Any) -> None:
        self._data[key] = value
        self._data.move_to_end(key)
        if self._maxsize is not None:
            while len(self._data) > self._maxsize:
                self._data.popitem(last=False)

    def clear(self) -> None:
        self._data.clear()

    def keys(self) -> Iterable[Any]:
        return self._data.keys()


def _canonical_default(obj: Any) -> Any:
    """JSON encoder fallback for dataclasses, tuples, sets, and numeric scalars."""
    if hasattr(obj, "__dataclass_fields__"):
        return {k: getattr(obj, k) for k in obj.__dataclass_fields__}
    if isinstance(obj, (tuple, list)):
        return list(obj)
    if isinstance(obj, (set, frozenset)):
        return sorted(obj, key=lambda item: repr(item))
    if isinstance(obj, float) and not math.isfinite(obj):
        return f"__nonfinite_{obj!r}__"
    return str(obj)


def canonical_fingerprint(payload: Any) -> str:
    """Return a deterministic SHA-256 hex fingerprint for arbitrary JSON-ish data."""
    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        default=_canonical_default,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def float_tuple_fingerprint(values: Iterable[Any]) -> tuple[Any, ...]:
    """Build a hashable content signature from numeric/string frame fields."""
    return tuple(values)
