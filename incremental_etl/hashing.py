"""Content-based hashing for learningDetails comparison.

Uses BLAKE2b (digest_size=16) with float values normalised to 6 decimal
places to prevent false-positive change detection across BSON decode paths.
"""

from __future__ import annotations

import hashlib
import json
from functools import lru_cache
from typing import Any


def _normalise_floats(obj: Any) -> Any:
    """Recursively round all float values to 6 decimal places."""
    if isinstance(obj, float):
        return round(obj, 6)
    if isinstance(obj, dict):
        return {k: _normalise_floats(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_normalise_floats(item) for item in obj]
    return obj


@lru_cache(maxsize=20_000)
def _hash_json_payload(payload: str) -> str:
    """Return a BLAKE2b hex digest for a JSON string (cached)."""
    return hashlib.blake2b(payload.encode("utf-8"), digest_size=16).hexdigest()


def hash_learning_details(learning_details: Any) -> str:
    """Produce a stable hash for a learningDetails subdocument."""
    if not learning_details:
        return _hash_json_payload("null")
    normalised = _normalise_floats(learning_details)
    payload = json.dumps(
        normalised, sort_keys=True, separators=(",", ":"), default=str,
    )
    return _hash_json_payload(payload)


def clear_hash_cache() -> None:
    """Evict all entries from the payload hash LRU cache."""
    _hash_json_payload.cache_clear()
