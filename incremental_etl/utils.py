"""Pure, stateless helper functions for the incremental ETL pipeline.

Every function in this module is free of side effects and I/O.  They depend
only on ``config`` for timezone constants.
"""

from __future__ import annotations

import logging
from datetime import datetime
from functools import lru_cache
from typing import Any, Iterable, Optional, Sequence

from incremental_etl.config import KOLKATA_TZ, MAX_VALID_TIMESTAMP, UTC

logger = logging.getLogger("etl.production")

# ── Time helpers ────────────────────────────────────────────────────────────

def utc_now() -> datetime:
    """Return the current UTC-aware datetime."""
    return datetime.now(UTC)


def kolkata_now() -> datetime:
    """Return the current Asia/Kolkata-aware datetime."""
    return datetime.now(KOLKATA_TZ)


def format_kolkata_time(value: Optional[datetime] = None) -> str:
    """Format a datetime as an IST string (``YYYY-MM-DD HH:MM:SS``)."""
    if value is None:
        value = kolkata_now()
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC).astimezone(KOLKATA_TZ)
    else:
        value = value.astimezone(KOLKATA_TZ)
    return value.strftime("%Y-%m-%d %H:%M:%S")


# ── Value helpers ───────────────────────────────────────────────────────────

def _is_missing(value: Any) -> bool:
    """Check if a value is missing (None, empty string, or zero)."""
    return value is None or value == "" or value == 0


def _to_int(value: Any) -> Optional[int]:
    """Safely coerce a value to int, returning None on failure."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        value = value.strip()
        if value:
            try:
                return int(value)
            except ValueError:
                return None
    return None


# ── Chunking ────────────────────────────────────────────────────────────────

def _chunked(items: Sequence[Any], size: int) -> Iterable[Sequence[Any]]:
    """Yield successive chunks of *size* from *items*."""
    for start in range(0, len(items), size):
        yield items[start : start + size]


# ── Timestamp parsing ──────────────────────────────────────────────────────

@lru_cache(maxsize=10_000)
def parse_timestamp_cached(value: str) -> Optional[int]:
    """Parse a timestamp string to a UNIX epoch int (cached)."""
    value = value.strip()
    if not value or value.lower() in {"none", "null", "nan"}:
        return None

    try:
        result = int(float(value))
        if result < 0 or result > MAX_VALID_TIMESTAMP:
            return None
        return result
    except (TypeError, ValueError):
        pass

    normalized = value.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        ts = int(parsed.timestamp())
        if ts < 0 or ts > MAX_VALID_TIMESTAMP:
            return None
        return ts
    except ValueError:
        pass

    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            parsed = datetime.strptime(value, fmt).replace(tzinfo=UTC)
            ts = int(parsed.timestamp())
            if ts < 0 or ts > MAX_VALID_TIMESTAMP:
                return None
            return ts
        except ValueError:
            continue
    return None


def to_timestamp(value: Any) -> Optional[int]:
    """Coerce an arbitrary value to a UNIX epoch int."""
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        ts = int(value)
        if ts < 0 or ts > MAX_VALID_TIMESTAMP:
            logger.warning("Timestamp %s out of valid range, rejecting", value)
            return None
        return ts
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        ts = int(value.timestamp())
        if ts < 0 or ts > MAX_VALID_TIMESTAMP:
            logger.warning("Timestamp %s out of valid range, rejecting", value)
            return None
        return ts
    if isinstance(value, str):
        return parse_timestamp_cached(value)
    return None


# ── Cache management ────────────────────────────────────────────────────────

def clear_caches() -> None:
    """Evict all entries from the module-level LRU caches."""
    parse_timestamp_cached.cache_clear()
