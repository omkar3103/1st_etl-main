"""Retry and back-off logic for transient MongoDB write failures.

Uses ``functools.partial`` (not lambda), wraps bulk writes in
``asyncio.shield``, and checks for unexpected upserts.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import random
from typing import Any, Callable, List, Optional

from pymongo import UpdateOne
from pymongo.errors import (
    AutoReconnect, BulkWriteError, ConnectionFailure, ExecutionTimeout,
    NetworkTimeout, OperationFailure, PyMongoError,
    ServerSelectionTimeoutError, WTimeoutError,
)

from incremental_etl.config import (
    BULK_WRITE_CHUNK, MAX_RETRIES, RETRY_BASE_DELAY_SECONDS,
    RETRY_MAX_DELAY_SECONDS, TRANSIENT_MONGO_CODES,
)
from incremental_etl.models import ETLRunError
from incremental_etl.utils import _chunked

logger = logging.getLogger("etl.production")


async def retry_write(
    operation: Callable[[], Any], label: str, *,
    max_retries: int = MAX_RETRIES, base_delay: float = RETRY_BASE_DELAY_SECONDS,
    max_delay: float = RETRY_MAX_DELAY_SECONDS,
    on_retry: Optional[Callable[[], None]] = None,
) -> Any:
    """Execute *operation* with exponential back-off on transient errors."""
    last_error: Optional[BaseException] = None
    for attempt in range(max_retries):
        try:
            return await asyncio.shield(operation())
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = exc
            if not is_retryable_error(exc) or attempt >= max_retries - 1:
                raise
            if on_retry is not None:
                on_retry()
            delay = min(max_delay, base_delay * (2 ** attempt))
            delay += random.uniform(0.0, 0.25)
            logger.warning(
                "%s failed attempt %s/%s: %s. Retry in %.2fs",
                label, attempt + 1, max_retries, exc, delay,
            )
            await asyncio.sleep(delay)

    raise ETLRunError(f"{label} failed") from last_error


async def bulk_write_with_retry(
    collection: Any, operations: List[UpdateOne], label: str, *,
    run_id: str = "", chunk_size: int = BULK_WRITE_CHUNK,
    max_retries: int = MAX_RETRIES, base_delay: float = RETRY_BASE_DELAY_SECONDS,
    max_delay: float = RETRY_MAX_DELAY_SECONDS,
    on_retry: Optional[Callable[[], None]] = None,
) -> int:
    """Execute bulk write with retry, chunked, with upsert-count check."""
    modified_total = 0
    for operation_chunk in _chunked(operations, chunk_size):
        ops = list(operation_chunk)
        result = await retry_write(
            functools.partial(collection.bulk_write, ops, ordered=False),
            label, max_retries=max_retries, base_delay=base_delay,
            max_delay=max_delay, on_retry=on_retry,
        )
        modified_total += int(getattr(result, "modified_count", 0))
        upserted = int(getattr(result, "upserted_count", 0))
        if upserted > 0:
            logger.warning(
                "[%s] Unexpected upsert: %s documents upserted (upsert=False)",
                run_id, upserted,
            )
    return modified_total


def is_retryable_error(exc: BaseException) -> bool:
    """Determine whether *exc* is a transient error worth retrying."""
    if isinstance(exc, (
        AutoReconnect, ConnectionFailure, ExecutionTimeout,
        NetworkTimeout, ServerSelectionTimeoutError, WTimeoutError,
    )):
        return True
    if isinstance(exc, BulkWriteError):
        details = exc.details or {}
        if details.get("writeConcernErrors") and not details.get("writeErrors"):
            return True
        return any(
            e.get("code") in TRANSIENT_MONGO_CODES
            for e in details.get("writeErrors", [])
        )
    if isinstance(exc, OperationFailure):
        if exc.code in TRANSIENT_MONGO_CODES:
            return True
        has_label = getattr(exc, "has_error_label", None)
        return bool(has_label and (
            exc.has_error_label("RetryableWriteError")
            or exc.has_error_label("TransientTransactionError")
        ))
    return isinstance(exc, PyMongoError)
