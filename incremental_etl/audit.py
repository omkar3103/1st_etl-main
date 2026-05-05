"""Audit document builders and batch-insert helpers.

Builds documents for ``etl_updates`` and ``etl_events`` collections with
batch_timestamp to avoid per-doc syscall overhead.
"""

from __future__ import annotations

import functools
import logging
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

from incremental_etl.models import AllocationKey
from incremental_etl.retry import retry_write
from incremental_etl.utils import _chunked, format_kolkata_time, kolkata_now, utc_now

logger = logging.getLogger("etl.production")


def build_update_audit_doc(
    run_id: str, source_doc: Dict[str, Any], dest_doc: Dict[str, Any],
    old_hash: str, new_hash: str, learning_changed: bool,
    mdt_changed: bool, batch_timestamp: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Build an audit document for a successful update."""
    key: AllocationKey = source_doc["_allocation_key"]
    ts = batch_timestamp or utc_now()
    return {
        "run_id": run_id, "created_at": ts,
        "timestamp": format_kolkata_time(ts),
        "date": kolkata_now().strftime("%Y%m%d"),
        "learner_id": key.learner_id, "eraServerId": key.era_server_id,
        "program_id": key.program_id, "e_course_id": key.e_course_id,
        "confirmation_month": key.confirmation_month,
        "confirmation_year": key.confirmation_year,
        "old_learning_hash": old_hash, "new_learning_hash": new_hash,
        "old_mdt": dest_doc.get("mDt"), "new_mdt": source_doc.get("mDt"),
        "learning_changed": learning_changed, "mdt_changed": mdt_changed,
    }


def build_event_audit_doc(
    run_id: str, event: str, source_doc: Dict[str, Any],
    message: Optional[str], batch_timestamp: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Build an audit document for an ETL event."""
    key: AllocationKey = source_doc["_allocation_key"]
    ts = batch_timestamp or utc_now()
    return {
        "run_id": run_id, "event": event, "created_at": ts,
        "timestamp": format_kolkata_time(ts),
        "learner_id": key.learner_id, "eraServerId": key.era_server_id,
        "program_id": key.program_id, "e_course_id": key.e_course_id,
        "confirmation_month": key.confirmation_month,
        "confirmation_year": key.confirmation_year,
        "mDt": source_doc.get("mDt"), "message": message or event,
    }


async def insert_many_with_retry(
    collection: Any, docs: List[Dict[str, Any]], label: str, *,
    chunk_size: int = 1000, max_retries: int = 4,
    base_delay: float = 0.5, max_delay: float = 10.0,
    strict: bool = False,
    on_retry: Optional[Callable[[], None]] = None,
    on_audit_error: Optional[Callable[[], None]] = None,
) -> None:
    """Insert documents with retry, chunking to avoid oversized requests."""
    if not docs:
        return
    try:
        for doc_chunk in _chunked(docs, chunk_size):
            chunk = list(doc_chunk)
            await retry_write(
                functools.partial(collection.insert_many, chunk, ordered=False),
                label, max_retries=max_retries, base_delay=base_delay,
                max_delay=max_delay, on_retry=on_retry,
            )
    except Exception:
        if on_audit_error is not None:
            on_audit_error()
        if strict:
            raise
        logger.warning("Skipping failed %s write", label, exc_info=True)
