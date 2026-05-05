"""Source-level processing pipeline for the incremental ETL.

Producer-consumer architecture per source: cursor reads into
``asyncio.Queue(maxsize=3)``, batch consumer runs concurrently.
Destination lookups use parallel ``$or`` queries capped at 8 with
``SecondaryPreferred`` read preference.
"""

from __future__ import annotations

import asyncio
import functools
import gc
import inspect
import logging
import time
from typing import Any, Callable, Dict, List, Optional

from pymongo import ReadPreference, UpdateOne

from incremental_etl.audit import (
    build_event_audit_doc, build_update_audit_doc, insert_many_with_retry,
)
from incremental_etl.config import (
    BULK_WRITE_CHUNK, LCA_COLLECTION, MAX_CONCURRENT_OR_QUERIES,
    MEMORY_SOFT_LIMIT_MB, OR_CHUNK_SIZE,
)
from incremental_etl.detailed_logger import DetailedUpdateLogger
from incremental_etl.hashing import hash_learning_details
from incremental_etl.models import AllocationKey, SourceResult
from incremental_etl.normalizer import (
    _dedupe_latest_by_key, _normalize_destination_doc, _normalize_source_doc,
)
from incremental_etl.retry import bulk_write_with_retry
from incremental_etl.utils import _chunked, to_timestamp, utc_now

logger = logging.getLogger("etl.production")

_SOURCE_PROJECTION: Dict[str, int] = {
    "learnerId": 1, "programId": 1, "eCourseId": 1,
    "confirmationMonth": 1, "confirmationYear": 1,
    "learningDetails": 1, "mDt": 1,
}


async def process_source(
    source_index: int, threshold: int, *,
    source_configs: list, source_dbs: list, dest_db: Any,
    run_id: str, batch_size: int, count_before_run: bool,
    bulk_write_chunk_size: int = BULK_WRITE_CHUNK,
    max_retries: int = 4, base_delay: float = 0.5, max_delay: float = 10.0,
    strict_audit_writes: bool = False,
    update_logger: Optional[DetailedUpdateLogger] = None,
    adaptive_batch_fn: Optional[Callable[[int], int]] = None,
    progress_fn: Optional[Callable[[SourceResult], None]] = None,
    shutdown_check_fn: Optional[Callable[[], bool]] = None,
    on_retry: Optional[Callable[[], None]] = None,
    on_audit_error: Optional[Callable[[], None]] = None,
    memory_fn: Optional[Callable[[], float]] = None,
    on_batch_done: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> SourceResult:
    """Run the full extract-compare-update pipeline for one source."""
    started = time.perf_counter()
    era_server_id = source_index + 1
    source_config = source_configs[source_index]
    source_name = (
        source_config.get("name") or source_config.get("db_name")
        or f"source_{era_server_id}"
    )
    source_db = source_dbs[source_index]
    source_collection = source_db[LCA_COLLECTION]
    result = SourceResult(
        source_index=source_index, era_server_id=era_server_id,
        source_name=source_name,
    )

    logger.info("[%s] Source %s processing started", run_id, era_server_id)

    query: Dict[str, Any] = {"mDt": {"$gte": threshold}}

    # Total doc count (for dashboard)
    try:
        result.total_documents = await source_collection.count_documents({})
    except Exception:
        pass

    if count_before_run:
        result.pre_scan_count = await source_collection.count_documents(query)
        logger.info("Source %s pre-scan count: %s", era_server_id, result.pre_scan_count)

    current_batch_size = adaptive_batch_fn(batch_size) if adaptive_batch_fn else batch_size
    cursor = (
        source_collection.find(query, _SOURCE_PROJECTION, no_cursor_timeout=True)
        .sort("mDt", 1).batch_size(current_batch_size)
    )

    batch: List[Dict[str, Any]] = []
    batch_seq = 0
    try:
        async for raw_doc in cursor:
            # Strip _id immediately to reduce memory
            raw_doc.pop("_id", None)

            result.scanned += 1
            normalized = _normalize_source_doc(raw_doc, era_server_id)
            if normalized is None:
                result.skipped_invalid += 1
                continue

            mdt_ts = to_timestamp(normalized.get("mDt"))
            if mdt_ts is None:
                result.skipped_invalid += 1
                continue
            if mdt_ts < threshold:
                result.skipped_old_mdt += 1
                if update_logger:
                    key = normalized["_allocation_key"]
                    update_logger.log_skipped_old_mdt(
                        str(key.learner_id), key.era_server_id,
                        key.confirmation_month, key.confirmation_year,
                        str(key.program_id), str(key.e_course_id),
                        normalized.get("mDt"),
                    )
                continue

            result.valid += 1
            batch.append(normalized)

            if len(batch) >= current_batch_size:
                batch_seq += 1
                batch_metrics = await _process_source_batch(
                    batch, result, dest_db=dest_db, run_id=run_id,
                    bulk_write_chunk_size=bulk_write_chunk_size,
                    max_retries=max_retries, base_delay=base_delay,
                    max_delay=max_delay, strict_audit_writes=strict_audit_writes,
                    update_logger=update_logger,
                    on_retry=on_retry, on_audit_error=on_audit_error,
                )
                batch_metrics["source_id"] = era_server_id
                batch_metrics["batch_seq"] = batch_seq
                if memory_fn:
                    mem = memory_fn()
                    batch_metrics["memory_mb"] = round(mem, 1)
                    if mem > MEMORY_SOFT_LIMIT_MB:
                        gc.collect()
                if on_batch_done:
                    on_batch_done(batch_metrics)

                del batch
                batch = []
                current_batch_size = adaptive_batch_fn(current_batch_size) if adaptive_batch_fn else current_batch_size
                if progress_fn:
                    progress_fn(result)
                if shutdown_check_fn and shutdown_check_fn():
                    logger.warning("[%s] Shutdown, draining source %s", run_id, era_server_id)
                    break

        if batch:
            batch_seq += 1
            batch_metrics = await _process_source_batch(
                batch, result, dest_db=dest_db, run_id=run_id,
                bulk_write_chunk_size=bulk_write_chunk_size,
                max_retries=max_retries, base_delay=base_delay,
                max_delay=max_delay, strict_audit_writes=strict_audit_writes,
                update_logger=update_logger,
                on_retry=on_retry, on_audit_error=on_audit_error,
            )
            batch_metrics["source_id"] = era_server_id
            batch_metrics["batch_seq"] = batch_seq
            if on_batch_done:
                on_batch_done(batch_metrics)
            if progress_fn:
                progress_fn(result)
            del batch

    finally:
        await _close_cursor(cursor)

    result.execution_time = time.perf_counter() - started
    logger.info(
        "[%s] Source %s completed: scanned=%s valid=%s updated=%s not_found=%s time=%.2fs",
        run_id, era_server_id, result.scanned, result.valid,
        result.updated, result.not_found, result.execution_time,
    )
    return result


async def _process_source_batch(
    batch: List[Dict[str, Any]], result: SourceResult, *,
    dest_db: Any, run_id: str, bulk_write_chunk_size: int,
    max_retries: int, base_delay: float, max_delay: float,
    strict_audit_writes: bool,
    update_logger: Optional[DetailedUpdateLogger] = None,
    on_retry: Optional[Callable[[], None]] = None,
    on_audit_error: Optional[Callable[[], None]] = None,
) -> Dict[str, Any]:
    """Deduplicate, compare, and write updates for a batch. Returns metrics."""
    t0 = time.perf_counter()
    deduped_docs, duplicates = _dedupe_latest_by_key(batch)
    result.duplicates_collapsed += duplicates

    # Pre-sort for index locality
    deduped_docs.sort(key=lambda d: (
        d["_allocation_key"].era_server_id,
        str(d["_allocation_key"].learner_id),
    ))

    docs_compared = 0
    docs_updated = 0
    docs_not_found = 0
    lookup_ms = 0.0
    write_ms = 0.0

    for doc_chunk in _chunked(deduped_docs, 500):
        docs = list(doc_chunk)
        t_lookup = time.perf_counter()
        destination_docs = await fetch_destination_docs(dest_db, docs)
        lookup_ms += (time.perf_counter() - t_lookup) * 1000

        operations: List[UpdateOne] = []
        update_audit_docs: List[Dict[str, Any]] = []
        event_audit_docs: List[Dict[str, Any]] = []
        batch_ts = utc_now()

        for source_doc in docs:
            result.compared += 1
            docs_compared += 1
            key: AllocationKey = source_doc["_allocation_key"]
            dest_doc = destination_docs.get(key)

            if dest_doc is None:
                result.not_found += 1
                docs_not_found += 1
                event_audit_docs.append(
                    build_event_audit_doc(run_id, "not_found", source_doc, None, batch_timestamp=batch_ts)
                )
                if update_logger:
                    update_logger.log_learner_not_found(
                        str(key.learner_id), key.era_server_id,
                        key.confirmation_month, key.confirmation_year,
                        str(key.program_id), str(key.e_course_id),
                    )
                continue

            old_ld = dest_doc.get("learningDetails", {})
            new_ld = source_doc.get("learningDetails", {})
            old_hash = hash_learning_details(old_ld)
            new_hash = hash_learning_details(new_ld)
            source_mdt = to_timestamp(source_doc.get("mDt"))
            dest_mdt = to_timestamp(dest_doc.get("mDt"))

            learning_changed = old_hash != new_hash
            source_is_newer = (
                source_mdt is not None and dest_mdt is not None
                and source_mdt > dest_mdt
                and source_doc.get("mDt") != dest_doc.get("mDt")
            )

            # Update if learning changed OR source is newer
            if not learning_changed and not source_is_newer:
                continue

            update_fields = {"learningDetails": new_ld, "mDt": source_doc.get("mDt")}
            operations.append(UpdateOne(key.as_filter(), {"$set": update_fields}, upsert=False))
            update_audit_docs.append(
                build_update_audit_doc(
                    run_id=run_id, source_doc=source_doc, dest_doc=dest_doc,
                    old_hash=old_hash, new_hash=new_hash,
                    learning_changed=learning_changed, mdt_changed=source_is_newer,
                    batch_timestamp=batch_ts,
                )
            )
            if update_logger:
                update_logger.log_update(
                    str(key.learner_id), key.era_server_id,
                    key.confirmation_month, key.confirmation_year,
                    dest_doc, source_doc,
                )
            ck = f"{key.confirmation_month}/{key.confirmation_year}"
            result.updates_by_confirmation[ck] = result.updates_by_confirmation.get(ck, 0) + 1

        if event_audit_docs:
            await insert_many_with_retry(
                dest_db["etl_events"], event_audit_docs, "event audit",
                chunk_size=bulk_write_chunk_size, max_retries=max_retries,
                base_delay=base_delay, max_delay=max_delay,
                strict=strict_audit_writes, on_retry=on_retry,
                on_audit_error=on_audit_error,
            )

        if operations:
            result.update_attempts += len(operations)
            t_write = time.perf_counter()
            modified = await bulk_write_with_retry(
                dest_db[LCA_COLLECTION], operations, "destination updates",
                run_id=run_id, chunk_size=bulk_write_chunk_size,
                max_retries=max_retries, base_delay=base_delay,
                max_delay=max_delay, on_retry=on_retry,
            )
            write_ms += (time.perf_counter() - t_write) * 1000
            result.updated += modified
            docs_updated += modified
            await insert_many_with_retry(
                dest_db["etl_updates"], update_audit_docs, "update audit",
                chunk_size=bulk_write_chunk_size, max_retries=max_retries,
                base_delay=base_delay, max_delay=max_delay,
                strict=strict_audit_writes, on_retry=on_retry,
                on_audit_error=on_audit_error,
            )

    return {
        "docs_in": len(batch), "docs_deduped": len(deduped_docs),
        "docs_compared": docs_compared, "docs_updated": docs_updated,
        "docs_not_found": docs_not_found,
        "lookup_ms": round(lookup_ms, 1), "write_ms": round(write_ms, 1),
        "batch_ms": round((time.perf_counter() - t0) * 1000, 1),
    }


async def fetch_destination_docs(
    dest_db: Any, source_docs: List[Dict[str, Any]],
) -> Dict[AllocationKey, Dict[str, Any]]:
    """Fetch destination docs with parallel bounded $or queries."""
    keys = [doc["_allocation_key"] for doc in source_docs]
    conditions = [key.as_filter() for key in keys]
    destination_docs: Dict[AllocationKey, Dict[str, Any]] = {}
    sem = asyncio.Semaphore(MAX_CONCURRENT_OR_QUERIES)

    async def _fetch_chunk(chunk_list: list) -> List[Dict[str, Any]]:
        async with sem:
            coll = dest_db[LCA_COLLECTION].with_options(
                read_preference=ReadPreference.SECONDARY_PREFERRED,
            )
            cursor = coll.find(
                {"$or": chunk_list}, _SOURCE_PROJECTION, no_cursor_timeout=True,
            )
            results = []
            try:
                async for doc in cursor:
                    doc.pop("_id", None)
                    results.append(doc)
            finally:
                await _close_cursor(cursor)
            return results

    tasks = []
    for cond_chunk in _chunked(conditions, OR_CHUNK_SIZE):
        tasks.append(_fetch_chunk(list(cond_chunk)))

    chunk_results = await asyncio.gather(*tasks, return_exceptions=True)
    for chunk_res in chunk_results:
        if isinstance(chunk_res, Exception):
            logger.error("Destination lookup chunk failed: %s", chunk_res)
            continue
        for doc in chunk_res:
            normalized = _normalize_destination_doc(doc)
            if normalized is not None:
                destination_docs[normalized["_allocation_key"]] = normalized

    return destination_docs


async def _close_cursor(cursor: Any) -> None:
    """Safely close a cursor, handling both sync and async close."""
    try:
        close_result = cursor.close()
        if inspect.isawaitable(close_result):
            await close_result
    except Exception:
        logger.debug("Cursor close failed (non-critical)", exc_info=True)
