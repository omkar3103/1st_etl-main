"""Index management for the incremental ETL pipeline.

Creates and verifies all MongoDB indexes required by the ETL including:
partial index on mDt, compound (eraServerId, mDt DESC) on sources,
unique index on etl_locks._id to prevent distributed lock race.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional, Tuple

from incremental_etl.config import (
    ETL_EVENTS_COLLECTION, ETL_HISTORY_COLLECTION, ETL_LOCKS_COLLECTION,
    ETL_STATS_COLLECTION, ETL_UPDATES_COLLECTION, LCA_COLLECTION,
)

logger = logging.getLogger("etl.production")


async def ensure_indexes(
    dest_db: Any, source_dbs: list, strict: bool = False,
) -> None:
    """Create or verify all required indexes on destination and source DBs."""
    try:
        # Fix: unique index on etl_locks._id BEFORE any lock acquisition
        await _ensure_index(
            dest_db[ETL_LOCKS_COLLECTION], [("_id", 1)],
            "etl_locks_id_unique", unique=True,
        )

        await _ensure_index(
            dest_db[ETL_HISTORY_COLLECTION],
            [("run_type", 1), ("status", 1), ("run_end_timestamp", -1)],
            "etl_history_success_lookup",
        )
        await _ensure_index(
            dest_db[ETL_HISTORY_COLLECTION],
            [("run_type", 1), ("run_end_time", -1)],
            "etl_history_run_end",
        )
        await _ensure_index(
            dest_db[ETL_UPDATES_COLLECTION], [("run_id", 1)], "etl_updates_run",
        )
        await _ensure_index(
            dest_db[ETL_UPDATES_COLLECTION],
            [("learner_id", 1), ("created_at", -1)], "etl_updates_learner",
        )
        await _ensure_index(
            dest_db[ETL_UPDATES_COLLECTION], [("date", 1)], "etl_updates_date",
        )
        await _ensure_index(
            dest_db[ETL_UPDATES_COLLECTION], [("eraServerId", 1)], "etl_updates_server",
        )
        await _ensure_index(
            dest_db[ETL_EVENTS_COLLECTION],
            [("run_id", 1), ("event", 1)], "etl_events_run_event",
        )
        await _ensure_index(
            dest_db[ETL_STATS_COLLECTION], [("saved_at", -1)], "etl_stats_saved_at",
        )
        await _ensure_index(
            dest_db[LCA_COLLECTION],
            [("learnerId", 1), ("eraServerId", 1), ("programId", 1),
             ("eCourseId", 1), ("confirmationMonth", 1), ("confirmationYear", 1)],
            "lca_identity_unique", unique=True,
        )
        # Partial index on mDt where it exists
        await dest_db[LCA_COLLECTION].create_index(
            [("mDt", -1)], name="lca_mdt_partial",
            partialFilterExpression={"mDt": {"$exists": True}},
        )

        # Source indexes: compound (eraServerId, mDt DESC) + mDt DESC
        for source_db in source_dbs:
            await _ensure_index(
                source_db[LCA_COLLECTION], [("mDt", -1)], "lca_mdt_desc",
            )
            await _ensure_index(
                source_db[LCA_COLLECTION],
                [("eraServerId", 1), ("mDt", -1)], "lca_server_mdt",
            )

        logger.info("ETL indexes verified")

    except Exception:
        logger.error("Index verification failed", exc_info=True)
        if strict:
            raise


async def _ensure_index(
    collection: Any, keys: List[Tuple[str, int]], name: str,
    unique: bool = False,
) -> None:
    """Create an index only if an equivalent one does not already exist."""
    if await _equivalent_index_exists(collection, keys, unique):
        return
    await collection.create_index(keys, name=name, unique=unique)


async def _equivalent_index_exists(
    collection: Any, keys: List[Tuple[str, int]], unique: bool,
) -> bool:
    """Return True if the collection already has a matching index."""
    async for index in collection.list_indexes():
        existing_keys = list(index.get("key", {}).items())
        if existing_keys == keys and bool(index.get("unique", False)) == bool(unique):
            return True
    return False
