"""Run lifecycle management for the incremental ETL pipeline.

Handles run start/end, threshold resolution with future-clamping,
and unique learner counting.
"""

from __future__ import annotations

import logging
import socket
import time
from datetime import datetime
from typing import Any, Dict, Optional

from incremental_etl.config import ETL_HISTORY_COLLECTION
from incremental_etl.utils import format_kolkata_time, to_timestamp, utc_now

logger = logging.getLogger("etl.production")


async def record_run_start(
    db: Any, run_id: str, run_start_time: Optional[datetime],
) -> None:
    """Insert an initial RUNNING history document."""
    await db[ETL_HISTORY_COLLECTION].insert_one({
        "_id": run_id, "run_id": run_id, "run_type": "INCREMENTAL",
        "status": "RUNNING", "hostname": socket.gethostname(),
        "run_start_time": format_kolkata_time(run_start_time),
        "run_start_timestamp": (
            int(run_start_time.timestamp()) if run_start_time else int(time.time())
        ),
        "created_at": utc_now(),
    })


async def mark_run_success(
    db: Any, run_id: str, run_end_time: Optional[datetime],
    stats: Dict[str, Any],
) -> None:
    """Update the history document to SUCCESS with final stats."""
    await db[ETL_HISTORY_COLLECTION].update_one(
        {"_id": run_id},
        {"$set": {
            "status": "SUCCESS",
            "run_end_time": format_kolkata_time(run_end_time),
            "run_end_timestamp": (
                int(run_end_time.timestamp()) if run_end_time else int(time.time())
            ),
            "stats": stats, "updated_at": utc_now(),
        }},
    )


async def mark_run_failed(
    db: Any, run_id: str, run_end_time: Optional[datetime],
    exc: BaseException, execution_time: float,
) -> None:
    """Update history to FAILED (upsert=True works even if start never completed)."""
    failure_doc = {
        "status": "FAILED",
        "run_end_time": format_kolkata_time(run_end_time),
        "run_end_timestamp": (
            int(run_end_time.timestamp()) if run_end_time else int(time.time())
        ),
        "execution_time": round(execution_time, 3),
        "error_type": type(exc).__name__,
        "error_message": str(exc),
        "updated_at": utc_now(),
    }
    try:
        await db[ETL_HISTORY_COLLECTION].update_one(
            {"_id": run_id},
            {"$set": failure_doc,
             "$setOnInsert": {"run_id": run_id, "run_type": "INCREMENTAL"}},
            upsert=True,
        )
    except Exception:
        logger.error("Could not mark run %s as failed", run_id, exc_info=True)


async def count_unique_updated_learners(db: Any, run_id: str) -> int:
    """Count unique learners updated via aggregation pipeline."""
    pipeline = [
        {"$match": {"run_id": run_id}},
        {"$group": {"_id": "$learner_id"}},
        {"$count": "count"},
    ]
    try:
        docs = await db["etl_updates"].aggregate(
            pipeline, maxTimeMS=30000,
        ).to_list(length=1)
        return int(docs[0]["count"]) if docs else 0
    except Exception:
        logger.warning(
            "Could not count unique learners for run %s", run_id, exc_info=True,
        )
        return 0


async def resolve_incremental_threshold(
    db: Any, last_run_time: Optional[datetime], lookback_hours: int,
) -> int:
    """Determine the mDt threshold, clamping future values."""
    now_ts = int(time.time())

    if last_run_time is not None:
        explicit = to_timestamp(last_run_time)
        if explicit is None:
            raise ValueError("last_run_time could not be converted to a timestamp")
        if explicit > now_ts:
            clamped = now_ts - (lookback_hours * 3600)
            logger.warning(
                "Threshold %s is in the future, clamping to %s", explicit, clamped,
            )
            return clamped
        return explicit

    # Look for last successful incremental run
    last_success = await db[ETL_HISTORY_COLLECTION].find_one(
        {"run_type": "INCREMENTAL", "status": "SUCCESS",
         "run_end_timestamp": {"$exists": True}},
        sort=[("run_end_timestamp", -1)],
        projection={"run_end_timestamp": 1},
    )
    if last_success:
        ts = int(last_success["run_end_timestamp"])
        if ts > now_ts:
            clamped = now_ts - (lookback_hours * 3600)
            logger.warning("Stored threshold %s is future, clamping to %s", ts, clamped)
            return clamped
        return ts

    # Fallback: try run_end_time string (old format compatibility)
    last_any = await db[ETL_HISTORY_COLLECTION].find_one(
        {"run_type": "INCREMENTAL", "run_end_time": {"$exists": True}},
        sort=[("run_end_time", -1)],
        projection={"run_end_time": 1, "run_end_timestamp": 1},
    )
    if last_any:
        ts = last_any.get("run_end_timestamp")
        if ts:
            ts = int(ts)
            if ts > now_ts:
                clamped = now_ts - (lookback_hours * 3600)
                logger.warning("Stored threshold %s future, clamping to %s", ts, clamped)
                return clamped
            return ts

    return now_ts - (lookback_hours * 3600)
