"""Distributed lock with heartbeat for the incremental ETL.

``heartbeat_loop`` prevents TTL expiry on legitimately long runs by
updating ``last_heartbeat_at`` every 60 seconds.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from datetime import timedelta

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from incremental_etl.config import (
    ETL_LOCKS_COLLECTION, HEARTBEAT_INTERVAL_SECONDS, LOCK_TTL_MINUTES,
)
from incremental_etl.models import ETLRunError
from incremental_etl.utils import utc_now

logger = logging.getLogger("etl.production")


async def acquire_run_lock(
    db: object, run_id: str, lock_ttl_minutes: int = LOCK_TTL_MINUTES,
) -> None:
    """Acquire the distributed ETL lock, raising on contention."""
    locks = db[ETL_LOCKS_COLLECTION]
    await locks.create_index([("_id", 1)], unique=True)

    now = utc_now()
    expires_at = now + timedelta(minutes=lock_ttl_minutes)

    try:
        lock = await locks.find_one_and_update(
            {
                "_id": "incremental_lca_etl",
                "$or": [{"expires_at": {"$lt": now}}, {"run_id": run_id}],
            },
            {
                "$set": {
                    "run_id": run_id, "hostname": socket.gethostname(),
                    "expires_at": expires_at, "updated_at": now,
                    "last_heartbeat_at": now,
                },
                "$setOnInsert": {"created_at": now},
            },
            upsert=True, return_document=ReturnDocument.AFTER, maxTimeMS=15000,
        )
    except DuplicateKeyError as exc:
        raise ETLRunError("Another ETL run holds the lock") from exc

    if not lock or lock.get("run_id") != run_id:
        raise ETLRunError("Could not acquire incremental ETL lock")

    logger.info("ETL lock acquired until %s", expires_at.isoformat())


async def release_run_lock(db: object, run_id: str) -> None:
    """Release the distributed ETL lock for *run_id*."""
    try:
        await db[ETL_LOCKS_COLLECTION].delete_one(
            {"_id": "incremental_lca_etl", "run_id": run_id},
        )
        logger.info("ETL lock released")
    except Exception:
        logger.warning("Could not release ETL lock for run %s", run_id, exc_info=True)


async def heartbeat_loop(
    db: object, run_id: str,
    interval: int = HEARTBEAT_INTERVAL_SECONDS,
) -> None:
    """Update lock heartbeat every *interval* seconds until cancelled."""
    while True:
        try:
            await asyncio.sleep(interval)
            await db[ETL_LOCKS_COLLECTION].update_one(
                {"_id": "incremental_lca_etl", "run_id": run_id},
                {"$set": {"last_heartbeat_at": utc_now()}},
            )
        except asyncio.CancelledError:
            return
        except Exception:
            logger.debug("Heartbeat update failed (non-critical)", exc_info=True)
