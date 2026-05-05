"""Stats persistence — writes to both DB and daily JSON files.

Preserves the exact ``etl_history`` document shape used by the dashboard:
``run_window``, ``next_run_scheduled_at``, ``total_documents``,
``total_processed``, ``total_updated``, etc.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from incremental_etl.config import ETL_STATS_COLLECTION, KOLKATA_TZ, LOOKBACK_HOURS
from incremental_etl.models import SourceResult
from incremental_etl.utils import format_kolkata_time, kolkata_now, utc_now

logger = logging.getLogger("etl.production")


async def save_stats_to_db(
    db: Any, stats: Dict[str, Any],
    run_start_time: Optional[datetime],
    run_end_time: Optional[datetime],
    lookback_hours: int = LOOKBACK_HOURS,
    scheduled_start_time: Optional[datetime] = None,
) -> None:
    """Write stats to etl_stats (upsert latest) and insert into etl_history."""
    try:
        # ── etl_stats (latest snapshot) ─────────────────────────────────
        await db[ETL_STATS_COLLECTION].update_one(
            {"_id": "latest_stats"},
            {"$set": {**stats, "saved_at": format_kolkata_time()}},
            upsert=True,
        )

        # ── etl_history (per-run archive) ───────────────────────────────
        run_start = run_start_time or kolkata_now()
        run_end = run_end_time or kolkata_now()
        run_start_str = format_kolkata_time(run_start)
        run_end_str = format_kolkata_time(run_end)

        # Run window calculation (from old ScheduledETL)
        if scheduled_start_time:
            if scheduled_start_time.tzinfo is None:
                from zoneinfo import ZoneInfo
                scheduled_start_time = scheduled_start_time.replace(
                    tzinfo=ZoneInfo("UTC"),
                ).astimezone(KOLKATA_TZ)
            window_start = scheduled_start_time.astimezone(KOLKATA_TZ)
        else:
            kolkata_start = run_start.astimezone(KOLKATA_TZ) if run_start.tzinfo else run_start
            minute = kolkata_start.minute
            if minute < 15:
                window_minute = 0
            elif minute < 45:
                window_minute = 30
            else:
                window_minute = 0
                kolkata_start = kolkata_start + timedelta(hours=1)
            window_start = kolkata_start.replace(
                minute=window_minute, second=0, microsecond=0,
            )

        window_end = window_start + timedelta(minutes=30)
        run_window = f"{window_start.strftime('%H:%M')}-{window_end.strftime('%H:%M')}"

        # Next run calculation
        next_run = run_end.astimezone(KOLKATA_TZ) if run_end.tzinfo else run_end
        next_run = next_run.replace(second=0, microsecond=0)
        if next_run.minute < 30:
            next_run = next_run.replace(minute=30)
        else:
            next_run = next_run.replace(minute=0) + timedelta(hours=1)

        last_run_ts = int(
            run_end.astimezone(KOLKATA_TZ).astimezone(
                __import__("datetime").timezone.utc,
            ).timestamp()
        ) if run_end.tzinfo else int(run_end.timestamp())

        history_entry = {
            "run_timestamp": run_end_str,
            "run_start_time": run_start_str,
            "run_end_time": run_end_str,
            "run_end_timestamp": last_run_ts,
            "run_window": run_window,
            "next_run_scheduled_at": format_kolkata_time(next_run),
            "run_type": "INCREMENTAL",
            "lookback_hours": lookback_hours,
            "total_documents": stats.get("total_documents", 0),
            "total_processed": stats.get("total_processed", 0),
            "total_updated": stats.get("total_updated", 0),
            "total_not_found": stats.get("total_not_found", 0),
            "total_skipped": stats.get("total_skipped", 0),
            "updated_learners_count": stats.get("updated_learners_count", 0),
            "execution_time": stats.get("execution_time", 0),
            "updates_by_server": {
                str(k): v for k, v in stats.get("updates_by_server", {}).items()
            },
            "updates_by_confirmation": {
                str(k): v for k, v in stats.get("updates_by_confirmation", {}).items()
            },
        }

        await db["etl_history"].insert_one(history_entry)
        logger.info(
            "Statistics saved — Run: %s to %s, Type: INCREMENTAL",
            run_start_str, run_end_str,
        )
    except Exception:
        logger.error("Error saving stats to DB", exc_info=True)


def build_run_stats(
    source_results: List[SourceResult], execution_time: float,
    run_start_time: Optional[datetime], run_end_time: Optional[datetime],
    updated_learners: Set[str], total_retries: int = 0,
    audit_errors: int = 0, memory_peak_mb: float = 0.0,
    batch_write_times_ms: Optional[List[float]] = None,
) -> Dict[str, Any]:
    """Build the canonical stats dict using OLD field names for dashboard."""
    total_documents = sum(r.total_documents for r in source_results)
    total_processed = sum(r.scanned for r in source_results)
    total_updated = sum(r.updated for r in source_results)
    total_not_found = sum(r.not_found for r in source_results)
    total_skipped = total_documents - sum(r.pre_scan_count or r.scanned for r in source_results)

    updates_by_server: Dict[str, int] = {}
    updates_by_confirmation: Dict[str, int] = {}
    for r in source_results:
        if r.updated:
            updates_by_server[str(r.era_server_id)] = r.updated
        for k, v in r.updates_by_confirmation.items():
            updates_by_confirmation[k] = updates_by_confirmation.get(k, 0) + v

    stats: Dict[str, Any] = {
        "total_documents": total_documents,
        "total_processed": total_processed,
        "total_updated": total_updated,
        "total_not_found": total_not_found,
        "total_skipped": max(0, total_skipped),
        "total_errors": sum(r.errors for r in source_results) + audit_errors,
        "last_run": format_kolkata_time(run_end_time),
        "execution_time": round(execution_time, 2),
        "lookback_hours": LOOKBACK_HOURS,
        "updated_learners": list(updated_learners)[:1000],
        "updated_learners_count": len(updated_learners),
        "updates_by_server": {str(k): v for k, v in updates_by_server.items()},
        "updates_by_confirmation": {str(k): v for k, v in updates_by_confirmation.items()},
        "total_retries": total_retries,
        "audit_errors": audit_errors,
        "memory_peak_mb": round(memory_peak_mb, 2),
        "sources": [asdict(r) for r in source_results],
        "total_sources": len(source_results),
    }

    # p50/p99 batch write latencies
    if batch_write_times_ms:
        import statistics
        sorted_times = sorted(batch_write_times_ms)
        quantiles = statistics.quantiles(sorted_times, n=100) if len(sorted_times) >= 2 else sorted_times
        stats["p50_batch_write_ms"] = round(quantiles[49] if len(quantiles) > 49 else sorted_times[len(sorted_times) // 2], 1)
        stats["p99_batch_write_ms"] = round(quantiles[98] if len(quantiles) > 98 else sorted_times[-1], 1)

    return stats


async def save_daily_stats_file(stats: Dict[str, Any]) -> None:
    """Save daily statistics to a JSON file under logs/stats/."""
    try:
        stats_dir = Path("logs/stats")
        stats_dir.mkdir(exist_ok=True, parents=True)
        today = kolkata_now().strftime("%Y%m%d")
        stats_file = stats_dir / f"etl_stats_{today}.json"

        file_stats = dict(stats)
        if "updates_by_server" in file_stats:
            file_stats["updates_by_server"] = {
                str(k): v for k, v in file_stats["updates_by_server"].items()
            }
        if "updates_by_confirmation" in file_stats:
            file_stats["updates_by_confirmation"] = {
                str(k): v for k, v in file_stats["updates_by_confirmation"].items()
            }

        with open(stats_file, "w", encoding="utf-8") as f:
            json.dump(file_stats, f, indent=2, default=str)

        logger.info("Statistics saved to file: %s", stats_file)
    except Exception:
        logger.error("Error saving stats file", exc_info=True)
