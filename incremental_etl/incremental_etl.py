"""Orchestration class for the production incremental ETL pipeline.

``IncrementalETL`` wires together every specialised module.  All domain
logic is delegated — this file contains only orchestration.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import time
import uuid
from contextlib import suppress
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Set

from config import settings

from incremental_etl.config import (
    BATCH_SIZE, BULK_WRITE_CHUNK, LOOKBACK_HOURS, MAX_RETRIES, MAX_WORKERS,
    MEMORY_HARD_LIMIT_MB, MEMORY_SOFT_LIMIT_MB, PROGRESS_LOG_INTERVAL_SECONDS,
    RETRY_BASE_DELAY_SECONDS, RETRY_MAX_DELAY_SECONDS,
)
from incremental_etl.detailed_logger import DetailedUpdateLogger
from incremental_etl.hashing import clear_hash_cache
from incremental_etl.indexing import ensure_indexes
from incremental_etl.lock import acquire_run_lock, heartbeat_loop, release_run_lock
from incremental_etl.logging_config import configure_etl_logging
from incremental_etl.models import ETLRunError, SourceResult
from incremental_etl.mongo_client import create_dest_client, create_source_client
from incremental_etl.run_manager import (
    count_unique_updated_learners, mark_run_failed, mark_run_success,
    record_run_start, resolve_incremental_threshold,
)
from incremental_etl.source_processor import process_source
from incremental_etl.stats_writer import (
    build_run_stats, save_daily_stats_file, save_stats_to_db,
)
from incremental_etl.utils import clear_caches, format_kolkata_time, utc_now

try:
    import psutil
except ImportError:
    psutil = None

logger = logging.getLogger("etl.production")


class IncrementalETL:
    """Production-oriented incremental ETL for learner course allocation syncs."""

    def __init__(
        self,
        batch_size: int = BATCH_SIZE,
        max_workers: int = MAX_WORKERS,
        lookback_hours: int = LOOKBACK_HOURS,
        last_run_time: Optional[datetime] = None,
        bulk_write_chunk_size: int = BULK_WRITE_CHUNK,
        max_retries: int = MAX_RETRIES,
        retry_base_delay_seconds: float = RETRY_BASE_DELAY_SECONDS,
        retry_max_delay_seconds: float = RETRY_MAX_DELAY_SECONDS,
        enable_adaptive_batching: bool = True,
        memory_soft_limit_mb: int = MEMORY_SOFT_LIMIT_MB,
        memory_hard_limit_mb: int = MEMORY_HARD_LIMIT_MB,
        manage_indexes: bool = True,
        strict_index_errors: bool = False,
        enable_run_lock: bool = True,
        count_before_run: bool = False,
        strict_audit_writes: bool = False,
        progress_log_interval_seconds: int = PROGRESS_LOG_INTERVAL_SECONDS,
        log_dir: str = "logs",
    ) -> None:
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")

        configure_etl_logging(log_dir=log_dir)

        self.batch_size = int(batch_size)
        self.max_workers = int(max_workers)
        self.lookback_hours = int(lookback_hours)
        self.last_run_time = last_run_time
        self.bulk_write_chunk_size = int(bulk_write_chunk_size)
        self.max_retries = int(max_retries)
        self.retry_base_delay_seconds = float(retry_base_delay_seconds)
        self.retry_max_delay_seconds = float(retry_max_delay_seconds)
        self.enable_adaptive_batching = bool(enable_adaptive_batching)
        self.memory_soft_limit_mb = int(memory_soft_limit_mb)
        self.memory_hard_limit_mb = int(memory_hard_limit_mb)
        self.manage_indexes = bool(manage_indexes)
        self.strict_index_errors = bool(strict_index_errors)
        self.enable_run_lock = bool(enable_run_lock)
        self.count_before_run = bool(count_before_run)
        self.strict_audit_writes = bool(strict_audit_writes)
        self.progress_log_interval_seconds = int(progress_log_interval_seconds)

        self.run_id: str = str(uuid.uuid4())
        self.run_start_time: Optional[datetime] = None
        self.run_end_time: Optional[datetime] = None
        self._lock_acquired: bool = False
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._last_progress_log: float = 0.0
        self._memory_peak_mb: float = 0.0
        self._total_retries: int = 0
        self._audit_errors: int = 0
        self._shutdown_requested: bool = False
        self._batch_write_times_ms: List[float] = []
        self._updated_learners: Set[str] = set()
        self.update_logger = DetailedUpdateLogger()

        if psutil is None:
            logger.warning(
                "psutil not installed — adaptive batching disabled, memory tracking unavailable",
            )

        self.source_configs = list(getattr(settings, "SOURCE_DBS", []))
        if not self.source_configs:
            raise ValueError("settings.SOURCE_DBS must contain at least one source")

        self.dest_client = create_dest_client(settings.COMMON_DB_URI)
        self.dest_db = self.dest_client[settings.COMMON_DB_NAME]

        self.source_clients = []
        self.source_dbs = []
        for sc in self.source_configs:
            client = create_source_client(sc["uri"])
            self.source_clients.append(client)
            self.source_dbs.append(client[sc["db_name"]])

    # ── Public API ──────────────────────────────────────────────────────

    async def run_etl(self, scheduled_start_time: Optional[datetime] = None) -> Dict[str, Any]:
        """Execute one full incremental ETL run."""
        self.run_start_time = utc_now()
        started_perf = time.perf_counter()

        # Clear caches between runs
        clear_caches()
        clear_hash_cache()

        logger.info("=" * 70)
        logger.info("INCREMENTAL ETL STARTED - %s (Asia/Kolkata)", format_kolkata_time(self.run_start_time))
        logger.info("=" * 70)
        logger.info("MODE: Incremental - Looking for records modified since last successful run")
        logger.info("=" * 70)

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with suppress(NotImplementedError):
                loop.add_signal_handler(sig, self._request_shutdown, sig)

        try:
            await self._preflight_ping()

            if self.enable_run_lock:
                await acquire_run_lock(self.dest_db, self.run_id)
                self._lock_acquired = True
                self._heartbeat_task = asyncio.create_task(
                    heartbeat_loop(self.dest_db, self.run_id),
                )

            await record_run_start(self.dest_db, self.run_id, self.run_start_time)

            if self.manage_indexes:
                await ensure_indexes(
                    self.dest_db, self.source_dbs, strict=self.strict_index_errors,
                )

            threshold = await resolve_incremental_threshold(
                self.dest_db, self.last_run_time, self.lookback_hours,
            )
            logger.info("ETL run %s using mDt threshold %s", self.run_id, threshold)

            source_results = await self._process_all_sources(threshold)
            self.run_end_time = utc_now()

            exec_time = time.perf_counter() - started_perf
            unique_count = await count_unique_updated_learners(self.dest_db, self.run_id)

            stats = build_run_stats(
                source_results, exec_time,
                self.run_start_time, self.run_end_time,
                self._updated_learners, self._total_retries,
                self._audit_errors, self._memory_peak_mb,
                self._batch_write_times_ms,
            )

            await mark_run_success(self.dest_db, self.run_id, self.run_end_time, stats)
            await save_stats_to_db(
                self.dest_db, stats, self.run_start_time, self.run_end_time,
                self.lookback_hours, scheduled_start_time,
            )
            await save_daily_stats_file(stats)

            report = self.update_logger.save_daily_report()
            if report:
                logger.info("Daily update report saved: %s updates", report["total_updates"])

            logger.info("=" * 70)
            logger.info("INCREMENTAL ETL COMPLETED SUCCESSFULLY")
            logger.info("Total Documents in Source: %s", f"{stats['total_documents']:,}")
            logger.info("Documents to Process: %s", f"{stats['total_processed']:,}")
            logger.info("Documents Updated: %s", f"{stats['total_updated']:,}")
            logger.info("Documents Not Found: %s", f"{stats['total_not_found']:,}")
            logger.info("Documents Skipped: %s", f"{stats['total_skipped']:,}")
            logger.info("Unique Learners Updated: %s", f"{stats['updated_learners_count']:,}")
            logger.info("Total Errors: %s", stats["total_errors"])
            logger.info("Execution Time: %.2f seconds", stats["execution_time"])
            if stats["total_processed"] > 0:
                efficiency = (stats["total_updated"] / stats["total_processed"]) * 100
                logger.info("Update Efficiency: %.1f%%", efficiency)
            logger.info("=" * 70)

            return stats

        except Exception as exc:
            self.run_end_time = utc_now()
            await mark_run_failed(
                self.dest_db, self.run_id, self.run_end_time,
                exc, time.perf_counter() - started_perf,
            )
            logger.error("ETL run %s failed: %s", self.run_id, exc, exc_info=True)
            raise

        finally:
            if self._heartbeat_task:
                self._heartbeat_task.cancel()
                with suppress(asyncio.CancelledError):
                    await self._heartbeat_task
            if self._lock_acquired:
                await release_run_lock(self.dest_db, self.run_id)
            await self.cleanup()

    # ── Source orchestration ────────────────────────────────────────────

    async def _process_all_sources(self, threshold: int) -> List[SourceResult]:
        """Process all sources with bounded concurrency."""
        worker_count = min(self.max_workers, len(self.source_dbs))
        semaphore = asyncio.Semaphore(worker_count)

        async def run_source(index: int) -> SourceResult:
            async with semaphore:
                return await process_source(
                    index, threshold,
                    source_configs=self.source_configs,
                    source_dbs=self.source_dbs,
                    dest_db=self.dest_db,
                    run_id=self.run_id,
                    batch_size=self.batch_size,
                    count_before_run=self.count_before_run,
                    bulk_write_chunk_size=self.bulk_write_chunk_size,
                    max_retries=self.max_retries,
                    base_delay=self.retry_base_delay_seconds,
                    max_delay=self.retry_max_delay_seconds,
                    strict_audit_writes=self.strict_audit_writes,
                    update_logger=self.update_logger,
                    adaptive_batch_fn=self._adaptive_batch_size,
                    progress_fn=self._log_progress,
                    shutdown_check_fn=lambda: self._shutdown_requested,
                    on_retry=self._inc_retry,
                    on_audit_error=self._inc_audit_error,
                    memory_fn=self._memory_usage_mb,
                    on_batch_done=self._record_batch_metrics,
                )

        tasks = [asyncio.create_task(run_source(i)) for i in range(len(self.source_dbs))]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        source_results: List[SourceResult] = []
        failures: List[str] = []
        for idx, result in enumerate(results):
            if isinstance(result, Exception):
                failures.append(f"source {idx + 1}: {result}")
            else:
                source_results.append(result)

        if failures:
            raise ETLRunError("One or more sources failed: " + "; ".join(failures))
        return source_results

    # ── Internal helpers ────────────────────────────────────────────────

    def _record_batch_metrics(self, metrics: Dict[str, Any]) -> None:
        """Collect batch-level metrics for p50/p99 and learner tracking."""
        write_ms = metrics.get("write_ms", 0.0)
        if write_ms > 0:
            self._batch_write_times_ms.append(write_ms)
        logger.info(
            "Batch done: source=%s seq=%s in=%s deduped=%s compared=%s "
            "updated=%s not_found=%s lookup=%.1fms write=%.1fms mem=%.1fMB",
            metrics.get("source_id"), metrics.get("batch_seq"),
            metrics.get("docs_in"), metrics.get("docs_deduped"),
            metrics.get("docs_compared"), metrics.get("docs_updated"),
            metrics.get("docs_not_found"),
            metrics.get("lookup_ms", 0), write_ms,
            metrics.get("memory_mb", 0),
        )

    def _inc_retry(self) -> None:
        self._total_retries += 1

    def _inc_audit_error(self) -> None:
        self._audit_errors += 1

    def _adaptive_batch_size(self, current: int) -> int:
        """Adjust batch size based on memory pressure."""
        if not self.enable_adaptive_batching:
            return current
        mem = self._memory_usage_mb()
        self._memory_peak_mb = max(self._memory_peak_mb, mem)
        if mem >= self.memory_hard_limit_mb:
            new = max(100, int(current * 0.35))
            logger.warning("High memory %.1f MB; batch → %s", mem, new)
            return new
        if mem >= self.memory_soft_limit_mb:
            new = max(250, int(current * 0.65))
            logger.info("Memory %.1f MB; batch → %s", mem, new)
            return new
        if mem and mem < self.memory_soft_limit_mb * 0.5 and current < self.batch_size:
            return min(self.batch_size, int(current * 1.25))
        return current

    def _memory_usage_mb(self) -> float:
        if psutil is None:
            return 0.0
        try:
            return psutil.Process().memory_info().rss / 1024 / 1024
        except Exception:
            return 0.0

    def _log_progress(self, result: SourceResult) -> None:
        now = time.monotonic()
        if now - self._last_progress_log < self.progress_log_interval_seconds:
            return
        self._last_progress_log = now
        logger.info(
            "Progress source=%s scanned=%s valid=%s compared=%s "
            "updated=%s not_found=%s memory=%.1fMB",
            result.era_server_id, result.scanned, result.valid,
            result.compared, result.updated, result.not_found,
            self._memory_usage_mb(),
        )

    def _request_shutdown(self, sig: int) -> None:
        logger.warning("Signal %s — graceful shutdown for run %s", sig, self.run_id)
        self._shutdown_requested = True

    async def _preflight_ping(self) -> None:
        """Verify connectivity to all databases."""
        try:
            await self.dest_client.admin.command("ping")
            logger.info("[%s] Destination DB ping OK", self.run_id)
        except Exception as exc:
            raise ETLRunError(f"Destination DB unreachable: {exc}") from exc
        for i, client in enumerate(self.source_clients):
            try:
                await client.admin.command("ping")
                logger.info("[%s] Source %s DB ping OK", self.run_id, i + 1)
            except Exception as exc:
                raise ETLRunError(f"Source {i + 1} DB unreachable: {exc}") from exc

    async def cleanup(self) -> None:
        """Close all database connections."""
        for i, client in enumerate(self.source_clients):
            try:
                client.close()
            except Exception:
                logger.warning("Failed to close source client %s", i + 1, exc_info=True)
        try:
            self.dest_client.close()
        except Exception:
            logger.warning("Failed to close destination client", exc_info=True)
        logger.info("ETL database connections closed")


# Drop-in alias
OptimizedIncrementalETL = IncrementalETL
