"""Scheduled ETL runner — incremental runs at :00 and :30 each hour.

Waits in 60-second check intervals watching for shutdown.  On error
during a run, logs and retries after 5 minutes.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from incremental_etl.config import KOLKATA_TZ, SCHEDULE_INTERVAL_MINUTES
from incremental_etl.utils import format_kolkata_time

logger = logging.getLogger("etl.schedule")


class ScheduledETL:
    """Schedule ETL to run every 30 minutes at :00 and :30."""

    def __init__(
        self,
        interval_minutes: int = SCHEDULE_INTERVAL_MINUTES,
        lookback_hours: int = 1,
        batch_size: int = 5000,
        max_workers: int = 4,
        log_dir: str = "logs",
    ) -> None:
        self.interval_minutes = interval_minutes
        self.lookback_hours = lookback_hours
        self.batch_size = batch_size
        self.max_workers = max_workers
        self.log_dir = log_dir
        self.is_running: bool = False

    async def run_scheduled(self) -> None:
        """Main scheduling loop — runs until ``stop()`` is called."""
        self.is_running = True

        logger.info("=" * 70)
        logger.info("ETL SCHEDULER STARTED - %s", format_kolkata_time())
        logger.info("Regular runs: Every %s minutes", self.interval_minutes)
        logger.info("Lookback for regular runs: %s hour", self.lookback_hours)
        logger.info("=" * 70)

        while self.is_running:
            try:
                now = datetime.now(KOLKATA_TZ)

                # Calculate next :00 or :30 mark
                if now.minute < 30:
                    next_run = now.replace(minute=30, second=0, microsecond=0)
                else:
                    next_run = now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)

                seconds_to_wait = (next_run - now).total_seconds()

                if seconds_to_wait > 0:
                    logger.info(
                        "Next run at: %s (in %.0f seconds)",
                        format_kolkata_time(next_run), seconds_to_wait,
                    )
                    # Wait in 60-second intervals, checking for shutdown
                    while seconds_to_wait > 0 and self.is_running:
                        await asyncio.sleep(min(60, seconds_to_wait))
                        now = datetime.now(KOLKATA_TZ)
                        seconds_to_wait = (next_run - now).total_seconds()

                    if not self.is_running:
                        break

                # Run incremental ETL
                run_start = datetime.now(KOLKATA_TZ)
                logger.info("=" * 50)
                logger.info("STARTING INCREMENTAL ETL RUN at: %s", format_kolkata_time(run_start))
                logger.info("=" * 50)

                try:
                    from incremental_etl.incremental_etl import IncrementalETL

                    etl = IncrementalETL(
                        batch_size=self.batch_size,
                        max_workers=self.max_workers,
                        lookback_hours=self.lookback_hours,
                        log_dir=self.log_dir,
                    )
                    await etl.run_etl(scheduled_start_time=next_run)

                    run_end = datetime.now(KOLKATA_TZ)
                    duration = (run_end - run_start).total_seconds()
                    logger.info("Incremental ETL run completed in %.2f seconds", duration)

                except Exception:
                    logger.error("Error during ETL run", exc_info=True)
                    logger.info("Retrying in 5 minutes...")
                    await asyncio.sleep(300)

                logger.info("Waiting for next scheduled run...")

            except KeyboardInterrupt:
                logger.info("ETL scheduler stopped by user")
                self.is_running = False
                break
            except Exception:
                logger.error("Scheduled ETL error", exc_info=True)
                logger.info("Retrying in 5 minutes...")
                await asyncio.sleep(300)

    def stop(self) -> None:
        """Stop the scheduler gracefully."""
        self.is_running = False
        logger.info("ETL scheduler stopping...")
