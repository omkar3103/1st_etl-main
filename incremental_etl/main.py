"""CLI entry point for the incremental ETL pipeline.

Supports ``--once``, ``--schedule``, ``--batch-size``, ``--workers``,
``--lookback``, ``--log-dir``.  No side effects on import.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys


def main() -> None:
    """Parse CLI args and run the ETL."""
    parser = argparse.ArgumentParser(description="Incremental ETL Pipeline")
    parser.add_argument("--once", action="store_true", help="Run once and exit")
    parser.add_argument("--schedule", action="store_true", help="Run on 30-minute schedule")
    parser.add_argument("--batch-size", type=int, default=5000, help="Batch size")
    parser.add_argument("--workers", type=int, default=4, help="Max worker count")
    parser.add_argument("--lookback", type=int, default=1, help="Lookback hours")
    parser.add_argument("--log-dir", type=str, default="logs", help="Log directory")
    args = parser.parse_args()

    from incremental_etl.logging_config import configure_etl_logging
    configure_etl_logging(log_dir=args.log_dir)

    logger = logging.getLogger("etl.production")

    if args.schedule:
        from incremental_etl.scheduler import ScheduledETL

        logger.info("Starting ETL scheduler...")
        scheduler = ScheduledETL(
            batch_size=args.batch_size,
            max_workers=args.workers,
            lookback_hours=args.lookback,
            log_dir=args.log_dir,
        )

        async def _schedule() -> None:
            try:
                await scheduler.run_scheduled()
            except KeyboardInterrupt:
                scheduler.stop()

        asyncio.run(_schedule())
    else:
        from incremental_etl.incremental_etl import IncrementalETL

        logger.info("Running incremental ETL once...")
        logger.info(
            "Batch Size: %s, Workers: %s, Lookback: %s hours",
            args.batch_size, args.workers, args.lookback,
        )

        async def _run_once() -> None:
            etl = IncrementalETL(
                batch_size=args.batch_size,
                max_workers=args.workers,
                lookback_hours=args.lookback,
                log_dir=args.log_dir,
            )
            await etl.run_etl()

        asyncio.run(_run_once())


if __name__ == "__main__":
    main()
