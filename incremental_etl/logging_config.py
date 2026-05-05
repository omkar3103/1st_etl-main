"""Production logging configuration for the incremental ETL pipeline.

Replicates the exact handler structure from the original ETL: root logger with
console + daily-rotating file + error file; named ``etl.detailed`` logger with
its own daily file; named ``etl.schedule`` logger.  Daily rotation uses Kolkata
date in filenames (``etl_YYYYMMDD.log``, ``errors_YYYYMMDD.log``,
``updates_YYYYMMDD.log``).

No ``setup_logging()`` call at module import time — caller must invoke
``configure_etl_logging()`` explicitly.
"""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

KOLKATA_TZ = ZoneInfo("Asia/Kolkata")


class DailyRotatingFileHandler(logging.Handler):
    """Custom handler that creates a new log file every day (Kolkata date)."""

    def __init__(self, log_dir: str = "logs", filename_prefix: str = "etl") -> None:
        super().__init__()
        self.log_dir = Path(log_dir)
        self.filename_prefix = filename_prefix
        self.current_date: Optional[object] = None
        self.current_handler: Optional[logging.FileHandler] = None
        self.log_dir.mkdir(exist_ok=True, parents=True)

    def emit(self, record: logging.LogRecord) -> None:
        """Write *record*, rolling to a new file on date change."""
        today = datetime.now(KOLKATA_TZ).date()

        if self.current_date != today or self.current_handler is None:
            if self.current_handler:
                self.current_handler.close()

            filename = f"{self.filename_prefix}_{today.strftime('%Y%m%d')}.log"
            self.current_handler = logging.FileHandler(
                self.log_dir / filename, encoding="utf-8",
            )
            formatter = logging.Formatter(
                "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
            self.current_handler.setFormatter(formatter)
            self.current_date = today

        self.current_handler.emit(record)


_configured = False


def configure_etl_logging(log_dir: str = "logs") -> None:
    """Set up all ETL loggers with the canonical handler structure."""
    global _configured
    if _configured:
        return
    _configured = True

    log_path = Path(log_dir)
    log_path.mkdir(exist_ok=True, parents=True)

    detailed_formatter = logging.Formatter(
        "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    simple_formatter = logging.Formatter(
        "%(asctime)s - %(levelname)s - %(message)s",
        datefmt="%H:%M:%S",
    )

    # ── Root logger ─────────────────────────────────────────────────────
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(simple_formatter)
    root_logger.addHandler(console_handler)

    daily_handler = DailyRotatingFileHandler(log_dir, "etl")
    daily_handler.setLevel(logging.INFO)
    daily_handler.setFormatter(detailed_formatter)
    root_logger.addHandler(daily_handler)

    today_str = datetime.now(KOLKATA_TZ).strftime("%Y%m%d")

    error_handler = logging.FileHandler(
        log_path / f"errors_{today_str}.log", encoding="utf-8",
    )
    error_handler.setLevel(logging.ERROR)
    error_handler.setFormatter(detailed_formatter)
    root_logger.addHandler(error_handler)

    # ── etl.production logger (named logger used throughout package) ────
    prod_logger = logging.getLogger("etl.production")
    prod_logger.setLevel(logging.INFO)

    # ── etl.detailed logger ─────────────────────────────────────────────
    update_logger = logging.getLogger("etl.detailed")
    update_logger.setLevel(logging.INFO)
    update_handler = logging.FileHandler(
        log_path / f"updates_{today_str}.log", encoding="utf-8",
    )
    update_handler.setFormatter(detailed_formatter)
    update_logger.addHandler(update_handler)

    # ── etl.schedule logger ─────────────────────────────────────────────
    schedule_logger = logging.getLogger("etl.schedule")
    schedule_logger.setLevel(logging.INFO)
