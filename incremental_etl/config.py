"""Configuration constants and tunable knobs for the incremental ETL pipeline.

Single source of truth for all magic numbers, collection names, timezone
definitions, connection-pool presets, and transient error codes.
"""

from __future__ import annotations

from datetime import timezone
from typing import Dict, FrozenSet
from zoneinfo import ZoneInfo

# ── Timezone definitions ────────────────────────────────────────────────────
KOLKATA_TZ: ZoneInfo = ZoneInfo("Asia/Kolkata")
UTC: timezone = timezone.utc

# ── Collection name constants ───────────────────────────────────────────────
LCA_COLLECTION: str = "Learner_Course_Allocation"
ETL_HISTORY_COLLECTION: str = "etl_history"
ETL_UPDATES_COLLECTION: str = "etl_updates"
ETL_EVENTS_COLLECTION: str = "etl_events"
ETL_STATS_COLLECTION: str = "etl_stats"
ETL_LOCKS_COLLECTION: str = "etl_locks"

# ── Tunable defaults ───────────────────────────────────────────────────────
BATCH_SIZE: int = 5000
MAX_WORKERS: int = 4
OR_CHUNK_SIZE: int = 100
BULK_WRITE_CHUNK: int = 2000
LOOKBACK_HOURS: int = 1
SCHEDULE_INTERVAL_MINUTES: int = 30

# ── Retry defaults ──────────────────────────────────────────────────────────
MAX_RETRIES: int = 4
RETRY_BASE_DELAY_SECONDS: float = 0.5
RETRY_MAX_DELAY_SECONDS: float = 10.0

# ── Adaptive batching ──────────────────────────────────────────────────────
MEMORY_SOFT_LIMIT_MB: int = 700
MEMORY_HARD_LIMIT_MB: int = 1200

# ── Lock / heartbeat ───────────────────────────────────────────────────────
LOCK_TTL_MINUTES: int = 360
HEARTBEAT_INTERVAL_SECONDS: int = 60

# ── Progress logging ────────────────────────────────────────────────────────
PROGRESS_LOG_INTERVAL_SECONDS: int = 30

# ── Destination lookup concurrency ──────────────────────────────────────────
MAX_CONCURRENT_OR_QUERIES: int = 8

# ── Timestamp validation ───────────────────────────────────────────────────
MAX_VALID_TIMESTAMP: int = 4102444800  # year 2100

# ── Transient MongoDB error codes (safe to retry) ──────────────────────────
TRANSIENT_MONGO_CODES: FrozenSet[int] = frozenset({
    6,      # HostUnreachable
    7,      # HostNotFound
    50,     # ExceededTimeLimit
    89,     # NetworkTimeout
    91,     # ShutdownInProgress
    189,    # PrimarySteppedDown
    9001,   # SocketException
    10107,  # NotWritablePrimary
    11600,  # InterruptedAtShutdown
    11602,  # InterruptedDueToReplStateChange
    13435,  # NotPrimaryNoSecondaryOk
    13436,  # NotPrimaryOrSecondary
})

# ── Motor client pool presets ───────────────────────────────────────────────
DEST_POOL_CONFIG: Dict[str, object] = {
    "maxPoolSize": 150,
    "minPoolSize": 20,
    "maxIdleTimeMS": 45000,
    "waitQueueTimeoutMS": 15000,
    "connectTimeoutMS": 10000,
    "socketTimeoutMS": 20000,
    "serverSelectionTimeoutMS": 30000,
    "compressors": "zstd,zlib",
    "heartbeatFrequencyMS": 10000,
    "retryWrites": True,
    "retryReads": True,
}

SOURCE_POOL_CONFIG: Dict[str, object] = {
    "maxPoolSize": 30,
    "minPoolSize": 5,
    "maxIdleTimeMS": 45000,
    "connectTimeoutMS": 10000,
    "socketTimeoutMS": 20000,
    "serverSelectionTimeoutMS": 30000,
    "compressors": "zstd,zlib",
    "heartbeatFrequencyMS": 10000,
    "retryWrites": True,
    "retryReads": True,
}
