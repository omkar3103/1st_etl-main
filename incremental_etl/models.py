"""Data models for the incremental ETL pipeline.

Defines all dataclasses used across the ETL — no imports from other project
files, no I/O, no side effects.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict


class ETLRunError(RuntimeError):
    """Raised when a run cannot be trusted as complete."""


@dataclass
class SourceResult:
    """Aggregated outcome counters for a single source database."""

    source_index: int
    era_server_id: int
    source_name: str
    total_documents: int = 0         # total docs in source collection
    pre_scan_count: int = 0          # pre-flight count_documents (mDt filter)
    scanned: int = 0                 # actual docs iterated by cursor loop
    valid: int = 0
    compared: int = 0
    update_attempts: int = 0
    updated: int = 0
    not_found: int = 0
    skipped_invalid: int = 0
    skipped_old_mdt: int = 0
    duplicates_collapsed: int = 0
    errors: int = 0
    execution_time: float = 0.0
    updates_by_confirmation: Dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class AllocationKey:
    """Composite natural key that uniquely identifies a learner-course allocation."""

    learner_id: Any
    era_server_id: int
    program_id: Any
    e_course_id: Any
    confirmation_month: int
    confirmation_year: int

    def as_filter(self) -> Dict[str, Any]:
        """Return a MongoDB query filter matching this key."""
        return {
            "learnerId": self.learner_id,
            "eraServerId": self.era_server_id,
            "programId": self.program_id,
            "eCourseId": self.e_course_id,
            "confirmationMonth": self.confirmation_month,
            "confirmationYear": self.confirmation_year,
        }
