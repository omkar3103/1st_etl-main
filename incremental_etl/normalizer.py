"""Pure data-transformation functions for document normalisation.

All functions here are free of I/O — they transform raw MongoDB documents
into a canonical shape with an ``AllocationKey`` attached.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from incremental_etl.models import AllocationKey
from incremental_etl.utils import _is_missing, _to_int, to_timestamp


def _normalize_source_doc(
    doc: Dict[str, Any],
    era_server_id: int,
) -> Optional[Dict[str, Any]]:
    """Normalise a raw source document and attach an AllocationKey."""
    month = _to_int(doc.get("confirmationMonth"))
    year = _to_int(doc.get("confirmationYear"))
    learner_id = doc.get("learnerId")
    program_id = doc.get("programId")
    e_course_id = doc.get("eCourseId")

    if any(_is_missing(v) for v in (learner_id, program_id, e_course_id, month, year)):
        return None

    normalized: Dict[str, Any] = dict(doc)
    normalized["confirmationMonth"] = month
    normalized["confirmationYear"] = year
    normalized["eraServerId"] = era_server_id
    normalized["_allocation_key"] = AllocationKey(
        learner_id=learner_id,
        era_server_id=era_server_id,
        program_id=program_id,
        e_course_id=e_course_id,
        confirmation_month=month,
        confirmation_year=year,
    )
    return normalized


def _normalize_destination_doc(
    doc: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """Normalise a raw destination document and attach an AllocationKey."""
    month = _to_int(doc.get("confirmationMonth"))
    year = _to_int(doc.get("confirmationYear"))
    era_server_id = _to_int(doc.get("eraServerId"))
    learner_id = doc.get("learnerId")
    program_id = doc.get("programId")
    e_course_id = doc.get("eCourseId")

    if any(
        _is_missing(v)
        for v in (learner_id, era_server_id, program_id, e_course_id, month, year)
    ):
        return None

    normalized: Dict[str, Any] = dict(doc)
    normalized["confirmationMonth"] = month
    normalized["confirmationYear"] = year
    normalized["eraServerId"] = era_server_id
    normalized["_allocation_key"] = AllocationKey(
        learner_id=learner_id,
        era_server_id=era_server_id,
        program_id=program_id,
        e_course_id=e_course_id,
        confirmation_month=month,
        confirmation_year=year,
    )
    return normalized


def _dedupe_latest_by_key(
    docs: List[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], int]:
    """Collapse duplicates, keeping only the latest document per AllocationKey."""
    latest_by_key: Dict[AllocationKey, Tuple[int, int, Dict[str, Any]]] = {}
    for position, doc in enumerate(docs):
        key: AllocationKey = doc["_allocation_key"]
        timestamp = to_timestamp(doc.get("mDt")) or 0
        current = latest_by_key.get(key)
        if current is None or (timestamp, position) >= (current[0], current[1]):
            latest_by_key[key] = (timestamp, position, doc)

    deduped = [
        entry[2]
        for entry in sorted(latest_by_key.values(), key=lambda item: item[1])
    ]
    return deduped, len(docs) - len(deduped)
