"""Detailed per-learner update logger with daily reports.

Preserves the exact behaviour of the original ``DetailedUpdateLogger``:
logs each update / not-found / skipped event and generates daily JSON
reports under ``logs/updates/``.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Dict, List, Set

from incremental_etl.utils import format_kolkata_time, kolkata_now


class DetailedUpdateLogger:
    """Log detailed updates per learner with marks breakdown."""

    def __init__(self, log_dir: str = "logs/updates") -> None:
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(exist_ok=True, parents=True)
        self.updates_today: List[Dict[str, Any]] = []
        self.not_found_today: List[Dict[str, Any]] = []
        self.skipped_today: List[Dict[str, Any]] = []
        self.today_str: str = kolkata_now().strftime("%Y%m%d")

    def log_learner_not_found(
        self,
        learner_id: str,
        eraServerId: int,
        confirmation_month: Any,
        confirmation_year: Any,
        program_id: str,
        e_course_id: str,
    ) -> Dict[str, Any]:
        """Record a learner not found in the destination database."""
        info: Dict[str, Any] = {
            "timestamp": format_kolkata_time(),
            "learner_id": learner_id,
            "eraServerId": eraServerId,
            "confirmation_month": confirmation_month,
            "confirmation_year": confirmation_year,
            "program_id": program_id,
            "e_course_id": e_course_id,
            "message": "Learner not found in destination database",
        }
        self.not_found_today.append(info)
        logger = logging.getLogger("etl.detailed")
        logger.info(
            "Learner %s (Server %s, %s/%s) not found in destination",
            learner_id, eraServerId, confirmation_month, confirmation_year,
        )
        return info

    def log_skipped_old_mdt(
        self,
        learner_id: str,
        eraServerId: int,
        confirmation_month: Any,
        confirmation_year: Any,
        program_id: str,
        e_course_id: str,
        mdt_value: Any,
    ) -> Dict[str, Any]:
        """Record a document skipped because its mDt is too old."""
        info: Dict[str, Any] = {
            "timestamp": format_kolkata_time(),
            "learner_id": learner_id,
            "eraServerId": eraServerId,
            "confirmation_month": confirmation_month,
            "confirmation_year": confirmation_year,
            "program_id": program_id,
            "e_course_id": e_course_id,
            "mdt_value": mdt_value,
            "message": "Skipped - mDt older than last successful run (not processed)",
        }
        self.skipped_today.append(info)
        return info

    def log_update(
        self,
        learner_id: str,
        eraServerId: int,
        confirmation_month: Any,
        confirmation_year: Any,
        old_data: Dict[str, Any],
        new_data: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Record a learning-details update."""
        info: Dict[str, Any] = {
            "timestamp": format_kolkata_time(),
            "learner_id": learner_id,
            "eraServerId": eraServerId,
            "confirmation_month": confirmation_month,
            "confirmation_year": confirmation_year,
            "old_learning_details": old_data.get("learningDetails", {}),
            "new_learning_details": new_data.get("learningDetails", {}),
            "old_mdt": old_data.get("mDt"),
            "new_mdt": new_data.get("mDt"),
            "changes": self._extract_changes(
                old_data.get("learningDetails", {}),
                new_data.get("learningDetails", {}),
            ),
        }
        self.updates_today.append(info)
        logger = logging.getLogger("etl.detailed")
        if info["changes"]:
            logger.info(
                "Learner %s (Server %s, %s/%s) updated: %s",
                learner_id, eraServerId, confirmation_month,
                confirmation_year, info["changes"],
            )
        return info

    # ── Change extraction ───────────────────────────────────────────────

    def _extract_changes(
        self, old_details: Dict[str, Any], new_details: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Diff learningScoreDetails by passingHeadCode and simple fields."""
        changes: Dict[str, Any] = {}

        old_scores = old_details.get("learningScoreDetails", [])
        new_scores = new_details.get("learningScoreDetails", [])

        if old_scores or new_scores:
            score_changes: Dict[str, Any] = {}
            old_dict = {s.get("passingHeadCode"): s for s in old_scores}
            new_dict = {s.get("passingHeadCode"): s for s in new_scores}

            for head_code, new_score in new_dict.items():
                old_score = old_dict.get(head_code, {})
                old_sd = old_score.get("scoreDetails", {})
                new_sd = new_score.get("scoreDetails", {})
                if old_sd != new_sd:
                    score_changes[head_code] = {
                        "passing_head_name": new_score.get("passingHeadName"),
                        "old_score": old_sd,
                        "new_score": new_sd,
                    }
            if score_changes:
                changes["score_updates"] = score_changes

        simple_fields = [
            "currentSession", "currentSessionId",
            "nextSequentialAggregationId", "nextSequentialSessionId",
            "learningStartedOn", "currentNodeAggregationId",
        ]
        for fld in simple_fields:
            old_val = old_details.get(fld)
            new_val = new_details.get(fld)
            if old_val != new_val:
                changes.setdefault("field_changes", {})[fld] = {
                    "old": old_val, "new": new_val,
                }

        return changes

    # ── Daily report ────────────────────────────────────────────────────

    def save_daily_report(self) -> Dict[str, Any]:
        """Write daily update + summary JSON files and return the report."""
        report: Dict[str, Any] = {
            "date": self.today_str,
            "total_updates": len(self.updates_today),
            "total_not_found": len(self.not_found_today),
            "total_skipped_old": len(self.skipped_today),
            "updated_learners": len({u["learner_id"] for u in self.updates_today}),
            "updates_by_server": {},
            "updates_by_confirmation": {},
            "detailed_updates": self.updates_today[:100],
            "not_found_summary": self._summarize_not_found(),
            "skipped_summary": self._summarize_skipped(),
        }

        for update in self.updates_today:
            sid = update["eraServerId"]
            report["updates_by_server"][sid] = report["updates_by_server"].get(sid, 0) + 1
            ck = f"{update['confirmation_month']}/{update['confirmation_year']}"
            report["updates_by_confirmation"][ck] = report["updates_by_confirmation"].get(ck, 0) + 1

        report_file = self.log_dir / f"updates_report_{self.today_str}.json"
        with open(report_file, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, default=str)

        summary = {
            "date": self.today_str,
            "total_updates": report["total_updates"],
            "total_not_found": report["total_not_found"],
            "total_skipped_old": report["total_skipped_old"],
            "updated_learners": report["updated_learners"],
            "updates_by_server": report["updates_by_server"],
            "updates_by_confirmation": report["updates_by_confirmation"],
        }
        summary_file = self.log_dir / f"summary_{self.today_str}.json"
        with open(summary_file, "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2)

        return report

    def _summarize_not_found(self) -> Dict[str, Any]:
        """Build a summary of not-found learners (capped at 50)."""
        summary: Dict[str, Any] = {}
        for item in self.not_found_today[:50]:
            key = f"{item['learner_id']}_{item['eraServerId']}"
            if key not in summary:
                summary[key] = {
                    "learner_id": item["learner_id"],
                    "eraServerId": item["eraServerId"],
                    "count": 0,
                    "programs": set(),
                }
            summary[key]["count"] += 1
            summary[key]["programs"].add(f"{item['program_id']}/{item['e_course_id']}")
        for key in summary:
            summary[key]["programs"] = list(summary[key]["programs"])
        return summary

    def _summarize_skipped(self) -> Dict[str, Any]:
        """Build a summary of skipped learners (capped at 50)."""
        summary: Dict[str, Any] = {}
        for item in self.skipped_today[:50]:
            key = f"{item['learner_id']}_{item['eraServerId']}"
            if key not in summary:
                summary[key] = {
                    "learner_id": item["learner_id"],
                    "eraServerId": item["eraServerId"],
                    "count": 0,
                    "last_mdt": None,
                }
            summary[key]["count"] += 1
            if not summary[key]["last_mdt"] or item["mdt_value"] < summary[key]["last_mdt"]:
                summary[key]["last_mdt"] = item["mdt_value"]
        return summary
