"""Score the quarantine against the truth files: what was caught, and what was wrongly rejected.

This runs outside the pipeline. The pipeline itself never reads the truth.
"""

from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from shiptrack.feeds import Feed
from shiptrack.jobs.silver import clean_feed

# The planted defects that must be quarantined, and the reason each should be given.
EXPECTED_REASONS = {
    "missing_shipment_id": "missing_shipment_id",
    "unknown_carrier": "unknown_carrier_id",
    "negative_weight": "weight_not_positive",
    "future_time": "event_after_arrival",
}


@dataclass(slots=True)
class DefectScore:
    rows: int = 0
    planted: Counter[str] = field(default_factory=Counter)
    caught: Counter[str] = field(default_factory=Counter)
    good_rows: int = 0
    good_rows_rejected: int = 0
    same_day_duplicates_removed: int = 0
    failures: list[str] = field(default_factory=list)

    def summary(self) -> dict[str, object]:
        planted, caught = self.planted.total(), self.caught.total()
        return {
            "synthetic": True,
            "rows": self.rows,
            "planted": dict(sorted(self.planted.items())),
            "caught": dict(sorted(self.caught.items())),
            "caught_rate": caught / planted if planted else None,
            "good_rows": self.good_rows,
            "good_rows_rejected": self.good_rows_rejected,
            "same_day_duplicates_removed": self.same_day_duplicates_removed,
            "failures": self.failures,
        }


def score_defects(spark: SparkSession, data_root: str, start: date, days: int) -> DefectScore:
    """Clean each day's events and compare every rejected row with the truth."""
    score = DefectScore()
    for day in _dates(start, days):
        result = clean_feed(spark, data_root, Feed.SHIPMENT_EVENTS, day)
        report = result.report
        score.failures.extend(f"{day}: {failure}" for failure in report.failures)
        if result.rows is None:
            continue
        rejected = {
            row["event_id"]: set(row["reasons"])
            for row in result.rows.quarantined.select(
                F.get_json_object("raw_row", "$.event_id").alias("event_id"), "reasons"
            ).collect()
        }
        planted = _planted_defects(spark, data_root, day)
        score.rows += report.raw
        score.planted.update(planted.values())
        score.caught.update(
            defect
            for event_id, defect in planted.items()
            if EXPECTED_REASONS[defect] in rejected.get(event_id, set())
        )
        score.good_rows += report.raw - len(planted)
        score.good_rows_rejected += len(rejected.keys() - planted.keys())
        score.same_day_duplicates_removed += report.duplicates
        spark.catalog.clearCache()
    return score


def _planted_defects(spark: SparkSession, data_root: str, day: date) -> dict[str, str]:
    path = f"{data_root}/truth/arrival_date={day.isoformat()}/defects-*.jsonl.gz"
    rows = spark.read.schema("event_id string, defect string").json(path)
    wanted = rows.where(F.col("defect").isin(list(EXPECTED_REASONS)))
    return {row["event_id"]: row["defect"] for row in wanted.collect()}


def _dates(start: date, days: int) -> Iterator[date]:
    return (start + timedelta(days=offset) for offset in range(days))
