"""Compare the silver tables with the truth files, day by day.

Days must have been loaded from the first date without gaps: whether an event is new on a day
depends on the days before it.
"""

from dataclasses import dataclass, field
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from shiptrack.feeds import Feed
from shiptrack.storage.tables import QUARANTINE, table_name

Counts = dict[tuple[str, date], int]  # table and arrival date


@dataclass(frozen=True, slots=True)
class SilverComparison:
    synthetic: bool
    days: int
    expected: dict[str, int]
    actual: dict[str, int]
    # Copies planted on any day. None may be left when actual equals expected.
    duplicates_planted: int
    mismatches: list[str] = field(default_factory=list)


def compare_silver(spark: SparkSession, data_root: str, database: str) -> SilverComparison:
    actual = _table_counts(spark, database)
    loaded = {day for _, day in actual}
    truth = [row for row in _manifests(spark, data_root).collect() if row["day"] in loaded]
    expected = {
        (name, row["day"]): row[name] for row in truth for name in [*map(str, Feed), QUARANTINE]
    }
    mismatches = []
    for key in sorted(expected.keys() | actual.keys()):
        wanted, found = expected.get(key, 0), actual.get(key, 0)
        if wanted != found:
            mismatches.append(f"{key[0]} {key[1]}: expected {wanted}, found {found}")
    return SilverComparison(
        synthetic=True,
        days=len(truth),
        expected=_totals(expected),
        actual=_totals(actual),
        duplicates_planted=sum(row["duplicates"] for row in truth),
        mismatches=mismatches,
    )


def _table_counts(spark: SparkSession, database: str) -> Counts:
    counts: Counts = {}
    for name in [*map(str, Feed), QUARANTINE]:
        rows = spark.table(table_name(database, name)).groupBy("arrival_date")
        total = F.sum("copies") if name == QUARANTINE else F.count("*")
        for row in rows.agg(total.alias("total")).collect():
            counts[name, row["arrival_date"]] = row["total"]
    return counts


def _manifests(spark: SparkSession, data_root: str) -> DataFrame:
    """Return the true count of distinct rows per feed and day."""
    path = f"{data_root}/truth/arrival_date=*/manifest.json"
    manifests = spark.read.option("multiLine", True).json(path)
    return manifests.select(
        F.to_date("arrival_date").alias("day"),
        *[F.col(f"rows.{feed}") for feed in Feed if feed is not Feed.SHIPMENT_EVENTS],
        F.col("events.new").alias(Feed.SHIPMENT_EVENTS),
        F.col("events.quarantined").alias(QUARANTINE),
        F.col("events.duplicates").alias("duplicates"),
    )


def _totals(counts: Counts) -> dict[str, int]:
    totals: dict[str, int] = {}
    for (name, _), count in sorted(counts.items()):
        totals[name] = totals.get(name, 0) + count
    return totals
