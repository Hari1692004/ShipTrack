"""Clean one arrival date of raw files and report what happened to every row."""

import logging
from dataclasses import dataclass
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from shiptrack.feeds import Feed
from shiptrack.quality.checks import FeedReport, find_failures
from shiptrack.storage.raw import known_carriers, read_raw
from shiptrack.transform.clean import INVALID_PREFIX, CleanRows, check_rows, split_rows
from shiptrack.transform.contracts import CONTRACTS, compare_columns

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class CleanFeed:
    report: FeedReport
    # None when the feed could not be checked at all.
    rows: CleanRows | None = None


def clean_feed(spark: SparkSession, data_root: str, feed: Feed, day: date) -> CleanFeed:
    """Clean one feed. Problems are returned in the report, so one run shows all of them.

    Checked rows stay cached for the caller, who should call ``spark.catalog.clearCache()``.
    """
    raw = read_raw(spark, data_root, feed, day)
    if raw is None:
        return CleanFeed(FeedReport(feed, day, failures=["no files arrived"]))
    if raw.row_count == 0 and not raw.columns:
        return CleanFeed(FeedReport(feed, day))  # an empty JSON file has no columns to check

    contract = CONTRACTS[feed]
    difference = compare_columns(raw.columns, contract)
    if difference.new:
        logger.warning("%s has new columns: %s", feed, ", ".join(difference.new))
    if difference.missing:
        failure = f"required columns missing: {', '.join(difference.missing)}"
        return CleanFeed(
            FeedReport(feed, day, raw=raw.row_count, new_columns=difference.new, failures=[failure])
        )

    known = (
        {"carrier_id": known_carriers(spark, data_root, day)}
        if feed is Feed.SHIPMENT_EVENTS
        else {}
    )
    checked = check_rows(raw.rows, contract, known).cache()
    rows = split_rows(checked, contract, day)
    return CleanFeed(_report(feed, day, raw.row_count, rows, difference.new), rows)


def clean_day(spark: SparkSession, data_root: str, day: date) -> list[FeedReport]:
    """Check all five feeds of one arrival date without loading anything."""
    reports = [clean_feed(spark, data_root, feed, day).report for feed in Feed]
    spark.catalog.clearCache()
    return reports


def _report(feed: Feed, day: date, raw: int, rows: CleanRows, new_columns: list[str]) -> FeedReport:
    counts = {
        "raw": raw,
        "accepted": rows.accepted.count(),
        "duplicates": rows.duplicates.count(),
        **_quarantine_counts(rows.quarantined),
    }
    return FeedReport(
        feed,
        day,
        **counts,
        reasons=_reason_counts(rows.quarantined),
        new_columns=new_columns,
        failures=find_failures(**counts),
    )


def _quarantine_counts(quarantined: DataFrame) -> dict[str, int]:
    has_invalid = F.exists("reasons", lambda reason: reason.startswith(INVALID_PREFIX))
    totals = quarantined.agg(
        F.coalesce(F.sum("copies"), F.lit(0)).alias("quarantined"),
        F.coalesce(F.sum(F.when(has_invalid, F.col("copies"))), F.lit(0)).alias("invalid"),
    ).first()
    assert totals is not None  # noqa: S101 - an aggregate always returns one row
    return {"quarantined": totals["quarantined"], "invalid": totals["invalid"]}


def _reason_counts(quarantined: DataFrame) -> dict[str, int]:
    rows = (
        quarantined.select(F.explode("reasons").alias("reason"), "copies")
        .groupBy("reason")
        .agg(F.sum("copies").alias("total"))
        .orderBy("reason")
        .collect()
    )
    return {row["reason"]: row["total"] for row in rows}
