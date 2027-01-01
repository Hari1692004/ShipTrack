"""Load arrival dates into the silver tables."""

import logging
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta

from pyspark.sql import SparkSession

from shiptrack.feeds import Feed
from shiptrack.jobs.silver import CleanFeed, clean_feed
from shiptrack.quality.checks import find_load_failures
from shiptrack.storage.tables import (
    MergeCounts,
    create_silver_tables,
    merge_feed,
    record_run,
    replace_quarantine,
    table_name,
)
from shiptrack.transform.contracts import CONTRACTS

logger = logging.getLogger(__name__)

LOADED = "loaded"
STOPPED = "stopped"


@dataclass(frozen=True, slots=True)
class FeedLoad:
    """One feed in one run. All raw rows are inserted, already loaded, duplicates or quarantined."""

    feed: Feed
    raw: int
    inserted: int
    already_loaded: int
    replaced: int
    duplicates: int
    quarantined: int
    new_columns: list[str]
    failures: list[str]


@dataclass(frozen=True, slots=True)
class DayLoad:
    run_id: str
    arrival_date: date
    status: str
    feeds: list[FeedLoad] = field(default_factory=list)

    @property
    def failures(self) -> list[str]:
        return [f"{feed.feed}: {failure}" for feed in self.feeds for failure in feed.failures]


def load_days(
    spark: SparkSession, data_root: str, database: str, start: date, days: int, run_id: str
) -> list[DayLoad]:
    """Load days in date order, stopping at the first one that fails."""
    create_silver_tables(spark, database)
    loads: list[DayLoad] = []
    for offset in range(days):
        day = start + timedelta(days=offset)
        loads.append(load_day(spark, data_root, database, day, f"{run_id}/{day}"))
        if loads[-1].failures:
            break
    return loads


def load_day(spark: SparkSession, data_root: str, database: str, day: date, run_id: str) -> DayLoad:
    """Load one arrival date. If any feed fails its checks, no feed is loaded.

    Each table commits separately. A run stopped halfway is repaired by running it again.
    """
    started_at = datetime.now(UTC)
    try:
        cleaned = {feed: clean_feed(spark, data_root, feed, day) for feed in Feed}
        # Saved even when the day is stopped, because that is when people need to see it.
        rejected = {feed: item.rows.quarantined for feed, item in cleaned.items() if item.rows}
        replace_quarantine(spark, database, rejected, day, started_at)

        stopped = any(item.report.failures for item in cleaned.values())
        feeds = [
            _skip(item) if stopped else _load_feed(spark, database, item, started_at)
            for item in cleaned.values()
        ]
        failed = any(feed.failures for feed in feeds)
        result = DayLoad(run_id, day, STOPPED if failed else LOADED, feeds)
        record_run(spark, database, _run_rows(result, started_at))
    finally:
        spark.catalog.clearCache()
    logger.info("%s %s", day, result.status)
    return result


def _load_feed(
    spark: SparkSession, database: str, item: CleanFeed, loaded_at: datetime
) -> FeedLoad:
    report = item.report
    counts = MergeCounts()
    if item.rows:
        table = table_name(database, report.feed)
        counts = merge_feed(spark, table, item.rows.accepted, CONTRACTS[report.feed], loaded_at)
    failures = find_load_failures(
        report, inserted=counts.inserted, already_loaded=counts.already_loaded
    )
    return _feed_load(item, counts, failures)


def _skip(item: CleanFeed) -> FeedLoad:
    return _feed_load(item, MergeCounts(), item.report.failures)


def _feed_load(item: CleanFeed, counts: MergeCounts, failures: list[str]) -> FeedLoad:
    report = item.report
    return FeedLoad(
        feed=report.feed,
        raw=report.raw,
        inserted=counts.inserted,
        already_loaded=counts.already_loaded,
        replaced=counts.replaced,
        duplicates=report.duplicates,
        quarantined=report.quarantined,
        new_columns=report.new_columns,
        failures=failures,
    )


def _run_rows(load: DayLoad, started_at: datetime) -> list[dict[str, object]]:
    finished_at = datetime.now(UTC)
    return [
        {
            "run_id": load.run_id,
            "feed": feed.feed.value,
            "arrival_date": load.arrival_date,
            "status": load.status,
            "raw": feed.raw,
            "inserted": feed.inserted,
            "already_loaded": feed.already_loaded,
            "replaced": feed.replaced,
            "duplicates": feed.duplicates,
            "quarantined": feed.quarantined,
            "new_columns": feed.new_columns,
            "failures": feed.failures,
            "started_at": started_at,
            "finished_at": finished_at,
        }
        for feed in load.feeds
    ]
