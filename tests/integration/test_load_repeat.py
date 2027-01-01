"""Loading again, in another order, or after a crash must give the same tables."""

from datetime import timedelta
from typing import Any

import pytest
from pyspark.sql import SparkSession

from shiptrack.benchmark.silver_truth import compare_silver
from shiptrack.feeds import Feed
from shiptrack.generator.reference import FIRST_DATE
from shiptrack.jobs.load import DayLoad, load_day
from shiptrack.storage.tables import create_silver_tables, merge_feed
from tests.integration.silver import contents, snapshots

pytestmark = pytest.mark.spark

IN_ORDER = (0, 1, 2)


def load(spark: SparkSession, root: str, database: str, offsets: tuple[int, ...]) -> list[DayLoad]:
    return [
        load_day(spark, root, database, FIRST_DATE + timedelta(days=offset), f"run-{number}")
        for number, offset in enumerate(offsets)
    ]


def total(loads: list[DayLoad], name: str) -> int:
    return sum(getattr(feed, name) for day in loads for feed in day.feeds)


@pytest.fixture(scope="module")
def loaded(spark: SparkSession, generated: str) -> str:
    """All three days, loaded once in date order."""
    database = "loaded_in_order"
    create_silver_tables(spark, database)
    for day in load(spark, generated, database, IN_ORDER):
        assert day.failures == []
    return database


def test_tables_match_the_truth(spark: SparkSession, generated: str, loaded: str) -> None:
    result = compare_silver(spark, generated, loaded)
    assert result.days == 3
    assert result.duplicates_planted > 0
    assert result.mismatches == []


def test_loading_again_writes_nothing(spark: SparkSession, generated: str, loaded: str) -> None:
    before = snapshots(spark, loaded), contents(spark, loaded)
    again = load(spark, generated, loaded, (2, 0))
    assert total(again, "inserted") == total(again, "replaced") == 0
    assert total(again, "already_loaded") > 0
    assert (snapshots(spark, loaded), contents(spark, loaded)) == before


def test_day_order_does_not_matter(
    spark: SparkSession, generated: str, loaded: str, database: str
) -> None:
    loads = load(spark, generated, database, (2, 0, 1))
    assert [day.failures for day in loads] == [[]] * 3
    # Some copies were loaded before their originals, so this test covers the swap.
    assert total(loads, "replaced") > 0
    assert contents(spark, database) == contents(spark, loaded)


def test_rerun_repairs_a_load_that_stopped_halfway(
    spark: SparkSession,
    generated: str,
    loaded: str,
    database: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def crash_at_events(spark: SparkSession, table: str, *args: Any) -> Any:
        if table.endswith(Feed.SHIPMENT_EVENTS):
            raise RuntimeError("job killed")
        return merge_feed(spark, table, *args)

    with monkeypatch.context() as patch:
        patch.setattr("shiptrack.jobs.load.merge_feed", crash_at_events)
        with pytest.raises(RuntimeError, match="job killed"):
            load(spark, generated, database, (0,))
    assert contents(spark, database) != contents(spark, loaded)

    load(spark, generated, database, IN_ORDER)
    assert contents(spark, database) == contents(spark, loaded)
