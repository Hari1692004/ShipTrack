"""Clean generated files and compare with the truth."""

import json
from datetime import timedelta
from functools import reduce
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from shiptrack.benchmark.defects import score_defects
from shiptrack.feeds import Feed
from shiptrack.generator import reference as ref
from shiptrack.generator.run import Request, generate
from shiptrack.jobs.silver import clean_day, clean_feed

pytestmark = pytest.mark.spark

DAYS = 4
DATES = [ref.FIRST_DATE + timedelta(days=offset) for offset in range(DAYS)]
# Two files a day, and enough rows for every planted defect to appear.
PROFILE = ref.Profile("integration", orders_per_day=2_000, customers=500, orders_per_shard=1_000)


@pytest.fixture(scope="module")
def root(tmp_path_factory: pytest.TempPathFactory) -> str:
    path = str(tmp_path_factory.mktemp("generated"))
    generate(Request(path, PROFILE, seed=7, start=ref.FIRST_DATE, days=DAYS, workers=2))
    return path


def test_every_row_of_every_feed_is_accounted_for(spark: SparkSession, root: str) -> None:
    manifest = json.loads(
        (Path(root) / "truth" / f"arrival_date={DATES[-1]}" / "manifest.json").read_text()
    )
    reports = clean_day(spark, root, DATES[-1])
    assert {report.feed.value: report.raw for report in reports} == manifest["rows"]
    for report in reports:
        assert report.failures == []
        assert report.raw == report.accepted + report.duplicates + report.quarantined
        if report.feed is not Feed.SHIPMENT_EVENTS:
            assert report.accepted == report.raw


def test_every_planted_defect_is_caught_and_no_good_row_rejected(
    spark: SparkSession, root: str
) -> None:
    score = score_defects(spark, root, ref.FIRST_DATE, DAYS)
    assert len(score.planted) == 4
    assert score.caught == score.planted
    assert score.good_rows_rejected == 0
    assert score.failures == []


def test_no_true_event_is_lost(spark: SparkSession, root: str) -> None:
    accepted: list[DataFrame] = []
    for day in DATES:
        result = clean_feed(spark, root, Feed.SHIPMENT_EVENTS, day)
        assert result.rows is not None
        accepted.append(result.rows.accepted)
    kept = reduce(DataFrame.unionByName, accepted).select("event_key").distinct().count()
    spark.catalog.clearCache()

    manifests = (Path(root) / "truth").glob("arrival_date=*/manifest.json")
    assert kept == sum(json.loads(path.read_text())["events"]["new"] for path in manifests)
