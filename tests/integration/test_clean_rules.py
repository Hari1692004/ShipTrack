"""Small hand-written files, one problem at a time."""

import json
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession

from shiptrack.feeds import Feed, raw_partition
from shiptrack.jobs.silver import CleanFeed, clean_day, clean_feed

pytestmark = pytest.mark.spark

DAY = date(2026, 1, 5)
EVENT: dict[str, Any] = {
    "event_id": "e1",
    "shipment_id": "S1",
    "order_id": "O1",
    "carrier_id": "CR01",
    "event_type": "PICKED_UP",
    "event_time": "2026-01-05T06:00:00Z",
    "arrival_time": "2026-01-05T06:10:00Z",
    "location_id": "L1",
    "origin_id": "L1",
    "destination_id": "L2",
    "weight_kg": 2.5,
}
RATES_HEADER = "carrier_id,service_level,effective_from,rate_per_kg,currency"
LINES_HEADER = "order_id,line_no,product_id,category,quantity,unit_price"


@pytest.fixture(autouse=True)
def clear_cache(spark: SparkSession) -> Iterator[None]:
    yield
    spark.catalog.clearCache()


@pytest.fixture
def root(tmp_path: Path) -> str:
    """A data root where carrier CR01 is known."""
    write(str(tmp_path), Feed.CARRIER_RATES, [RATES_HEADER, "CR01,STANDARD,2026-01-01,30.00,INR"])
    return str(tmp_path)


def write(root: str, feed: Feed, lines: list[str], part: int = 0) -> None:
    suffix = "csv" if "," in lines[0] and not lines[0].startswith("{") else "jsonl"
    path = Path(raw_partition(root, feed, DAY)) / f"part-{part:05d}.{suffix}"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{line}\n" for line in lines), encoding="utf-8")


def event(**changes: Any) -> str:
    return json.dumps({**EVENT, **changes})


def good_events(count: int) -> list[str]:
    """Filler, so one bad row stays under the quarantine limit."""
    return [event(event_id=f"g{number}", shipment_id=f"G{number}") for number in range(count)]


def clean_events(spark: SparkSession, root: str, lines: list[str]) -> CleanFeed:
    write(root, Feed.SHIPMENT_EVENTS, lines)
    return clean_feed(spark, root, Feed.SHIPMENT_EVENTS, DAY)


def accepted_ids(result: CleanFeed) -> set[str]:
    assert result.rows is not None
    return {row["event_id"] for row in result.rows.accepted.select("event_id").collect()}


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"shipment_id": None}, "missing_shipment_id"),
        ({"shipment_id": "  "}, "missing_shipment_id"),
        ({"carrier_id": "CR99"}, "unknown_carrier_id"),
        ({"event_type": "TELEPORTED"}, "unknown_event_type"),
        ({"weight_kg": -2.5}, "weight_not_positive"),
        ({"weight_kg": "heavy"}, "invalid_weight_kg"),
        ({"event_time": "05/01/2026 06:00"}, "invalid_event_time"),
        ({"event_time": "2026-02-30T06:00:00Z"}, "invalid_event_time"),
        ({"event_time": "2026-03-05T06:00:00Z"}, "event_after_arrival"),
    ],
)
def test_bad_event_is_quarantined_with_its_reason(
    spark: SparkSession, root: str, changes: dict[str, Any], reason: str
) -> None:
    result = clean_events(spark, root, [*good_events(99), event(event_id="bad", **changes)])
    assert result.report.reasons == {reason: 1}
    assert (result.report.accepted, result.report.quarantined) == (99, 1)
    assert "bad" not in accepted_ids(result)
    assert result.report.failures == []


def test_unreadable_line_is_quarantined_with_its_text(spark: SparkSession, root: str) -> None:
    result = clean_events(spark, root, [*good_events(99), '{"event_id": "cut off'])
    assert result.report.reasons == {"malformed_row": 1}
    assert result.rows is not None
    row = result.rows.quarantined.first()
    assert row is not None
    assert "cut off" in row["raw_row"]


def test_all_reasons_are_recorded(spark: SparkSession, root: str) -> None:
    bad = event(event_id="bad", shipment_id=None, weight_kg=-1)
    report = clean_events(spark, root, [*good_events(99), bad]).report
    assert report.reasons == {"missing_shipment_id": 1, "weight_not_positive": 1}
    assert report.quarantined == 1


def test_identical_bad_rows_become_one_row_with_a_count(spark: SparkSession, root: str) -> None:
    result = clean_events(spark, root, [*good_events(198), *[event(shipment_id=None)] * 2])
    assert result.rows is not None
    assert [row["copies"] for row in result.rows.quarantined.collect()] == [2]
    assert result.report.quarantined == 2
    assert result.report.failures == []


def test_copy_that_arrived_first_is_kept(spark: SparkSession, root: str) -> None:
    lines = [
        event(event_id="later", arrival_time="2026-01-05T09:00:00Z"),
        event(event_id="first"),
        event(event_id="first"),
    ]
    result = clean_events(spark, root, lines)
    assert accepted_ids(result) == {"first"}
    assert result.report.duplicates == 2


def test_bad_copy_never_replaces_the_good_one(spark: SparkSession, root: str) -> None:
    bad = event(event_id="bad", weight_kg=-2.5, arrival_time="2026-01-05T06:01:00Z")
    result = clean_events(spark, root, [*good_events(99), bad, event(event_id="good")])
    assert "good" in accepted_ids(result)
    assert result.report.duplicates == 0


def test_result_does_not_depend_on_file_order(spark: SparkSession, root: str) -> None:
    lines = [event(event_id=f"copy{number}") for number in range(20)]
    first = accepted_ids(clean_events(spark, root, lines))
    spark.catalog.clearCache()
    write(root, Feed.SHIPMENT_EVENTS, lines[:0:-2], part=1)
    second = accepted_ids(clean_events(spark, root, lines[::2]))
    assert len(first) == 1
    assert first == second


def test_new_column_is_accepted_and_reported(spark: SparkSession, root: str) -> None:
    report = clean_events(spark, root, [event(scan_device="FIXED")]).report
    assert report.new_columns == ["scan_device"]
    assert report.accepted == 1
    assert report.failures == []


def test_missing_required_column_stops_the_feed(spark: SparkSession, root: str) -> None:
    line = json.dumps({name: value for name, value in EVENT.items() if name != "event_time"})
    result = clean_events(spark, root, [line])
    assert result.rows is None
    assert result.report.failures == ["required columns missing: event_time"]


def test_too_many_bad_rows_stop_the_feed(spark: SparkSession, root: str) -> None:
    bad = [event(event_id=f"b{number}", weight_kg="heavy") for number in range(2)]
    failures = clean_events(spark, root, [*good_events(98), *bad]).report.failures
    assert failures == [
        "quarantine rate 2.00% is not below 2%",
        "wrong type in 2.00% of rows, above the 1% limit",
    ]


def test_empty_events_file_is_not_a_schema_failure(spark: SparkSession, root: str) -> None:
    path = Path(raw_partition(root, Feed.SHIPMENT_EVENTS, DAY)) / "part-00000.jsonl"
    path.parent.mkdir(parents=True)
    path.touch()
    report = clean_feed(spark, root, Feed.SHIPMENT_EVENTS, DAY).report
    assert (report.raw, report.failures) == (0, [])


def test_half_written_file_is_ignored(spark: SparkSession, root: str) -> None:
    directory = Path(raw_partition(root, Feed.SHIPMENT_EVENTS, DAY))
    directory.mkdir(parents=True)
    (directory / ".part-00001.jsonl.tmp").write_text('{"event_id": "cut')
    assert clean_events(spark, root, [event()]).report.raw == 1


def test_csv_rows_are_checked_strictly(spark: SparkSession, root: str) -> None:
    good = [f"O{number},1,P1,GAMES,2,10.50" for number in range(197)]
    bad = ["O900,1,P1,GAMES,2.7,10.50", "O901,1,P1", "O902,1,P1,GAMES,0,10.50"]
    write(root, Feed.ORDER_LINES, [LINES_HEADER, *good, *bad])
    report = clean_feed(spark, root, Feed.ORDER_LINES, DAY).report
    assert report.reasons == {
        "invalid_quantity": 1,
        "malformed_row": 1,
        "quantity_not_positive": 1,
    }
    assert (report.raw, report.accepted) == (200, 197)


def test_csv_files_with_different_headers_are_not_mixed(spark: SparkSession, root: str) -> None:
    swapped = LINES_HEADER.replace("quantity,unit_price", "unit_price,quantity")
    write(root, Feed.ORDER_LINES, [LINES_HEADER, "O1,1,P1,GAMES,2,10"])
    write(root, Feed.ORDER_LINES, [swapped, "O2,1,P1,GAMES,10,2"], part=1)
    with pytest.raises(Exception, match="CSV header does not conform to the schema"):
        clean_feed(spark, root, Feed.ORDER_LINES, DAY)


def test_every_missing_feed_is_reported(spark: SparkSession, root: str) -> None:
    missing = {report.feed for report in clean_day(spark, root, DAY) if report.failures}
    assert missing == set(Feed) - {Feed.CARRIER_RATES}
