"""Single load behaviours, shown with a few hand-written events."""

from datetime import date
from typing import Any

import pytest
from pyspark.sql import Row, SparkSession

from shiptrack.benchmark.silver_truth import compare_silver
from shiptrack.feeds import Feed
from shiptrack.generator.reference import FIRST_DATE
from shiptrack.jobs.load import LOADED, STOPPED, load_day, load_days
from shiptrack.storage.tables import PIPELINE_RUNS, QUARANTINE, table_name
from tests.integration.silver import contents, write_day

pytestmark = pytest.mark.spark

MONDAY = date(2026, 1, 5)
THURSDAY = date(2026, 1, 8)
EVENT: dict[str, Any] = {
    "event_id": "original",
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
RESENT = {**EVENT, "event_id": "resent", "arrival_time": "2026-01-08T06:00:00Z"}


def events(spark: SparkSession, database: str) -> list[Row]:
    return spark.table(table_name(database, Feed.SHIPMENT_EVENTS)).orderBy("event_id").collect()


def others(count: int) -> list[dict[str, Any]]:
    return [{**EVENT, "event_id": f"g{n}", "shipment_id": f"G{n}"} for n in range(count)]


@pytest.mark.parametrize("order", [(MONDAY, THURSDAY), (THURSDAY, MONDAY)])
def test_original_is_kept_whichever_day_loads_first(
    spark: SparkSession, tmp_path: Any, database: str, order: tuple[date, date]
) -> None:
    root = str(tmp_path)
    write_day(root, MONDAY, [EVENT])
    write_day(root, THURSDAY, [RESENT])
    for day in order:
        assert load_day(spark, root, database, day, str(day)).failures == []
    (row,) = events(spark, database)
    assert (row["event_id"], row["arrival_date"]) == ("original", MONDAY)


def test_late_event_is_added_without_touching_others(
    spark: SparkSession, tmp_path: Any, database: str
) -> None:
    root = str(tmp_path)
    late = {**RESENT, "event_id": "late", "shipment_id": "S2"}
    write_day(root, MONDAY, [EVENT])
    write_day(root, THURSDAY, [late])
    load_day(spark, root, database, MONDAY, "monday")
    before = events(spark, database)
    load_day(spark, root, database, THURSDAY, "thursday")
    late_row, *rest = events(spark, database)
    assert (late_row["event_id"], late_row["arrival_date"]) == ("late", THURSDAY)
    assert rest == before


def test_failed_day_loads_nothing_and_can_be_fixed(
    spark: SparkSession, tmp_path: Any, database: str
) -> None:
    root = str(tmp_path)
    write_day(root, MONDAY, [EVENT, {**EVENT, "event_id": "bad", "weight_kg": -1}])
    result = load_day(spark, root, database, MONDAY, "first")
    assert result.status == STOPPED
    assert result.failures == ["shipment_events: quarantine rate 50.00% is not below 2%"]
    tables = contents(spark, database)
    assert [name for name, rows in tables.items() if rows] == [QUARANTINE]

    write_day(root, MONDAY, [EVENT])
    assert load_day(spark, root, database, MONDAY, "second").status == LOADED
    assert contents(spark, database)[QUARANTINE] == []
    assert [row["event_id"] for row in events(spark, database)] == ["original"]


def test_quarantine_of_other_days_is_left_alone(
    spark: SparkSession, tmp_path: Any, database: str
) -> None:
    root = str(tmp_path)
    for day in (MONDAY, THURSDAY):
        write_day(root, day, [*others(99), {**EVENT, "event_id": f"bad-{day}", "weight_kg": -1}])
        load_day(spark, root, database, day, str(day))
    write_day(root, MONDAY, others(99))
    load_day(spark, root, database, MONDAY, "fixed")
    rows = spark.table(table_name(database, QUARANTINE)).collect()
    assert [row["arrival_date"] for row in rows] == [THURSDAY]


def test_backfill_stops_at_the_first_failed_day(
    spark: SparkSession, tmp_path: Any, database: str
) -> None:
    write_day(str(tmp_path), MONDAY, [EVENT])
    loads = load_days(spark, str(tmp_path), database, MONDAY, 3, "backfill")
    assert [load.status for load in loads] == [LOADED, STOPPED]


def test_runs_are_recorded_once_per_run_and_feed(
    spark: SparkSession, tmp_path: Any, database: str
) -> None:
    write_day(str(tmp_path), MONDAY, [EVENT, EVENT])
    for run_id in ("scheduled", "scheduled", "manual"):
        load_day(spark, str(tmp_path), database, MONDAY, run_id)
    runs = spark.table(table_name(database, PIPELINE_RUNS))
    assert runs.count() == 2 * len(Feed)
    (row,) = runs.where("run_id = 'manual' AND feed = 'shipment_events'").collect()
    assert (row["raw"], row["inserted"], row["already_loaded"], row["duplicates"]) == (2, 0, 1, 1)


def test_comparison_notices_a_lost_row(spark: SparkSession, generated: str, database: str) -> None:
    load_day(spark, generated, database, FIRST_DATE, "run")
    orders = table_name(database, Feed.ORDERS)
    first = spark.table(orders).agg({"order_id": "min"}).collect()[0][0]
    spark.sql(f"DELETE FROM {orders} WHERE order_id = '{first}'")  # noqa: S608
    assert compare_silver(spark, generated, database).mismatches == [
        f"orders {FIRST_DATE}: expected 300, found 299"
    ]


def test_files_over_5000_rows_are_read_correctly(spark: SparkSession, database: str) -> None:
    """Iceberg's fast reader corrupts memory on such files, so it must stay switched off."""
    table = table_name(database, Feed.ORDER_LINES)
    spark.range(0, 12_000, numPartitions=1).selectExpr(
        "CAST(id AS STRING) AS order_id",
        "CAST(id % 3 AS INT) AS line_no",
        "'P1' AS product_id",
        "'GAMES' AS category",
        "2 AS quantity",
        "CAST(1 AS DECIMAL(12,2)) AS unit_price",
        "'hash' AS row_hash",
        "DATE '2026-01-05' AS arrival_date",
        "current_timestamp() AS loaded_at",
    ).writeTo(table).append()
    (group,) = spark.table(table).groupBy("arrival_date", "quantity").count().collect()
    assert tuple(group) == (MONDAY, 2, 12_000)
    assert spark.table(table).agg({"line_no": "sum"}).collect()[0][0] == 12_000
