"""Helpers that look at silver tables from the outside."""

import json
from datetime import date
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from shiptrack.feeds import Feed, raw_partition
from shiptrack.storage.tables import QUARANTINE, table_name

DATA_TABLES = [*map(str, Feed), QUARANTINE]


def snapshots(spark: SparkSession, database: str) -> dict[str, int]:
    """Return how many times each table has been written."""
    return {
        name: spark.table(f"{table_name(database, name)}.snapshots").count() for name in DATA_TABLES
    }


def contents(spark: SparkSession, database: str) -> dict[str, list[str]]:
    """Return every row of every table, except when it was loaded."""
    return {
        name: sorted(
            row["row"]
            for row in spark.table(table_name(database, name))
            .drop("loaded_at")
            .selectExpr("to_json(struct(*)) AS row")
            .collect()
        )
        for name in DATA_TABLES
    }


def write_day(root: str, day: date, events: list[dict[str, Any]]) -> None:
    """Write one day with the given events, and the smallest valid files for other feeds."""
    texts = {
        Feed.ORDERS: "order_id,customer_id,ordered_at,service_level,promised_at\n",
        Feed.ORDER_LINES: "order_id,line_no,product_id,category,quantity,unit_price\n",
        Feed.CUSTOMER_CHANGES: "",
        Feed.CARRIER_RATES: (
            "carrier_id,service_level,effective_from,rate_per_kg,currency\n"
            "CR01,STANDARD,2026-01-01,30.00,INR\n"
        ),
        Feed.SHIPMENT_EVENTS: "".join(f"{json.dumps(event)}\n" for event in events),
    }
    for feed, text in texts.items():
        suffix = "csv" if text.startswith(("order", "carrier")) else "jsonl"
        path = Path(raw_partition(root, feed, day)) / f"part-00000.{suffix}"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
