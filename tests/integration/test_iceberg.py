"""Proves the image has working Spark and Iceberg, including row-level MERGE."""

import pytest
from pyspark.sql import SparkSession

from shiptrack.storage.session import CATALOG

pytestmark = pytest.mark.spark


def test_merge_twice_gives_the_same_rows(spark: SparkSession) -> None:
    assert spark.version == "3.5.4"
    table = f"{CATALOG}.smoke.shipments"
    spark.sql(f"CREATE TABLE {table} (id INT, status STRING) USING iceberg")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'BOOKED')")  # noqa: S608
    merge = f"""
        MERGE INTO {table} t
        USING (SELECT 1 AS id, 'DELIVERED' AS status UNION ALL SELECT 2, 'BOOKED') s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """
    spark.sql(merge)
    spark.sql(merge)

    rows = [tuple(row) for row in spark.table(table).orderBy("id").collect()]
    assert rows == [(1, "DELIVERED"), (2, "BOOKED")]
