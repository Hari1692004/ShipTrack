"""Proves the image has working Spark and Iceberg, including row-level MERGE."""

from pathlib import Path

import pytest

from shiptrack.storage.session import CATALOG, create_local_session

pytestmark = pytest.mark.spark


def test_merge_twice_gives_the_same_rows(tmp_path: Path) -> None:
    spark = create_local_session(str(tmp_path))
    try:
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
    finally:
        spark.stop()
