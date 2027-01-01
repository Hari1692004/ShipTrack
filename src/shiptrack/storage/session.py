"""Spark sessions with Iceberg enabled."""

from collections.abc import Iterator
from contextlib import contextmanager

from pyspark.sql import SparkSession

# The same catalog name as on Glue, so table names match in both places.
CATALOG = "glue_catalog"


def local_spark_config(data_root: str) -> dict[str, str]:
    """Return Spark settings for an Iceberg catalog kept in a local directory."""
    return {
        "spark.sql.extensions": (
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        ),
        f"spark.sql.catalog.{CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{CATALOG}.type": "hadoop",
        f"spark.sql.catalog.{CATALOG}.warehouse": f"{data_root}/warehouse",
        "spark.sql.session.timeZone": "UTC",
        # Text that does not match a format becomes null instead of raising an error.
        "spark.sql.legacy.timeParserPolicy": "CORRECTED",
        "spark.sql.shuffle.partitions": "4",
        "spark.driver.memory": "2g",
        "spark.ui.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
    }


@contextmanager
def local_session(data_root: str) -> Iterator[SparkSession]:
    """Open a local Spark session and stop it afterwards."""
    builder = SparkSession.builder.appName("shiptrack").master("local[4]")
    for key, value in local_spark_config(data_root).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    try:
        yield spark
    finally:
        spark.stop()
