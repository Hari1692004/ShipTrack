"""Spark sessions with Iceberg enabled."""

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
        "spark.sql.shuffle.partitions": "4",
        "spark.ui.enabled": "false",
    }


def create_local_session(data_root: str) -> SparkSession:
    builder = SparkSession.builder.appName("shiptrack").master("local[2]")
    for key, value in local_spark_config(data_root).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
