"""Create and write the silver Iceberg tables.

Every write is safe to repeat, and gives the same table whatever order days are loaded in.
Only one process may write at a time.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from shiptrack.feeds import Feed
from shiptrack.storage.session import CATALOG
from shiptrack.transform.contracts import CONTRACTS, DATE, STRING, TIMESTAMP, Contract

QUARANTINE = "quarantine"
PIPELINE_RUNS = "pipeline_runs"

_AUDIT_COLUMNS = (("row_hash", STRING), ("arrival_date", DATE), ("loaded_at", TIMESTAMP))
_QUARANTINE_COLUMNS = (
    ("feed", STRING),
    ("row_hash", STRING),
    ("reasons", "array<string>"),
    ("raw_row", STRING),
    ("copies", "bigint"),
    ("arrival_date", DATE),
    ("loaded_at", TIMESTAMP),
)
_RUN_COLUMNS = (
    ("run_id", STRING),
    ("feed", STRING),
    ("arrival_date", DATE),
    ("status", STRING),
    ("raw", "bigint"),
    ("inserted", "bigint"),
    ("already_loaded", "bigint"),
    ("replaced", "bigint"),
    ("duplicates", "bigint"),
    ("quarantined", "bigint"),
    ("new_columns", "array<string>"),
    ("failures", "array<string>"),
    ("started_at", TIMESTAMP),
    ("finished_at", TIMESTAMP),
)

# Iceberg 1.7.1's vectorized Parquet reader writes outside its memory when a file has more
# than 5,000 rows and a dictionary-encoded integer or date column. That can crash Java or
# return wrong values. Set on the table, so every Spark reader is protected, Glue included.
# Fixed in 1.8.0, but Glue 5.0 has 1.7.1: https://github.com/apache/iceberg/issues/12178
_TABLE_PROPERTIES = {
    "format-version": "2",
    "read.parquet.vectorization.enabled": "false",
}

Columns = Sequence[tuple[str, str]]


@dataclass(frozen=True, slots=True)
class MergeCounts:
    inserted: int = 0
    already_loaded: int = 0
    # The part of already_loaded where this copy arrived earlier, so it took over.
    replaced: int = 0


def table_name(database: str, name: str) -> str:
    return f"{CATALOG}.{database}.{name}"


def create_silver_tables(spark: SparkSession, database: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{database}")
    for feed, contract in CONTRACTS.items():
        _create_table(spark, table_name(database, feed), feed_columns(contract), contract.partition)
    _create_table(spark, table_name(database, QUARANTINE), _QUARANTINE_COLUMNS, "arrival_date")
    _create_table(spark, table_name(database, PIPELINE_RUNS), _RUN_COLUMNS, None)


def feed_columns(contract: Contract) -> Columns:
    key = [(contract.hashed_key, STRING)] if contract.hashed_key else []
    return [*key, *((column.name, column.type) for column in contract.columns), *_AUDIT_COLUMNS]


def merge_feed(
    spark: SparkSession, table: str, rows: DataFrame, contract: Contract, loaded_at: datetime
) -> MergeCounts:
    """Add new rows. Where a key exists, keep whichever copy arrived first.

    ``rows`` must hold one row per key. If nothing would change, nothing is written.
    """
    bounds = _key_bounds(rows, contract)
    if bounds is None:
        return MergeCounts()

    stored = spark.table(table).alias("t").where(bounds)
    compared = _compare(rows, stored, contract).cache()
    found = {row["_status"]: row["count"] for row in compared.groupBy("_status").count().collect()}
    replaced = found.get("better", 0)
    before = spark.table(table).count()
    if found.get("new", 0) or replaced:
        changes = compared.where("_status != 'kept'").drop("_status")
        _merge(spark, table, changes.withColumn("loaded_at", F.lit(loaded_at)), contract, bounds)
    return MergeCounts(
        # Measured from the table, not from the comparison, so each can check the other.
        inserted=spark.table(table).count() - before,
        already_loaded=replaced + found.get("kept", 0),
        replaced=replaced,
    )


def replace_quarantine(
    spark: SparkSession,
    database: str,
    rejected: dict[Feed, DataFrame],
    day: date,
    loaded_at: datetime,
) -> None:
    """Make the quarantine for a day match this run, in one commit for all feeds."""
    table = table_name(database, QUARANTINE)
    names = [name for name, _ in _QUARANTINE_COLUMNS if name != "loaded_at"]
    that_day = F.col("arrival_date") == F.lit(day)
    existing = spark.table(table).where(that_day).select(*names)
    incoming = spark.createDataFrame([], existing.schema)
    for feed, rows in rejected.items():
        incoming = incoming.unionByName(rows.withColumn("feed", F.lit(feed.value)).select(*names))
    incoming = incoming.cache()
    if incoming.exceptAll(existing).isEmpty() and existing.exceptAll(incoming).isEmpty():
        return
    incoming.withColumn("loaded_at", F.lit(loaded_at)).writeTo(table).overwrite(that_day)


def record_run(spark: SparkSession, database: str, runs: list[dict[str, object]]) -> None:
    """Save one row per feed. A retry with the same run ID replaces the earlier record."""
    schema = ", ".join(f"{name} {type_name}" for name, type_name in _RUN_COLUMNS)
    names = [name for name, _ in _RUN_COLUMNS]
    rows = spark.createDataFrame([tuple(run[name] for name in names) for run in runs], schema)
    _merge_into(
        spark, table_name(database, PIPELINE_RUNS), rows, "t.run_id = s.run_id AND t.feed = s.feed"
    )


def _create_table(spark: SparkSession, table: str, columns: Columns, partition: str | None) -> None:
    definition = ", ".join(f"{name} {type_name}" for name, type_name in columns)
    partitioned = f"PARTITIONED BY ({partition})" if partition else ""
    properties = ", ".join(f"'{name}' = '{value}'" for name, value in _TABLE_PROPERTIES.items())
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ({definition}) USING iceberg {partitioned} "
        f"TBLPROPERTIES ({properties})"
    )


def _key_bounds(rows: DataFrame, contract: Contract) -> str | None:
    """Return a filter on the key's dates in table ``t``, so only matching partitions are read.

    Dates are part of the key, so a row outside the range cannot match. None means no rows.
    """
    dated = {
        column.name: column.type
        for column in contract.columns
        if column.name in contract.unique_key and column.type in (TIMESTAMP, DATE)
    }
    limits = rows.agg(
        F.count("*").alias("_rows"),
        *[F.min(name).cast("string").alias(f"min_{name}") for name in dated],
        *[F.max(name).cast("string").alias(f"max_{name}") for name in dated],
    ).first()
    if limits is None or limits["_rows"] == 0:
        return None
    return (
        " AND ".join(
            f"t.{name} BETWEEN {type_name} '{limits[f'min_{name}']}'"
            f" AND {type_name} '{limits[f'max_{name}']}'"
            for name, type_name in dated.items()
        )
        or "true"
    )


def _compare(rows: DataFrame, existing: DataFrame, contract: Contract) -> DataFrame:
    """Label each incoming row new, better (arrived before the stored copy) or kept."""
    # The same order as inside one file, with the arrival date first. Any two copies can be
    # compared, so the winner does not depend on which was loaded first.
    order = [
        "arrival_date",
        *([contract.keep_first_by] if contract.keep_first_by else []),
        "row_hash",
    ]
    stored = existing.select(*contract.unique_key, F.struct(*order).alias("_stored"))
    status = (
        F.when(F.col("_stored").isNull(), "new")
        .when(F.struct(*order) < F.col("_stored"), "better")
        .otherwise("kept")
    )
    return (
        rows.join(stored, list(contract.unique_key), "left")
        .withColumn("_status", status)
        .drop("_stored")
    )


def _merge(
    spark: SparkSession, table: str, changes: DataFrame, contract: Contract, bounds: str
) -> None:
    keys = [f"t.{name} = s.{name}" for name in contract.unique_key]
    _merge_into(spark, table, changes, " AND ".join([*keys, bounds]))


def _merge_into(spark: SparkSession, table: str, changes: DataFrame, condition: str) -> None:
    view = "shiptrack_changes"
    changes.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {table} t USING {view} s ON {condition} "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    spark.catalog.dropTempView(view)
