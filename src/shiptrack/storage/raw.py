"""Read raw feed files as text columns, keeping rows that cannot be parsed."""

from dataclasses import dataclass
from datetime import date

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from shiptrack.feeds import Feed, raw_partition
from shiptrack.transform.clean import CORRUPT

_CSV_FEEDS = (Feed.ORDERS, Feed.ORDER_LINES, Feed.CARRIER_RATES)


@dataclass(frozen=True, slots=True)
class RawFeed:
    rows: DataFrame
    columns: list[str]
    # Counted from text lines, not by the parser, so a row the parser loses is noticed.
    row_count: int


def read_raw(spark: SparkSession, data_root: str, feed: Feed, day: date) -> RawFeed | None:
    """Return one feed's rows for an arrival date, or None if it has no files."""
    path = raw_partition(data_root, feed, day)
    lines = _read_lines(spark, path)
    if lines is None:
        return None
    line_count = lines.where(F.trim("value") != "").count()
    if feed in _CSV_FEEDS:
        rows = _read_csv(spark, path)
        row_count = max(0, line_count - len(lines.inputFiles()))  # one header a file
    else:
        rows = _read_json(spark, path)
        row_count = line_count
    return RawFeed(rows, [name for name in rows.columns if name != CORRUPT], row_count)


def known_carriers(spark: SparkSession, data_root: str, day: date) -> list[str]:
    """Return carriers with a rate card that arrived by ``day``."""
    path = f"{data_root}/raw/{Feed.CARRIER_RATES}"
    try:
        cards = spark.read.option("header", True).csv(path)
    except AnalysisException as error:
        if _is_missing_path(error):
            return []
        raise
    if "carrier_id" not in cards.columns:
        return []
    carriers = cards.where((F.col("arrival_date") <= F.lit(day)) & F.col("carrier_id").isNotNull())
    return sorted(row.carrier_id for row in carriers.select("carrier_id").distinct().collect())


def _read_lines(spark: SparkSession, path: str) -> DataFrame | None:
    try:
        lines = spark.read.text(path)
    except AnalysisException as error:
        if _is_missing_path(error):
            return None
        raise
    return lines if lines.inputFiles() else None


def _read_csv(spark: SparkSession, path: str) -> DataFrame:
    names = spark.read.option("header", True).csv(path).columns
    schema = StructType([StructField(name, StringType()) for name in [*names, CORRUPT]])
    return (
        spark.read.schema(schema)
        .option("header", True)
        # Fail if files of one day disagree on their columns, instead of mixing them up.
        .option("enforceSchema", False)
        .option("columnNameOfCorruptRecord", CORRUPT)
        .csv(path)
    )


def _read_json(spark: SparkSession, path: str) -> DataFrame:
    rows = (
        spark.read.option("primitivesAsString", True)
        .option("columnNameOfCorruptRecord", CORRUPT)
        .json(path)
    )
    if CORRUPT in rows.columns:
        return rows
    return rows.withColumn(CORRUPT, F.lit(None).cast("string"))


def _is_missing_path(error: AnalysisException) -> bool:
    return error.getErrorClass() == "PATH_NOT_FOUND"
