"""Validate, reject and deduplicate one feed's rows for one arrival date.

Input rows hold text only. Nothing here reads or writes, so every rule is easy to test.
"""

from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column as SparkColumn
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from shiptrack.transform.contracts import DATE, INTEGER, TIMESTAMP, Column, Contract

# The reader puts a row it cannot parse into this column.
CORRUPT = "_corrupt_record"
MALFORMED = "malformed_row"
INVALID_PREFIX = "invalid_"

KnownValues = Mapping[str, Collection[str]]


@dataclass(frozen=True, slots=True)
class CleanRows:
    accepted: DataFrame
    duplicates: DataFrame
    quarantined: DataFrame


def check_rows(rows: DataFrame, contract: Contract, known_values: KnownValues) -> DataFrame:
    """Give each row typed columns, its original content, a hash and its rejection reasons.

    ``known_values`` lists allowed values that come from other data, such as carrier IDs.
    """
    content = F.to_json(F.struct(*[F.col(f"`{name}`") for name in sorted(rows.columns)]))
    text = {column.name: _text(column.name) for column in contract.columns}
    checked = rows.select(
        content.alias("raw_row"),
        F.sha2(content, 256).alias("row_hash"),
        F.col(CORRUPT).isNotNull().alias("_malformed"),
        *[value.alias(f"_text_{name}") for name, value in text.items()],
        *[_typed(text[column.name], column.type).alias(column.name) for column in contract.columns],
    )
    reasons = [
        *(
            reason
            for column in contract.columns
            for reason in _column_reasons(column, known_values)
        ),
        *(F.when(F.expr(rule.reject_when), rule.name) for rule in contract.rules),
    ]
    return checked.select(
        "raw_row",
        "row_hash",
        # A row that can't be parsed would also look like it misses every column.
        F.when(F.col("_malformed"), F.array(F.lit(MALFORMED)))
        .otherwise(F.array_compact(F.array(*reasons)))
        .alias("reasons"),
        *[column.name for column in contract.columns],
    )


def split_rows(checked: DataFrame, contract: Contract, arrival_date: date) -> CleanRows:
    """Send every checked row to exactly one of accepted, duplicates or quarantined."""
    is_good = F.size("reasons") == 0
    ranked = checked.where(is_good).withColumn("_copy", _copy_number(contract))
    names = [column.name for column in contract.columns]
    key = [_hashed_key(contract).alias(contract.hashed_key)] if contract.hashed_key else []
    arrival = F.lit(arrival_date).alias("arrival_date")

    good = ranked.select("_copy", *key, *names, "row_hash", arrival)
    return CleanRows(
        accepted=good.where("_copy = 1").drop("_copy"),
        duplicates=good.where("_copy > 1").drop("_copy"),
        # Identical bad rows share a hash, so they become one row that remembers how many.
        quarantined=checked.where(~is_good)
        .groupBy("row_hash")
        .agg(
            F.first("reasons").alias("reasons"),
            F.first("raw_row").alias("raw_row"),
            F.count("*").alias("copies"),
        )
        .withColumn("arrival_date", F.lit(arrival_date)),
    )


def _text(name: str) -> SparkColumn:
    """Return a column as trimmed text, treating blank as missing."""
    return F.nullif(F.trim(F.col(name).cast("string")), F.lit(""))


def _typed(text: SparkColumn, type_name: str) -> SparkColumn:
    """Convert text strictly. A value that does not fit becomes null, never a guess."""
    if type_name == TIMESTAMP:
        return F.to_timestamp(text, "yyyy-MM-dd'T'HH:mm:ssX")
    if type_name == DATE:
        return F.to_date(text, "yyyy-MM-dd")
    if type_name == INTEGER:
        # A plain cast would quietly turn 3.7 into 3.
        return F.when(text.rlike(r"^-?\d+$"), text.cast(type_name))
    return text.cast(type_name)


def _column_reasons(column: Column, known_values: KnownValues) -> list[SparkColumn]:
    text = F.col(f"_text_{column.name}")
    value = F.col(column.name)
    reasons = [
        F.when(text.isNull(), f"missing_{column.name}"),
        F.when(text.isNotNull() & value.isNull(), f"{INVALID_PREFIX}{column.name}"),
    ]
    allowed = known_values.get(column.name, column.accepted)
    if allowed is not None:
        reasons.append(
            F.when(value.isNotNull() & ~value.isin(list(allowed)), f"unknown_{column.name}")
        )
    return reasons


def _copy_number(contract: Contract) -> SparkColumn:
    """Number the copies of a row. Copy 1 is kept, and is the same one in any file order."""
    order = [contract.keep_first_by] if contract.keep_first_by else []
    window = Window.partitionBy(*contract.unique_key).orderBy(*order, "row_hash")
    return F.row_number().over(window)


def _hashed_key(contract: Contract) -> SparkColumn:
    types = {column.name: column.type for column in contract.columns}
    parts = [
        # Seconds since 1970, so the key does not depend on the session time zone.
        F.unix_seconds(name) if types[name] == TIMESTAMP else F.col(name)
        for name in contract.unique_key
    ]
    return F.sha2(F.concat_ws("|", *parts), 256)
