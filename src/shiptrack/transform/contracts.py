"""What each feed must look like. Plain data, so the rules can be read in one place.

These describe the source from the pipeline's side and never import the generator.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field

from shiptrack.feeds import Feed

TIMESTAMP = "timestamp"
DATE = "date"
INTEGER = "int"
STRING = "string"

SERVICE_LEVELS = ("SAME_DAY", "FIRST_CLASS", "SECOND_CLASS", "STANDARD")
EVENT_TYPES = (
    "BOOKED",
    "PICKED_UP",
    "DEPARTED_ORIGIN",
    "ARRIVED_HUB",
    "OUT_FOR_DELIVERY",
    "DELIVERED",
    "EXCEPTION",
    "CANCELLED",
    "RETURNED",
)


@dataclass(frozen=True, slots=True)
class Column:
    """A required column. ``accepted`` lists the allowed values, when they are fixed."""

    name: str
    type: str = STRING
    accepted: tuple[str, ...] | None = None


@dataclass(frozen=True, slots=True)
class Rule:
    """A row is rejected, for the reason ``name``, when the SQL condition is true."""

    name: str
    reject_when: str


@dataclass(frozen=True, slots=True)
class Contract:
    columns: tuple[Column, ...]
    unique_key: tuple[str, ...]
    rules: tuple[Rule, ...] = ()
    # A hash of the unique key, added under this name.
    hashed_key: str | None = None
    # Among copies, the lowest value here is kept.
    keep_first_by: str | None = None
    # How the silver table is split into partitions, as an Iceberg expression.
    partition: str | None = None


@dataclass(frozen=True, slots=True)
class SchemaDifference:
    missing: list[str] = field(default_factory=list)
    new: list[str] = field(default_factory=list)


def compare_columns(observed: Sequence[str], contract: Contract) -> SchemaDifference:
    expected = [column.name for column in contract.columns]
    return SchemaDifference(
        missing=[name for name in expected if name not in observed],
        new=sorted(name for name in observed if name not in expected),
    )


CONTRACTS = {
    Feed.ORDERS: Contract(
        columns=(
            Column("order_id"),
            Column("customer_id"),
            Column("ordered_at", TIMESTAMP),
            Column("service_level", accepted=SERVICE_LEVELS),
            Column("promised_at", TIMESTAMP),
        ),
        unique_key=("order_id",),
        rules=(Rule("promise_not_after_order", "promised_at <= ordered_at"),),
        partition="months(ordered_at)",
    ),
    Feed.ORDER_LINES: Contract(
        columns=(
            Column("order_id"),
            Column("line_no", INTEGER),
            Column("product_id"),
            Column("category"),
            Column("quantity", INTEGER),
            Column("unit_price", "decimal(12,2)"),
        ),
        unique_key=("order_id", "line_no"),
        rules=(
            Rule("quantity_not_positive", "quantity <= 0"),
            Rule("price_negative", "unit_price < 0"),
        ),
        # Lines carry no order date of their own.
        partition="months(arrival_date)",
    ),
    Feed.SHIPMENT_EVENTS: Contract(
        columns=(
            Column("event_id"),
            Column("shipment_id"),
            Column("order_id"),
            Column("carrier_id"),
            Column("event_type", accepted=EVENT_TYPES),
            Column("event_time", TIMESTAMP),
            Column("arrival_time", TIMESTAMP),
            Column("location_id"),
            Column("origin_id"),
            Column("destination_id"),
            Column("weight_kg", "decimal(10,3)"),
        ),
        # Not event_id: the source can send the same event again under a new ID.
        unique_key=("shipment_id", "event_type", "event_time", "location_id"),
        rules=(
            Rule("weight_not_positive", "weight_kg <= 0"),
            Rule("event_after_arrival", "event_time > arrival_time"),
        ),
        hashed_key="event_key",
        keep_first_by="arrival_time",
        partition="days(event_time)",
    ),
    Feed.CUSTOMER_CHANGES: Contract(
        columns=(
            Column("customer_id"),
            Column("city"),
            Column("state"),
            Column("segment"),
            Column("effective_at", TIMESTAMP),
        ),
        unique_key=("customer_id", "effective_at"),
    ),
    Feed.CARRIER_RATES: Contract(
        columns=(
            Column("carrier_id"),
            Column("service_level", accepted=SERVICE_LEVELS),
            Column("effective_from", DATE),
            Column("rate_per_kg", "decimal(10,2)"),
            Column("currency"),
        ),
        unique_key=("carrier_id", "service_level", "effective_from"),
        rules=(Rule("rate_not_positive", "rate_per_kg <= 0"),),
    ),
}
