"""The five daily source feeds and where their raw files live."""

from datetime import date
from enum import StrEnum


class Feed(StrEnum):
    ORDERS = "orders"
    ORDER_LINES = "order_lines"
    SHIPMENT_EVENTS = "shipment_events"
    CUSTOMER_CHANGES = "customer_changes"
    CARRIER_RATES = "carrier_rates"


def raw_partition(data_root: str, feed: Feed, arrival_date: date) -> str:
    """Return the directory for one feed and arrival date.

    Partitioned by arrival, not event time, so late data needs no special path.
    """
    return f"{data_root}/raw/{feed}/arrival_date={arrival_date.isoformat()}"
