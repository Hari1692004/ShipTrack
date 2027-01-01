"""Turn a true journey into the messy rows a source system would send.

Bad rows are extra copies of a good event, never replacements. Rejecting them therefore
leaves the true on-time rate unchanged, so any difference in gold is a pipeline bug.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from enum import StrEnum
from random import Random

from shiptrack.generator import reference as ref
from shiptrack.generator.clock import day_start, timestamp
from shiptrack.generator.journeys import Event, Journey
from shiptrack.generator.randomness import cumulative


class Defect(StrEnum):
    LATE = "late"
    OUT_OF_ORDER = "out_of_order"
    REPEATED = "repeated"
    REISSUED = "reissued"
    MISSING_SHIPMENT_ID = "missing_shipment_id"
    UNKNOWN_CARRIER = "unknown_carrier"
    NEGATIVE_WEIGHT = "negative_weight"
    FUTURE_TIME = "future_time"


# The share of true events given each defect. Out of order is drawn at 2.6% to end near 2%,
# because a shipment's last event, or one with a long gap after it, can't be swapped.
TIMING_RATES = {Defect.LATE: 0.03, Defect.OUT_OF_ORDER: 0.026}
EXTRA_ROW_RATES = {
    Defect.REPEATED: 0.01,
    Defect.REISSUED: 0.003,
    Defect.MISSING_SHIPMENT_ID: 0.001,
    Defect.UNKNOWN_CARRIER: 0.001,
    Defect.NEGATIVE_WEIGHT: 0.001,
    Defect.FUTURE_TIME: 0.0005,
}
DUPLICATES = (Defect.REPEATED, Defect.REISSUED)
QUARANTINED = (
    Defect.MISSING_SHIPMENT_ID,
    Defect.UNKNOWN_CARRIER,
    Defect.NEGATIVE_WEIGHT,
    Defect.FUTURE_TIME,
)


def _thresholds(rates: dict[Defect, float]) -> tuple[tuple[Defect, float], ...]:
    return tuple(zip(rates, cumulative(list(rates.values())), strict=True))


_TIMING_THRESHOLDS = _thresholds(TIMING_RATES)
_EXTRA_ROW_THRESHOLDS = _thresholds(EXTRA_ROW_RATES)
_MAX_NORMAL_LAG = 1_800
# Keeps an out-of-order arrival inside the 72-hour limit.
_MAX_SWAP_GAP = 48 * ref.HOUR
_NEW_COLUMN_FROM = day_start(ref.NEW_COLUMN_DATE)

Row = dict[str, object]


@dataclass(frozen=True, slots=True)
class Delivery:
    """One row in an events file, and the defect it carries, if any."""

    arrival: int
    row: Row
    defect: Defect | None


def deliver(rng: Random, journey: Journey) -> Iterator[Delivery]:
    """Yield every row sent for a shipment, including extra and faulty ones."""
    for event, arrival, defect in _arrivals(rng, journey.events):
        row = _event_row(rng, journey, event, arrival)
        yield Delivery(arrival, row, defect)
        extra = _choose(rng, _EXTRA_ROW_THRESHOLDS)
        if extra is not None:
            yield _extra_row(rng, extra, row, event, arrival)


def _arrivals(rng: Random, events: tuple[Event, ...]) -> Iterator[tuple[Event, int, Defect | None]]:
    lags = [rng.randrange(60, _MAX_NORMAL_LAG) for _ in events]
    after_swap = False
    for index, event in enumerate(events):
        arrival = event.time + lags[index]
        defect = None if after_swap else _choose(rng, _TIMING_THRESHOLDS)
        after_swap = False
        if defect is Defect.LATE:
            arrival = event.time + rng.randint(ref.MIN_LATE_ARRIVAL, ref.MAX_LATE_ARRIVAL)
        elif defect is Defect.OUT_OF_ORDER:
            following = index + 1
            if following < len(events) and events[following].time - event.time < _MAX_SWAP_GAP:
                arrival = events[following].time + lags[following] + rng.randrange(60, 600)
                after_swap = True
            else:
                defect = None
        yield event, arrival, defect


def _choose(rng: Random, thresholds: tuple[tuple[Defect, float], ...]) -> Defect | None:
    draw = rng.random()
    for defect, threshold in thresholds:
        if draw < threshold:
            return defect
    return None


def _event_id(rng: Random) -> str:
    return f"{rng.getrandbits(64):016x}"


def _event_row(rng: Random, journey: Journey, event: Event, arrival: int) -> Row:
    row: Row = {
        "event_id": _event_id(rng),
        "shipment_id": journey.shipment_id,
        "order_id": journey.order_id,
        "carrier_id": journey.carrier_id,
        "event_type": event.type.value,
        "event_time": timestamp(event.time),
        "arrival_time": timestamp(arrival),
        "location_id": event.location_id,
        "origin_id": journey.origin_id,
        "destination_id": journey.destination_id,
        "weight_kg": journey.weight_grams / 1000,
    }
    return _with_new_column(rng, row, arrival)


def _with_new_column(rng: Random, row: Row, arrival: int) -> Row:
    if arrival >= _NEW_COLUMN_FROM and ref.NEW_COLUMN not in row:
        row[ref.NEW_COLUMN] = rng.choice(ref.SCAN_DEVICES)
    return row


def _extra_row(rng: Random, defect: Defect, good: Row, event: Event, arrival: int) -> Delivery:
    row = dict(good)
    if defect is Defect.REPEATED:
        # Half are resent at once as identical rows, half come up to a day later.
        if rng.random() < 0.5:
            limit = event.time + ref.MAX_LATE_ARRIVAL
            arrival = min(arrival + rng.randrange(60, ref.DAY), limit)
            row["arrival_time"] = timestamp(arrival)
            row = _with_new_column(rng, row, arrival)
        return Delivery(arrival, row, defect)

    row["event_id"] = _event_id(rng)
    if defect is Defect.MISSING_SHIPMENT_ID:
        row["shipment_id"] = None
    elif defect is Defect.UNKNOWN_CARRIER:
        row["carrier_id"] = "CR99"
    elif defect is Defect.NEGATIVE_WEIGHT:
        row["weight_kg"] = -float(str(good["weight_kg"]))
    elif defect is Defect.FUTURE_TIME:
        row["event_time"] = timestamp(arrival + rng.randrange(2 * ref.DAY, 365 * ref.DAY))
    return Delivery(arrival, row, defect)
