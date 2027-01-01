"""The true journey of each shipment, before any delivery problems are added."""

from dataclasses import dataclass
from enum import StrEnum
from random import Random

from shiptrack.generator import reference as ref
from shiptrack.generator.orders import Order
from shiptrack.generator.randomness import cumulative, pick, skewed


class EventType(StrEnum):
    BOOKED = "BOOKED"
    PICKED_UP = "PICKED_UP"
    DEPARTED_ORIGIN = "DEPARTED_ORIGIN"
    ARRIVED_HUB = "ARRIVED_HUB"
    OUT_FOR_DELIVERY = "OUT_FOR_DELIVERY"
    DELIVERED = "DELIVERED"
    EXCEPTION = "EXCEPTION"
    CANCELLED = "CANCELLED"
    RETURNED = "RETURNED"


class Outcome(StrEnum):
    ON_TIME = "on_time"
    LATE = "late"
    CANCELLED = "cancelled"


@dataclass(frozen=True, slots=True)
class Event:
    type: EventType
    time: int
    location_id: str


@dataclass(frozen=True, slots=True)
class Journey:
    shipment_id: str
    order_id: str
    carrier_id: str
    origin_id: str
    destination_id: str
    weight_grams: int
    outcome: Outcome
    events: tuple[Event, ...]


_HUB_COUNTS = (1, 2, 3)
_HUB_WEIGHTS = cumulative([0.3, 0.4, 0.3])
_STAGES = ("pickup", "line_haul", "last_mile")
_STAGE_WEIGHTS = cumulative([0.2, 0.5, 0.3])


def build_journey(rng: Random, order: Order) -> Journey:
    carrier_id = rng.choice(ref.CARRIERS)
    origin_id = rng.choice(ref.ORIGINS)
    destination_id = rng.choice([place for place in ref.LOCATIONS if place != origin_id])
    booked = Event(EventType.BOOKED, order.ordered_at + rng.randrange(60, 900), origin_id)

    if rng.random() < ref.CANCEL_RATE:
        cancelled_at = booked.time + rng.randrange(600, ref.HOUR)
        events = [booked, Event(EventType.CANCELLED, cancelled_at, origin_id)]
        outcome = Outcome.CANCELLED
    else:
        late = rng.random() < order.level.late_rate + ref.CARRIER_LATE_OFFSET[carrier_id]
        events = _travel(rng, order, booked, destination_id, late)
        outcome = Outcome.LATE if late else Outcome.ON_TIME

    return Journey(
        shipment_id=f"SHP{order.number}",
        order_id=order.order_id,
        carrier_id=carrier_id,
        origin_id=origin_id,
        destination_id=destination_id,
        weight_grams=skewed(rng, 200, 20_000),
        outcome=outcome,
        events=tuple(events),
    )


def _travel(
    rng: Random, order: Order, booked: Event, destination_id: str, late: bool
) -> list[Event]:
    origin_id = booked.location_id
    hubs = rng.sample(
        [hub for hub in ref.HUBS if hub not in (origin_id, destination_id)],
        pick(rng, _HUB_COUNTS, _HUB_WEIGHTS),
    )
    stops = [
        (EventType.PICKED_UP, origin_id),
        (EventType.DEPARTED_ORIGIN, origin_id),
        *((EventType.ARRIVED_HUB, hub) for hub in hubs),
        (EventType.OUT_FOR_DELIVERY, destination_id),
        (EventType.DELIVERED, destination_id),
    ]
    legs = _leg_seconds(rng, order, booked.time, len(hubs))
    slow_leg = _slow_leg(rng, len(hubs))
    if late:
        # One stage causes the whole delay, so the analysis has something to find.
        window = order.promised_at - order.ordered_at
        overrun = skewed(rng, 300, min(ref.MAX_OVERRUN, 2 * window))
        legs[slow_leg] += order.promised_at + overrun - (booked.time + sum(legs))

    exception_rate = ref.EXCEPTION_RATE_LATE if late else ref.EXCEPTION_RATE_ON_TIME
    has_exception = rng.random() < exception_rate
    events = [booked]
    for index, ((event_type, location_id), leg) in enumerate(zip(stops, legs, strict=True)):
        previous = events[-1]
        if has_exception and index == slow_leg:
            halfway = previous.time + leg // 2
            events.append(Event(EventType.EXCEPTION, halfway, previous.location_id))
        events.append(Event(event_type, previous.time + leg, location_id))

    if rng.random() < ref.RETURN_RATE:
        returned_at = events[-1].time + rng.randrange(ref.DAY, ref.MAX_RETURN)
        events.append(Event(EventType.RETURNED, returned_at, destination_id))
    return events


def _leg_seconds(rng: Random, order: Order, booked_at: int, hubs: int) -> list[int]:
    """Split an on-time journey, 60% to 95% of the promise, into legs."""
    window = order.promised_at - order.ordered_at
    total = order.ordered_at + int(window * (0.60 + 0.35 * rng.random())) - booked_at
    shares = [0.20, 0.08, *([0.50 / hubs] * hubs), 0.07, 0.15]
    weights = [share * (0.7 + 0.6 * rng.random()) for share in shares]
    scale = total / sum(weights)
    return [int(weight * scale) for weight in weights]


def _slow_leg(rng: Random, hubs: int) -> int:
    """Choose the leg where trouble happens. Legs: pickup, departure, hubs, sorting, last mile."""
    stage = pick(rng, _STAGES, _STAGE_WEIGHTS)
    if stage == "pickup":
        return 0
    if stage == "last_mile":
        return hubs + 3
    return 2 + rng.randrange(hubs)
