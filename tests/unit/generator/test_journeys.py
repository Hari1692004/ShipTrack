from collections import Counter
from datetime import date

import pytest

from shiptrack.generator import reference as ref
from shiptrack.generator.journeys import EventType, Journey, Outcome, build_journey
from shiptrack.generator.orders import Order, build_orders
from shiptrack.generator.randomness import stream

Shipments = list[tuple[Order, Journey]]


@pytest.fixture(scope="module")
def shipments() -> Shipments:
    profile = ref.Profile("test", orders_per_day=20_000, customers=100, orders_per_shard=20_000)
    rng = stream(1, "test")
    orders = build_orders(rng, profile, date(2026, 1, 5), shard=0)
    return [(order, build_journey(rng, order)) for order in orders]


def test_events_are_in_time_order(shipments: Shipments) -> None:
    for _, journey in shipments:
        times = [event.time for event in journey.events]
        assert times == sorted(set(times))


def test_outcome_matches_the_business_rule(shipments: Shipments) -> None:
    for order, journey in shipments:
        times = {event.type: event.time for event in journey.events}
        if journey.outcome is Outcome.CANCELLED:
            assert list(times) == [EventType.BOOKED, EventType.CANCELLED]
        else:
            on_time = times[EventType.DELIVERED] <= order.promised_at
            assert on_time == (journey.outcome is Outcome.ON_TIME)


def test_every_event_can_arrive_within_the_lookback(shipments: Shipments) -> None:
    longest = max(journey.events[-1].time - order.ordered_at for order, journey in shipments)
    assert longest + ref.MAX_LATE_ARRIVAL < ref.LOOKBACK_DAYS * ref.DAY


@pytest.mark.parametrize("level", ref.SERVICE_LEVELS, ids=lambda level: level.name)
def test_late_rate_matches_the_calibration(shipments: Shipments, level: ref.ServiceLevel) -> None:
    outcomes = Counter(journey.outcome for order, journey in shipments if order.level == level)
    counted = outcomes[Outcome.LATE] + outcomes[Outcome.ON_TIME]
    # About 4 standard errors for the smallest group.
    assert outcomes[Outcome.LATE] / counted == pytest.approx(level.late_rate, abs=0.06)
