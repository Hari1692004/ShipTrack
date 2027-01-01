"""Slowly changing source data: customers and carrier rate cards."""

from datetime import date, timedelta

from shiptrack.generator import reference as ref
from shiptrack.generator.clock import day_start, timestamp
from shiptrack.generator.orders import customer_id, rupees
from shiptrack.generator.randomness import cumulative, pick, stream

RATE_COLUMNS = ("carrier_id", "service_level", "effective_from", "rate_per_kg", "currency")

_CHANGE_RATE = 0.002
_BACKDATED_RATE = 0.2
_MAX_BACKDATE_DAYS = 30
_SEGMENTS = tuple(name for name, _ in ref.SEGMENTS)
_SEGMENT_WEIGHTS = cumulative([share for _, share in ref.SEGMENTS])

Row = dict[str, object]


def customer_changes(seed: int, profile: ref.Profile, day: date) -> list[Row]:
    """Return every customer on the first date, then a few changes a day.

    Some changes are backdated: they took effect days before they arrived.
    """
    rng = stream(seed, "customers", day)
    midnight = day_start(day)
    first = day_start(ref.FIRST_DATE)
    if day == ref.FIRST_DATE:
        changes = [(index, first - ref.DAY) for index in range(profile.customers)]
    else:
        count = max(1, int(profile.customers * _CHANGE_RATE))
        changes = []
        for index in rng.sample(range(profile.customers), count):
            effective_at = midnight + rng.randrange(ref.DAY)
            if rng.random() < _BACKDATED_RATE:
                effective_at -= rng.randint(1, _MAX_BACKDATE_DAYS) * ref.DAY
            changes.append((index, max(effective_at, first)))

    rows: list[Row] = []
    for index, effective_at in changes:
        city, state = rng.choice(ref.CITIES)
        rows.append(
            {
                "customer_id": customer_id(index),
                "city": city,
                "state": state,
                "segment": pick(rng, _SEGMENTS, _SEGMENT_WEIGHTS),
                "effective_at": timestamp(effective_at),
            }
        )
    return rows


def carrier_rates(seed: int, day: date) -> list[tuple[str, ...]]:
    """Return rate cards arriving on a day: all on the first date, then one a month each."""
    if day == ref.FIRST_DATE:
        effective = {carrier: day - timedelta(days=31) for carrier in ref.CARRIERS}
    else:
        effective = {
            carrier: starts
            for carrier in ref.CARRIERS
            for published, starts in [_monthly_card(seed, carrier, day)]
            if published == day
        }
    rows: list[tuple[str, ...]] = []
    for carrier, starts in effective.items():
        rng = stream(seed, "rates", carrier, starts)
        for level in ref.SERVICE_LEVELS:
            rate = level.rate_per_kg * rng.randint(90, 115) // 100
            rows.append((carrier, level.name, starts.isoformat(), rupees(rate), "INR"))
    return rows


def _monthly_card(seed: int, carrier: str, day: date) -> tuple[date, date]:
    """Return when this month's card is published and takes effect.

    It may take effect up to 5 days before publication. Both dates stay inside the month,
    so a carrier never has two cards with the same effective date.
    """
    rng = stream(seed, "rate-card", carrier, day.year, day.month)
    published = day.replace(day=rng.randint(8, 20))
    return published, published + timedelta(days=rng.randint(-5, 7))
