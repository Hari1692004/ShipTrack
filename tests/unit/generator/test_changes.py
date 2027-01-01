from datetime import date, timedelta

from shiptrack.generator import reference as ref
from shiptrack.generator.changes import carrier_rates, customer_changes

PROFILE = ref.PROFILES["tiny"]
DATES = [ref.FIRST_DATE + timedelta(days=offset) for offset in range(365)]


def test_first_day_loads_every_customer_before_any_order() -> None:
    rows = customer_changes(1, PROFILE, ref.FIRST_DATE)
    assert len({row["customer_id"] for row in rows}) == PROFILE.customers
    assert {row["effective_at"] for row in rows} == {"2025-12-30T18:30:00Z"}


def test_customer_changes_have_unique_keys_and_include_backdated_ones() -> None:
    rows = [(day, row) for day in DATES for row in customer_changes(1, PROFILE, day)]
    keys = {(row["customer_id"], row["effective_at"]) for _, row in rows}
    assert len(keys) == len(rows)
    backdated = [
        row
        for day, row in rows
        if day != ref.FIRST_DATE
        and str(row["effective_at"]) < (day - timedelta(days=1)).isoformat()
    ]
    assert backdated


def test_rate_cards_have_unique_keys_and_cover_the_first_order() -> None:
    cards = [(day, row) for day in DATES for row in carrier_rates(1, day)]
    keys = {row[:3] for _, row in cards}
    assert len(keys) == len(cards)
    # The opening cards, then one card a month for each carrier, all service levels each time.
    assert len(cards) == (1 + 12) * len(ref.CARRIERS) * len(ref.SERVICE_LEVELS)
    first = {row[2] for day, row in cards if day == ref.FIRST_DATE}
    assert first == {"2025-12-01"}
    assert any(date.fromisoformat(row[2]) < day for day, row in cards if day != ref.FIRST_DATE)
