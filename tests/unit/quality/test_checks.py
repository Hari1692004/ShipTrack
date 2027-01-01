from datetime import date

import pytest

from shiptrack.feeds import Feed
from shiptrack.quality.checks import FeedReport, find_failures, find_load_failures


def counts(**changes: int) -> dict[str, int]:
    return {
        "raw": 1000, "accepted": 990, "duplicates": 10, "quarantined": 0, "invalid": 0, **changes
    }  # fmt: skip


def test_balanced_counts_pass() -> None:
    assert find_failures(**counts()) == []


def test_empty_feed_passes() -> None:
    assert find_failures(raw=0, accepted=0, duplicates=0, quarantined=0, invalid=0) == []


@pytest.mark.parametrize("accepted", [989, 991])
def test_a_lost_or_invented_row_fails(accepted: int) -> None:
    (failure,) = find_failures(**counts(accepted=accepted))
    assert failure.startswith("row accounting: 1000 raw rows")


@pytest.mark.parametrize(("quarantined", "fails"), [(19, False), (20, True)])
def test_quarantine_must_stay_below_2_percent(quarantined: int, fails: bool) -> None:
    result = find_failures(**counts(accepted=990 - quarantined, quarantined=quarantined))
    assert bool(result) == fails


@pytest.mark.parametrize(("invalid", "fails"), [(10, False), (11, True)])
def test_wrong_types_may_not_exceed_1_percent(invalid: int, fails: bool) -> None:
    result = find_failures(**counts(accepted=990 - invalid, quarantined=invalid, invalid=invalid))
    assert bool(result) == fails


@pytest.mark.parametrize(("inserted", "fails"), [(600, False), (599, True)])
def test_load_must_account_for_every_raw_row(inserted: int, fails: bool) -> None:
    report = FeedReport(
        Feed.ORDERS, date(2026, 1, 5), raw=1000, accepted=980, duplicates=15, quarantined=5
    )
    assert bool(find_load_failures(report, inserted=inserted, already_loaded=380)) == fails
