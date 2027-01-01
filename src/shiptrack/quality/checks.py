"""Decide whether a feed is good enough to load. Pure Python: counts in, failures out."""

from dataclasses import dataclass, field
from datetime import date

from shiptrack.feeds import Feed

MAX_QUARANTINE_RATE = 0.02
MAX_INVALID_RATE = 0.01


@dataclass(frozen=True, slots=True)
class FeedReport:
    """What happened to one feed's rows. Any failure means: do not load."""

    feed: Feed
    arrival_date: date
    raw: int = 0
    accepted: int = 0
    duplicates: int = 0
    quarantined: int = 0
    # Quarantined rows holding a value of the wrong type.
    invalid: int = 0
    # A row can have several reasons, so these can add up to more than quarantined.
    reasons: dict[str, int] = field(default_factory=dict)
    new_columns: list[str] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)


def find_failures(
    *, raw: int, accepted: int, duplicates: int, quarantined: int, invalid: int
) -> list[str]:
    failures = []
    accounted = accepted + duplicates + quarantined
    if raw != accounted:
        failures.append(
            f"row accounting: {raw} raw rows, but {accepted} accepted + {duplicates} duplicates "
            f"+ {quarantined} quarantined = {accounted}"
        )
    if raw and quarantined / raw >= MAX_QUARANTINE_RATE:
        failures.append(
            f"quarantine rate {quarantined / raw:.2%} is not below {MAX_QUARANTINE_RATE:.0%}"
        )
    if raw and invalid / raw > MAX_INVALID_RATE:
        failures.append(
            f"wrong type in {invalid / raw:.2%} of rows, above the {MAX_INVALID_RATE:.0%} limit"
        )
    return failures


def find_load_failures(report: FeedReport, *, inserted: int, already_loaded: int) -> list[str]:
    """Check that every raw row is accounted for after the table was written."""
    accounted = inserted + already_loaded + report.duplicates + report.quarantined
    if report.raw == accounted:
        return []
    return [
        f"load accounting: {report.raw} raw rows, but {inserted} inserted + {already_loaded} "
        f"already loaded + {report.duplicates} duplicates + {report.quarantined} quarantined "
        f"= {accounted}"
    ]
