"""Time as whole seconds since 1970 UTC. Calendar dates are in India Standard Time.

The 04:00 IST run needs complete files for the previous day, so "day" must be an IST day.
"""

from datetime import UTC, date, datetime

from shiptrack.generator.reference import DAY

IST_OFFSET = 19_800
_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()


def day_start(day: date) -> int:
    return (day.toordinal() - _EPOCH_ORDINAL) * DAY - IST_OFFSET


def day_of(seconds: int) -> date:
    return date.fromordinal((seconds + IST_OFFSET) // DAY + _EPOCH_ORDINAL)


def timestamp(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
