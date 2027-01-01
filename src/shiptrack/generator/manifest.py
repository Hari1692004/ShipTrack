"""The truth about each day's files. Only tests and the truth check may read it."""

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date

from shiptrack.feeds import Feed
from shiptrack.generator import reference as ref
from shiptrack.generator.defects import DUPLICATES, QUARANTINED, Defect
from shiptrack.generator.journeys import Outcome

OutcomeKey = tuple[str, str, Outcome]  # service level, carrier, outcome


@dataclass(slots=True)
class DayTruth:
    """Counts for one arrival date. Shards are added together."""

    rows: Counter[Feed] = field(default_factory=Counter)
    defects: Counter[Defect] = field(default_factory=Counter)
    promised: Counter[OutcomeKey] = field(default_factory=Counter)


def combine(parts: Iterable[DayTruth]) -> DayTruth:
    total = DayTruth()
    for part in parts:
        total.rows.update(part.rows)
        total.defects.update(part.defects)
        total.promised.update(part.promised)
    return total


def build_manifest(
    seed: int, profile: ref.Profile, day: date, truth: DayTruth
) -> dict[str, object]:
    duplicates = sum(truth.defects[defect] for defect in DUPLICATES)
    quarantined = sum(truth.defects[defect] for defect in QUARANTINED)
    return {
        "synthetic": True,
        "seed": seed,
        "profile": profile.name,
        "arrival_date": day.isoformat(),
        "rows": {feed.value: truth.rows[feed] for feed in Feed},
        "events": {
            "new": truth.rows[Feed.SHIPMENT_EVENTS] - duplicates - quarantined,
            "duplicates": duplicates,
            "quarantined": quarantined,
        },
        "defects": {defect.value: truth.defects[defect] for defect in Defect},
        "new_columns": [ref.NEW_COLUMN] if day == ref.NEW_COLUMN_DATE else [],
        "promised_on_this_date": {
            "final_after_arrival_date": date.fromordinal(
                day.toordinal() + ref.SETTLE_DAYS
            ).isoformat(),
            **_outcomes(truth.promised),
            "breakdown": _breakdown(truth.promised),
        },
    }


def _outcomes(promised: Counter[OutcomeKey]) -> dict[str, object]:
    totals: Counter[Outcome] = Counter()
    for (_, _, outcome), count in promised.items():
        totals[outcome] += count
    counted = totals[Outcome.ON_TIME] + totals[Outcome.LATE]
    return {
        **{outcome.value: totals[outcome] for outcome in Outcome},
        "on_time_rate": round(totals[Outcome.ON_TIME] / counted, 6) if counted else None,
    }


def _breakdown(promised: Counter[OutcomeKey]) -> list[dict[str, object]]:
    groups = sorted({(level, carrier) for level, carrier, _ in promised})
    return [
        {
            "service_level": level,
            "carrier_id": carrier,
            **{outcome.value: promised[level, carrier, outcome] for outcome in Outcome},
        }
        for level, carrier in groups
    ]
