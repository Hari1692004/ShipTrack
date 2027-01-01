"""Generate raw files and truth manifests for a range of arrival dates.

Work is split into shards. Each shard is independent and writes its own part files, so
memory stays flat, shards run in parallel, and Spark can read one day with many tasks.
"""

import logging
from collections import defaultdict
from collections.abc import Callable, Iterator
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

from shiptrack.feeds import Feed, raw_partition
from shiptrack.generator import reference as ref
from shiptrack.generator.changes import RATE_COLUMNS, carrier_rates, customer_changes
from shiptrack.generator.clock import day_of
from shiptrack.generator.defects import Defect, deliver
from shiptrack.generator.journeys import build_journey
from shiptrack.generator.manifest import DayTruth, build_manifest, combine
from shiptrack.generator.orders import (
    LINE_COLUMNS,
    ORDER_COLUMNS,
    Order,
    build_orders,
    line_rows,
    order_row,
)
from shiptrack.generator.randomness import stream
from shiptrack.storage.local_files import (
    csv_bytes,
    json_line,
    lines_bytes,
    write_file,
    write_json,
)

logger = logging.getLogger(__name__)


class GenerateError(ValueError):
    """The request cannot be generated safely."""


@dataclass(frozen=True, slots=True)
class Request:
    data_root: str
    profile: ref.Profile
    seed: int
    start: date
    days: int
    workers: int = 1

    @property
    def dates(self) -> list[date]:
        return [self.start + timedelta(days=offset) for offset in range(self.days)]


@dataclass(frozen=True, slots=True)
class _PendingRow:
    """An event row already turned into text, which needs far less memory than a dict."""

    arrival: int
    event_id: str
    line: str
    defect: Defect | None


@dataclass(slots=True)
class _Day:
    """Rows waiting for one arrival date's files."""

    orders: list[Order] = field(default_factory=list)
    events: list[_PendingRow] = field(default_factory=list)
    truth: DayTruth = field(default_factory=DayTruth)


def truth_directory(data_root: str, day: date) -> Path:
    """Return the manifest's directory. It is outside raw/, which is all the pipeline reads."""
    return Path(data_root) / "truth" / f"arrival_date={day.isoformat()}"


def generate(request: Request) -> DayTruth:
    """Write all files for the requested dates and return the combined counts."""
    _validate(request)
    _claim_dataset(request)
    shards = range(request.profile.shards)
    workers = min(request.workers, len(shards))
    logger.info("generating %d days in %d shards, %d workers", request.days, len(shards), workers)

    if workers == 1:
        results = [_run_shard(request, shard) for shard in shards]
    else:
        with ProcessPoolExecutor(workers) as pool:
            results = list(pool.map(_run_shard, [request] * len(shards), shards))

    totals = []
    for day in request.dates:
        truth = combine([*(result[day] for result in results), _write_changes(request, day)])
        manifest = build_manifest(request.seed, request.profile, day, truth)
        write_json(truth_directory(request.data_root, day) / "manifest.json", manifest)
        totals.append(truth)
    return combine(totals)


def _validate(request: Request) -> None:
    if request.start < ref.FIRST_DATE:
        raise GenerateError(f"start must be {ref.FIRST_DATE} or later; got {request.start}")
    if request.days < 1:
        raise GenerateError(f"days must be at least 1; got {request.days}")
    if request.workers < 1:
        raise GenerateError(f"workers must be at least 1; got {request.workers}")


def _claim_dataset(request: Request) -> None:
    """Refuse to mix seeds or profiles in one directory: the results would be meaningless."""
    path = Path(request.data_root) / "truth" / "dataset.json"
    identity = {"seed": request.seed, "profile": request.profile.name}
    content = (json_line(identity) + "\n").encode()
    if not path.exists():
        write_file(path, content)
    elif path.read_bytes() != content:
        raise GenerateError(
            f"{request.data_root} already holds {path.read_text().strip()}; "
            "use another SHIPTRACK_DATA_ROOT or delete that directory"
        )


def _run_shard(request: Request, shard: int) -> dict[date, DayTruth]:
    truths = {}
    for day, content in shard_days(request, shard):
        _write_shard_day(request, shard, day, content)
        truths[day] = content.truth
    return truths


def shard_days(request: Request, shard: int) -> Iterator[tuple[date, _Day]]:
    """Yield each requested arrival date once every order that can reach it is processed.

    Nothing arrives before it is ordered, so a day is complete after its own orders.
    """
    pending: defaultdict[date, _Day] = defaultdict(_Day)
    order_date = max(ref.FIRST_DATE, request.start - timedelta(days=ref.LOOKBACK_DAYS))
    while order_date <= request.dates[-1]:
        _add_orders(request, shard, order_date, pending)
        content = pending.pop(order_date, _Day())
        if order_date >= request.start:
            yield order_date, content
        order_date += timedelta(days=1)


def _add_orders(
    request: Request, shard: int, order_date: date, pending: defaultdict[date, _Day]
) -> None:
    rng = stream(request.seed, "orders", order_date, shard)
    for order in build_orders(rng, request.profile, order_date, shard):
        journey = build_journey(rng, order)
        pending[order_date].orders.append(order)
        pending[day_of(order.promised_at)].truth.promised[
            order.level.name, journey.carrier_id, journey.outcome
        ] += 1
        for delivery in deliver(rng, journey):
            pending[day_of(delivery.arrival)].events.append(
                _PendingRow(
                    arrival=delivery.arrival,
                    event_id=str(delivery.row["event_id"]),
                    line=json_line(delivery.row),
                    defect=delivery.defect,
                )
            )


def _write_shard_day(request: Request, shard: int, day: date, content: _Day) -> None:
    events = sorted(content.events, key=lambda row: (row.arrival, row.event_id))
    lines = [row for order in content.orders for row in line_rows(order)]
    defects = [(row.event_id, row.defect) for row in events if row.defect is not None]

    part = f"part-{shard:05d}"
    raw = _partitions(request, day)
    write_file(
        raw(Feed.ORDERS) / f"{part}.csv.gz",
        csv_bytes(ORDER_COLUMNS, map(order_row, content.orders)),
    )
    write_file(raw(Feed.ORDER_LINES) / f"{part}.csv.gz", csv_bytes(LINE_COLUMNS, lines))
    write_file(
        raw(Feed.SHIPMENT_EVENTS) / f"{part}.jsonl.gz",
        lines_bytes(row.line for row in events),
    )
    # Names each faulty row, so tests can prove that no good row was rejected.
    write_file(
        truth_directory(request.data_root, day) / f"defects-{shard:05d}.jsonl.gz",
        lines_bytes(
            json_line({"event_id": event_id, "defect": defect}) for event_id, defect in defects
        ),
    )
    content.truth.rows.update(
        {
            Feed.ORDERS: len(content.orders),
            Feed.ORDER_LINES: len(lines),
            Feed.SHIPMENT_EVENTS: len(events),
        }
    )
    content.truth.defects.update(defect for _, defect in defects)


def _write_changes(request: Request, day: date) -> DayTruth:
    """Write the two small feeds. Empty days still get a file, so a missing feed is visible."""
    customers = customer_changes(request.seed, request.profile, day)
    rates = carrier_rates(request.seed, day)
    raw = _partitions(request, day)
    write_file(
        raw(Feed.CUSTOMER_CHANGES) / "part-00000.jsonl", lines_bytes(map(json_line, customers))
    )
    write_file(raw(Feed.CARRIER_RATES) / "part-00000.csv", csv_bytes(RATE_COLUMNS, rates))
    truth = DayTruth()
    truth.rows.update({Feed.CUSTOMER_CHANGES: len(customers), Feed.CARRIER_RATES: len(rates)})
    return truth


def _partitions(request: Request, day: date) -> Callable[[Feed], Path]:
    return lambda feed: Path(raw_partition(request.data_root, feed, day))
