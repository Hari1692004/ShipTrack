"""Checks on the files themselves, read the way a consumer would read them."""

import csv
import gzip
import hashlib
import json
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from shiptrack.feeds import Feed
from shiptrack.generator import reference as ref
from shiptrack.generator.defects import EXTRA_ROW_RATES, QUARANTINED, Defect
from shiptrack.generator.run import GenerateError, Request, generate

IST = timezone(timedelta(hours=5, minutes=30))
SHARDED = ref.Profile("sharded", orders_per_day=500, customers=200, orders_per_shard=200)
START = ref.FIRST_DATE
DAYS = 25


def request(root: Path, **changes: Any) -> Request:
    values = {"profile": SHARDED, "seed": 7, "start": START, "days": DAYS, **changes}
    return Request(data_root=str(root), **values)


@pytest.fixture(scope="module")
def dataset(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("dataset")
    generate(request(root))
    return root


def hashes(root: Path, day: date | None = None) -> dict[str, str]:
    pattern = f"arrival_date={day}/*" if day else "*"
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.rglob(pattern)
        if path.is_file()
    }


def read_events(root: Path, day: date) -> list[dict[str, Any]]:
    directory = root / "raw" / Feed.SHIPMENT_EVENTS / f"arrival_date={day}"
    return [
        json.loads(line)
        for path in sorted(directory.iterdir())
        for line in gzip.decompress(path.read_bytes()).decode().splitlines()
    ]


def read_csv(root: Path, feed: Feed, day: date) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for path in sorted((root / "raw" / feed / f"arrival_date={day}").iterdir()):
        content = path.read_bytes()
        text = gzip.decompress(content).decode() if path.suffix == ".gz" else content.decode()
        rows.extend(csv.DictReader(text.splitlines()))
    return rows


def manifest(root: Path, day: date) -> dict[str, Any]:
    path = root / "truth" / f"arrival_date={day}" / "manifest.json"
    result: dict[str, Any] = json.loads(path.read_text())
    return result


def dates() -> list[date]:
    return [START + timedelta(days=offset) for offset in range(DAYS)]


def is_bad(event: dict[str, Any]) -> bool:
    return (
        event["shipment_id"] is None
        or event["carrier_id"] not in ref.CARRIERS
        or event["weight_kg"] < 0
        or event["event_time"] > event["arrival_time"]
    )


def test_parallel_run_gives_identical_files(dataset: Path, tmp_path: Path) -> None:
    generate(request(tmp_path, workers=3))
    assert hashes(tmp_path) == hashes(dataset)


def test_one_day_alone_matches_the_same_day_in_a_range(dataset: Path, tmp_path: Path) -> None:
    day = START + timedelta(days=DAYS - 1)
    generate(request(tmp_path, start=day, days=1))
    alone = hashes(tmp_path, day)
    assert alone
    assert alone == hashes(dataset, day)


def test_rerun_changes_nothing(tmp_path: Path) -> None:
    generate(request(tmp_path, days=2))
    before = hashes(tmp_path)
    generate(request(tmp_path, days=2))
    assert hashes(tmp_path) == before


def test_another_seed_gives_other_data(dataset: Path, tmp_path: Path) -> None:
    generate(request(tmp_path, seed=8, days=1))
    assert read_events(tmp_path, START) != read_events(dataset, START)


def test_content_is_the_same_on_every_platform(tmp_path: Path) -> None:
    """Pins the content, uncompressed because zlib versions may compress differently.

    If a deliberate generator change breaks this, update the hash: old datasets are then stale.
    """
    generate(request(tmp_path, days=3))
    digest = hashlib.sha256()
    for path in sorted((tmp_path / "raw").rglob("part-*"), key=lambda item: item.as_posix()):
        content = path.read_bytes()
        digest.update(gzip.decompress(content) if path.suffix == ".gz" else content)
    assert digest.hexdigest() == (
        "cd20599a547345a3cf87c1f1c85ff4a38e665313053c5b9e3b8b80290b14623f"
    )


def test_every_feed_has_a_file_every_day(dataset: Path) -> None:
    for day in dates():
        for feed in Feed:
            assert any((dataset / "raw" / feed / f"arrival_date={day}").iterdir())


def test_events_are_filed_by_ist_arrival_date_within_72_hours(dataset: Path) -> None:
    for day in dates():
        for event in read_events(dataset, day):
            arrival = datetime.fromisoformat(event["arrival_time"])
            assert arrival.astimezone(IST).date() == day
            if not is_bad(event):
                lag = arrival - datetime.fromisoformat(event["event_time"])
                assert timedelta(0) < lag <= timedelta(hours=72)


def test_manifest_counts_match_the_files(dataset: Path) -> None:
    seen: set[tuple[str, ...]] = set()
    for day in dates():
        events = read_events(dataset, day)
        truth = manifest(dataset, day)
        good = [event for event in events if not is_bad(event)]
        keys = {
            tuple(
                event[name] for name in ("shipment_id", "event_type", "event_time", "location_id")
            )
            for event in good
        }
        new = keys - seen
        seen |= keys
        assert truth["rows"]["shipment_events"] == len(events)
        assert truth["rows"]["orders"] == len(read_csv(dataset, Feed.ORDERS, day))
        assert truth["rows"]["order_lines"] == len(read_csv(dataset, Feed.ORDER_LINES, day))
        assert truth["rows"]["carrier_rates"] == len(read_csv(dataset, Feed.CARRIER_RATES, day))
        assert truth["events"] == {
            "new": len(new),
            "duplicates": len(good) - len(new),
            "quarantined": len(events) - len(good),
        }


def test_defect_list_names_exactly_the_bad_rows(dataset: Path) -> None:
    for day in dates():
        listed = {
            entry["event_id"]
            for path in (dataset / "truth" / f"arrival_date={day}").glob("defects-*")
            for entry in map(json.loads, gzip.decompress(path.read_bytes()).splitlines())
            if entry["defect"] in QUARANTINED
        }
        assert listed == {event["event_id"] for event in read_events(dataset, day) if is_bad(event)}


def test_defects_appear_at_the_planned_rates(dataset: Path) -> None:
    defects: Counter[str] = Counter()
    events = 0
    for day in dates():
        truth = manifest(dataset, day)
        defects.update(truth["defects"])
        events += truth["events"]["new"]
    expected = {**EXTRA_ROW_RATES, Defect.LATE: 0.03, Defect.OUT_OF_ORDER: 0.02}
    for defect, rate in expected.items():
        assert defects[defect] == pytest.approx(events * rate, rel=0.35), defect


def test_on_time_truth_can_be_recomputed_from_raw_files(dataset: Path) -> None:
    """Apply the documented rules to raw files only, then compare with the manifest."""
    orders = {
        row["order_id"]: row for day in dates() for row in read_csv(dataset, Feed.ORDERS, day)
    }
    delivered: dict[str, str] = {}
    cancelled: set[str] = set()
    for day in dates():
        for event in read_events(dataset, day):
            if is_bad(event):
                continue
            if event["event_type"] == "DELIVERED":
                order_id = event["order_id"]
                time = event["event_time"]
                delivered[order_id] = min(time, delivered.get(order_id, time))
            elif event["event_type"] == "CANCELLED":
                cancelled.add(event["order_id"])

    settled = dates()[: -ref.SETTLE_DAYS]
    outcomes = {day: Counter[str]() for day in settled}
    for order_id, order in orders.items():
        promised = datetime.fromisoformat(order["promised_at"]).astimezone(IST).date()
        if promised not in outcomes:
            continue
        if order_id in cancelled:
            outcome = "cancelled"
        elif order_id in delivered and delivered[order_id] <= order["promised_at"]:
            outcome = "on_time"
        else:
            outcome = "late"
        outcomes[promised][outcome] += 1

    for day in settled:
        truth = manifest(dataset, day)["promised_on_this_date"]
        assert {name: truth[name] for name in ("on_time", "late", "cancelled")} == {
            name: outcomes[day][name] for name in ("on_time", "late", "cancelled")
        }


def test_new_column_starts_on_its_date(dataset: Path) -> None:
    for day in dates():
        present = {ref.NEW_COLUMN in event for event in read_events(dataset, day)}
        assert present == {day >= ref.NEW_COLUMN_DATE}


def test_mixing_seeds_in_one_directory_is_refused(tmp_path: Path) -> None:
    generate(request(tmp_path, days=1))
    with pytest.raises(GenerateError, match="already holds"):
        generate(request(tmp_path, days=1, seed=8))


@pytest.mark.parametrize(
    "changes", [{"start": START - timedelta(days=1)}, {"days": 0}, {"workers": 0}]
)
def test_invalid_requests_write_nothing(tmp_path: Path, changes: dict[str, Any]) -> None:
    with pytest.raises(GenerateError):
        generate(request(tmp_path, **changes))
    assert not list(tmp_path.iterdir())
