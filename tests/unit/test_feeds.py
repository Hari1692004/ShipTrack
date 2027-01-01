from datetime import date

from shiptrack.feeds import Feed, raw_partition


def test_raw_partition_uses_arrival_date() -> None:
    path = raw_partition("s3://bucket", Feed.SHIPMENT_EVENTS, date(2026, 1, 5))
    assert path == "s3://bucket/raw/shipment_events/arrival_date=2026-01-05"
