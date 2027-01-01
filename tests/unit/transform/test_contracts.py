import pytest

from shiptrack.feeds import Feed
from shiptrack.transform.contracts import CONTRACTS, Contract, compare_columns


def test_every_feed_has_a_contract() -> None:
    assert set(CONTRACTS) == set(Feed)


@pytest.mark.parametrize("contract", CONTRACTS.values(), ids=list(CONTRACTS))
def test_keys_use_declared_columns(contract: Contract) -> None:
    names = {column.name for column in contract.columns}
    assert set(contract.unique_key) <= names
    assert contract.keep_first_by is None or contract.keep_first_by in names


def test_compare_columns_finds_missing_and_new_in_any_order() -> None:
    observed = ["currency", "zone", "rate_per_kg", "service_level", "carrier_id"]
    difference = compare_columns(observed, CONTRACTS[Feed.CARRIER_RATES])
    assert difference.missing == ["effective_from"]
    assert difference.new == ["zone"]
